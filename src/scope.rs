//! Temporal composability: transactional activation [`Scope`] and LIFO [`Disposer`].
//!
//! Effects registered against a [`Scope`] during activation remain isolated until activation
//! completes and every declared service has been provided. If activation errors, panics, times
//! out, or omits a declared service, uncommitted contributions and services are discarded and
//! already-registered `on_dispose` hooks execute immediately in reverse (LIFO) order.

use std::any::Any;
use std::fmt;
use std::future::Future;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use indexmap::IndexMap;

use crate::types::{
    BoxFuture, Generation, HostSpec, InstanceId, PluginId, ServiceKey, UnitDescriptor,
};

type DisposeHook = Box<dyn FnOnce() -> BoxFuture<'static, Result<(), String>> + Send + 'static>;

/// Outcome of executing a [`Disposer`] across all registered cleanup hooks.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct DisposeReport {
    /// Non-fatal errors or panics isolated while running individual cleanup hooks.
    pub errors: Vec<String>,
}

impl DisposeReport {
    pub fn is_clean(&self) -> bool {
        self.errors.is_empty()
    }
}

/// Owns the registered LIFO cleanup hooks of an activated plugin epoch.
pub struct Disposer {
    hooks: Vec<DisposeHook>,
}

impl fmt::Debug for Disposer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Disposer")
            .field("hook_count", &self.hooks.len())
            .finish()
    }
}

impl Default for Disposer {
    fn default() -> Self {
        Self::new()
    }
}

impl Disposer {
    pub fn new() -> Self {
        Self { hooks: Vec::new() }
    }

    pub fn len(&self) -> usize {
        self.hooks.len()
    }

    pub fn is_empty(&self) -> bool {
        self.hooks.is_empty()
    }

    /// Runs all registered cleanup hooks in strict reverse (LIFO) order.
    ///
    /// Errors and panics inside individual hooks are caught and isolated into [`DisposeReport`]
    /// so a failing cleanup step never aborts remaining hooks or panics the kernel.
    ///
    /// The disposer borrows instead of consuming itself so disposal can be
    /// cancelled safely: hooks that had not started stay registered for a
    /// later disposal to run. The one hook that was mid-flight when the
    /// cancellation happened is lost, like any future dropped mid-poll.
    pub async fn dispose(&mut self) -> DisposeReport {
        let mut errors = Vec::new();
        while let Some(hook) = self.hooks.pop() {
            match catch_unwind(AssertUnwindSafe(hook)) {
                Ok(fut) => match CatchUnwindBoxFuture::new(fut).await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => errors.push(err),
                    Err(panic_msg) => errors.push(format!("dispose hook panicked: {panic_msg}")),
                },
                Err(payload) => {
                    let panic_msg = panic_payload_message(payload);
                    errors.push(format!("dispose hook panicked: {panic_msg}"));
                }
            }
        }
        DisposeReport { errors }
    }
}

/// Validated, committed artifacts produced once [`Scope`] finishes activation cleanly.
pub(crate) struct CommittedScope<S: HostSpec> {
    pub contributions: S::Contributions,
    pub provided_services: IndexMap<ServiceKey, S::Service>,
    pub disposer: Disposer,
}

/// Transactional activation scope passed to [`PluginDriver::activate`](crate::PluginDriver::activate).
pub struct Scope<S: HostSpec> {
    instance: InstanceId,
    descriptor: Arc<UnitDescriptor>,
    required_services: IndexMap<ServiceKey, S::Service>,
    contributions: S::Contributions,
    provided_services: IndexMap<ServiceKey, S::Service>,
    undeclared_provides: Vec<ServiceKey>,
    dispose_hooks: Vec<DisposeHook>,
}

impl<S: HostSpec> fmt::Debug for Scope<S>
where
    S::Contributions: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scope")
            .field("instance", &self.instance)
            .field("descriptor", &self.descriptor.id)
            .field(
                "required_service_keys",
                &self.required_services.keys().collect::<Vec<_>>(),
            )
            .field(
                "provided_service_keys",
                &self.provided_services.keys().collect::<Vec<_>>(),
            )
            .field("contributions", &self.contributions)
            .field("dispose_hook_count", &self.dispose_hooks.len())
            .finish()
    }
}

impl<S: HostSpec> Scope<S> {
    pub(crate) fn new(
        instance: InstanceId,
        descriptor: Arc<UnitDescriptor>,
        required_services: IndexMap<ServiceKey, S::Service>,
    ) -> Self {
        Self {
            instance,
            descriptor,
            required_services,
            contributions: S::Contributions::default(),
            provided_services: IndexMap::new(),
            undeclared_provides: Vec::new(),
            dispose_hooks: Vec::new(),
        }
    }

    /// Unique [`InstanceId`] (`plugin@generation`) of the activation in progress.
    pub fn instance(&self) -> &InstanceId {
        &self.instance
    }

    /// Identifier of the activating plugin unit.
    pub fn plugin_id(&self) -> &PluginId {
        &self.instance.plugin
    }

    /// Activation epoch of the unit.
    pub fn generation(&self) -> Generation {
        self.instance.generation
    }

    /// Descriptor of the activating plugin unit.
    pub fn descriptor(&self) -> &UnitDescriptor {
        &self.descriptor
    }

    /// Looks up a resolved upstream service declared in `descriptor.requires`.
    pub fn required_service(&self, key: &ServiceKey) -> Option<&S::Service> {
        self.required_services.get(key)
    }

    /// Shared view of contributions accumulated so far during activation.
    pub fn contributions(&self) -> &S::Contributions {
        &self.contributions
    }

    /// Mutable access to the unit's contributions during activation.
    pub fn contributions_mut(&mut self) -> &mut S::Contributions {
        &mut self.contributions
    }

    /// Replaces the unit's contributions value.
    pub fn set_contributions(&mut self, contributions: S::Contributions) {
        self.contributions = contributions;
    }

    /// Registers a service handle for a [`ServiceKey`] declared in `descriptor.provides`.
    ///
    /// Returns `Err` if `key` was not declared in `descriptor.provides`. Even if the caller
    /// ignores the returned `Err`, commit validation rejects the activation and rolls back.
    pub fn provide_service(
        &mut self,
        key: impl Into<ServiceKey>,
        service: S::Service,
    ) -> Result<(), String> {
        let key = key.into();
        if !self.descriptor.provides.contains(&key) {
            self.undeclared_provides.push(key.clone());
            return Err(format!(
                "service '{key}' is not declared in unit '{}' provides list",
                self.descriptor.id
            ));
        }
        self.provided_services.insert(key, service);
        Ok(())
    }

    /// Registers an async cleanup hook executed in reverse (LIFO) order on rollback or disposal.
    pub fn on_dispose<F, Fut>(&mut self, hook: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.dispose_hooks.push(Box::new(move || {
            Box::pin(async move {
                hook().await;
                Ok(())
            })
        }));
    }

    /// Registers a fallible async cleanup hook executed in reverse (LIFO) order on rollback or disposal.
    pub fn on_dispose_fallible<F, Fut>(&mut self, hook: F)
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        self.dispose_hooks.push(Box::new(move || Box::pin(hook())));
    }

    /// Discards uncommitted contributions/services and runs registered cleanup hooks in LIFO order.
    pub(crate) async fn rollback(self) -> DisposeReport {
        let Self {
            contributions,
            provided_services,
            dispose_hooks,
            ..
        } = self;
        // Explicitly drop uncommitted contributions and provided service handles before running
        // cleanup hooks so any Arc references held only by the uncommitted scope are released first.
        drop(provided_services);
        drop(contributions);
        Disposer {
            hooks: dispose_hooks,
        }
        .dispose()
        .await
    }

    /// Validates that only declared services were provided and that every declared `provides` key
    /// was supplied, rolling back in LIFO order if validation fails.
    pub(crate) async fn commit(self) -> Result<CommittedScope<S>, String> {
        if let Some(undeclared) = self.undeclared_provides.first().cloned() {
            let plugin_id = self.descriptor.id.clone();
            let _ = self.rollback().await;
            return Err(format!(
                "service '{undeclared}' is not declared in unit '{plugin_id}' provides list"
            ));
        }

        let missing: Vec<ServiceKey> = self
            .descriptor
            .provides
            .iter()
            .filter(|key| !self.provided_services.contains_key(*key))
            .cloned()
            .collect();

        if !missing.is_empty() {
            let names = missing
                .iter()
                .map(ServiceKey::as_str)
                .collect::<Vec<_>>()
                .join(", ");
            let plugin_id = self.descriptor.id.clone();
            let _ = self.rollback().await;
            return Err(format!(
                "unit '{plugin_id}' did not provide declared service(s): {names}"
            ));
        }

        Ok(CommittedScope {
            contributions: self.contributions,
            provided_services: self.provided_services,
            disposer: Disposer {
                hooks: self.dispose_hooks,
            },
        })
    }
}

/// Polls a boxed future while isolating panics across poll steps without `unsafe`.
pub(crate) struct CatchUnwindBoxFuture<'a, T> {
    inner: BoxFuture<'a, T>,
}

impl<'a, T> CatchUnwindBoxFuture<'a, T> {
    pub(crate) fn new(inner: BoxFuture<'a, T>) -> Self {
        Self { inner }
    }
}

impl<T> Future for CatchUnwindBoxFuture<'_, T> {
    type Output = Result<T, String>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| self.inner.as_mut().poll(cx))) {
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Ok(Poll::Pending) => Poll::Pending,
            Err(payload) => Poll::Ready(Err(panic_payload_message(payload))),
        }
    }
}

pub(crate) fn panic_payload_message(payload: Box<dyn Any + Send + 'static>) -> String {
    if let Some(msg) = payload.downcast_ref::<&'static str>() {
        (*msg).to_owned()
    } else if let Some(msg) = payload.downcast_ref::<String>() {
        msg.clone()
    } else {
        "unknown panic payload".to_owned()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use indexmap::IndexMap;

    use super::*;

    struct DummySpec;
    impl HostSpec for DummySpec {
        type Contributions = Vec<String>;
        type Service = String;
        type HostContext = ();
    }

    #[tokio::test]
    async fn disposer_isolates_panics_and_errors_in_lifo_order() {
        let trace = Arc::new(Mutex::new(Vec::new()));
        let desc = Arc::new(UnitDescriptor::new("alpha", "0.1.0"));
        let mut scope = Scope::<DummySpec>::new(
            InstanceId::new("alpha".into(), Generation::new(1)),
            desc,
            IndexMap::new(),
        );

        let t1 = trace.clone();
        scope.on_dispose(move || async move {
            t1.lock().unwrap().push("first-registered");
        });

        let t2 = trace.clone();
        scope.on_dispose_fallible(move || async move {
            t2.lock().unwrap().push("second-fallible");
            Err("minor cleanup warning".to_owned())
        });

        let t3 = trace.clone();
        scope.on_dispose(move || async move {
            t3.lock().unwrap().push("third-panics");
            panic!("boom during cleanup");
        });

        let t4 = trace.clone();
        scope.on_dispose(move || async move {
            t4.lock().unwrap().push("fourth-registered");
        });

        let mut committed = scope.commit().await.expect("commit should succeed");
        let report = committed.disposer.dispose().await;

        assert_eq!(
            *trace.lock().unwrap(),
            vec![
                "fourth-registered",
                "third-panics",
                "second-fallible",
                "first-registered",
            ]
        );
        assert_eq!(report.errors.len(), 2);
        assert!(report.errors[0].contains("boom during cleanup"));
        assert_eq!(report.errors[1], "minor cleanup warning");
    }

    #[tokio::test]
    async fn commit_rejects_missing_declared_service_and_rolls_back_lifo() {
        let trace = Arc::new(Mutex::new(Vec::new()));
        let desc =
            Arc::new(UnitDescriptor::new("provider", "0.1.0").with_provides(["svc.a", "svc.b"]));
        let mut scope = Scope::<DummySpec>::new(
            InstanceId::new("provider".into(), Generation::new(1)),
            desc,
            IndexMap::new(),
        );

        let t1 = trace.clone();
        scope.on_dispose(move || async move {
            t1.lock().unwrap().push("cleanup-1");
        });
        let t2 = trace.clone();
        scope.on_dispose(move || async move {
            t2.lock().unwrap().push("cleanup-2");
        });

        scope
            .provide_service("svc.a", "handle-a".to_owned())
            .expect("svc.a is declared");

        let err = scope
            .commit()
            .await
            .err()
            .expect("svc.b missing must fail commit");
        assert!(err.contains("svc.b"));
        assert_eq!(*trace.lock().unwrap(), vec!["cleanup-2", "cleanup-1"]);
    }
}
