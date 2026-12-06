//! Spatial composability and lock-free RCU catalog snapshots via [`Kernel`].

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use indexmap::{IndexMap, IndexSet};
use serde_json::Value;
use tokio::sync::{Mutex, watch};

use crate::graph::DependencyGraph;
use crate::schema::{ConfigDiff, classify_config_diff, validate_and_apply_defaults};
use crate::scope::{CatchUnwindBoxFuture, Disposer, Scope};
use crate::types::{
    Generation, HostSpec, InstanceId, PluginDriver, PluginId, ServiceKey, TenonError,
    UnitDescriptor, UnitState, UnitStatus,
};

/// Active unit entry stored inside [`CatalogSnapshot::active_plugins`] in topological order.
pub struct ActivePluginEntry<S: HostSpec> {
    pub instance: InstanceId,
    pub descriptor: Arc<UnitDescriptor>,
    pub contributions: S::Contributions,
    pub config: Value,
}

impl<S: HostSpec> Clone for ActivePluginEntry<S> {
    fn clone(&self) -> Self {
        Self {
            instance: self.instance.clone(),
            descriptor: self.descriptor.clone(),
            contributions: self.contributions.clone(),
            config: self.config.clone(),
        }
    }
}

impl<S: HostSpec> fmt::Debug for ActivePluginEntry<S>
where
    S::Contributions: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ActivePluginEntry")
            .field("instance", &self.instance)
            .field("descriptor", &self.descriptor)
            .field("contributions", &self.contributions)
            .field("config", &self.config)
            .finish()
    }
}

/// Immutable, lock-free point-in-time view of all registered units, active instances,
/// contributions, and resolved services.
pub struct CatalogSnapshot<S: HostSpec> {
    pub generation: Generation,
    /// Active plugins ordered in topological activation order (providers precede consumers).
    pub active_plugins: IndexMap<PluginId, ActivePluginEntry<S>>,
    /// Active service table mapping each provided [`ServiceKey`] to `(provider_id, handle)`.
    pub services: IndexMap<ServiceKey, (PluginId, S::Service)>,
    /// Live lifecycle status of every registered unit.
    pub statuses: IndexMap<PluginId, UnitStatus>,
}

impl<S: HostSpec> Clone for CatalogSnapshot<S> {
    fn clone(&self) -> Self {
        Self {
            generation: self.generation,
            active_plugins: self.active_plugins.clone(),
            services: self.services.clone(),
            statuses: self.statuses.clone(),
        }
    }
}

impl<S: HostSpec> fmt::Debug for CatalogSnapshot<S>
where
    S::Contributions: fmt::Debug,
    S::Service: fmt::Debug,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogSnapshot")
            .field("generation", &self.generation)
            .field("active_plugins", &self.active_plugins)
            .field("services", &self.services)
            .field("statuses", &self.statuses)
            .finish()
    }
}

impl<S: HostSpec> Default for CatalogSnapshot<S> {
    fn default() -> Self {
        Self::empty()
    }
}

impl<S: HostSpec> CatalogSnapshot<S> {
    pub fn empty() -> Self {
        Self {
            generation: Generation::ZERO,
            active_plugins: IndexMap::new(),
            services: IndexMap::new(),
            statuses: IndexMap::new(),
        }
    }

    /// Resolves an active service handle by [`ServiceKey`].
    pub fn get_service(&self, key: &ServiceKey) -> Option<&S::Service> {
        self.services.get(key).map(|(_, service)| service)
    }

    /// Resolves an active service handle alongside its owning provider [`PluginId`].
    pub fn get_service_with_provider(&self, key: &ServiceKey) -> Option<(&PluginId, &S::Service)> {
        self.services
            .get(key)
            .map(|(provider, service)| (provider, service))
    }

    /// Iterates active plugin contributions in topological activation order.
    pub fn contributions(&self) -> impl Iterator<Item = (&PluginId, &S::Contributions)> {
        self.active_plugins
            .iter()
            .map(|(id, entry)| (id, &entry.contributions))
    }

    /// Looks up the [`UnitStatus`] of a registered plugin unit.
    pub fn status(&self, id: &PluginId) -> Option<&UnitStatus> {
        self.statuses.get(id)
    }

    /// Returns `true` if `id` is currently in [`UnitState::Active`].
    pub fn is_active(&self, id: &PluginId) -> bool {
        self.active_plugins.contains_key(id)
    }
}

/// Specification for registering or replacing a plugin unit in [`Kernel::reconcile_batch`].
pub struct BatchUnitSpec<S: HostSpec> {
    pub descriptor: UnitDescriptor,
    pub driver: Arc<dyn PluginDriver<S>>,
    pub raw_config: Value,
    pub enabled: bool,
}

impl<S: HostSpec> BatchUnitSpec<S> {
    pub fn new(
        descriptor: UnitDescriptor,
        driver: Arc<dyn PluginDriver<S>>,
        raw_config: Value,
        enabled: bool,
    ) -> Self {
        Self {
            descriptor,
            driver,
            raw_config,
            enabled,
        }
    }
}

/// Summary returned by [`Kernel::reconcile_batch`] and [`Kernel::sync_units`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReconcileReport {
    pub snapshot_generation: Generation,
    pub activated: Vec<InstanceId>,
    pub suspended: Vec<InstanceId>,
    pub errors: Vec<TenonError>,
}

impl ReconcileReport {
    pub fn is_clean(&self) -> bool {
        self.errors.is_empty()
    }
}

struct ActiveInstance<S: HostSpec> {
    instance: InstanceId,
    contributions: S::Contributions,
    provided_services: IndexMap<ServiceKey, S::Service>,
    disposer: Disposer,
}

/// Holds a suspending unit's active handle until its disposal finishes. If
/// the suspension future is cancelled first, [`Drop`] puts the handle back
/// into its record with the unit's previous state, so the unit keeps a live
/// disposer - including every hook the cancelled disposal never ran - and a
/// later suspension can finish the job.
struct SuspendGuard<'a, S: HostSpec> {
    state: &'a mut KernelState<S>,
    id: PluginId,
    active: Option<ActiveInstance<S>>,
    previous_state: UnitState,
}

impl<S: HostSpec> SuspendGuard<'_, S> {
    async fn dispose_active(&mut self) -> InstanceId {
        let active = self
            .active
            .as_mut()
            .expect("the handle is held until the disposal finishes");
        let instance = active.instance.clone();
        let _ = active.disposer.dispose().await;
        // Disposal finished: the guard's drop must not restore the handle.
        self.active = None;
        instance
    }
}

impl<S: HostSpec> Drop for SuspendGuard<'_, S> {
    fn drop(&mut self) {
        let Some(active) = self.active.take() else {
            return;
        };
        if let Some(record) = self.state.units.get_mut(&self.id) {
            record.active = Some(active);
            record.state = self.previous_state.clone();
        }
    }
}

struct UnitRecord<S: HostSpec> {
    descriptor: Arc<UnitDescriptor>,
    driver: Arc<dyn PluginDriver<S>>,
    raw_config: Value,
    effective_config: Value,
    config_error: Option<String>,
    enabled: bool,
    state: UnitState,
    /// Prevents unrelated graph operations from repeatedly re-running a broken driver until
    /// the unit (or an upstream provider) is explicitly retried, reconfigured, or reloaded.
    failed_sticky: bool,
    active: Option<ActiveInstance<S>>,
}

struct KernelState<S: HostSpec> {
    host_ctx: S::HostContext,
    units: IndexMap<PluginId, UnitRecord<S>>,
    graph: DependencyGraph,
    snapshot_generation: Generation,
    last_unit_generations: IndexMap<PluginId, Generation>,
}

impl<S: HostSpec> KernelState<S> {
    fn next_unit_generation(&mut self, plugin: &PluginId) -> Generation {
        let next = self
            .last_unit_generations
            .get(plugin)
            .copied()
            .unwrap_or(Generation::ZERO)
            .next();
        self.last_unit_generations.insert(plugin.clone(), next);
        next
    }

    fn build_snapshot(&self) -> CatalogSnapshot<S> {
        let mut active_plugins = IndexMap::new();
        let mut services = IndexMap::new();

        for id in self.graph.topo_order() {
            if let Some(record) = self.units.get(id)
                && let Some(active) = &record.active
            {
                active_plugins.insert(
                    id.clone(),
                    ActivePluginEntry {
                        instance: active.instance.clone(),
                        descriptor: record.descriptor.clone(),
                        contributions: active.contributions.clone(),
                        config: record.effective_config.clone(),
                    },
                );

                for (svc_key, svc_handle) in &active.provided_services {
                    services.insert(svc_key.clone(), (id.clone(), svc_handle.clone()));
                }
            }
        }

        let mut statuses = IndexMap::with_capacity(self.units.len());
        for (id, record) in &self.units {
            statuses.insert(
                id.clone(),
                UnitStatus {
                    descriptor: record.descriptor.clone(),
                    state: record.state.clone(),
                    enabled: record.enabled,
                    config: record.effective_config.clone(),
                },
            );
        }

        CatalogSnapshot {
            generation: self.snapshot_generation,
            active_plugins,
            services,
            statuses,
        }
    }
}

struct KernelInner<S: HostSpec> {
    state: Mutex<KernelState<S>>,
    snapshot_tx: watch::Sender<Arc<CatalogSnapshot<S>>>,
    snapshot_rx: watch::Receiver<Arc<CatalogSnapshot<S>>>,
}

/// Spatiotemporal plugin lifecycle and service composition kernel.
///
/// Writers serialize lifecycle transitions through an internal async mutex while readers access
/// the latest [`CatalogSnapshot`] through a lock-free `watch` channel without ever blocking.
pub struct Kernel<S: HostSpec> {
    inner: Arc<KernelInner<S>>,
}

impl<S: HostSpec> Clone for Kernel<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<S: HostSpec> fmt::Debug for Kernel<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let snap_gen = self.inner.snapshot_rx.borrow().generation;
        f.debug_struct("Kernel")
            .field("snapshot_generation", &snap_gen)
            .finish()
    }
}

enum ActivateOutcome {
    Completed(Result<(), String>),
    Panicked(String),
    TimedOut(Duration),
}

#[derive(Default)]
struct ReconcileDelta {
    activated: Vec<InstanceId>,
    errors: Vec<TenonError>,
    state_changed: bool,
}

impl<S: HostSpec> Kernel<S> {
    /// Creates a new [`Kernel`] initialized with `host_ctx` and an empty generation-0 snapshot.
    pub fn new(host_ctx: S::HostContext) -> Self {
        let initial = Arc::new(CatalogSnapshot::empty());
        let (snapshot_tx, snapshot_rx) = watch::channel(initial);
        let state = KernelState {
            host_ctx,
            units: IndexMap::new(),
            graph: DependencyGraph::empty(),
            snapshot_generation: Generation::ZERO,
            last_unit_generations: IndexMap::new(),
        };
        Self {
            inner: Arc::new(KernelInner {
                state: Mutex::new(state),
                snapshot_tx,
                snapshot_rx,
            }),
        }
    }

    /// Replaces the `HostContext` supplied to future driver activations and config updates.
    pub async fn set_host_context(&self, host_ctx: S::HostContext) {
        let mut state = self.inner.state.lock().await;
        state.host_ctx = host_ctx;
    }

    /// Alias for [`Kernel::set_host_context`] supporting builder-like host context updates.
    pub async fn with_host_context(&self, host_ctx: S::HostContext) {
        self.set_host_context(host_ctx).await;
    }

    /// Clones the current `HostContext`.
    pub async fn host_context(&self) -> S::HostContext {
        let state = self.inner.state.lock().await;
        state.host_ctx.clone()
    }

    /// Subscribes to published [`CatalogSnapshot`] updates.
    pub fn subscribe(&self) -> watch::Receiver<Arc<CatalogSnapshot<S>>> {
        self.inner.snapshot_rx.clone()
    }

    /// Lock-free fast path returning the latest published [`CatalogSnapshot`].
    pub fn snapshot(&self) -> Arc<CatalogSnapshot<S>> {
        self.inner.snapshot_rx.borrow().clone()
    }

    /// Registers a new plugin unit, validates unique service ownership and dependency acyclicity,
    /// reconciles topological activations, and publishes an updated snapshot.
    pub async fn register(
        &self,
        descriptor: UnitDescriptor,
        driver: Arc<dyn PluginDriver<S>>,
        initial_config: Value,
        enabled: bool,
    ) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        let plugin_id = descriptor.id.clone();

        if state.units.contains_key(&plugin_id) {
            return Err(TenonError::DuplicatePlugin { plugin: plugin_id });
        }

        let candidate_graph = {
            let mut descriptors: Vec<&UnitDescriptor> = state
                .units
                .values()
                .map(|u| u.descriptor.as_ref())
                .collect();
            descriptors.push(&descriptor);
            DependencyGraph::build(descriptors)?
        };

        let (effective_config, config_error, initial_state) =
            match validate_and_apply_defaults(&initial_config, descriptor.config_schema.as_ref()) {
                Ok(effective) => {
                    let st = if enabled {
                        UnitState::BlockedByDeps {
                            missing: Vec::new(),
                        }
                    } else {
                        UnitState::Disabled
                    };
                    (effective, None, st)
                }
                Err(msg) => {
                    let st = if enabled {
                        UnitState::InvalidConfig {
                            message: msg.clone(),
                        }
                    } else {
                        UnitState::Disabled
                    };
                    (initial_config.clone(), Some(msg), st)
                }
            };

        state.graph = candidate_graph;
        state.units.insert(
            plugin_id.clone(),
            UnitRecord {
                descriptor: Arc::new(descriptor),
                driver,
                raw_config: initial_config,
                effective_config,
                config_error: config_error.clone(),
                enabled,
                state: initial_state,
                failed_sticky: false,
                active: None,
            },
        );

        let delta = Self::reconcile_locked(&mut state).await;
        self.publish_locked(&mut state);

        if enabled && let Some(message) = config_error {
            return Err(TenonError::InvalidConfig {
                plugin: plugin_id,
                message,
            });
        }

        if let Some(err) = select_preferred_error(delta.errors, Some(&plugin_id)) {
            return Err(err);
        }

        Ok(())
    }

    /// Removes a registered unit from the catalog, cascading suspension across active dependents
    /// in reverse topological order before disposing the unit itself.
    pub async fn unregister(&self, id: &PluginId) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        if !state.units.contains_key(id) {
            return Err(TenonError::UnknownPlugin { plugin: id.clone() });
        }

        let _ = Self::cascade_suspend_locked(&mut state, std::slice::from_ref(id)).await;
        state.units.shift_remove(id);
        state.graph = DependencyGraph::build(state.units.values().map(|u| u.descriptor.as_ref()))
            .expect("removing a vertex from a valid DAG preserves acyclicity and uniqueness");

        let _ = Self::reconcile_locked(&mut state).await;
        self.publish_locked(&mut state);
        Ok(())
    }

    /// Enables a registered unit and activates it (along with any unblocked downstream units)
    /// in topological order.
    pub async fn enable(&self, id: &PluginId) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        let Some(record) = state.units.get_mut(id) else {
            return Err(TenonError::UnknownPlugin { plugin: id.clone() });
        };

        if record.enabled && record.active.is_some() {
            return Ok(());
        }

        let was_disabled = !record.enabled;
        record.enabled = true;
        record.failed_sticky = false;

        match validate_and_apply_defaults(
            &record.raw_config,
            record.descriptor.config_schema.as_ref(),
        ) {
            Ok(effective) => {
                record.effective_config = effective;
                record.config_error = None;
            }
            Err(msg) => {
                record.config_error = Some(msg.clone());
                record.state = UnitState::InvalidConfig {
                    message: msg.clone(),
                };
                self.publish_locked(&mut state);
                return Err(TenonError::InvalidConfig {
                    plugin: id.clone(),
                    message: msg,
                });
            }
        }

        // Clear sticky failures on transitive dependents so downstream units can recover too.
        let downstream = state
            .graph
            .transitive_dependents_topo(std::slice::from_ref(id));
        for dep_id in &downstream {
            if let Some(dep) = state.units.get_mut(dep_id) {
                dep.failed_sticky = false;
            }
        }

        let delta = Self::reconcile_locked(&mut state).await;
        if was_disabled
            || delta.state_changed
            || !delta.activated.is_empty()
            || !delta.errors.is_empty()
        {
            self.publish_locked(&mut state);
        }

        if let Some(err) = select_preferred_error(delta.errors, Some(id)) {
            return Err(err);
        }

        Ok(())
    }

    /// Disables a registered unit, cascading suspension across active dependents in reverse
    /// topological order before disposing the unit itself.
    pub async fn disable(&self, id: &PluginId) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        let Some(record) = state.units.get(id) else {
            return Err(TenonError::UnknownPlugin { plugin: id.clone() });
        };

        if !record.enabled && record.state == UnitState::Disabled && record.active.is_none() {
            return Ok(());
        }

        let _ = Self::cascade_suspend_locked(&mut state, std::slice::from_ref(id)).await;
        if let Some(record) = state.units.get_mut(id) {
            record.enabled = false;
            record.failed_sticky = false;
            record.state = UnitState::Disabled;
        }

        let _ = Self::reconcile_locked(&mut state).await;
        self.publish_locked(&mut state);
        Ok(())
    }

    /// Validates and applies `raw_config` to unit `id`:
    /// - Invalid schema -> cascade-suspends dependents if active, disposes `id`, marks `InvalidConfig`.
    /// - `ConfigDiff::Unchanged` -> no-op.
    /// - `ConfigDiff::Volatile` (when active) -> calls `driver.update_config` in place without
    ///   suspending dependents or bumping `Generation`.
    /// - `ConfigDiff::Structural` (when active) -> cascade-suspends dependents in reverse
    ///   topological order, disposes `id`, and remounts `id` + dependents in topological order.
    pub async fn set_config(&self, id: &PluginId, raw_config: Value) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        let Some(schema) = state
            .units
            .get(id)
            .map(|r| r.descriptor.config_schema.clone())
        else {
            return Err(TenonError::UnknownPlugin { plugin: id.clone() });
        };

        match validate_and_apply_defaults(&raw_config, schema.as_ref()) {
            Err(msg) => {
                let was_active = state.units.get(id).is_some_and(|r| r.active.is_some());
                if was_active {
                    let _ =
                        Self::cascade_suspend_locked(&mut state, std::slice::from_ref(id)).await;
                }
                if let Some(record) = state.units.get_mut(id) {
                    record.raw_config = raw_config.clone();
                    record.effective_config = raw_config;
                    record.config_error = Some(msg.clone());
                    record.failed_sticky = false;
                    record.state = UnitState::InvalidConfig {
                        message: msg.clone(),
                    };
                }
                let _ = Self::reconcile_locked(&mut state).await;
                self.publish_locked(&mut state);
                Err(TenonError::InvalidConfig {
                    plugin: id.clone(),
                    message: msg,
                })
            }
            Ok(new_effective) => {
                let is_active = state.units[id].active.is_some();
                if is_active {
                    let diff = {
                        let record = &state.units[id];
                        classify_config_diff(
                            &record.effective_config,
                            &new_effective,
                            &record.descriptor.volatile_paths,
                        )
                    };

                    match diff {
                        ConfigDiff::Unchanged => {
                            let record = state.units.get_mut(id).expect("checked above");
                            record.raw_config = raw_config;
                            record.effective_config = new_effective;
                            record.config_error = None;
                            Ok(())
                        }
                        ConfigDiff::Volatile => {
                            let driver = state.units[id].driver.clone();
                            let host_ctx = state.host_ctx.clone();
                            let update_res = CatchUnwindBoxFuture::new(
                                driver.update_config(&new_effective, &host_ctx),
                            )
                            .await;

                            match update_res {
                                Ok(Ok(())) => {
                                    let record = state.units.get_mut(id).expect("checked above");
                                    record.raw_config = raw_config;
                                    record.effective_config = new_effective;
                                    record.config_error = None;
                                    self.publish_locked(&mut state);
                                    Ok(())
                                }
                                Ok(Err(err_msg)) => {
                                    let _ = Self::cascade_suspend_locked(
                                        &mut state,
                                        std::slice::from_ref(id),
                                    )
                                    .await;
                                    if let Some(record) = state.units.get_mut(id) {
                                        record.raw_config = raw_config;
                                        record.effective_config = new_effective;
                                        record.config_error = None;
                                        record.failed_sticky = true;
                                        record.state = UnitState::Failed {
                                            message: err_msg.clone(),
                                        };
                                    }
                                    let _ = Self::reconcile_locked(&mut state).await;
                                    self.publish_locked(&mut state);
                                    Err(TenonError::ConfigUpdateFailed {
                                        plugin: id.clone(),
                                        message: err_msg,
                                    })
                                }
                                Err(panic_msg) => {
                                    let message = format!(
                                        "driver panicked during update_config: {panic_msg}"
                                    );
                                    let _ = Self::cascade_suspend_locked(
                                        &mut state,
                                        std::slice::from_ref(id),
                                    )
                                    .await;
                                    if let Some(record) = state.units.get_mut(id) {
                                        record.raw_config = raw_config;
                                        record.effective_config = new_effective;
                                        record.config_error = None;
                                        record.failed_sticky = true;
                                        record.state = UnitState::Failed {
                                            message: message.clone(),
                                        };
                                    }
                                    let _ = Self::reconcile_locked(&mut state).await;
                                    self.publish_locked(&mut state);
                                    Err(TenonError::ConfigUpdateFailed {
                                        plugin: id.clone(),
                                        message,
                                    })
                                }
                            }
                        }
                        ConfigDiff::Structural => {
                            let downstream = state
                                .graph
                                .transitive_dependents_topo(std::slice::from_ref(id));
                            let _ =
                                Self::cascade_suspend_locked(&mut state, std::slice::from_ref(id))
                                    .await;

                            if let Some(record) = state.units.get_mut(id) {
                                record.raw_config = raw_config;
                                record.effective_config = new_effective;
                                record.config_error = None;
                                record.failed_sticky = false;
                            }
                            for dep_id in &downstream {
                                if let Some(dep) = state.units.get_mut(dep_id) {
                                    dep.failed_sticky = false;
                                }
                            }

                            let delta = Self::reconcile_locked(&mut state).await;
                            self.publish_locked(&mut state);

                            if let Some(err) = select_preferred_error(delta.errors, Some(id)) {
                                return Err(err);
                            }
                            Ok(())
                        }
                    }
                } else {
                    let config_changed = {
                        let record = state.units.get_mut(id).expect("checked above");
                        let changed = record.effective_config != new_effective
                            || record.config_error.is_some();
                        record.raw_config = raw_config;
                        record.effective_config = new_effective;
                        record.config_error = None;
                        record.failed_sticky = false;
                        if !record.enabled && record.state != UnitState::Disabled {
                            record.state = UnitState::Disabled;
                            true
                        } else {
                            changed
                        }
                    };

                    if !state.units[id].enabled {
                        if config_changed {
                            self.publish_locked(&mut state);
                        }
                        return Ok(());
                    }

                    let downstream = state
                        .graph
                        .transitive_dependents_topo(std::slice::from_ref(id));
                    for dep_id in &downstream {
                        if let Some(dep) = state.units.get_mut(dep_id) {
                            dep.failed_sticky = false;
                        }
                    }

                    let delta = Self::reconcile_locked(&mut state).await;
                    if config_changed
                        || delta.state_changed
                        || !delta.activated.is_empty()
                        || !delta.errors.is_empty()
                    {
                        self.publish_locked(&mut state);
                    }

                    if let Some(err) = select_preferred_error(delta.errors, Some(id)) {
                        return Err(err);
                    }
                    Ok(())
                }
            }
        }
    }

    /// Remounts plugin `id`, cascading dependents down in reverse topological order and bringing
    /// `id` and its dependents back up in topological order with fresh [`Generation`]s.
    pub async fn reload(&self, id: &PluginId) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        if !state.units.contains_key(id) {
            return Err(TenonError::UnknownPlugin { plugin: id.clone() });
        }

        let downstream = state
            .graph
            .transitive_dependents_topo(std::slice::from_ref(id));
        let suspended = Self::cascade_suspend_locked(&mut state, std::slice::from_ref(id)).await;

        for dep_id in &downstream {
            if let Some(dep) = state.units.get_mut(dep_id) {
                dep.failed_sticky = false;
            }
        }

        let (enabled, config_error) = {
            let record = &state.units[id];
            (record.enabled, record.config_error.clone())
        };

        let delta = Self::reconcile_locked(&mut state).await;
        if !suspended.is_empty()
            || delta.state_changed
            || !delta.activated.is_empty()
            || !delta.errors.is_empty()
        {
            self.publish_locked(&mut state);
        }

        if enabled && let Some(message) = config_error {
            return Err(TenonError::InvalidConfig {
                plugin: id.clone(),
                message,
            });
        }

        if let Some(err) = select_preferred_error(delta.errors, Some(id)) {
            return Err(err);
        }

        Ok(())
    }

    /// Remounts all active units in the catalog: suspends all active units in reverse topological
    /// order, then activates all enabled units in topological order with fresh [`Generation`]s.
    pub async fn reload_all(&self) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        let all_roots: Vec<PluginId> = state.graph.topo_order().to_vec();
        let suspended = Self::cascade_suspend_locked(&mut state, &all_roots).await;

        for record in state.units.values_mut() {
            record.failed_sticky = false;
        }

        let delta = Self::reconcile_locked(&mut state).await;
        if !suspended.is_empty()
            || delta.state_changed
            || !delta.activated.is_empty()
            || !delta.errors.is_empty()
        {
            self.publish_locked(&mut state);
        }

        if let Some(err) = select_preferred_error(delta.errors, None) {
            return Err(err);
        }

        Ok(())
    }

    /// Atomically replaces an existing unit (or registers a new one) after validating that the
    /// resulting graph remains conflict-free and acyclic.
    pub async fn replace_unit(
        &self,
        descriptor: UnitDescriptor,
        driver: Arc<dyn PluginDriver<S>>,
        raw_config: Value,
        enabled: bool,
    ) -> Result<(), TenonError> {
        let mut state = self.inner.state.lock().await;
        let target_id = descriptor.id.clone();

        // Validate candidate graph before suspending or mutating any live state.
        let candidate_graph = {
            let mut candidate_descriptors: Vec<&UnitDescriptor> = Vec::with_capacity(
                state.units.len() + usize::from(!state.units.contains_key(&target_id)),
            );
            let mut replaced_in_place = false;
            for (existing_id, record) in &state.units {
                if existing_id == &target_id {
                    candidate_descriptors.push(&descriptor);
                    replaced_in_place = true;
                } else {
                    candidate_descriptors.push(record.descriptor.as_ref());
                }
            }
            if !replaced_in_place {
                candidate_descriptors.push(&descriptor);
            }
            DependencyGraph::build(candidate_descriptors)?
        };

        // Suspend transitive active dependents on the OLD graph first so consumers of any
        // previously provided services tear down cleanly before the unit swaps.
        if state.units.contains_key(&target_id) {
            let _ =
                Self::cascade_suspend_locked(&mut state, std::slice::from_ref(&target_id)).await;
        }

        let (effective_config, config_error, initial_state) =
            match validate_and_apply_defaults(&raw_config, descriptor.config_schema.as_ref()) {
                Ok(effective) => {
                    let st = if enabled {
                        UnitState::BlockedByDeps {
                            missing: Vec::new(),
                        }
                    } else {
                        UnitState::Disabled
                    };
                    (effective, None, st)
                }
                Err(msg) => {
                    let st = if enabled {
                        UnitState::InvalidConfig {
                            message: msg.clone(),
                        }
                    } else {
                        UnitState::Disabled
                    };
                    (raw_config.clone(), Some(msg), st)
                }
            };

        let new_record = UnitRecord {
            descriptor: Arc::new(descriptor),
            driver,
            raw_config,
            effective_config,
            config_error: config_error.clone(),
            enabled,
            state: initial_state,
            failed_sticky: false,
            active: None,
        };

        if let Some(slot) = state.units.get_mut(&target_id) {
            *slot = new_record;
        } else {
            state.units.insert(target_id.clone(), new_record);
        }

        state.graph = candidate_graph;

        // Clear sticky failures on downstream dependents in the new graph so they can bind to
        // the upgraded provider.
        let downstream = state
            .graph
            .transitive_dependents_topo(std::slice::from_ref(&target_id));
        for dep_id in &downstream {
            if let Some(dep) = state.units.get_mut(dep_id) {
                dep.failed_sticky = false;
            }
        }

        let delta = Self::reconcile_locked(&mut state).await;
        self.publish_locked(&mut state);

        if enabled && let Some(message) = config_error {
            return Err(TenonError::InvalidConfig {
                plugin: target_id,
                message,
            });
        }

        if let Some(err) = select_preferred_error(delta.errors, Some(&target_id)) {
            return Err(err);
        }

        Ok(())
    }

    /// Batch registers, replaces, and removes plugin units in a single atomic reconciliation pass.
    ///
    /// Structural errors (`DuplicatePlugin` within `upserts`, `DuplicateServiceProvider`, or
    /// `DependencyCycle`) reject the batch without mutating existing active units. Per-unit
    /// config or activation errors are isolated on the offending unit's [`UnitStatus`] and
    /// collected in [`ReconcileReport::errors`] while all healthy units activate normally.
    pub async fn reconcile_batch(
        &self,
        upserts: Vec<BatchUnitSpec<S>>,
        removals: &[PluginId],
    ) -> Result<ReconcileReport, TenonError> {
        let mut state = self.inner.state.lock().await;

        let mut upsert_ids = IndexSet::with_capacity(upserts.len());
        for spec in &upserts {
            if !upsert_ids.insert(spec.descriptor.id.clone()) {
                return Err(TenonError::DuplicatePlugin {
                    plugin: spec.descriptor.id.clone(),
                });
            }
        }

        let removal_set: IndexSet<PluginId> = removals
            .iter()
            .filter(|id| !upsert_ids.contains(*id))
            .cloned()
            .collect();

        // Build candidate descriptor list preserving existing order for retained/replaced units,
        // followed by newly added units.
        let candidate_graph = {
            let upsert_desc_by_id: IndexMap<&PluginId, &UnitDescriptor> = upserts
                .iter()
                .map(|s| (&s.descriptor.id, &s.descriptor))
                .collect();

            let mut candidate_descriptors: Vec<&UnitDescriptor> = Vec::new();
            for (existing_id, record) in &state.units {
                if removal_set.contains(existing_id) {
                    continue;
                }
                if let Some(&replacement_desc) = upsert_desc_by_id.get(existing_id) {
                    candidate_descriptors.push(replacement_desc);
                } else {
                    candidate_descriptors.push(record.descriptor.as_ref());
                }
            }
            for spec in &upserts {
                if !state.units.contains_key(&spec.descriptor.id) {
                    candidate_descriptors.push(&spec.descriptor);
                }
            }

            DependencyGraph::build(candidate_descriptors)?
        };

        // Cascade-suspend any currently active units that are being removed or replaced, along
        // with their active dependents on the OLD graph in reverse topological order.
        let mut affected_roots: Vec<PluginId> = removal_set
            .iter()
            .filter(|id| state.units.contains_key(*id))
            .cloned()
            .collect();
        for spec in &upserts {
            if state.units.contains_key(&spec.descriptor.id) {
                affected_roots.push(spec.descriptor.id.clone());
            }
        }
        let suspended = Self::cascade_suspend_locked(&mut state, &affected_roots).await;

        for rem_id in &removal_set {
            state.units.shift_remove(rem_id);
        }

        let mut report_errors = Vec::new();
        let mut touched_ids = Vec::with_capacity(upserts.len());

        for spec in upserts {
            let plugin_id = spec.descriptor.id.clone();
            touched_ids.push(plugin_id.clone());

            let (effective_config, config_error, initial_state) = match validate_and_apply_defaults(
                &spec.raw_config,
                spec.descriptor.config_schema.as_ref(),
            ) {
                Ok(effective) => {
                    let st = if spec.enabled {
                        UnitState::BlockedByDeps {
                            missing: Vec::new(),
                        }
                    } else {
                        UnitState::Disabled
                    };
                    (effective, None, st)
                }
                Err(msg) => {
                    if spec.enabled {
                        report_errors.push(TenonError::InvalidConfig {
                            plugin: plugin_id.clone(),
                            message: msg.clone(),
                        });
                    }
                    let st = if spec.enabled {
                        UnitState::InvalidConfig {
                            message: msg.clone(),
                        }
                    } else {
                        UnitState::Disabled
                    };
                    (spec.raw_config.clone(), Some(msg), st)
                }
            };

            let record = UnitRecord {
                descriptor: Arc::new(spec.descriptor),
                driver: spec.driver,
                raw_config: spec.raw_config,
                effective_config,
                config_error,
                enabled: spec.enabled,
                state: initial_state,
                failed_sticky: false,
                active: None,
            };

            if let Some(slot) = state.units.get_mut(&plugin_id) {
                *slot = record;
            } else {
                state.units.insert(plugin_id, record);
            }
        }

        state.graph = candidate_graph;

        let downstream = state.graph.transitive_dependents_topo(&touched_ids);
        for dep_id in &downstream {
            if let Some(dep) = state.units.get_mut(dep_id) {
                dep.failed_sticky = false;
            }
        }

        let delta = Self::reconcile_locked(&mut state).await;
        report_errors.extend(delta.errors);

        self.publish_locked(&mut state);

        Ok(ReconcileReport {
            snapshot_generation: state.snapshot_generation,
            activated: delta.activated,
            suspended,
            errors: report_errors,
        })
    }

    /// Declaratively synchronizes the full catalog to `desired` units, removing any previously
    /// registered units omitted from `desired` in one atomic batch pass.
    pub async fn sync_units(
        &self,
        desired: Vec<BatchUnitSpec<S>>,
    ) -> Result<ReconcileReport, TenonError> {
        let desired_ids: IndexSet<PluginId> =
            desired.iter().map(|s| s.descriptor.id.clone()).collect();
        let removals: Vec<PluginId> = {
            let state = self.inner.state.lock().await;
            state
                .units
                .keys()
                .filter(|id| !desired_ids.contains(*id))
                .cloned()
                .collect()
        };
        self.reconcile_batch(desired, &removals).await
    }

    /// Suspends and disposes all active units in reverse topological order and publishes an empty
    /// active snapshot.
    pub async fn shutdown(&self) {
        let mut state = self.inner.state.lock().await;
        let all_roots: Vec<PluginId> = state.graph.topo_order().to_vec();
        let _ = Self::cascade_suspend_locked(&mut state, &all_roots).await;

        for record in state.units.values_mut() {
            record.enabled = false;
            record.failed_sticky = false;
            record.state = UnitState::Disabled;
        }

        self.publish_locked(&mut state);
    }

    /// Suspends all currently active units in `roots` and their transitive dependents in strict
    /// reverse topological order.
    async fn cascade_suspend_locked(
        state: &mut KernelState<S>,
        roots: &[PluginId],
    ) -> Vec<InstanceId> {
        let mut order = state.graph.transitive_dependents_topo(roots);
        order.reverse();

        let mut suspended = Vec::new();
        for id in order {
            let Some((active, previous_state)) = state.units.get_mut(&id).and_then(|record| {
                let active = record.active.take()?;
                let previous_state = std::mem::replace(&mut record.state, UnitState::Suspending);
                Some((active, previous_state))
            }) else {
                continue;
            };

            // A cancelled suspension would otherwise drop the taken handle:
            // the unit would sit in `Suspending` forever with nothing left
            // able to dispose it. The guard returns the handle - with the
            // hooks a cancelled disposal never ran - until the disposal has
            // actually finished.
            let mut guard = SuspendGuard {
                state,
                id: id.clone(),
                active: Some(active),
                previous_state,
            };
            suspended.push(guard.dispose_active().await);
        }

        suspended
    }

    /// Walks all registered units in topological order, computing exact blocked/disabled/invalid
    /// states and activating satisfiable units.
    async fn reconcile_locked(state: &mut KernelState<S>) -> ReconcileDelta {
        let mut delta = ReconcileDelta::default();
        let topo_ids: Vec<PluginId> = state.graph.topo_order().to_vec();
        let mut available_services: IndexMap<ServiceKey, S::Service> = IndexMap::new();

        for id in topo_ids {
            let (
                enabled,
                config_error,
                is_active,
                failed_sticky,
                descriptor,
                driver,
                effective_config,
            ) = {
                let Some(record) = state.units.get(&id) else {
                    continue;
                };
                (
                    record.enabled,
                    record.config_error.clone(),
                    record.active.is_some(),
                    record.failed_sticky,
                    record.descriptor.clone(),
                    record.driver.clone(),
                    record.effective_config.clone(),
                )
            };

            if !enabled {
                if let Some(record) = state.units.get_mut(&id)
                    && record.state != UnitState::Disabled
                {
                    record.state = UnitState::Disabled;
                    delta.state_changed = true;
                }
                continue;
            }

            if let Some(message) = config_error {
                let desired = UnitState::InvalidConfig { message };
                if let Some(record) = state.units.get_mut(&id)
                    && record.state != desired
                {
                    record.state = desired;
                    delta.state_changed = true;
                }
                continue;
            }

            // Verify all required upstream services are currently provided by active units.
            let mut missing = Vec::new();
            for req in &descriptor.requires {
                if !available_services.contains_key(req) && !missing.contains(req) {
                    missing.push(req.clone());
                }
            }

            if !missing.is_empty() {
                if is_active {
                    let _ = Self::cascade_suspend_locked(state, std::slice::from_ref(&id)).await;
                    delta.state_changed = true;
                }
                let desired = UnitState::BlockedByDeps { missing };
                if let Some(record) = state.units.get_mut(&id)
                    && record.state != desired
                {
                    record.state = desired;
                    delta.state_changed = true;
                }
                continue;
            }

            if is_active {
                if let Some(record) = state.units.get(&id)
                    && let Some(active) = &record.active
                {
                    for (k, v) in &active.provided_services {
                        available_services.insert(k.clone(), v.clone());
                    }
                }
                continue;
            }

            if failed_sticky {
                continue;
            }

            // All upstream dependencies are live: activate this unit!
            let generation = state.next_unit_generation(&id);
            let instance = InstanceId::new(id.clone(), generation);

            let mut required_services = IndexMap::with_capacity(descriptor.requires.len());
            for req in &descriptor.requires {
                if let Some(svc) = available_services.get(req) {
                    required_services.insert(req.clone(), svc.clone());
                }
            }

            if let Some(record) = state.units.get_mut(&id) {
                record.state = UnitState::Activating;
            }

            let host_ctx = state.host_ctx.clone();
            let mut scope = Scope::new(instance.clone(), descriptor.clone(), required_services);

            let outcome = {
                let fut = CatchUnwindBoxFuture::new(driver.activate(
                    &mut scope,
                    &effective_config,
                    &host_ctx,
                ));
                if let Some(timeout_dur) = descriptor.activation_timeout {
                    match tokio::time::timeout(timeout_dur, fut).await {
                        Ok(Ok(res)) => ActivateOutcome::Completed(res),
                        Ok(Err(panic_msg)) => ActivateOutcome::Panicked(panic_msg),
                        Err(_) => ActivateOutcome::TimedOut(timeout_dur),
                    }
                } else {
                    match fut.await {
                        Ok(res) => ActivateOutcome::Completed(res),
                        Err(panic_msg) => ActivateOutcome::Panicked(panic_msg),
                    }
                }
            };

            match outcome {
                ActivateOutcome::Completed(Ok(())) => match scope.commit().await {
                    Ok(committed) => {
                        for (k, v) in &committed.provided_services {
                            available_services.insert(k.clone(), v.clone());
                        }
                        if let Some(record) = state.units.get_mut(&id) {
                            record.state = UnitState::Active { generation };
                            record.failed_sticky = false;
                            record.active = Some(ActiveInstance {
                                instance: instance.clone(),
                                contributions: committed.contributions,
                                provided_services: committed.provided_services,
                                disposer: committed.disposer,
                            });
                        }
                        delta.activated.push(instance);
                        delta.state_changed = true;
                    }
                    Err(commit_err) => {
                        if let Some(record) = state.units.get_mut(&id) {
                            record.state = UnitState::Failed {
                                message: commit_err.clone(),
                            };
                            record.failed_sticky = true;
                        }
                        delta.errors.push(TenonError::ActivationFailed {
                            plugin: id,
                            message: commit_err,
                        });
                        delta.state_changed = true;
                    }
                },
                ActivateOutcome::Completed(Err(err_msg)) => {
                    let _ = scope.rollback().await;
                    if let Some(record) = state.units.get_mut(&id) {
                        record.state = UnitState::Failed {
                            message: err_msg.clone(),
                        };
                        record.failed_sticky = true;
                    }
                    delta.errors.push(TenonError::ActivationFailed {
                        plugin: id,
                        message: err_msg,
                    });
                    delta.state_changed = true;
                }
                ActivateOutcome::Panicked(panic_msg) => {
                    let _ = scope.rollback().await;
                    let message = format!("driver panicked during activate: {panic_msg}");
                    if let Some(record) = state.units.get_mut(&id) {
                        record.state = UnitState::Failed {
                            message: message.clone(),
                        };
                        record.failed_sticky = true;
                    }
                    delta.errors.push(TenonError::ActivationFailed {
                        plugin: id,
                        message,
                    });
                    delta.state_changed = true;
                }
                ActivateOutcome::TimedOut(dur) => {
                    let _ = scope.rollback().await;
                    let message = format!("activation timed out after {dur:?}");
                    if let Some(record) = state.units.get_mut(&id) {
                        record.state = UnitState::Failed { message };
                        record.failed_sticky = true;
                    }
                    delta
                        .errors
                        .push(TenonError::ActivationTimeout { plugin: id });
                    delta.state_changed = true;
                }
            }
        }

        delta
    }

    fn publish_locked(&self, state: &mut KernelState<S>) {
        state.snapshot_generation = state.snapshot_generation.next();
        let snapshot = Arc::new(state.build_snapshot());
        let _ = self.inner.snapshot_tx.send_replace(snapshot);
    }
}

fn select_preferred_error(
    mut errors: Vec<TenonError>,
    preferred_plugin: Option<&PluginId>,
) -> Option<TenonError> {
    if errors.is_empty() {
        return None;
    }
    if let Some(target) = preferred_plugin
        && let Some(pos) = errors
            .iter()
            .position(|err| error_plugin_id(err) == Some(target))
    {
        return Some(errors.swap_remove(pos));
    }
    Some(errors.remove(0))
}

fn error_plugin_id(err: &TenonError) -> Option<&PluginId> {
    match err {
        TenonError::DuplicatePlugin { plugin }
        | TenonError::UnknownPlugin { plugin }
        | TenonError::InvalidConfig { plugin, .. }
        | TenonError::ActivationFailed { plugin, .. }
        | TenonError::ActivationTimeout { plugin }
        | TenonError::ConfigUpdateFailed { plugin, .. } => Some(plugin),
        TenonError::DependencyCycle { .. }
        | TenonError::DuplicateServiceProvider { .. }
        | TenonError::Runtime(_) => None,
    }
}
