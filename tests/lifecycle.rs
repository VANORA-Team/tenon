use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tenon::{
    BatchUnitSpec, BoxFuture, Generation, HostSpec, InstanceId, Kernel, PluginDriver, PluginId,
    Scope, ServiceKey, TenonError, UnitDescriptor, UnitState,
};

#[derive(Clone, Debug, Default, Eq, PartialEq)]
struct TestContributions {
    tools: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct TestService {
    label: String,
    generation: Generation,
}

#[derive(Clone, Default)]
struct TestHostContext {
    events: Arc<Mutex<Vec<String>>>,
}

impl TestHostContext {
    fn record(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    fn take_events(&self) -> Vec<String> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }
}

struct TestSpec;

impl HostSpec for TestSpec {
    type Contributions = TestContributions;
    type Service = TestService;
    type HostContext = TestHostContext;
}

/// Configurable test driver supporting dependency consumption, service publication,
/// multi-step LIFO cleanup hooks, delays, errors, and hot config updates.
struct ScriptedDriver {
    provides: Vec<ServiceKey>,
    requires: Vec<ServiceKey>,
    dispose_steps: usize,
    activate_delay: Option<Duration>,
    fail_activate: Option<String>,
    fail_update_config: Option<String>,
    omit_declared_service: bool,
}

impl Default for ScriptedDriver {
    fn default() -> Self {
        Self {
            provides: Vec::new(),
            requires: Vec::new(),
            dispose_steps: 2,
            activate_delay: None,
            fail_activate: None,
            fail_update_config: None,
            omit_declared_service: false,
        }
    }
}

impl PluginDriver<TestSpec> for ScriptedDriver {
    fn activate<'a>(
        &'a self,
        scope: &'a mut Scope<TestSpec>,
        config: &'a Value,
        host: &'a TestHostContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let id = scope.plugin_id().clone();
            let epoch = scope.generation();
            host.record(format!("activate:{id}@{epoch}"));

            let mut upstream_labels = Vec::new();
            for req in &self.requires {
                let svc = scope
                    .required_service(req)
                    .ok_or_else(|| format!("missing required upstream service '{req}'"))?;
                upstream_labels.push(format!("{}={}", req, svc.label));
            }

            for step in 1..=self.dispose_steps {
                let host_clone = host.clone();
                let id_clone = id.clone();
                scope.on_dispose(move || async move {
                    host_clone.record(format!("dispose:{id_clone}@{epoch}:step-{step}"));
                });
            }

            let tag = config
                .get("endpoint")
                .and_then(Value::as_str)
                .unwrap_or("default");
            scope.contributions_mut().tools.push(format!(
                "tool:{id}@{epoch}:{tag}:[{}]",
                upstream_labels.join(",")
            ));

            if let Some(delay) = self.activate_delay {
                tokio::time::sleep(delay).await;
            }

            if let Some(err) = &self.fail_activate {
                return Err(err.clone());
            }

            if !self.omit_declared_service {
                for key in &self.provides {
                    scope.provide_service(
                        key.clone(),
                        TestService {
                            label: format!("{id}@{epoch}({tag})"),
                            generation: epoch,
                        },
                    )?;
                }
            }

            Ok(())
        })
    }

    fn update_config<'a>(
        &'a self,
        config: &'a Value,
        host: &'a TestHostContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async move {
            let level = config
                .get("strictLevel")
                .and_then(Value::as_i64)
                .unwrap_or(-1);
            host.record(format!("update_config:strictLevel={level}"));
            if let Some(err) = &self.fail_update_config {
                return Err(err.clone());
            }
            Ok(())
        })
    }
}

#[tokio::test]
async fn lifo_disposal_on_shutdown_mid_activation_failure_and_timeout() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    // 1. Mid-activation error rolls back already-registered hooks in LIFO order and discards contributions.
    let failing_desc = UnitDescriptor::new("broken", "0.1.0").with_provides(["svc.broken"]);
    let failing_driver = Arc::new(ScriptedDriver {
        provides: vec!["svc.broken".into()],
        dispose_steps: 3,
        fail_activate: Some("handshake failed".to_owned()),
        ..Default::default()
    });

    let err = kernel
        .register(failing_desc, failing_driver, json!({}), true)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        TenonError::ActivationFailed {
            plugin: "broken".into(),
            message: "handshake failed".to_owned(),
        }
    );
    assert_eq!(
        ctx.take_events(),
        vec![
            "activate:broken@1",
            "dispose:broken@1:step-3",
            "dispose:broken@1:step-2",
            "dispose:broken@1:step-1",
        ]
    );
    let snap = kernel.snapshot();
    assert!(!snap.is_active(&"broken".into()));
    assert!(snap.get_service(&"svc.broken".into()).is_none());
    assert_eq!(
        snap.status(&"broken".into()).unwrap().state,
        UnitState::Failed {
            message: "handshake failed".to_owned()
        }
    );

    // 2. Activation timeout cancels slow driver and executes LIFO rollback immediately.
    let slow_desc =
        UnitDescriptor::new("slow", "0.1.0").with_activation_timeout(Duration::from_millis(25));
    let slow_driver = Arc::new(ScriptedDriver {
        dispose_steps: 2,
        activate_delay: Some(Duration::from_secs(5)),
        ..Default::default()
    });

    let err = kernel
        .register(slow_desc, slow_driver, json!({}), true)
        .await
        .unwrap_err();
    assert_eq!(
        err,
        TenonError::ActivationTimeout {
            plugin: "slow".into(),
        }
    );
    assert_eq!(
        ctx.take_events(),
        vec![
            "activate:slow@1",
            "dispose:slow@1:step-2",
            "dispose:slow@1:step-1",
        ]
    );
    assert!(matches!(
        kernel.snapshot().status(&"slow".into()).unwrap().state,
        UnitState::Failed { .. }
    ));

    // 3. Normal healthy unit shuts down in LIFO order and publishes empty active snapshot.
    // Notice earlier failed/timed-out units are sticky and are NOT re-triggered when `healthy` registers!
    let healthy_desc = UnitDescriptor::new("healthy", "0.1.0").with_provides(["svc.ok"]);
    let healthy_driver = Arc::new(ScriptedDriver {
        provides: vec!["svc.ok".into()],
        dispose_steps: 3,
        ..Default::default()
    });
    kernel
        .register(healthy_desc, healthy_driver, json!({}), true)
        .await
        .expect("healthy unit activates cleanly");
    assert_eq!(ctx.take_events(), vec!["activate:healthy@1"]);
    assert!(kernel.snapshot().is_active(&"healthy".into()));

    kernel.shutdown().await;
    assert_eq!(
        ctx.take_events(),
        vec![
            "dispose:healthy@1:step-3",
            "dispose:healthy@1:step-2",
            "dispose:healthy@1:step-1",
        ]
    );
    let post_shutdown = kernel.snapshot();
    assert!(post_shutdown.active_plugins.is_empty());
    assert!(post_shutdown.services.is_empty());
    assert_eq!(
        post_shutdown.status(&"healthy".into()).unwrap().state,
        UnitState::Disabled
    );
}

#[tokio::test]
async fn diamond_dependency_activates_in_topological_order_regardless_of_registration_order() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    // Register D -> C -> B -> A in reverse order!
    let desc_d = UnitDescriptor::new("d", "1.0").with_requires(["svc.b", "svc.c"]);
    let drv_d = Arc::new(ScriptedDriver {
        requires: vec!["svc.b".into(), "svc.c".into()],
        dispose_steps: 1,
        ..Default::default()
    });
    kernel
        .register(desc_d, drv_d, json!({}), true)
        .await
        .unwrap();
    assert_eq!(
        kernel.snapshot().status(&"d".into()).unwrap().state,
        UnitState::BlockedByDeps {
            missing: vec!["svc.b".into(), "svc.c".into()]
        }
    );

    let desc_b = UnitDescriptor::new("b", "1.0")
        .with_provides(["svc.b"])
        .with_requires(["svc.a"]);
    let drv_b = Arc::new(ScriptedDriver {
        provides: vec!["svc.b".into()],
        requires: vec!["svc.a".into()],
        dispose_steps: 1,
        ..Default::default()
    });
    kernel
        .register(desc_b, drv_b, json!({}), true)
        .await
        .unwrap();

    let desc_c = UnitDescriptor::new("c", "1.0")
        .with_provides(["svc.c"])
        .with_requires(["svc.a"]);
    let drv_c = Arc::new(ScriptedDriver {
        provides: vec!["svc.c".into()],
        requires: vec!["svc.a".into()],
        dispose_steps: 1,
        ..Default::default()
    });
    kernel
        .register(desc_c, drv_c, json!({}), true)
        .await
        .unwrap();
    assert!(
        ctx.take_events().is_empty(),
        "none can activate without 'a'"
    );

    let desc_a = UnitDescriptor::new("a", "1.0").with_provides(["svc.a"]);
    let drv_a = Arc::new(ScriptedDriver {
        provides: vec!["svc.a".into()],
        dispose_steps: 1,
        ..Default::default()
    });
    kernel
        .register(desc_a, drv_a, json!({}), true)
        .await
        .unwrap();

    // Registering A unblocks the entire diamond in topological order: a -> b -> c -> d!
    assert_eq!(
        ctx.take_events(),
        vec![
            "activate:a@1",
            "activate:b@1",
            "activate:c@1",
            "activate:d@1",
        ]
    );

    let snap = kernel.snapshot();
    let active_order: Vec<PluginId> = snap.active_plugins.keys().cloned().collect();
    assert_eq!(
        active_order,
        vec![
            PluginId::from("a"),
            PluginId::from("b"),
            PluginId::from("c"),
            PluginId::from("d"),
        ]
    );

    // D's contribution proves it received live handles from both B and C!
    let d_contrib = &snap.active_plugins[&PluginId::from("d")].contributions;
    assert_eq!(
        d_contrib.tools,
        vec!["tool:d@1:default:[svc.b=b@1(default),svc.c=c@1(default)]"]
    );
}

#[tokio::test]
async fn cycle_and_conflict_rejection_preserves_existing_active_plugins() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    let core_desc = UnitDescriptor::new("core", "1.0").with_provides(["svc.core"]);
    let core_drv = Arc::new(ScriptedDriver {
        provides: vec!["svc.core".into()],
        dispose_steps: 1,
        ..Default::default()
    });
    kernel
        .register(core_desc, core_drv, json!({}), true)
        .await
        .unwrap();
    let _ = ctx.take_events();

    // Register A (requires B) and B (requires C)
    kernel
        .register(
            UnitDescriptor::new("a", "1.0")
                .with_provides(["svc.a"])
                .with_requires(["svc.b"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.a".into()],
                requires: vec!["svc.b".into()],
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    kernel
        .register(
            UnitDescriptor::new("b", "1.0")
                .with_provides(["svc.b"])
                .with_requires(["svc.c"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.b".into()],
                requires: vec!["svc.c".into()],
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    let gen_before_cycle = kernel.snapshot().generation;

    // Registering C (provides svc.c, requires svc.a) closes A -> B -> C -> A cycle!
    let err = kernel
        .register(
            UnitDescriptor::new("c", "1.0")
                .with_provides(["svc.c"])
                .with_requires(["svc.a"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.c".into()],
                requires: vec!["svc.a".into()],
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap_err();

    assert_eq!(
        err,
        TenonError::DependencyCycle {
            cycle: vec!["a".into(), "b".into(), "c".into(), "a".into()],
        }
    );

    // Existing catalog and `core@1` were NOT mutated or remounted!
    let snap = kernel.snapshot();
    assert_eq!(snap.generation, gen_before_cycle);
    assert!(snap.status(&"c".into()).is_none());
    assert_eq!(
        snap.active_plugins[&PluginId::from("core")].instance,
        InstanceId::new("core".into(), Generation::new(1))
    );
    assert!(ctx.take_events().is_empty());

    // Duplicate service provider is also rejected cleanly without mutating state.
    let dup_svc_err = kernel
        .register(
            UnitDescriptor::new("impostor", "1.0").with_provides(["svc.core"]),
            Arc::new(ScriptedDriver::default()),
            json!({}),
            true,
        )
        .await
        .unwrap_err();
    assert_eq!(
        dup_svc_err,
        TenonError::DuplicateServiceProvider {
            service: "svc.core".into(),
            first: "core".into(),
            second: "impostor".into(),
        }
    );
}

#[tokio::test]
async fn cascade_suspend_and_autoresume_across_three_tier_chain() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    // Chain: C requires B, B requires A.
    kernel
        .register(
            UnitDescriptor::new("a", "1.0").with_provides(["svc.a"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.a".into()],
                dispose_steps: 2,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    kernel
        .register(
            UnitDescriptor::new("b", "1.0")
                .with_provides(["svc.b"])
                .with_requires(["svc.a"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.b".into()],
                requires: vec!["svc.a".into()],
                dispose_steps: 2,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    kernel
        .register(
            UnitDescriptor::new("c", "1.0").with_requires(["svc.b"]),
            Arc::new(ScriptedDriver {
                requires: vec!["svc.b".into()],
                dispose_steps: 2,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    assert_eq!(
        ctx.take_events(),
        vec!["activate:a@1", "activate:b@1", "activate:c@1"]
    );

    // Disabling A suspends C -> B -> A in reverse topological order (and LIFO per unit)!
    kernel.disable(&"a".into()).await.unwrap();
    assert_eq!(
        ctx.take_events(),
        vec![
            "dispose:c@1:step-2",
            "dispose:c@1:step-1",
            "dispose:b@1:step-2",
            "dispose:b@1:step-1",
            "dispose:a@1:step-2",
            "dispose:a@1:step-1",
        ]
    );

    let disabled_snap = kernel.snapshot();
    assert!(disabled_snap.active_plugins.is_empty());
    assert_eq!(
        disabled_snap.status(&"a".into()).unwrap().state,
        UnitState::Disabled
    );
    assert_eq!(
        disabled_snap.status(&"b".into()).unwrap().state,
        UnitState::BlockedByDeps {
            missing: vec!["svc.a".into()]
        }
    );
    assert_eq!(
        disabled_snap.status(&"c".into()).unwrap().state,
        UnitState::BlockedByDeps {
            missing: vec!["svc.b".into()]
        }
    );

    // Re-enabling A activates A -> B -> C with fresh Generations (@2)!
    kernel.enable(&"a".into()).await.unwrap();
    assert_eq!(
        ctx.take_events(),
        vec!["activate:a@2", "activate:b@2", "activate:c@2"]
    );

    let resumed_snap = kernel.snapshot();
    for id in ["a", "b", "c"] {
        assert_eq!(
            resumed_snap.status(&id.into()).unwrap().state,
            UnitState::Active {
                generation: Generation::new(2)
            }
        );
    }
}

#[tokio::test]
async fn volatile_vs_structural_vs_invalid_config_updates() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    let schema_a = json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "endpoint": {
                "type": "string",
                "default": "https://v1.example",
                "minLength": 5
            },
            "strictLevel": {
                "type": "integer",
                "default": 1,
                "minimum": 0,
                "maximum": 5
            },
            "nested": {
                "type": "object",
                "default": {},
                "properties": {
                    "flag": { "type": "boolean", "default": false }
                }
            }
        }
    });

    kernel
        .register(
            UnitDescriptor::new("a", "1.0")
                .with_provides(["svc.a"])
                .with_config_schema(schema_a)
                .with_volatile_paths(["/strictLevel", "/nested"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.a".into()],
                dispose_steps: 1,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    kernel
        .register(
            UnitDescriptor::new("b", "1.0").with_requires(["svc.a"]),
            Arc::new(ScriptedDriver {
                requires: vec!["svc.a".into()],
                dispose_steps: 1,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    assert_eq!(ctx.take_events(), vec!["activate:a@1", "activate:b@1"]);
    let snap_initial = kernel.snapshot();
    assert_eq!(
        snap_initial.status(&"a".into()).unwrap().config,
        json!({
            "endpoint": "https://v1.example",
            "strictLevel": 1,
            "nested": { "flag": false }
        })
    );

    // 1. Equivalent config after schema default materialization -> Unchanged no-op!
    let snap_gen_before = snap_initial.generation;
    kernel
        .set_config(
            &"a".into(),
            json!({ "endpoint": "https://v1.example", "strictLevel": 1 }),
        )
        .await
        .unwrap();
    assert!(ctx.take_events().is_empty());
    assert_eq!(kernel.snapshot().generation, snap_gen_before);

    // 2. Volatile config update ("/strictLevel" and "/nested/flag") -> updates in place, keeps Generation(1), never suspends B!
    kernel
        .set_config(
            &"a".into(),
            json!({
                "strictLevel": 4,
                "nested": { "flag": true }
            }),
        )
        .await
        .unwrap();
    assert_eq!(ctx.take_events(), vec!["update_config:strictLevel=4"]);

    let snap_volatile = kernel.snapshot();
    assert!(snap_volatile.generation > snap_gen_before);
    assert_eq!(
        snap_volatile.active_plugins[&PluginId::from("a")]
            .instance
            .generation,
        Generation::new(1)
    );
    assert_eq!(
        snap_volatile.active_plugins[&PluginId::from("b")]
            .instance
            .generation,
        Generation::new(1)
    );
    assert_eq!(
        snap_volatile.active_plugins[&PluginId::from("a")].config["strictLevel"],
        json!(4)
    );

    // 3. Structural config update ("/endpoint") -> cascades B down, disposes A, remounts A@2 -> B@2!
    kernel
        .set_config(
            &"a".into(),
            json!({
                "endpoint": "https://v2.example",
                "strictLevel": 4,
                "nested": { "flag": true }
            }),
        )
        .await
        .unwrap();
    assert_eq!(
        ctx.take_events(),
        vec![
            "dispose:b@1:step-1",
            "dispose:a@1:step-1",
            "activate:a@2",
            "activate:b@2",
        ]
    );
    let snap_structural = kernel.snapshot();
    assert_eq!(
        snap_structural.active_plugins[&PluginId::from("a")]
            .instance
            .generation,
        Generation::new(2)
    );
    assert_eq!(
        snap_structural.active_plugins[&PluginId::from("b")]
            .instance
            .generation,
        Generation::new(2)
    );
    assert_eq!(
        snap_structural.active_plugins[&PluginId::from("b")]
            .contributions
            .tools,
        vec!["tool:b@2:default:[svc.a=a@2(https://v2.example)]"]
    );

    // 4. Invalid config update on active A -> cascades B down, disposes A, marks A InvalidConfig and B BlockedByDeps!
    let err = kernel
        .set_config(&"a".into(), json!({ "strictLevel": 99 }))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TenonError::InvalidConfig { ref plugin, .. } if plugin == &PluginId::from("a")
    ));
    assert_eq!(
        ctx.take_events(),
        vec!["dispose:b@2:step-1", "dispose:a@2:step-1"]
    );
    let snap_invalid = kernel.snapshot();
    assert!(matches!(
        snap_invalid.status(&"a".into()).unwrap().state,
        UnitState::InvalidConfig { .. }
    ));
    assert_eq!(
        snap_invalid.status(&"b".into()).unwrap().state,
        UnitState::BlockedByDeps {
            missing: vec!["svc.a".into()]
        }
    );

    // 5. Restoring valid config recovers A@3 -> B@3 automatically!
    kernel
        .set_config(&"a".into(), json!({ "endpoint": "https://v3.example" }))
        .await
        .unwrap();
    assert_eq!(ctx.take_events(), vec!["activate:a@3", "activate:b@3"]);
}

#[tokio::test]
async fn replace_unit_reconcile_batch_and_unregister_workflows() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    let report = kernel
        .reconcile_batch(
            vec![
                BatchUnitSpec::new(
                    UnitDescriptor::new("provider", "1.0.0").with_provides(["svc.data"]),
                    Arc::new(ScriptedDriver {
                        provides: vec!["svc.data".into()],
                        dispose_steps: 1,
                        ..Default::default()
                    }),
                    json!({ "endpoint": "v1" }),
                    true,
                ),
                BatchUnitSpec::new(
                    UnitDescriptor::new("consumer", "1.0.0").with_requires(["svc.data"]),
                    Arc::new(ScriptedDriver {
                        requires: vec!["svc.data".into()],
                        dispose_steps: 1,
                        ..Default::default()
                    }),
                    json!({}),
                    true,
                ),
                BatchUnitSpec::new(
                    UnitDescriptor::new("bad-cfg", "1.0.0").with_config_schema(json!({
                        "type": "object",
                        "required": ["token"]
                    })),
                    Arc::new(ScriptedDriver::default()),
                    json!({}),
                    true,
                ),
            ],
            &[],
        )
        .await
        .unwrap();

    assert_eq!(report.activated.len(), 2);
    assert_eq!(report.errors.len(), 1);
    assert!(kernel.snapshot().is_active(&"provider".into()));
    assert!(kernel.snapshot().is_active(&"consumer".into()));
    assert!(matches!(
        kernel.snapshot().status(&"bad-cfg".into()).unwrap().state,
        UnitState::InvalidConfig { .. }
    ));
    let _ = ctx.take_events();

    // Hot-upgrade provider to v2.0.0 via replace_unit -> cascades consumer down and remounts both!
    kernel
        .replace_unit(
            UnitDescriptor::new("provider", "2.0.0").with_provides(["svc.data"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.data".into()],
                dispose_steps: 1,
                ..Default::default()
            }),
            json!({ "endpoint": "v2" }),
            true,
        )
        .await
        .unwrap();

    assert_eq!(
        ctx.take_events(),
        vec![
            "dispose:consumer@1:step-1",
            "dispose:provider@1:step-1",
            "activate:provider@2",
            "activate:consumer@2",
        ]
    );
    assert_eq!(
        kernel
            .snapshot()
            .status(&"provider".into())
            .unwrap()
            .descriptor
            .version,
        "2.0.0"
    );

    // Unregistering provider suspends consumer -> provider, leaving consumer BlockedByDeps.
    kernel.unregister(&"provider".into()).await.unwrap();
    assert_eq!(
        ctx.take_events(),
        vec!["dispose:consumer@2:step-1", "dispose:provider@2:step-1"]
    );
    assert!(kernel.snapshot().status(&"provider".into()).is_none());
    assert_eq!(
        kernel.snapshot().status(&"consumer".into()).unwrap().state,
        UnitState::BlockedByDeps {
            missing: vec!["svc.data".into()]
        }
    );
}

#[tokio::test]
async fn concurrent_readers_never_block_or_observe_torn_catalog_during_reload_all() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx);

    kernel
        .register(
            UnitDescriptor::new("alpha", "1.0").with_provides(["svc.alpha"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.alpha".into()],
                activate_delay: Some(Duration::from_millis(30)),
                dispose_steps: 1,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    kernel
        .register(
            UnitDescriptor::new("beta", "1.0").with_requires(["svc.alpha"]),
            Arc::new(ScriptedDriver {
                requires: vec!["svc.alpha".into()],
                activate_delay: Some(Duration::from_millis(30)),
                dispose_steps: 1,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap();

    // Hold a pinned reference to the pre-reload snapshot.
    let pinned_old = kernel.snapshot();
    assert_eq!(
        pinned_old.active_plugins[&PluginId::from("alpha")]
            .instance
            .generation,
        Generation::new(1)
    );
    assert_eq!(
        pinned_old.active_plugins[&PluginId::from("beta")]
            .instance
            .generation,
        Generation::new(1)
    );

    let mut rx = kernel.subscribe();

    // Spawn an OS thread hammering `kernel.snapshot()` while `reload_all` awaits async activations.
    let reader_kernel = kernel.clone();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_reader = stop.clone();

    let reader_handle = std::thread::spawn(move || {
        let mut reads = 0usize;
        let mut max_call_duration = Duration::ZERO;
        while !stop_reader.load(std::sync::atomic::Ordering::Relaxed) {
            let t0 = Instant::now();
            let snap = reader_kernel.snapshot();
            let elapsed = t0.elapsed();
            if elapsed > max_call_duration {
                max_call_duration = elapsed;
            }
            // Atomic RCU invariant: snapshot is ALWAYS complete (both alpha & beta active at the
            // same generation, never half-suspended or empty mid-reload!).
            assert_eq!(snap.active_plugins.len(), 2);
            let gen_a = snap.active_plugins[&PluginId::from("alpha")]
                .instance
                .generation;
            let gen_b = snap.active_plugins[&PluginId::from("beta")]
                .instance
                .generation;
            assert_eq!(gen_a, gen_b);
            assert!(gen_a == Generation::new(1) || gen_a == Generation::new(2));
            reads += 1;
            std::thread::yield_now();
        }
        (reads, max_call_duration)
    });

    kernel.reload_all().await.unwrap();
    stop.store(true, std::sync::atomic::Ordering::Relaxed);

    let (reads, max_call_duration) = reader_handle.join().expect("reader thread cleanly exits");
    assert!(reads > 0);
    // Reader calls are lock-free Arc clones and never waited on the 60ms+ async reload!
    assert!(max_call_duration < Duration::from_millis(20));

    // Subscriber observes the newly published snapshot.
    rx.changed().await.expect("watch channel open");
    let latest = rx.borrow().clone();
    assert_eq!(
        latest.active_plugins[&PluginId::from("alpha")]
            .instance
            .generation,
        Generation::new(2)
    );
    assert_eq!(
        latest.active_plugins[&PluginId::from("beta")]
            .instance
            .generation,
        Generation::new(2)
    );

    // Pinned old Arc<CatalogSnapshot> remains completely untouched at Generation(1)!
    assert_eq!(
        pinned_old.active_plugins[&PluginId::from("alpha")]
            .instance
            .generation,
        Generation::new(1)
    );
}

#[tokio::test]
async fn omitted_declared_service_and_failed_volatile_update_and_subtree_reload() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    // 1. Declaring `provides` without calling `scope.provide_service` fails commit and runs LIFO rollback!
    let omit_err = kernel
        .register(
            UnitDescriptor::new("forgetful", "1.0").with_provides(["svc.forgotten"]),
            Arc::new(ScriptedDriver {
                provides: vec!["svc.forgotten".into()],
                omit_declared_service: true,
                dispose_steps: 2,
                ..Default::default()
            }),
            json!({}),
            true,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        omit_err,
        TenonError::ActivationFailed { ref plugin, ref message }
            if plugin == &PluginId::from("forgetful") && message.contains("svc.forgotten")
    ));
    assert_eq!(
        ctx.take_events(),
        vec![
            "activate:forgetful@1",
            "dispose:forgetful@1:step-2",
            "dispose:forgetful@1:step-1",
        ]
    );
    kernel.unregister(&"forgetful".into()).await.unwrap();

    // 2. Subtree `reload(&b)` on A -> B -> C keeps A@1 untouched while remounting B@2 and C@2!
    let _ = kernel
        .sync_units(vec![
            BatchUnitSpec::new(
                UnitDescriptor::new("a", "1.0").with_provides(["svc.a"]),
                Arc::new(ScriptedDriver {
                    provides: vec!["svc.a".into()],
                    dispose_steps: 1,
                    ..Default::default()
                }),
                json!({}),
                true,
            ),
            BatchUnitSpec::new(
                UnitDescriptor::new("b", "1.0")
                    .with_provides(["svc.b"])
                    .with_requires(["svc.a"])
                    .with_volatile_paths(["/strictLevel"]),
                Arc::new(ScriptedDriver {
                    provides: vec!["svc.b".into()],
                    requires: vec!["svc.a".into()],
                    fail_update_config: Some("rejected volatile value".to_owned()),
                    dispose_steps: 1,
                    ..Default::default()
                }),
                json!({ "strictLevel": 1 }),
                true,
            ),
            BatchUnitSpec::new(
                UnitDescriptor::new("c", "1.0").with_requires(["svc.b"]),
                Arc::new(ScriptedDriver {
                    requires: vec!["svc.b".into()],
                    dispose_steps: 1,
                    ..Default::default()
                }),
                json!({}),
                true,
            ),
        ])
        .await
        .unwrap();
    let _ = ctx.take_events();

    kernel.reload(&"b".into()).await.unwrap();
    assert_eq!(
        ctx.take_events(),
        vec![
            "dispose:c@1:step-1",
            "dispose:b@1:step-1",
            "activate:b@2",
            "activate:c@2",
        ]
    );
    let snap = kernel.snapshot();
    assert_eq!(
        snap.active_plugins[&PluginId::from("a")]
            .instance
            .generation,
        Generation::new(1)
    );
    assert_eq!(
        snap.active_plugins[&PluginId::from("b")]
            .instance
            .generation,
        Generation::new(2)
    );
    assert_eq!(
        snap.active_plugins[&PluginId::from("c")]
            .instance
            .generation,
        Generation::new(2)
    );

    // 3. Failing volatile `update_config` cascades C down, disposes B, marks B Failed, and returns ConfigUpdateFailed!
    let update_err = kernel
        .set_config(&"b".into(), json!({ "strictLevel": 2 }))
        .await
        .unwrap_err();
    assert_eq!(
        update_err,
        TenonError::ConfigUpdateFailed {
            plugin: "b".into(),
            message: "rejected volatile value".to_owned(),
        }
    );
    assert_eq!(
        ctx.take_events(),
        vec![
            "update_config:strictLevel=2",
            "dispose:c@2:step-1",
            "dispose:b@2:step-1",
        ]
    );

    let after_fail = kernel.snapshot();
    assert!(after_fail.is_active(&"a".into()));
    assert_eq!(
        after_fail.status(&"b".into()).unwrap().state,
        UnitState::Failed {
            message: "rejected volatile value".to_owned()
        }
    );
    assert_eq!(
        after_fail.status(&"c".into()).unwrap().state,
        UnitState::BlockedByDeps {
            missing: vec!["svc.b".into()]
        }
    );

    // Verify UnitStatus serde round-trip (custom Arc<UnitDescriptor> serializer).
    let status_b = after_fail.status(&"b".into()).unwrap();
    let encoded = serde_json::to_string(status_b).unwrap();
    let decoded: tenon::UnitStatus = serde_json::from_str(&encoded).unwrap();
    assert_eq!(&decoded, status_b);
}

/// A driver whose first dispose hook stays pending, so a suspension can be
/// cancelled in the middle of disposal.
struct PendingFirstDisposeDriver {
    hook_delay: Duration,
}

impl PluginDriver<TestSpec> for PendingFirstDisposeDriver {
    fn activate<'a>(
        &'a self,
        scope: &'a mut Scope<TestSpec>,
        _config: &'a Value,
        host: &'a TestHostContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        let delay = self.hook_delay;
        Box::pin(async move {
            // Registered first, so LIFO disposal runs it last: cancelling
            // before it starts must preserve it for the retry.
            let tail_host = host.clone();
            scope.on_dispose(move || async move {
                tail_host.record("dispose:tail");
            });
            // Registered last, so LIFO disposal runs it first: a suspension
            // cancelled while it is pending loses it - a hook that is
            // mid-flight cannot be un-awaited - but every hook behind it
            // stays registered.
            let slow_host = host.clone();
            scope.on_dispose(move || async move {
                tokio::time::sleep(delay).await;
                slow_host.record("dispose:slow");
            });
            Ok(())
        })
    }
}

#[tokio::test]
async fn a_cancelled_suspension_returns_the_handle_and_resumes_disposal() {
    let ctx = TestHostContext::default();
    let kernel = Kernel::<TestSpec>::new(ctx.clone());

    let desc = UnitDescriptor::new("pending", "0.1.0");
    let driver = Arc::new(PendingFirstDisposeDriver {
        hook_delay: Duration::from_millis(400),
    });
    kernel
        .register(desc, driver, json!({}), true)
        .await
        .unwrap();
    assert!(kernel.snapshot().is_active(&"pending".into()));

    // Cancel the suspension while the first hook is still pending.
    let cancelled =
        tokio::time::timeout(Duration::from_millis(50), kernel.disable(&"pending".into())).await;
    assert!(
        cancelled.is_err(),
        "the slow hook holds the suspension open"
    );

    // The unit keeps its handle and state; the mid-flight hook is lost and
    // the queued one is preserved.
    let snap = kernel.snapshot();
    assert!(
        snap.is_active(&"pending".into()),
        "a cancelled suspension restores the active unit"
    );
    assert_eq!(ctx.take_events(), Vec::<String>::new());

    // A later suspension runs the preserved hook.
    kernel.disable(&"pending".into()).await.unwrap();
    let snap = kernel.snapshot();
    assert!(!snap.is_active(&"pending".into()));
    assert_eq!(ctx.take_events(), vec!["dispose:tail"]);
}
