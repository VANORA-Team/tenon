//! Core identifiers, lifecycle states, error types, and host driver traits.

use std::borrow::Borrow;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use crate::scope::Scope;

/// Heap-allocated, `Send` future with lifetime `'a`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Stable identifier of a plugin unit within a [`Kernel`](crate::Kernel).
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PluginId(pub String);

impl PluginId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for PluginId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for PluginId {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl From<String> for PluginId {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&String> for PluginId {
    fn from(value: &String) -> Self {
        Self(value.clone())
    }
}

impl AsRef<str> for PluginId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for PluginId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// Identifier of a typed service capability exposed via `provides` and consumed via `requires`.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ServiceKey(pub String);

impl ServiceKey {
    pub fn new(key: impl Into<String>) -> Self {
        Self(key.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ServiceKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for ServiceKey {
    fn from(value: &str) -> Self {
        Self(value.to_owned())
    }
}

impl From<String> for ServiceKey {
    fn from(value: String) -> Self {
        Self(value)
    }
}

impl From<&String> for ServiceKey {
    fn from(value: &String) -> Self {
        Self(value.clone())
    }
}

impl AsRef<str> for ServiceKey {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for ServiceKey {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// Monotonically increasing epoch tracking unit activations and published catalog snapshots.
#[derive(
    Copy, Clone, Debug, Default, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct Generation(pub u64);

impl Generation {
    pub const ZERO: Self = Self(0);

    pub const fn new(value: u64) -> Self {
        Self(value)
    }

    pub const fn value(self) -> u64 {
        self.0
    }

    #[must_use]
    pub const fn next(self) -> Self {
        Self(self.0.saturating_add(1))
    }
}

impl fmt::Display for Generation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl From<u64> for Generation {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

/// Unique identity of a specific activation epoch of a plugin unit.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct InstanceId {
    pub plugin: PluginId,
    pub generation: Generation,
}

impl InstanceId {
    pub fn new(plugin: PluginId, generation: Generation) -> Self {
        Self { plugin, generation }
    }
}

impl fmt::Display for InstanceId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.plugin, self.generation)
    }
}

/// Lifecycle state of a registered plugin unit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum UnitState {
    Disabled,
    InvalidConfig { message: String },
    BlockedByDeps { missing: Vec<ServiceKey> },
    Activating,
    Active { generation: Generation },
    Suspending,
    Failed { message: String },
}

impl UnitState {
    pub fn is_active(&self) -> bool {
        matches!(self, Self::Active { .. })
    }

    pub fn generation(&self) -> Option<Generation> {
        match self {
            Self::Active { generation } => Some(*generation),
            _ => None,
        }
    }
}

/// Static metadata, service contracts, and configuration policy for a plugin unit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UnitDescriptor {
    pub id: PluginId,
    pub version: String,
    pub description: Option<String>,
    pub provides: Vec<ServiceKey>,
    pub requires: Vec<ServiceKey>,
    pub config_schema: Option<Value>,
    /// JSON Pointer paths (e.g. `"/strictLevel"`) that can be updated in-place via `update_config`
    /// without remounting the plugin or cascading to downstream dependents.
    pub volatile_paths: Vec<String>,
    pub activation_timeout: Option<Duration>,
}

impl UnitDescriptor {
    pub fn new(id: impl Into<PluginId>, version: impl Into<String>) -> Self {
        Self {
            id: id.into(),
            version: version.into(),
            description: None,
            provides: Vec::new(),
            requires: Vec::new(),
            config_schema: None,
            volatile_paths: Vec::new(),
            activation_timeout: None,
        }
    }

    #[must_use]
    pub fn with_description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    #[must_use]
    pub fn with_provides<I, K>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = K>,
        K: Into<ServiceKey>,
    {
        self.provides = keys.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn with_requires<I, K>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = K>,
        K: Into<ServiceKey>,
    {
        self.requires = keys.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn with_config_schema(mut self, schema: Value) -> Self {
        self.config_schema = Some(schema);
        self
    }

    #[must_use]
    pub fn with_volatile_paths<I, P>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<String>,
    {
        self.volatile_paths = paths.into_iter().map(Into::into).collect();
        self
    }

    #[must_use]
    pub fn with_activation_timeout(mut self, timeout: Duration) -> Self {
        self.activation_timeout = Some(timeout);
        self
    }
}

/// Live status snapshot of a registered plugin unit.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UnitStatus {
    #[serde(with = "arc_descriptor_serde")]
    pub descriptor: Arc<UnitDescriptor>,
    pub state: UnitState,
    pub enabled: bool,
    pub config: Value,
}

mod arc_descriptor_serde {
    use super::*;

    pub fn serialize<S: Serializer>(
        value: &Arc<UnitDescriptor>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        value.as_ref().serialize(serializer)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Arc<UnitDescriptor>, D::Error> {
        UnitDescriptor::deserialize(deserializer).map(Arc::new)
    }
}

/// Domain-agnostic host specification parameterizing [`Kernel`](crate::Kernel),
/// [`Scope`], and [`CatalogSnapshot`](crate::CatalogSnapshot).
pub trait HostSpec: Send + Sync + 'static {
    /// Per-plugin contributions collected during activation (e.g., tools, commands, hooks, resource paths).
    type Contributions: Clone + Default + Send + Sync + 'static;
    /// Service handle exposed via `provides` and consumed by downstream plugins or the host.
    type Service: Clone + Send + Sync + 'static;
    /// Host context passed to drivers during activation and volatile config updates.
    type HostContext: Clone + Send + Sync + 'static;
}

/// Runtime driver managing activation and hot configuration updates for a plugin unit.
pub trait PluginDriver<S: HostSpec>: Send + Sync + 'static {
    fn activate<'a>(
        &'a self,
        scope: &'a mut Scope<S>,
        config: &'a Value,
        host: &'a S::HostContext,
    ) -> BoxFuture<'a, Result<(), String>>;

    fn update_config<'a>(
        &'a self,
        _config: &'a Value,
        _host: &'a S::HostContext,
    ) -> BoxFuture<'a, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }
}

/// Errors produced by [`Kernel`](crate::Kernel) graph, configuration, and lifecycle operations.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum TenonError {
    #[error("duplicate plugin '{plugin}'")]
    DuplicatePlugin { plugin: PluginId },

    #[error("unknown plugin '{plugin}'")]
    UnknownPlugin { plugin: PluginId },

    #[error("dependency cycle detected: {}", format_cycle(cycle))]
    DependencyCycle { cycle: Vec<PluginId> },

    #[error("service '{service}' is provided by both '{first}' and '{second}'")]
    DuplicateServiceProvider {
        service: ServiceKey,
        first: PluginId,
        second: PluginId,
    },

    #[error("invalid configuration for plugin '{plugin}': {message}")]
    InvalidConfig { plugin: PluginId, message: String },

    #[error("activation failed for plugin '{plugin}': {message}")]
    ActivationFailed { plugin: PluginId, message: String },

    #[error("activation timed out for plugin '{plugin}'")]
    ActivationTimeout { plugin: PluginId },

    #[error("configuration update failed for plugin '{plugin}': {message}")]
    ConfigUpdateFailed { plugin: PluginId, message: String },

    #[error("runtime error: {0}")]
    Runtime(String),
}

fn format_cycle(cycle: &[PluginId]) -> String {
    cycle
        .iter()
        .map(PluginId::as_str)
        .collect::<Vec<_>>()
        .join(" -> ")
}
