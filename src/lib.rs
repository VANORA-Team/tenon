//! `tenon` — standalone spatiotemporal plugin lifecycle and composition kernel.
//!
//! Inspired by Cordis, `tenon` decouples plugin composition along two orthogonal axes:
//!
//! - **Temporal composability ([`Scope`] & [`Disposer`])**: every plugin activation runs inside a
//!   transactional [`Scope`]. If activation fails, panics, times out, or omits a declared service,
//!   uncommitted contributions and service handles are discarded and registered cleanup hooks run
//!   immediately in reverse (LIFO) order.
//! - **Spatial composability ([`Kernel`] & [`CatalogSnapshot`])**: units declare `provides` and
//!   `requires` [`ServiceKey`]s. [`Kernel`] enforces unique service ownership and acyclicity,
//!   activates providers before consumers in deterministic topological order, cascades suspension
//!   in reverse topological order, differentiates in-place volatile config updates from structural
//!   remounts via RFC 6901 JSON Pointers, and publishes immutable [`CatalogSnapshot`]s over a
//!   lock-free `watch` channel.

pub mod graph;
pub mod kernel;
pub mod schema;
pub mod scope;
pub mod types;

pub use graph::DependencyGraph;
pub use kernel::{ActivePluginEntry, BatchUnitSpec, CatalogSnapshot, Kernel, ReconcileReport};
pub use schema::{
    ConfigDiff, ConfigDiffAnalysis, analyze_config_diff, classify_config_diff, diff_json_pointers,
    escape_pointer_token, join_pointer, validate_and_apply_defaults,
};
pub use scope::{DisposeReport, Disposer, Scope};
pub use types::{
    BoxFuture, Generation, HostSpec, InstanceId, PluginDriver, PluginId, ServiceKey, TenonError,
    UnitDescriptor, UnitState, UnitStatus,
};
