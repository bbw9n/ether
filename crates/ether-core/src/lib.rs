//! Ether engine core: values, plan IR, catalog of resources, and the batching executor.
//! See ether-implementation-plan.md, sections 5 to 8.

pub mod cache;
pub mod catalog;
pub mod engine;
pub mod plan;
pub mod value;

pub use cache::Cached;
pub use catalog::{Backing, Call, Caller, Catalog, Connector, Outcome, Policy, Resource, ResourceId};
pub use engine::{run, Limits, Stats};
pub use plan::{builtins, NodeId, Op, Plan, PlanBuilder, PureFn, RegionBuilder, RegionId};
pub use value::{Error, Result, Value};
