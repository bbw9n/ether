use crate::plan::Plan;
use crate::value::Value;
use futures::future::BoxFuture;
use std::collections::BTreeSet;
use std::sync::Arc;

pub type ResourceId = usize;

/// Who is asking: the calling service, plus attributes established at the edge.
#[derive(Clone, Debug, Default)]
pub struct Caller {
    pub service: String,
    pub attrs: BTreeSet<String>,
}

/// Per-resource access rule on the caller. Evaluating it never makes an RPC.
/// Row-level decisions stay in the backing service, which receives the caller.
#[derive(Clone, Debug)]
pub enum Policy {
    AllowAll,
    Service(String),
    Has(String),
    AnyOf(Vec<Policy>),
    AllOf(Vec<Policy>),
}

impl Policy {
    pub fn allows(&self, c: &Caller) -> bool {
        match self {
            Policy::AllowAll => true,
            Policy::Service(s) => c.service == *s,
            Policy::Has(a) => c.attrs.contains(a),
            Policy::AnyOf(ps) => ps.iter().any(|p| p.allows(c)),
            Policy::AllOf(ps) => ps.iter().all(|p| p.allows(c)),
        }
    }
}

/// One native call: every request shares the batch group and the view.
pub struct Call {
    pub caller: Arc<Caller>,
    pub view: Value,
    /// (resource name, key)
    pub requests: Vec<(Arc<str>, Value)>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Found(Value),
    Missing,
    Failed(String),
}

pub trait Connector: Send + Sync + 'static {
    /// Must return exactly one outcome per request, in request order.
    fn fetch_many(&self, call: Call) -> BoxFuture<'static, std::result::Result<Vec<Outcome>, String>>;
}

pub struct Resource {
    pub name: Arc<str>,
    pub policy: Policy,
    pub backing: Backing,
}

pub enum Backing {
    Connector {
        /// Reads with the same group and view go out in one native call.
        /// Resources sharing a group must share a connector.
        group: String,
        connector: Arc<dyn Connector>,
        max_batch: usize,
    },
    /// A plan over other resources, run inside the reading request: it shares that
    /// request's memo, batches, limits and caller. Parameters are (key, view); the result
    /// is an Option. `None` until `set_computed`.
    Computed(Option<Arc<Plan>>),
}

#[derive(Default)]
pub struct Catalog {
    pub resources: Vec<Resource>,
}

impl Catalog {
    pub fn add(
        &mut self,
        name: &str,
        group: &str,
        connector: Arc<dyn Connector>,
        max_batch: usize,
        policy: Policy,
    ) -> ResourceId {
        assert!(max_batch > 0, "max_batch must be positive");
        let backing = Backing::Connector { group: group.to_string(), connector, max_batch };
        self.resources.push(Resource { name: name.into(), policy, backing });
        self.resources.len() - 1
    }

    /// Reserve the id of a computed resource, so plans can refer to it (and to each
    /// other) before its own plan exists.
    pub fn add_computed(&mut self, name: &str, policy: Policy) -> ResourceId {
        self.resources.push(Resource { name: name.into(), policy, backing: Backing::Computed(None) });
        self.resources.len() - 1
    }

    pub fn set_computed(&mut self, id: ResourceId, plan: Arc<Plan>) {
        self.resources[id].backing = Backing::Computed(Some(plan));
    }
}
