//! Executes a plan with implicit concurrency, batching and request-local memo.
//!
//! The whole request is one future tree (no task per node). `drive` polls it
//! until nothing more can progress, at which point every runnable read has been
//! queued; it then flushes the queue as native batches and waits for one to
//! return. Draining before flushing is what puts sibling map elements, and
//! reads that became ready from the same batch, into a single call.

use crate::catalog::{Backing, Call, Caller, Catalog, Outcome, ResourceId};
use crate::plan::{Op, Plan, RegionId};
use crate::value::{Error, Result, Value};
use futures::channel::oneshot;
use futures::future::{try_join, try_join_all, BoxFuture, FutureExt, Shared};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;
use tokio::task::JoinSet;

#[derive(Clone, Debug)]
pub struct Limits {
    pub deadline: Duration,
    /// Logical reads, counted before deduplication.
    pub max_reads: usize,
    /// Total elements across all maps in the request.
    pub max_elements: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Limits { deadline: Duration::from_secs(1), max_reads: 10_000, max_elements: 10_000 }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Stats {
    /// Logical reads requested by the plan.
    pub reads: usize,
    /// Distinct keys sent to connectors.
    pub keys: usize,
    /// Native calls made.
    pub rpcs: usize,
}

type Fetched = Result<Option<Value>>;
type Cell = Shared<BoxFuture<'static, Fetched>>;
type Node = Shared<BoxFuture<'static, Result<Value>>>;

struct Pending {
    resource: ResourceId,
    key: Value,
    tx: oneshot::Sender<Fetched>,
}

#[derive(Default)]
struct State {
    /// (resource, view, key) -> the one physical request all occurrences share.
    memo: BTreeMap<(ResourceId, Value, Value), Cell>,
    /// (group, view) -> reads waiting for the next flush.
    queued: BTreeMap<(String, Value), Vec<Pending>>,
    elements: usize,
    stats: Stats,
}

#[derive(Clone)]
struct Ctx {
    plan: Arc<Plan>,
    catalog: Arc<Catalog>,
    caller: Arc<Caller>,
    limits: Limits,
    state: Arc<Mutex<State>>,
}

/// Runs `plan` to completion. Stats are returned even when the request fails.
pub async fn run(
    plan: Arc<Plan>,
    catalog: Arc<Catalog>,
    caller: Caller,
    limits: Limits,
    args: Vec<Value>,
) -> (Result<Value>, Stats) {
    let state = Arc::new(Mutex::new(State::default()));
    let deadline = limits.deadline;
    let ctx = Ctx { plan, catalog, caller: Arc::new(caller), limits, state: state.clone() };
    // Dropping `drive` on timeout drops its JoinSet, which aborts in-flight calls.
    let result = tokio::time::timeout(deadline, drive(ctx, args))
        .await
        .unwrap_or(Err(Error::Deadline));
    let mut st = state.lock().unwrap();
    // A pending computed read holds the state it is stored in; drop them to free both.
    st.memo.clear();
    st.queued.clear();
    (result, st.stats.clone())
}

struct Woken(AtomicBool);
impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}

async fn drive(ctx: Ctx, args: Vec<Value>) -> Result<Value> {
    let mut root = eval_region(ctx.clone(), ctx.plan.entry, args);
    // One task per flushed batch; a batch over max_batch is several chunks.
    type Chunk = (Vec<oneshot::Sender<Fetched>>, std::result::Result<Vec<Outcome>, String>);
    let mut calls: JoinSet<Vec<Chunk>> = JoinSet::new();
    let woken = Arc::new(Woken(AtomicBool::new(true)));
    let waker = Waker::from(woken.clone());

    loop {
        // Drain: poll until the tree stops waking itself.
        while woken.0.swap(false, Ordering::SeqCst) {
            if let Poll::Ready(r) = root.as_mut().poll(&mut Context::from_waker(&waker)) {
                return r;
            }
        }

        // Flush: one native call per (group, view), chunked by max_batch.
        let queued = std::mem::take(&mut ctx.state.lock().unwrap().queued);
        for ((_group, view), pending) in queued {
            let resources = &ctx.catalog.resources;
            let backing = |p: &Pending| match &resources[p.resource].backing {
                Backing::Connector { connector, max_batch, .. } => (connector.clone(), *max_batch),
                Backing::Computed(_) => unreachable!("computed reads are never queued"),
            };
            let connector = backing(&pending[0]).0;
            let max = pending.iter().map(|p| backing(p).1).min().unwrap();
            let mut pending = pending.into_iter().peekable();
            let mut chunks = Vec::new();
            while pending.peek().is_some() {
                let (requests, txs): (Vec<_>, Vec<_>) = pending
                    .by_ref()
                    .take(max)
                    .map(|p| ((resources[p.resource].name.clone(), p.key), p.tx))
                    .unzip();
                {
                    let mut st = ctx.state.lock().unwrap();
                    st.stats.rpcs += 1;
                    st.stats.keys += requests.len();
                }
                let call = Call { caller: ctx.caller.clone(), view: view.clone(), requests };
                let fut = connector.fetch_many(call);
                // ponytail: no per-service concurrency cap yet. Add a semaphore
                // per group here when real connectors arrive (plan Phase 2).
                chunks.push(async move { (txs, fut.await) });
            }
            // The chunks run concurrently but are delivered together. Delivering them one
            // by one would let the reads that depend on the first chunk go out before the
            // rest arrive, splitting the next batch by arrival order.
            calls.spawn(futures::future::join_all(chunks));
        }

        // Wait for one batch, then hand each key its outcome.
        let done = match calls.join_next().await {
            Some(Ok(done)) => done,
            Some(Err(e)) => return Err(Error::Internal(format!("connector task failed: {e}"))),
            None => return Err(Error::Internal("stalled: nothing ready, nothing in flight".into())),
        };
        for (txs, outcome) in done {
            let n = txs.len();
            let results: Vec<Fetched> = match outcome {
                Ok(outs) if outs.len() == n => outs
                    .into_iter()
                    .map(|o| match o {
                        Outcome::Found(v) => Ok(Some(v)),
                        Outcome::Missing => Ok(None),
                        Outcome::Failed(e) => Err(Error::Transport(e)),
                    })
                    .collect(),
                Ok(outs) => {
                    let e = Error::Transport(format!("connector returned {} outcomes for {n} requests", outs.len()));
                    vec![Err(e); n]
                }
                Err(e) => vec![Err(Error::Transport(e)); n],
            };
            for (tx, r) in txs.into_iter().zip(results) {
                let _ = tx.send(r); // receiver gone means the request already failed
            }
        }
        woken.0.store(true, Ordering::SeqCst);
    }
}

/// Builds one lazily shared future per node, then awaits them all, so
/// independent nodes run concurrently and unused bindings still run.
fn eval_region(ctx: Ctx, rid: RegionId, params: Vec<Value>) -> BoxFuture<'static, Result<Value>> {
    async move {
        let plan = ctx.plan.clone();
        let region = &plan.regions[rid];
        let mut nodes: Vec<Node> = Vec::with_capacity(region.nodes.len());
        for op in &region.nodes {
            let dep = |n: &usize| nodes[*n].clone();
            let deps = |ns: &[usize]| ns.iter().map(dep).collect::<Vec<_>>();
            let fut: BoxFuture<'static, Result<Value>> = match op {
                Op::Param(i) => {
                    let v = params
                        .get(*i)
                        .cloned()
                        .ok_or_else(|| Error::Internal(format!("region {rid} has no parameter {i}")));
                    async move { v }.boxed()
                }
                Op::Const(v) => {
                    let v = v.clone();
                    async move { Ok(v) }.boxed()
                }
                Op::Field(n, name) => {
                    let (input, name) = (dep(n), name.clone());
                    async move { input.await?.field(&name) }.boxed()
                }
                Op::Record(fields) => {
                    let names: Vec<String> = fields.iter().map(|(k, _)| k.clone()).collect();
                    let values: Vec<Node> = fields.iter().map(|(_, n)| dep(n)).collect();
                    async move { Ok(Value::record(names.into_iter().zip(try_join_all(values).await?))) }.boxed()
                }
                Op::Pure(f, args) => {
                    let (f, args) = (*f, deps(args));
                    async move { f(&try_join_all(args).await?) }.boxed()
                }
                Op::Read { resource, key, view, require } => {
                    let (ctx, resource, require) = (ctx.clone(), *resource, *require);
                    let (key, view) = (dep(key), dep(view));
                    async move {
                        let (key, view) = try_join(key, view).await?;
                        read(&ctx, resource, key, view, require).await
                    }
                    .boxed()
                }
                Op::Attempt { body, captures } => {
                    let (ctx, body, captures) = (ctx.clone(), *body, deps(captures));
                    async move {
                        match eval_region(ctx, body, try_join_all(captures).await?).await {
                            Ok(v) => Ok(Value::record([("ok", v)])),
                            Err(Error::Transport(m)) => Ok(Value::record([("error", Value::Str(m))])),
                            Err(e) => Err(e),
                        }
                    }
                    .boxed()
                }
                Op::Branch { cond, then, els, captures } => {
                    let (ctx, then, els) = (ctx.clone(), *then, *els);
                    let (cond, captures) = (dep(cond), deps(captures));
                    async move {
                        let chosen = match cond.await? {
                            Value::Bool(true) => then,
                            Value::Bool(false) => els,
                            other => return Err(Error::Type(format!("branch on non-bool {other:?}"))),
                        };
                        eval_region(ctx, chosen, try_join_all(captures).await?).await
                    }
                    .boxed()
                }
                Op::Map { input, body, captures } => {
                    let (ctx, body) = (ctx.clone(), *body);
                    let (input, captures) = (dep(input), deps(captures));
                    async move {
                        let Value::Seq(items) = input.await? else {
                            return Err(Error::Type("map over non-sequence".into()));
                        };
                        {
                            let mut st = ctx.state.lock().unwrap();
                            st.elements += items.len();
                            if st.elements > ctx.limits.max_elements {
                                return Err(Error::Limit("map elements"));
                            }
                        }
                        let captures = try_join_all(captures).await?;
                        // ponytail: all elements instantiated at once, bounded
                        // by max_elements. Window this if large maps cost memory.
                        let elements = items.into_iter().map(|item| {
                            let mut p = vec![item];
                            p.extend(captures.iter().cloned());
                            eval_region(ctx.clone(), body, p)
                        });
                        Ok(Value::Seq(try_join_all(elements).await?))
                    }
                    .boxed()
                }
            };
            nodes.push(fut.shared());
        }
        let result = nodes[region.result].clone();
        try_join_all(nodes).await?;
        result.await
    }
    .boxed()
}

async fn read(ctx: &Ctx, rid: ResourceId, key: Value, view: Value, require: bool) -> Result<Value> {
    let res = &ctx.catalog.resources[rid];
    if !res.policy.allows(&ctx.caller) {
        return Err(Error::Denied(res.name.to_string()));
    }
    let cell = {
        let mut st = ctx.state.lock().unwrap();
        st.stats.reads += 1;
        if st.stats.reads > ctx.limits.max_reads {
            return Err(Error::Limit("reads"));
        }
        let memo_key = (rid, view.clone(), key.clone());
        match st.memo.get(&memo_key) {
            Some(cell) => cell.clone(),
            None => {
                let cell: Cell = match &res.backing {
                    Backing::Connector { group, .. } => {
                        let (tx, rx) = oneshot::channel();
                        st.queued.entry((group.clone(), view)).or_default().push(Pending { resource: rid, key, tx });
                        async move { rx.await.unwrap_or_else(|_| Err(Error::Internal("read was dropped".into()))) }.boxed()
                    }
                    Backing::Computed(Some(plan)) => {
                        let sub = Ctx { plan: plan.clone(), ..ctx.clone() };
                        let name = res.name.clone();
                        async move {
                            match eval_region(sub.clone(), sub.plan.entry, vec![key, view]).await? {
                                Value::Opt(v) => Ok(v.map(|v| *v)),
                                other => Err(Error::Internal(format!("computed {name} returned {other:?}, not an Option"))),
                            }
                        }
                        .boxed()
                    }
                    Backing::Computed(None) => {
                        let e = Error::Internal(format!("computed {} has no plan", res.name));
                        async move { Err(e) }.boxed()
                    }
                }
                .shared();
                st.memo.insert(memo_key, cell.clone());
                cell
            }
        }
    };
    match (cell.await?, require) {
        (Some(v), true) => Ok(v),
        (Some(v), false) => Ok(Value::some(v)),
        (None, false) => Ok(Value::none()),
        (None, true) => Err(Error::NotFound(res.name.to_string())),
    }
}
