//! Cross-request cache: a connector that remembers what another connector returned.
//!
//! Read-through, keyed by (view, key), for a fixed time. A cached value is served to every
//! caller the resource's policy lets in, so it must only wrap a resource whose result does
//! not depend on who asks.
//!
// ponytail: one map inside this process. Each etherd instance warms its own, and a restart
// or a new catalog revision empties it. Put memcached or Redis behind this when instances
// need to share. Two requests that miss the same key at the same moment both call the
// backend. A full cache stops taking new entries until old ones expire.

use crate::catalog::{Call, Connector, Outcome};
use crate::value::Value;
use futures::future::{self, BoxFuture, FutureExt};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub struct Cached {
    inner: Arc<dyn Connector>,
    /// Name of the wrapped resource, as its connector expects to be asked.
    source: Arc<str>,
    ttl: Duration,
    max_entries: usize,
    state: Arc<State>,
}

#[derive(Default)]
pub struct State {
    /// (view, key) -> (when it expires, what the source said)
    entries: Mutex<BTreeMap<(Value, Value), (Instant, Outcome)>>,
    /// Keys answered from the cache, and keys that had to be fetched.
    pub hits: AtomicU64,
    pub misses: AtomicU64,
}

impl Cached {
    pub fn new(inner: Arc<dyn Connector>, source: &str, ttl: Duration, max_entries: usize) -> Cached {
        Cached { inner, source: source.into(), ttl, max_entries, state: Arc::default() }
    }

    pub fn state(&self) -> Arc<State> {
        self.state.clone()
    }
}

impl Connector for Cached {
    fn fetch_many(&self, call: Call) -> BoxFuture<'static, Result<Vec<Outcome>, String>> {
        let now = Instant::now();
        let mut outcomes: Vec<Option<Outcome>> = Vec::with_capacity(call.requests.len());
        let mut missing = Vec::new();
        {
            let entries = self.state.entries.lock().unwrap();
            for (i, (_, key)) in call.requests.iter().enumerate() {
                let hit = entries.get(&(call.view.clone(), key.clone())).filter(|(expires, _)| *expires > now);
                outcomes.push(hit.map(|(_, outcome)| outcome.clone()));
                if hit.is_none() {
                    missing.push((i, key.clone()));
                }
            }
        }
        self.state.hits.fetch_add((outcomes.len() - missing.len()) as u64, Ordering::Relaxed);
        self.state.misses.fetch_add(missing.len() as u64, Ordering::Relaxed);
        if missing.is_empty() {
            return future::ready(Ok(outcomes.into_iter().flatten().collect())).boxed();
        }

        let requests = missing.iter().map(|(_, key)| (self.source.clone(), key.clone())).collect();
        let fetch = self.inner.fetch_many(Call { caller: call.caller, view: call.view.clone(), requests });
        let (state, view, ttl, max_entries) = (self.state.clone(), call.view, self.ttl, self.max_entries);
        async move {
            let fetched = fetch.await?;
            if fetched.len() != missing.len() {
                return Err(format!("connector returned {} outcomes for {} requests", fetched.len(), missing.len()));
            }
            let expires = Instant::now() + ttl;
            let mut entries = state.entries.lock().unwrap();
            if entries.len() + missing.len() > max_entries {
                let now = Instant::now();
                entries.retain(|_, (expires, _)| *expires > now);
            }
            for ((i, key), outcome) in missing.into_iter().zip(fetched) {
                // A failure is not remembered: the next request tries again. "Not there"
                // is remembered like a value.
                if !matches!(outcome, Outcome::Failed(_)) && entries.len() < max_entries {
                    entries.insert((view.clone(), key), (expires, outcome.clone()));
                }
                outcomes[i] = Some(outcome);
            }
            Ok(outcomes.into_iter().flatten().collect())
        }
        .boxed()
    }
}
