//! Config adapter: one existing batch RPC exposed as a resource, with no change to the
//! service. The mapping is the same for every transport; see section 6.1 of the plan.

use crate::decl::{Decls, ResourceDecl};
use crate::ty::Ty;
use ether_core::{Call, Caller, Connector, Outcome, Value};
use futures::future::{BoxFuture, FutureExt};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

type R<T> = std::result::Result<T, String>;

/// What the adapter needs to know about a method to check a mapping before any traffic.
///
/// Types are as the transport decodes them. A map is described as a sequence of
/// `{ key, value }` records (at run time it is a sequence of `[key, value]` pairs).
pub struct Shape {
    /// Fields of the request message.
    pub request: BTreeMap<String, Ty>,
    /// Fields of the response message.
    pub response: BTreeMap<String, Ty>,
}

/// A transport that can call a method with a record and return the reply as a record.
/// A map travels as a sequence of `[key, value]` pairs.
pub trait Rpc: Send + Sync + 'static {
    /// Identifies the endpoint; reads sharing target and method may share a native call.
    fn target(&self) -> String;
    fn shape(&self, method: &str) -> R<Shape>;
    fn call(&self, method: &str, request: Value, caller: &Caller) -> BoxFuture<'static, R<Value>>;
    /// The same call, for a write that must not be sent twice: the transport may not
    /// repeat it on its own, whatever goes wrong. `call` may (a read is safe to repeat).
    fn call_once(&self, method: &str, request: Value, caller: &Caller) -> BoxFuture<'static, R<Value>> {
        self.call(method, request, caller)
    }
}

/// An `Execute` resource: one method of a service, called once per command.
///
/// The argument record is the request and the reply is the result, with `rename`
/// (native field -> declared field) applied to the top level of both.
pub struct Command {
    rpc: Arc<dyn Rpc>,
    method: String,
    rename: Vec<(String, String)>,
    /// Whether the owner declared that sending the command twice does no harm.
    pub idempotent: bool,
    timeout: Duration,
}

impl Command {
    /// Builds the command and checks the declared argument and result types against the
    /// service definition.
    pub fn from_decl(decl: &ResourceDecl, decls: &Decls, rpc: Arc<dyn Rpc>) -> R<Command> {
        let method = match decl.settings.get("method") {
            Some(Value::Str(s)) => s.clone(),
            _ => return Err("an Execute resource needs `method`".into()),
        };
        let rename = match decl.settings.get("rename") {
            None => vec![],
            Some(Value::Record(m)) => m.iter().map(|(a, b)| if let Value::Str(b) = b { Ok((a.clone(), b.clone())) } else { Err(format!("`rename.{a}` must be a name")) }).collect::<R<_>>()?,
            Some(_) => return Err("`rename` must be a record".into()),
        };
        let timeout = match decl.settings.get("timeout") {
            Some(Value::Int(ms)) if *ms > 0 => Duration::from_millis(*ms as u64),
            None => Duration::from_secs(1),
            Some(v) => return Err(format!("bad timeout {v:?}")),
        };
        let idempotent = decl.settings.get("idempotent") == Some(&Value::Bool(true));

        let shape = rpc.shape(&method)?;
        let renamed = |native: &BTreeMap<String, Ty>| {
            let mut fields = native.clone();
            for (from, to) in &rename {
                if let Some(t) = fields.remove(from) {
                    fields.insert(to.clone(), t);
                }
            }
            fields
        };
        if let Some((from, _)) = rename.iter().find(|(from, _)| !shape.request.contains_key(from) && !shape.response.contains_key(from)) {
            return Err(format!("rename: {method} has no field {from}"));
        }
        let (argument, result) = (Ty::from_decl(decls, &decl.types[0])?.base(), Ty::from_decl(decls, &decl.types[1])?.base());
        // Every declared argument field must have somewhere to go, and every request
        // field the service requires must be given.
        let Ty::Record(given) = &argument else { return Err(format!("the argument of an Execute resource must be a record, not {argument}")) };
        let request = renamed(&shape.request);
        for (name, t) in given {
            match request.get(name) {
                Some(Ty::Opt(want)) if want.accepts(t) || Ty::Opt(want.clone()).accepts(t) => {}
                Some(want) if want.accepts(t) => {}
                Some(want) => return Err(format!("{method}: request field {name} is {want}, but the argument has {t}")),
                None => return Err(format!("{method}: no request field for the argument field {name}")),
            }
        }
        if let Some((name, _)) = request.iter().find(|(name, t)| !matches!(t, Ty::Opt(_)) && !given.contains_key(*name)) {
            return Err(format!("{method}: the request field {name} is required, but the argument has no such field"));
        }
        let native = Ty::Record(renamed(&shape.response));
        if !result.accepts(&native) {
            return Err(format!("declared to return {result}, but {method} returns {native}"));
        }
        Ok(Command { rpc, method, rename, idempotent, timeout })
    }

    /// Send the command. On a timeout or a broken connection the outcome is unknown: the
    /// service may have applied it.
    pub fn execute(&self, argument: Value, caller: &Caller) -> BoxFuture<'static, R<Value>> {
        let swap = |v: Value, rename: &[(String, String)], to_native: bool| match v {
            Value::Record(mut m) => {
                for (native, declared) in rename {
                    let (from, to) = if to_native { (declared, native) } else { (native, declared) };
                    if let Some(v) = m.remove(from) {
                        m.insert(to.clone(), v);
                    }
                }
                Value::Record(m)
            }
            v => v,
        };
        let request = swap(argument, &self.rename, true);
        let reply = if self.idempotent { self.rpc.call(&self.method, request, caller) } else { self.rpc.call_once(&self.method, request, caller) };
        let (method, timeout, rename, idempotent) = (self.method.clone(), self.timeout, self.rename.clone(), self.idempotent);
        async move {
            let unknown = if idempotent { "" } else { "; the command may or may not have been applied" };
            let reply = tokio::time::timeout(timeout, reply).await.map_err(|_| format!("{method}: timed out after {timeout:?}{unknown}"))?;
            Ok(swap(reply.map_err(|e| format!("{method}: {e}{unknown}"))?, &rename, false))
        }
        .boxed()
    }
}

// ponytail: `single = Method` (a service with no batch RPC) is not supported yet.
#[derive(Clone)]
pub struct Adapter {
    rpc: Arc<dyn Rpc>,
    method: String,
    keys: String,
    /// view field -> request field
    view: Vec<(String, String)>,
    results: String,
    /// Field identifying each result in a list. Absent when `results` is a map.
    result_key: Option<String>,
    /// Native field -> logical field, on the top level of each result.
    rename: Vec<(String, String)>,
    timeout: Duration,
}

impl Adapter {
    /// Builds the adapter and checks the mapping and the declared key, view and value
    /// types against the service definition, so a wrong declaration fails at load time.
    pub fn from_decl(decl: &ResourceDecl, decls: &Decls, rpc: Arc<dyn Rpc>) -> R<Adapter> {
        let text = |k: &str| match decl.settings.get(k) {
            Some(Value::Str(s)) => Ok(s.clone()),
            _ => Err(format!("{} backing needs `{k}`", decl.backing)),
        };
        let pairs = |k: &str| match decl.settings.get(k) {
            None => Ok(vec![]),
            Some(Value::Record(m)) => m
                .iter()
                .map(|(a, b)| match b {
                    Value::Str(b) => Ok((a.clone(), b.clone())),
                    _ => Err(format!("`{k}.{a}` must be a name")),
                })
                .collect(),
            Some(_) => Err(format!("`{k}` must be a record")),
        };
        let a = Adapter {
            method: text("batch")?,
            keys: text("keys")?,
            results: text("results")?,
            result_key: text("resultKey").ok(),
            view: pairs("view")?,
            rename: pairs("rename")?,
            timeout: match decl.settings.get("timeout") {
                Some(Value::Int(ms)) if *ms > 0 => Duration::from_millis(*ms as u64),
                None => Duration::from_secs(1),
                Some(v) => return Err(format!("bad timeout {v:?}")),
            },
            rpc,
        };
        a.check(decl, decls)?;
        Ok(a)
    }

    fn check(&self, decl: &ResourceDecl, decls: &Decls) -> R<()> {
        let m = &self.method;
        let shape = self.rpc.shape(m)?;
        let declared = |i: usize| Ok::<_, String>(Ty::from_decl(decls, &decl.types[i])?.base());
        let (key, view, value) = (declared(0)?, declared(1)?, declared(2)?);
        // What a request field carries, whether or not the service marks it optional.
        let request = |n: &str| match shape.request.get(n) {
            Some(Ty::Opt(t)) => Ok((**t).clone()),
            Some(t) => Ok(t.clone()),
            None => Err(format!("{m}: no request field {n}")),
        };

        match request(&self.keys)? {
            Ty::Seq(k) if k.accepts(&key) => {}
            t => return Err(format!("{m}: request field {} is {t}, which cannot carry keys of type {key}", self.keys)),
        }
        for (from, to) in &self.view {
            let want = request(to)?;
            match &view {
                Ty::Record(fields) => match fields.get(from) {
                    Some(t) if want.accepts(t) => {}
                    Some(t) => return Err(format!("{m}: request field {to} is {want}, but view field {from} is {t}")),
                    None => return Err(format!("the view type has no field {from}")),
                },
                t => return Err(format!("a view mapping needs a record view type, not {t}")),
            }
        }

        let pair = |t: &Ty| match t {
            Ty::Record(kv) if kv.len() == 2 => kv.get("key").zip(kv.get("value")).map(|(k, v)| (k.clone(), v.clone())),
            _ => None,
        };
        let mut native = match (shape.response.get(&self.results), &self.result_key) {
            (Some(Ty::Seq(e)), None) => match pair(e) {
                Some((k, v)) if k.accepts(&key) => v,
                Some((k, _)) => return Err(format!("{m}: {} is keyed by {k}, not {key}", self.results)),
                None => return Err(format!("{m}: {} is a list, which needs `resultKey`", self.results)),
            },
            (Some(Ty::Seq(e)), Some(rk)) => match &**e {
                Ty::Record(fields) if fields.get(rk).is_some_and(|k| k.accepts(&key)) => (**e).clone(),
                Ty::Record(fields) if fields.contains_key(rk) => return Err(format!("{m}: result field {rk} is {}, not {key}", fields[rk])),
                _ => return Err(format!("{m}: results have no field {rk}")),
            },
            _ => return Err(format!("{m}: response field {} is not a list or map", self.results)),
        };
        if let Ty::Record(fields) = &mut native {
            for (from, to) in &self.rename {
                let t = fields.remove(from).ok_or_else(|| format!("rename: {m} returns no field {from}"))?;
                fields.insert(to.clone(), t);
            }
        }
        if !value.accepts(&native) {
            return Err(format!("declared as {value}, but {m} returns {native}"));
        }
        Ok(())
    }

    /// Reads sharing this string may be sent in one native call.
    pub fn group(&self) -> String {
        format!("{}/{}", self.rpc.target(), self.method)
    }

    fn request(&self, call: &Call) -> Value {
        let keys = call.requests.iter().map(|(_, k)| k.clone()).collect();
        let mut req = BTreeMap::from([(self.keys.clone(), Value::Seq(keys))]);
        for (from, to) in &self.view {
            if let Ok(v) = call.view.field(from) {
                req.insert(to.clone(), v);
            }
        }
        Value::Record(req)
    }

    fn outcomes(&self, call: &Call, reply: Value) -> R<Vec<Outcome>> {
        let Value::Seq(items) = reply.field(&self.results).map_err(|e| e.to_string())? else {
            return Err("results is not a sequence".into());
        };
        let mut found = BTreeMap::new();
        for item in items {
            // A map entry is a [key, value] pair; a list element carries its key in a field.
            let (key, mut value) = match (item, &self.result_key) {
                (Value::Seq(kv), _) if kv.len() == 2 => {
                    let mut kv = kv.into_iter();
                    (kv.next().unwrap(), kv.next().unwrap())
                }
                (v, Some(k)) => (v.field(k).map_err(|e| e.to_string())?, v),
                (_, None) => return Err(format!("{}: a list of results needs `resultKey`", self.method)),
            };
            if let Value::Record(m) = &mut value {
                for (from, to) in &self.rename {
                    if let Some(v) = m.remove(from) {
                        m.insert(to.clone(), v);
                    }
                }
            }
            if !call.requests.iter().any(|(_, k)| *k == key) {
                return Err(format!("{} returned a key that was not requested", self.method));
            }
            if found.insert(key, value).is_some() {
                return Err(format!("{} returned a key twice", self.method));
            }
        }
        Ok(call.requests.iter().map(|(_, k)| found.get(k).cloned().map_or(Outcome::Missing, Outcome::Found)).collect())
    }
}

impl Connector for Adapter {
    fn fetch_many(&self, call: Call) -> BoxFuture<'static, R<Vec<Outcome>>> {
        let this = self.clone();
        let reply = self.rpc.call(&self.method, self.request(&call), &call.caller);
        async move {
            let reply = tokio::time::timeout(this.timeout, reply)
                .await
                .map_err(|_| format!("{}: timed out after {:?}", this.method, this.timeout))??;
            this.outcomes(&call, reply)
        }
        .boxed()
    }
}

/// A `Scan` resource: a listing RPC with real filter parameters, read page by page.
///
/// What it can push down is what the mapping says and nothing else: equality on the
/// fields of the filter type (required unless `Option`), and a row limit when `limit`
/// names a request field.
pub struct Scanner {
    rpc: Arc<dyn Rpc>,
    method: String,
    /// filter field -> (request field, type, required)
    filters: BTreeMap<String, (String, Ty, bool)>,
    results: String,
    rename: Vec<(String, String)>,
    limit: Option<String>,
    /// (request field, response field)
    page: Option<(String, String)>,
    timeout: Duration,
    /// More rows than this is an error, never a truncated answer.
    pub max_rows: usize,
    /// The declared row type.
    pub row: Ty,
}

impl Scanner {
    pub fn from_decl(decl: &ResourceDecl, decls: &Decls, rpc: Arc<dyn Rpc>) -> R<Scanner> {
        let text = |k: &str| match decl.settings.get(k) {
            Some(Value::Str(s)) => Ok(s.clone()),
            _ => Err(format!("a Scan resource needs `{k}`")),
        };
        let pairs = |k: &str| match decl.settings.get(k) {
            None => Ok(vec![]),
            Some(Value::Record(m)) => m.iter().map(|(a, b)| if let Value::Str(b) = b { Ok((a.clone(), b.clone())) } else { Err(format!("`{k}.{a}` must be a name")) }).collect::<R<Vec<_>>>(),
            Some(_) => Err(format!("`{k}` must be a record")),
        };
        let (method, results, rename) = (text("scan")?, text("results")?, pairs("rename")?);
        let page = match (text("pageToken"), text("nextPageToken")) {
            (Ok(a), Ok(b)) => Some((a, b)),
            (Err(_), Err(_)) => None,
            _ => return Err("`pageToken` and `nextPageToken` go together".into()),
        };
        let limit = text("limit").ok();
        let shape = rpc.shape(&method)?;
        let request = |n: &str| match shape.request.get(n) {
            Some(Ty::Opt(t)) => Ok((**t).clone()),
            Some(t) => Ok(t.clone()),
            None => Err(format!("{method}: no request field {n}")),
        };
        let Ty::Record(declared) = Ty::from_decl(decls, &decl.types[0])? else { return Err("the filter type of a Scan must be a record".into()) };
        let mapping = pairs("filters")?;
        let mut filters = BTreeMap::new();
        for (name, ty) in declared {
            let to = mapping.iter().find(|(from, _)| *from == name).map(|(_, to)| to.clone()).ok_or_else(|| format!("`filters` does not say which request field carries {name}"))?;
            let (inner, required) = match ty {
                Ty::Opt(t) => (*t, false),
                t => (t, true),
            };
            let want = request(&to)?;
            if !want.accepts(&inner.base()) {
                return Err(format!("{method}: request field {to} is {want}, but filter field {name} is {inner}"));
            }
            filters.insert(name, (to, inner, required));
        }
        if !filters.values().any(|(_, _, required)| *required) {
            return Err("a Scan needs at least one required filter (a filter field that is not an Option)".into());
        }
        if let Some(l) = &limit {
            if request(l)? != Ty::Int {
                return Err(format!("{method}: the limit field {l} is not an integer"));
            }
        }
        if let Some((token, next)) = &page {
            if request(token)? != Ty::Str || !matches!(shape.response.get(next), Some(Ty::Str | Ty::Opt(_))) {
                return Err(format!("{method}: {token} and {next} must be strings"));
            }
        }
        let row = Ty::from_decl(decls, &decl.types[1])?;
        let mut native = match shape.response.get(&results) {
            Some(Ty::Seq(e)) => (**e).clone(),
            _ => return Err(format!("{method}: response field {results} is not a list")),
        };
        if let Ty::Record(fields) = &mut native {
            for (from, to) in &rename {
                let t = fields.remove(from).ok_or_else(|| format!("rename: {method} returns no field {from}"))?;
                fields.insert(to.clone(), t);
            }
        }
        if !row.base().accepts(&native) {
            return Err(format!("declared as {row}, but {method} returns {native}"));
        }
        let timeout = match decl.settings.get("timeout") {
            Some(Value::Int(ms)) if *ms > 0 => Duration::from_millis(*ms as u64),
            None => Duration::from_secs(2),
            Some(v) => return Err(format!("bad timeout {v:?}")),
        };
        let Some(Value::Int(max_rows)) = decl.settings.get("maxRows") else { return Err("a Scan resource needs `maxRows`".into()) };
        Ok(Scanner { rpc, method, filters, results, rename, limit, page, timeout, max_rows: *max_rows as usize, row })
    }

    /// The filters this source applies exactly: field -> (type, required).
    pub fn filters(&self) -> BTreeMap<String, (Ty, bool)> {
        self.filters.iter().map(|(name, (_, ty, required))| (name.clone(), (ty.clone(), *required))).collect()
    }

    /// Whether the source can stop after a number of rows.
    pub fn limits(&self) -> bool {
        self.limit.is_some()
    }

    /// The rows matching `filters`: the first `limit` of them, or all. Asking for all
    /// fails when there are more than `max_rows`.
    pub fn scan(&self, filters: BTreeMap<String, Value>, limit: Option<usize>, caller: Arc<Caller>) -> BoxFuture<'static, R<Vec<Value>>> {
        let mut request = BTreeMap::new();
        for (name, (to, _, required)) in &self.filters {
            match filters.get(name) {
                Some(v) => drop(request.insert(to.clone(), v.clone())),
                None if *required => return futures::future::ready(Err(format!("{}: needs an equality filter on {name}", self.method))).boxed(),
                None => {}
            }
        }
        // One more than the cap, to tell "exactly the cap" from "too many".
        let want = limit.filter(|_| self.limit.is_some()).unwrap_or(self.max_rows + 1).min(self.max_rows + 1);
        let (rpc, method, results, rename) = (self.rpc.clone(), self.method.clone(), self.results.clone(), self.rename.clone());
        let (limit_field, page, timeout, max_rows) = (self.limit.clone(), self.page.clone(), self.timeout, self.max_rows);
        async move {
            let (mut rows, mut token) = (Vec::new(), None::<String>);
            loop {
                let mut req = request.clone();
                if let Some(l) = &limit_field {
                    req.insert(l.clone(), Value::Int((want - rows.len()) as i64));
                }
                if let (Some((field, _)), Some(t)) = (&page, &token) {
                    req.insert(field.clone(), Value::Str(t.clone()));
                }
                let reply = tokio::time::timeout(timeout, rpc.call(&method, Value::Record(req), &caller)).await.map_err(|_| format!("{method}: timed out after {timeout:?}"))??;
                let Value::Seq(items) = reply.field(&results).map_err(|e| e.to_string())? else { return Err(format!("{method}: {results} is not a list")) };
                let got = items.len();
                for mut item in items {
                    if let Value::Record(m) = &mut item {
                        for (from, to) in &rename {
                            if let Some(v) = m.remove(from) {
                                m.insert(to.clone(), v);
                            }
                        }
                    }
                    rows.push(item);
                }
                token = page.as_ref().and_then(|(_, next)| match reply.field(next) {
                    Ok(Value::Str(s)) if !s.is_empty() => Some(s),
                    Ok(Value::Opt(Some(s))) => if let Value::Str(s) = *s { Some(s).filter(|s| !s.is_empty()) } else { None },
                    _ => None,
                });
                if token.is_none() || got == 0 || rows.len() >= want {
                    break;
                }
            }
            if rows.len() > max_rows {
                return Err(format!("{method}: more than maxRows = {max_rows} rows match; narrow the filter"));
            }
            rows.truncate(limit.unwrap_or(usize::MAX));
            Ok(rows)
        }
        .boxed()
    }
}
