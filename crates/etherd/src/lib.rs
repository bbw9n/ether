//! etherd: load a catalog directory and serve it over HTTP and gRPC, on one port.
//!
//!   gRPC: one unary method per query, as described by the generated .proto files
//!
//!   POST /v1/fetch/{resource}  {"keys": [...], "view": {...}}  -> one value or null per key
//!   POST /v1/query/{name}      {"param": value, ...}           -> the query result
//!   POST /v1/execute/{resource} {argument fields}               -> the result of one write
//!   POST /v1/gql/{operation}   {"variables": {...}}            -> a persisted GraphQL operation
//!
//! The reply is `{"data": ..., "stats": {...}}` or `{"error": {"kind", "message"}}`.

use ether_catalog::adapter::{Adapter, Command, Rpc, Scanner};
use ether_catalog::decl::{self, Decls};
use ether_catalog::ty::Ty;
use ether_core::{run, Cached, Caller, Catalog, Connector, Error, Limits, Plan, Policy, PlanBuilder, RegionBuilder, ResourceId, Stats, Value};
use ether_gen::{wire, Numbers};
use ether_grpc::{GrpcRpc, MessageDescriptor};
use ether_thrift::{Idl, ThriftRpc};
use axum::extract::{Path, State};
use axum::body::{Body, Bytes};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use http_body_util::{BodyExt, Full};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::{json, Value as J};
use std::collections::BTreeMap;
use std::path::{Path as FsPath, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Instant;

type R<T> = std::result::Result<T, String>;

/// Resource path -> id in the catalog.
pub type Resources = BTreeMap<String, ResourceId>;

pub use ether_ql::Query;

/// What `/v1/fetch` needs to shape a request for one resource.
pub struct Signature {
    pub key: Ty,
    pub view: Ty,
    /// Declared defaults of the view's fields.
    pub view_defaults: BTreeMap<String, Value>,
}

pub struct App {
    pub catalog: Arc<Catalog>,
    pub resources: Resources,
    /// Every Fetch resource, by path.
    pub signatures: BTreeMap<String, Signature>,
    pub queries: BTreeMap<String, Query>,
    pub limits: Limits,
    /// The registry revision this was built from, if it came from a registry.
    pub revision: Option<i64>,
    pub decls: Arc<Decls>,
    /// Field numbers of the generated Thrift and proto messages.
    pub numbers: Numbers,
    /// gRPC methods by path (`/commerce.CommerceQueries/Feed`), one per query.
    pub rpcs: BTreeMap<String, GrpcMethod>,
    /// Hit and miss counters of each cached resource.
    pub caches: Vec<(String, Arc<ether_core::cache::State>)>,
    /// Persisted GraphQL operations by id.
    pub operations: BTreeMap<String, ether_gql::Operation>,
    /// Execute resources by path.
    pub commands: BTreeMap<String, Command>,
}

pub struct GrpcMethod {
    /// The query, or the Execute resource when `command` is set.
    pub query: String,
    pub command: bool,
    pub input: MessageDescriptor,
    pub output: MessageDescriptor,
}

// ---------------------------------------------------------------- catalog loading

/// A catalog as files: namespace -> (relative path -> content). This is what the registry
/// stores per revision and what `materialize` writes to disk.
pub type Snapshot = BTreeMap<String, BTreeMap<String, String>>;

/// The one file the registry adds to a snapshot, under the empty namespace: the field
/// numbers of the generated messages.
pub const NUMBERS: &str = "numbers.json";

/// Declarations read from a catalog directory, with the directory of each source file
/// (IDL paths in a declaration are relative to its own file).
pub struct Sources {
    pub decls: Arc<Decls>,
    /// The declaration files, in the order `decls` numbers its sources.
    pub files: Vec<PathBuf>,
    /// GraphQL documents: (namespace, file as shown in messages, text). The namespace is
    /// the directory the file is in, or empty for a file at the top.
    pub documents: Vec<(String, String, String)>,
    pub dirs: Vec<PathBuf>,
    /// Field numbers already handed out (`numbers.json`, written by the registry). Empty
    /// for a hand-made directory, where numbers then follow declaration order.
    pub numbers: Numbers,
}

/// Parse every `*.ether` file in `dir` and in its immediate subdirectories. The registry
/// layout is one subdirectory per namespace.
pub fn read_catalog(dir: &FsPath) -> R<Sources> {
    read_catalog_with(dir, &BTreeMap::new())
}

/// `read_catalog`, with the content of some declaration files taken from `edited`
/// instead of the disk: an editor's unsaved buffers.
pub fn read_catalog_with(dir: &FsPath, edited: &BTreeMap<PathBuf, String>) -> R<Sources> {
    let io = |e: std::io::Error| format!("{}: {e}", dir.display());
    let list = |d: &FsPath| Ok::<_, String>(std::fs::read_dir(d).map_err(io)?.filter_map(|e| Some(e.ok()?.path())).collect::<Vec<_>>());
    let mut files = Vec::new();
    for p in list(dir)? {
        if p.is_dir() {
            files.extend(list(&p)?);
        } else {
            files.push(p);
        }
    }
    files.sort();
    let mut documents = Vec::new();
    for f in files.iter().filter(|p| p.is_file() && p.extension().is_some_and(|e| e == "graphql")) {
        let namespace = f.parent().filter(|d| *d != dir).and_then(|d| d.file_name()).map_or(String::new(), |n| n.to_string_lossy().into_owned());
        let shown = f.strip_prefix(dir).unwrap_or(f).display().to_string();
        documents.push((namespace, shown, std::fs::read_to_string(f).map_err(io)?));
    }
    files.retain(|p| p.is_file() && p.extension().is_some_and(|e| e == "ether"));
    let read = |f: &PathBuf| edited.get(f).map_or_else(|| std::fs::read_to_string(f), |text| Ok(text.clone()));
    let texts = files.iter().map(read).collect::<std::io::Result<Vec<_>>>().map_err(io)?;
    let decls = decl::parse(&texts.iter().map(String::as_str).collect::<Vec<_>>()).map_err(|e| {
        // "source 3: ..." means little to a reader; name the file.
        match e.strip_prefix("source ").and_then(|r| r.split_once(": ")).and_then(|(n, rest)| Some((n.parse::<usize>().ok()?, rest))) {
            Some((n, rest)) if n < files.len() => format!("{}: {rest}", files[n].strip_prefix(dir).unwrap_or(&files[n]).display()),
            _ => e,
        }
    })?;
    let dirs = files.iter().map(|f| f.parent().unwrap_or(dir).to_path_buf()).collect();
    let numbers = match std::fs::read_to_string(dir.join(NUMBERS)) {
        Ok(text) => serde_json::from_str(&text).map_err(|e| format!("{NUMBERS}: {e}"))?,
        Err(_) => Numbers::new(),
    };
    Ok(Sources { decls: Arc::new(decls), files, documents, dirs, numbers })
}

/// Read a catalog directory, connect each resource to its backend and compile the queries.
///
/// A resource's `service` is either an address (`host:port`, which covers a Kubernetes DNS
/// name) or a name looked up in `services`.
// ponytail: static name -> address map. Add a resolver hook (Consul, watch for changes)
// when a deployment needs one.
pub fn load(dir: &FsPath, services: &BTreeMap<String, String>) -> R<App> {
    build(&read_catalog(dir)?, Some(services))
}

/// Everything `load` checks, without needing any service address: declarations parse,
/// declared types match the IDL, computed resources and queries compile. No connection is
/// made. This is what the registry runs before accepting a publish.
pub fn validate(dir: &FsPath) -> R<Sources> {
    let sources = read_catalog(dir)?;
    build(&sources, None)?;
    Ok(sources)
}

/// Run every check `validate` runs on declarations already read.
pub fn check(sources: &Sources) -> R<()> {
    build(sources, None).map(|_| ())
}

fn build(sources: &Sources, services: Option<&BTreeMap<String, String>>) -> R<App> {
    let decls = &sources.decls;
    let (mut catalog, mut resources, caches, commands) = connect(sources, services)?;
    let queries = ether_ql::compile(decls, &mut catalog, &mut resources)?;
    let mut signatures = BTreeMap::new();
    for (name, d) in decls.resources.iter().filter(|(_, d)| d.op == decl::Operation::Fetch) {
        let ty = |i: usize| Ty::from_decl(decls, &d.types[i]).map_err(|e| format!("resource {name}: {e}"));
        let view_defaults = decls.record_fields(&d.types[1]).iter().filter_map(|f| Some((f.name.clone(), f.default.clone()?))).collect();
        signatures.insert(name.clone(), Signature { key: ty(0)?, view: ty(1)?, view_defaults });
    }

    // The gRPC interface: the generated proto files, compiled, one method per query.
    let numbers = ether_gen::assign(decls, &sources.numbers)?;
    let pool = ether_grpc::compile(&ether_gen::generate("proto", decls, &numbers)?).map_err(|e| format!("generated proto: {e}"))?;
    let mut rpcs = BTreeMap::new();
    let methods = queries.keys().map(|q| (q, false)).chain(commands.keys().map(|c| (c, true)));
    for (name, command) in methods {
        let (path, input, output) = if command { ether_gen::command_rpc(name) } else { ether_gen::rpc(name) };
        let message = |m: &str| pool.get_message_by_name(m).ok_or_else(|| format!("generated proto has no message {m}"));
        rpcs.insert(path, GrpcMethod { query: name.clone(), command, input: message(&input)?, output: message(&output)? });
    }

    // Persisted GraphQL operations: `<namespace>.<OperationName>`. Compiling them here is
    // what makes a catalog change that breaks one fail to publish.
    let mut operations = BTreeMap::new();
    for (namespace, file, text) in &sources.documents {
        let operation = ether_gql::compile(decls, &resources, text).map_err(|e| format!("{file}: {e}"))?;
        let name = operation.name.clone().ok_or_else(|| format!("{file}: line 1: a persisted operation needs a name: `query Name {{ ... }}`"))?;
        let id = if namespace.is_empty() { name } else { format!("{namespace}.{name}") };
        if operations.insert(id.clone(), operation).is_some() {
            return Err(format!("{file}: line 1: operation {id} is defined twice"));
        }
    }
    let (catalog, decls) = (Arc::new(catalog), sources.decls.clone());
    Ok(App { catalog, resources, signatures, queries, limits: Limits::default(), revision: None, decls, numbers, rpcs, caches, operations, commands })
}

/// Write a snapshot under `dir` as `<namespace>/<path>`, replacing what is there.
pub fn materialize(snapshot: &Snapshot, dir: &FsPath) -> R<()> {
    let io = |e: std::io::Error| format!("{}: {e}", dir.display());
    if dir.exists() {
        std::fs::remove_dir_all(dir).map_err(io)?;
    }
    std::fs::create_dir_all(dir).map_err(io)?;
    for (ns, files) in snapshot {
        if ns.is_empty() {
            for (path, content) in files {
                if path != NUMBERS {
                    return Err(format!("unexpected file {path:?} outside a namespace"));
                }
                std::fs::write(dir.join(path), content).map_err(io)?;
            }
            continue;
        }
        check_name(ns)?;
        for (path, content) in files {
            check_path(path)?;
            let file = dir.join(ns).join(path);
            std::fs::create_dir_all(file.parent().unwrap()).map_err(io)?;
            std::fs::write(&file, content).map_err(io)?;
        }
    }
    Ok(())
}

/// A namespace: lowercase segments joined by dots. It becomes a directory name.
pub fn check_name(ns: &str) -> R<()> {
    let segment = |s: &str| s.starts_with(|c: char| c.is_ascii_lowercase()) && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if ns.len() <= 100 && ns.split('.').all(segment) {
        Ok(())
    } else {
        Err(format!("bad namespace name {ns:?}"))
    }
}

/// A file path inside a namespace: relative, no `..`, plain characters only, so a
/// snapshot can never write outside its directory.
pub fn check_path(path: &str) -> R<()> {
    let segment = |s: &str| !s.is_empty() && !s.starts_with('.') && s.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c));
    let known = [".ether", ".thrift", ".proto", ".graphql"].iter().any(|ext| path.ends_with(ext));
    if path.len() <= 200 && known && path.split('/').all(segment) {
        Ok(())
    } else {
        Err(format!("bad file path {path:?}: use relative paths of .ether, .thrift, .proto and .graphql files"))
    }
}

type Caches = Vec<(String, Arc<ether_core::cache::State>)>;

fn connect(sources: &Sources, services: Option<&BTreeMap<String, String>>) -> R<(Catalog, Resources, Caches, BTreeMap<String, Command>)> {
    let decls = &sources.decls;
    let (mut catalog, mut ids) = (Catalog::default(), Resources::new());
    // One client per (backing, IDL, address), shared by the resources that use it.
    let mut rpcs: BTreeMap<(String, String, String), Arc<dyn Rpc>> = BTreeMap::new();
    // Computed resources have no backend; the compiler adds them.
    // What each service-backed resource is served by, for the caches that wrap them.
    let mut connectors: BTreeMap<&str, (Arc<dyn Connector>, usize)> = BTreeMap::new();
    let mut commands = BTreeMap::new();
    let service_backed = |d: &decl::ResourceDecl| d.computed.is_none() && !matches!(d.backing.as_str(), "cached" | "relational" | "clickhouse");
    let mut scanners: BTreeMap<&str, Arc<Scanner>> = BTreeMap::new();
    for (name, d) in decls.resources.iter().filter(|(_, d)| service_backed(d)) {
        let at = |e: String| format!("resource {name}: {e}");
        let text = |k: &str| match d.settings.get(k) {
            Some(Value::Str(s)) => Ok(s.clone()),
            _ => Err(at(format!("needs `{k}`"))),
        };
        let (service, idl) = (text("service")?, text("idl")?);
        let dir = &sources.dirs[d.source];
        let addr = match services.map(|s| s.get(&service)) {
            None => "unresolved:0".to_string(), // validation only: nothing is called
            Some(Some(a)) => a.clone(),
            Some(None) if service.contains(':') => service,
            Some(None) => return Err(at(format!("no address for service {service}"))),
        };
        let key = (d.backing.clone(), dir.join(&idl).display().to_string(), addr.clone());
        let rpc = match rpcs.get(&key) {
            Some(r) => r.clone(),
            None => {
                let r: Arc<dyn Rpc> = match d.backing.as_str() {
                    "thrift" => {
                        let src = std::fs::read_to_string(dir.join(&idl)).map_err(|e| at(format!("{idl}: {e}")))?;
                        Arc::new(ThriftRpc::new(Arc::new(Idl::parse(&src).map_err(at)?), addr))
                    }
                    "grpc" => Arc::new(GrpcRpc::new(&idl, dir, &addr).map_err(at)?),
                    // ponytail: `http` and `cached` parse but have no implementation yet
                    // (cached is Phase 6).
                    b => return Err(at(format!("{b} backing is not implemented yet"))),
                };
                rpcs.insert(key, r.clone());
                r
            }
        };
        if d.op == decl::Operation::Execute {
            commands.insert(name.clone(), Command::from_decl(d, decls, rpc).map_err(at)?);
            continue;
        }
        if d.op == decl::Operation::Scan {
            scanners.insert(name, Arc::new(Scanner::from_decl(d, decls, rpc).map_err(at)?));
            continue;
        }
        let adapter = Adapter::from_decl(d, decls, rpc).map_err(at)?;
        let max_batch = match d.settings.get("maxBatch") {
            Some(Value::Int(n)) => *n as usize,
            _ => 100,
        };
        let (group, adapter): (_, Arc<dyn Connector>) = (adapter.group(), Arc::new(adapter));
        connectors.insert(name, (adapter.clone(), max_batch));
        ids.insert(name.clone(), catalog.add(name, &group, adapter, max_batch, d.policy.clone()));
    }
    let mut caches = Vec::new();
    for (name, d) in decls.resources.iter().filter(|(_, d)| d.backing == "cached") {
        let at = |e: &str| format!("resource {name}: {e}");
        // The parser has checked that source and ttl are there and well-formed.
        let (Some(Value::Str(source)), Some(Value::Int(ttl))) = (d.settings.get("source"), d.settings.get("ttl")) else { return Err(at("needs source and ttl")) };
        match d.settings.get("store") {
            None => {}
            Some(Value::Str(s)) if s == "memory" => {}
            Some(_) => return Err(at("only the in-process store is implemented; leave `store` out or set it to \"memory\"")),
        }
        let (inner, max_batch) = connectors.get(source.as_str()).ok_or_else(|| at("its source is not backed by a service"))?.clone();
        let max_entries = match d.settings.get("maxEntries") {
            Some(Value::Int(n)) => *n as usize,
            _ => 100_000,
        };
        let cached = Cached::new(inner, source, std::time::Duration::from_millis(*ttl as u64), max_entries);
        caches.push((name.clone(), cached.state()));
        // Its own batch group: its keys must not be mixed into a call to the source.
        ids.insert(name.clone(), catalog.add(name, &format!("cached:{name}"), Arc::new(cached), max_batch, d.policy.clone()));
    }
    // Everything a relational resource can list: the listing RPCs and the ClickHouse tables.
    #[cfg(feature = "relational")]
    let mut sources: BTreeMap<&str, Arc<dyn ether_relational::Source>> =
        scanners.iter().map(|(name, s)| (*name, Arc::new(ether_relational::RpcScan(s.clone())) as Arc<dyn ether_relational::Source>)).collect();
    #[cfg(feature = "relational")]
    for (name, d) in decls.resources.iter().filter(|(_, d)| d.backing == "clickhouse") {
        let at = |e: String| format!("resource {name}: {e}");
        let Some(Value::Str(service)) = d.settings.get("service") else { return Err(at("needs `service`".into())) };
        let addr = match services.map(|s| s.get(service)) {
            None => "unresolved:0".to_string(), // validation only: nothing is called
            Some(Some(a)) => a.clone(),
            Some(None) if service.contains(':') => service.clone(),
            Some(None) => return Err(at(format!("no address for service {service}"))),
        };
        // Credentials come from the environment, named after the service:
        // `analytics.clickhouse` reads ETHER_CLICKHOUSE_ANALYTICS_CLICKHOUSE_USER and
        // ..._PASSWORD. Without them ClickHouse's default user is used.
        let prefix: String = service.chars().map(|c| if c.is_ascii_alphanumeric() { c.to_ascii_uppercase() } else { '_' }).collect();
        let var = |suffix: &str| std::env::var(format!("ETHER_CLICKHOUSE_{prefix}_{suffix}")).ok().filter(|v| !v.is_empty());
        let credentials = ether_relational::clickhouse::Credentials { user: var("USER"), password: var("PASSWORD") };
        sources.insert(name, Arc::new(ether_relational::clickhouse::ClickHouse::from_decl(d, decls, &addr, credentials).map_err(at)?));
    }
    for (name, d) in decls.resources.iter().filter(|(_, d)| d.backing == "relational" || (d.backing == "clickhouse" && cfg!(not(feature = "relational")))) {
        let at = |e: String| format!("resource {name}: {e}");
        #[cfg(not(feature = "relational"))]
        return Err(at(format!("this build has no relational backend (build with `--features relational`); {} Scan sources and `{}` were checked", scanners.len(), d.backing)));
        #[cfg(feature = "relational")]
        {
            let Some(Value::Str(sql)) = d.settings.get("sql") else { return Err(at("needs `sql`".into())) };
            let setting = |k: &str, default: usize| match d.settings.get(k) {
                Some(Value::Int(n)) if *n > 0 => Ok(*n as usize),
                None => Ok(default),
                Some(_) => Err(at(format!("{k} must be a positive integer"))),
            };
            let ty = |i: usize| Ty::from_decl(decls, &d.types[i]).map_err(at);
            if ty(1)? != Ty::Unit {
                return Err(at("a relational resource has no view: use Unit".into()));
            }
            // The caller must be allowed to read every source, not only this resource.
            let (mut tables, mut lookups, mut policies) = (Vec::new(), Vec::new(), vec![d.policy.clone()]);
            for (table, source) in decl::tables(name, d).map_err(at)? {
                let s = &decls.resources[&source];
                let of = |i: usize| Ty::from_decl(decls, &s.types[i]).map_err(at);
                if let Some(listed) = sources.get(source.as_str()) {
                    tables.push((table, listed.clone()));
                } else if let Some((connector, max_batch)) = connectors.get(source.as_str()) {
                    // ponytail: a keyed table is read with the default view only.
                    if of(1)? != Ty::Unit {
                        return Err(at(format!("table source {source} has a view; only a resource with a Unit view can be a table")));
                    }
                    lookups.push(ether_relational::LookupSource { table, resource: source.clone(), key: of(0)?, value: of(2)?, connector: connector.clone(), max_batch: *max_batch });
                } else {
                    return Err(at(format!("table source {source} is not a Scan resource or a Fetch resource backed by a service")));
                }
                policies.push(s.policy.clone());
            }
            let (relational, produced) = ether_relational::Relational::new(sql, &ty(0)?, tables, lookups, setting("maxRows", 0)?, setting("memoryMb", 64)? << 20).map_err(at)?;
            let declared = ty(2)?;
            if !declared.base().accepts(&produced.base()) {
                return Err(at(format!("declared as {declared}, but the SQL returns {produced}")));
            }
            // A column that is still one ID type cannot be declared as another.
            fn id(t: &Ty) -> Option<&str> {
                match t {
                    Ty::Id(name, _) => Some(name),
                    Ty::Opt(inner) => id(inner),
                    _ => None,
                }
            }
            if let (Ty::Seq(d), Ty::Seq(p)) = (&declared, &produced) {
                if let (Ty::Record(d), Ty::Record(p)) = (&**d, &**p) {
                    for (column, declared) in d {
                        if let (Some(want), Some(got)) = (id(declared), p.get(column).and_then(id)) {
                            if want != got {
                                return Err(at(format!("column {column} is a {got}, but is declared as {want}")));
                            }
                        }
                    }
                }
            }
            // ponytail: one run per key; keys of one request run one after another.
            ids.insert(name.clone(), catalog.add(name, &format!("relational:{name}"), Arc::new(relational), 1, Policy::AllOf(policies)));
        }
    }
    Ok((catalog, ids, caches, commands))
}

// ------------------------------------------------------------- following a registry

/// Keeps a `Live` catalog in step with the registry's active revision.
pub struct Follower {
    /// Base URL of the registry, e.g. `http://registry:8090`.
    pub registry: String,
    pub token: String,
    /// Where revisions are written as `rev-<n>/`. The file `current` names the one last
    /// served, which is what etherd starts from when the registry cannot be reached.
    pub cache: PathBuf,
    pub services: BTreeMap<String, String>,
    http: reqwest::Client,
    /// A revision that failed to load here, so it is reported once and not retried.
    rejected: std::sync::Mutex<Option<i64>>,
}

impl Follower {
    pub fn new(registry: String, token: String, cache: PathBuf, services: BTreeMap<String, String>) -> Follower {
        let registry = registry.trim_end_matches('/').to_string();
        Follower { registry, token, cache, services, http: reqwest::Client::new(), rejected: Default::default() }
    }

    /// An app with nothing in it, for starting before any revision is known.
    pub fn empty() -> App {
        let (decls, numbers, rpcs, caches, operations, commands) = Default::default();
        App { catalog: Arc::default(), resources: Resources::new(), signatures: BTreeMap::new(), queries: BTreeMap::new(), limits: Limits::default(), revision: None, decls, numbers, rpcs, caches, operations, commands }
    }

    /// The revision this cache directory last served, if it still loads. After a rollback
    /// that is not the highest-numbered one.
    pub fn cached(&self) -> Option<App> {
        let revision = std::fs::read_to_string(self.cache.join("current")).ok()?.trim().parse().ok()?;
        self.load(revision).ok()
    }

    fn load(&self, revision: i64) -> R<App> {
        let mut app = load(&self.cache.join(format!("rev-{revision}")), &self.services)?;
        app.revision = Some(revision);
        Ok(app)
    }

    /// Ask the registry what is active; if it differs from what `live` serves, load it and
    /// switch. Returns the revision switched to. On any failure `live` is left as it was.
    pub async fn poll(self: &Arc<Self>, live: &Live) -> R<Option<i64>> {
        let serving = current(live).revision;
        let mut request = self.http.get(format!("{}/v1/active", self.registry)).bearer_auth(&self.token).timeout(std::time::Duration::from_secs(10));
        if let Some(n) = serving {
            request = request.query(&[("after", n)]);
        }
        let response = request.send().await.map_err(|e| format!("registry: {e}"))?;
        match response.status().as_u16() {
            204 => return Ok(None),
            200 => {}
            code => return Err(format!("registry answered HTTP {code}")),
        }
        let body: J = response.json().await.map_err(|e| format!("registry: {e}"))?;
        let revision = body["revision"].as_i64().ok_or("registry: no revision in the reply")?;
        if *self.rejected.lock().unwrap() == Some(revision) {
            return Ok(None);
        }
        let snapshot: Snapshot = serde_json::from_value(body["catalog"].clone()).map_err(|e| format!("registry: {e}"))?;

        let this = self.clone();
        let loaded = tokio::task::spawn_blocking(move || {
            materialize(&snapshot, &this.cache.join(format!("rev-{revision}")))?;
            this.load(revision)
        })
        .await
        .map_err(|e| e.to_string())?;
        match loaded {
            Ok(app) => {
                *live.write().unwrap() = Arc::new(app);
                if let Err(e) = std::fs::write(self.cache.join("current"), revision.to_string()) {
                    eprintln!("etherd: {}: {e}", self.cache.display());
                }
                // Keep the revision now served and the one before it.
                for old in std::fs::read_dir(&self.cache).into_iter().flatten().flatten() {
                    let n: Option<i64> = old.file_name().to_str().and_then(|f| f.strip_prefix("rev-")?.parse().ok());
                    if n.is_some_and(|n| n != revision && Some(n) != serving) {
                        let _ = std::fs::remove_dir_all(old.path());
                    }
                }
                Ok(Some(revision))
            }
            Err(e) => {
                *self.rejected.lock().unwrap() = Some(revision);
                Err(format!("revision {revision} does not load here, still serving {serving:?}: {e}"))
            }
        }
    }
}

// ------------------------------------------------------------------------- HTTP

/// The catalog being served. Replacing the inner `Arc` switches every later request to the
/// new catalog; requests already running finish on the one they started with.
pub type Live = Arc<RwLock<Arc<App>>>;

pub fn live(app: App) -> Live {
    Arc::new(RwLock::new(Arc::new(app)))
}

pub fn router(live: Live) -> Router {
    Router::new()
        .route("/v1/fetch/{resource}", post(fetch))
        .route("/v1/query/{name}", post(query))
        .route("/v1/execute/{resource}", post(execute_http))
        .route("/v1/gql/{operation}", post(gql))
        .route("/v1/status", get(status))
        .route("/v1/catalog", get(catalog_json))
        .route("/metrics", get(metrics))
        .route("/catalog", get(|| async { Html(include_str!("catalog.html")) }))
        // gRPC: POST /<package>.<Service>/<Method>
        .route("/{service}/{method}", post(grpc))
        .with_state(live)
}

fn current(live: &Live) -> Arc<App> {
    live.read().unwrap().clone()
}

async fn status(State(live): State<Live>) -> Json<J> {
    let app = current(&live);
    Json(json!({"revision": app.revision, "resources": app.resources.len(), "queries": app.queries.len(), "operations": app.operations.len()}))
}

/// Who is calling.
// ponytail: the headers are taken at face value, so etherd must sit behind something that
// sets them from a verified identity (mesh sidecar, mTLS gateway) and strips them from
// outside traffic. Replace with in-process verification once the identity system is chosen.
fn caller(h: &HeaderMap) -> Option<Caller> {
    let text = |k: &str| h.get(k).and_then(|v| v.to_str().ok()).map(str::trim).filter(|s| !s.is_empty());
    let attrs = text("x-ether-attrs").into_iter().flat_map(|a| a.split(',')).map(|a| a.trim().to_string()).collect();
    Some(Caller { service: text("x-ether-caller")?.to_string(), attrs })
}

fn fail(status: StatusCode, kind: &str, message: impl Into<String>) -> Response {
    (status, Json(json!({"error": {"kind": kind, "message": message.into()}}))).into_response()
}

async fn fetch(State(live): State<Live>, Path(name): Path<String>, h: HeaderMap, Json(body): Json<J>) -> Response {
    let app = current(&live);
    let Some(caller) = caller(&h) else { return fail(StatusCode::UNAUTHORIZED, "Unauthenticated", "no caller identity") };
    let (Some(&resource), Some(sig)) = (app.resources.get(&name), app.signatures.get(&name)) else {
        return fail(StatusCode::NOT_FOUND, "NotFound", "no such resource");
    };
    let Some(J::Array(keys)) = body.get("keys") else {
        return fail(StatusCode::BAD_REQUEST, "BadRequest", "`keys` must be an array");
    };
    // Keys and view are shaped to the declared types, as query arguments are.
    let keys = match keys.iter().map(|k| sig.key.coerce(from_json(k))).collect::<R<Vec<_>>>() {
        Ok(keys) => Value::Seq(keys),
        Err(e) => return fail(StatusCode::BAD_REQUEST, "BadRequest", format!("key: {e}")),
    };
    let mut view = body.get("view").map_or(Value::none(), from_json);
    if let (Ty::Record(_), Value::Opt(None)) = (&sig.view, &view) {
        view = Value::Record(BTreeMap::new());
    }
    if let Value::Record(given) = &mut view {
        for (k, d) in &sig.view_defaults {
            given.entry(k.clone()).or_insert_with(|| d.clone());
        }
    }
    let view = match sig.view.coerce(view) {
        Ok(v) => v,
        Err(e) => return fail(StatusCode::BAD_REQUEST, "BadRequest", format!("view: {e}")),
    };

    // keys.map(key => resource.fetch(key, view))
    let mut pb = PlanBuilder::default();
    let mut r = RegionBuilder::new();
    let (key, view_p) = (r.param(0), r.param(1));
    let out = r.read(resource, key, view_p, false);
    let body = pb.region(r, out);
    let mut r = RegionBuilder::new();
    let (keys_p, view_p) = (r.param(0), r.param(1));
    let out = r.map(keys_p, body, &[view_p]);
    let entry = pb.region(r, out);
    execute(&app, "fetch", &name, caller, Arc::new(pb.finish(entry)), vec![keys, view]).await
}

async fn query(State(live): State<Live>, Path(name): Path<String>, h: HeaderMap, Json(body): Json<J>) -> Response {
    let app = current(&live);
    let Some(caller) = caller(&h) else { return fail(StatusCode::UNAUTHORIZED, "Unauthenticated", "no caller identity") };
    let Some(q) = app.queries.get(&name) else { return fail(StatusCode::NOT_FOUND, "NotFound", "no such query") };
    if !q.policy.allows(&caller) {
        log("query", &name, &caller, StatusCode::FORBIDDEN, Instant::now(), None);
        return fail(StatusCode::FORBIDDEN, "Denied", "caller may not run this query");
    }
    let mut args = Vec::new();
    for (p, ty) in &q.params {
        // A missing parameter is null, which only an Option accepts.
        match ty.coerce(body.get(p).map_or(Value::none(), from_json)) {
            Ok(v) => args.push(v),
            Err(e) => return fail(StatusCode::BAD_REQUEST, "BadRequest", format!("parameter `{p}`: {e}")),
        }
    }
    execute(&app, "query", &name, caller, q.plan.clone(), args).await
}

async fn execute(app: &App, kind: &str, name: &str, caller: Caller, plan: Arc<Plan>, args: Vec<Value>) -> Response {
    let start = Instant::now();
    let (result, stats) = run(plan, app.catalog.clone(), caller.clone(), app.limits.clone(), args).await;
    let stats_json = json!({"reads": stats.reads, "keys": stats.keys, "rpcs": stats.rpcs});
    let (status, body) = match result {
        Ok(v) => (StatusCode::OK, json!({"data": to_json(&v), "stats": stats_json})),
        Err(e) => {
            let (status, kind, _, message) = classify(&e);
            (status, json!({"error": {"kind": kind, "message": message}, "stats": stats_json}))
        }
    };
    log(kind, name, &caller, status, start, Some(stats));
    (status, Json(body)).into_response()
}

// ------------------------------------------------------------------------ writes

/// A failure as (HTTP status, kind, gRPC status code, message).
type Failure = (StatusCode, &'static str, u8, String);

/// Run one command: check the caller, shape the argument, call the service once. The
/// log line names the caller and the resource; the argument is never logged.
// ponytail: no idempotency key is passed on to the service and no audit record is kept
// beyond the log line. Both need a decision from the teams that own the commands.
async fn run_command(app: &App, name: &str, caller: &Caller, argument: Value) -> Result<Value, Failure> {
    let (Some(command), Some(declared)) = (app.commands.get(name), app.decls.resources.get(name)) else {
        return Err((StatusCode::NOT_FOUND, "NotFound", 12, "no such command".into()));
    };
    let start = Instant::now();
    let checked = if declared.policy.allows(caller) { Ok(()) } else { Err((StatusCode::FORBIDDEN, "Denied", 7, "caller may not run this command".to_string())) };
    let shaped = checked.and_then(|()| {
        let shaped = Ty::from_decl(&app.decls, &declared.types[0]).and_then(|ty| {
            // A misspelt field must not be dropped silently from a write.
            if let (Ty::Record(known), Value::Record(given)) = (ty.base(), &argument) {
                if let Some(extra) = given.keys().find(|k| !known.contains_key(*k)) {
                    return Err(format!("unknown field `{extra}`"));
                }
            }
            ty.coerce(argument)
        });
        shaped.map_err(|e| (StatusCode::BAD_REQUEST, "BadRequest", 3, e))
    });
    let result = match shaped {
        Ok(argument) => command.execute(argument, caller).await.map_err(|e| (StatusCode::BAD_GATEWAY, "Transport", 14, e)),
        Err(e) => Err(e),
    };
    log("execute", name, caller, result.as_ref().map_or_else(|e| e.0, |_| StatusCode::OK), start, None);
    result
}

async fn execute_http(State(live): State<Live>, Path(name): Path<String>, h: HeaderMap, Json(body): Json<J>) -> Response {
    let app = current(&live);
    let Some(caller) = caller(&h) else { return fail(StatusCode::UNAUTHORIZED, "Unauthenticated", "no caller identity") };
    match run_command(&app, &name, &caller, from_json(&body)).await {
        Ok(v) => Json(json!({"data": to_json(&v)})).into_response(),
        Err((status, kind, _, message)) => fail(status, kind, message),
    }
}

/// One persisted GraphQL operation: `{"variables": {...}}` in, `{"data", "errors"}` out.
/// Only operations published with the catalog can be run; there is no endpoint that
/// takes a document.
async fn gql(State(live): State<Live>, Path(id): Path<String>, h: HeaderMap, Json(body): Json<J>) -> Response {
    let app = current(&live);
    let refuse = |status: StatusCode, kind: &str, message: String| (status, Json(json!({"data": null, "errors": [{"message": message, "extensions": {"kind": kind}}]}))).into_response();
    let Some(caller) = caller(&h) else { return refuse(StatusCode::UNAUTHORIZED, "Unauthenticated", "no caller identity".into()) };
    let Some(operation) = app.operations.get(&id) else { return refuse(StatusCode::NOT_FOUND, "NotFound", "no such operation".into()) };
    if !operation.query.policy.allows(&caller) {
        log("gql", &id, &caller, StatusCode::FORBIDDEN, Instant::now(), None);
        return refuse(StatusCode::FORBIDDEN, "Denied", "caller may not run this operation".into());
    }
    let mut args = match operation.args(body.get("variables").unwrap_or(&J::Null)) {
        Ok(args) => args,
        Err(e) => return refuse(StatusCode::BAD_REQUEST, "BadRequest", e),
    };
    // A mutation: the write first, once; the plan then only selects from its result.
    if let Some(mutation) = &operation.mutation {
        match run_command(&app, &mutation.resource, &caller, mutation.argument(&args)).await {
            Ok(result) => mutation.ran(&mut args, result),
            Err((status, kind, _, message)) => return refuse(status, kind, message),
        }
    }
    let start = Instant::now();
    let (result, stats) = run(operation.query.plan.clone(), app.catalog.clone(), caller.clone(), app.limits.clone(), args).await;
    let response = match result {
        Ok(value) => {
            let (data, errors) = operation.encode(&value);
            let mut body = json!({"data": data, "extensions": {"stats": {"reads": stats.reads, "keys": stats.keys, "rpcs": stats.rpcs}}});
            if !errors.is_empty() {
                body["errors"] = J::Array(errors);
            }
            (StatusCode::OK, Json(body)).into_response()
        }
        Err(e) => {
            let (status, kind, _, message) = classify(&e);
            // The caller must not take this for a write that did not happen.
            let applied = if operation.mutation.is_some() { "the command was applied, but reading its result failed: " } else { "" };
            refuse(status, kind, format!("{applied}{message}"))
        }
    };
    log("gql", &id, &caller, response.status(), start, Some(stats));
    response
}

/// An engine error as (HTTP status, kind, gRPC status code, message).
fn classify(e: &Error) -> (StatusCode, &'static str, u8, String) {
    let (status, kind, grpc) = match e {
        Error::NotFound(_) => (StatusCode::NOT_FOUND, "NotFound", 5),
        Error::Denied(_) => (StatusCode::FORBIDDEN, "Denied", 7),
        Error::Transport(_) => (StatusCode::BAD_GATEWAY, "Transport", 14),
        Error::Deadline => (StatusCode::GATEWAY_TIMEOUT, "Deadline", 4),
        Error::Limit(_) => (StatusCode::UNPROCESSABLE_ENTITY, "Limit", 8),
        Error::Type(_) => (StatusCode::BAD_REQUEST, "Type", 3),
        Error::Internal(_) => (StatusCode::INTERNAL_SERVER_ERROR, "Internal", 13),
    };
    let message = match e {
        Error::NotFound(m) | Error::Denied(m) | Error::Transport(m) | Error::Type(m) | Error::Internal(m) => m.clone(),
        Error::Limit(m) => m.to_string(),
        Error::Deadline => "deadline exceeded".into(),
    };
    (status, kind, grpc, message)
}

// ------------------------------------------------------------------- metrics and limits

/// Upper bounds of the latency histogram, in milliseconds.
const BUCKETS: [u64; 9] = [5, 10, 25, 50, 100, 250, 500, 1000, 2500];

#[derive(Default)]
struct Series {
    count: u64,
    sum_ms: f64,
    buckets: [u64; BUCKETS.len()],
}

/// (kind, name, caller, status) -> what happened. One process serves one etherd, so the
/// counters are process-wide and survive a change of catalog revision.
// ponytail: at most 10,000 series; past that, new label combinations are not counted.
static METRICS: Mutex<BTreeMap<(String, String, String, u16), Series>> = Mutex::new(BTreeMap::new());

fn record(kind: &str, name: &str, caller: &str, status: StatusCode, took: std::time::Duration) {
    let mut metrics = METRICS.lock().unwrap();
    let key = (kind.to_string(), name.to_string(), caller.to_string(), status.as_u16());
    if metrics.len() >= 10_000 && !metrics.contains_key(&key) {
        return;
    }
    let (series, ms) = (metrics.entry(key).or_default(), took.as_secs_f64() * 1000.0);
    series.count += 1;
    series.sum_ms += ms;
    for (bucket, le) in series.buckets.iter_mut().zip(BUCKETS) {
        *bucket += (ms <= le as f64) as u64;
    }
}

/// Prometheus text format: request counts and latency by kind, name, caller and status;
/// cache hits and misses; the revision being served.
async fn metrics(State(live): State<Live>) -> String {
    use std::fmt::Write;
    let app = current(&live);
    let label = |v: &str| v.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n");
    let mut out = String::from("# TYPE ether_requests_total counter\n# TYPE ether_request_duration_ms histogram\n");
    for ((kind, name, caller, status), s) in METRICS.lock().unwrap().iter() {
        let labels = format!("kind=\"{}\",name=\"{}\",caller=\"{}\",status=\"{status}\"", label(kind), label(name), label(caller));
        writeln!(out, "ether_requests_total{{{labels}}} {}", s.count).unwrap();
        for (bucket, le) in s.buckets.iter().zip(BUCKETS) {
            writeln!(out, "ether_request_duration_ms_bucket{{{labels},le=\"{le}\"}} {bucket}").unwrap();
        }
        writeln!(out, "ether_request_duration_ms_bucket{{{labels},le=\"+Inf\"}} {}", s.count).unwrap();
        writeln!(out, "ether_request_duration_ms_sum{{{labels}}} {}\nether_request_duration_ms_count{{{labels}}} {}", s.sum_ms, s.count).unwrap();
    }
    out += "# TYPE ether_cache_hits_total counter\n# TYPE ether_cache_misses_total counter\n";
    for (name, cache) in &app.caches {
        let (hits, misses) = (cache.hits.load(Ordering::Relaxed), cache.misses.load(Ordering::Relaxed));
        writeln!(out, "ether_cache_hits_total{{resource=\"{0}\"}} {hits}\nether_cache_misses_total{{resource=\"{0}\"}} {misses}", label(name)).unwrap();
    }
    writeln!(out, "# TYPE ether_catalog_revision gauge\nether_catalog_revision {}", app.revision.unwrap_or(0)).unwrap();
    out
}

/// Limit each calling service to `per_second` data requests a second, with bursts of up to
/// one second's worth. Over the limit: HTTP 429, or gRPC RESOURCE_EXHAUSTED.
// ponytail: counted inside this process, so the real limit is `per_second` times the
// number of etherd instances, and it is the same for every caller. Make it per caller, or
// move it to the gateway, when one caller needs a different number.
pub fn rate_limited(router: Router, per_second: f64) -> Router {
    assert!(per_second > 0.0, "the rate limit must be positive");
    // caller -> (tokens left, when they were last topped up)
    let buckets: Arc<Mutex<BTreeMap<String, (f64, Instant)>>> = Arc::default();
    router.layer(axum::middleware::from_fn(move |request: axum::extract::Request, next: axum::middleware::Next| {
        let buckets = buckets.clone();
        async move {
            let h = request.headers();
            let caller = h.get("x-ether-caller").and_then(|v| v.to_str().ok()).map(str::trim).filter(|c| !c.is_empty());
            // Status, catalog and metrics pages are GETs; a request with no caller is
            // refused by the handler.
            let (Some(caller), true) = (caller, request.method() == axum::http::Method::POST) else { return next.run(request).await };
            let allowed = {
                let (mut buckets, now) = (buckets.lock().unwrap(), Instant::now());
                if buckets.len() >= 10_000 && !buckets.contains_key(caller) {
                    buckets.clear(); // far more caller names than services: start over
                }
                let (tokens, at) = buckets.entry(caller.to_string()).or_insert((per_second.max(1.0), now));
                *tokens = (*tokens + now.duration_since(*at).as_secs_f64() * per_second).min(per_second.max(1.0));
                *at = now;
                let allowed = *tokens >= 1.0;
                *tokens -= allowed as u8 as f64;
                allowed
            };
            if allowed {
                return next.run(request).await;
            }
            record("limited", "", caller, StatusCode::TOO_MANY_REQUESTS, Default::default());
            if h.get("content-type").and_then(|v| v.to_str().ok()).is_some_and(|t| t.starts_with("application/grpc")) {
                grpc_status(8, "rate limit exceeded")
            } else {
                fail(StatusCode::TOO_MANY_REQUESTS, "RateLimited", "rate limit exceeded")
            }
        }
    }))
}

// ---------------------------------------------------------------------- catalog browser

pub fn show_type(t: &decl::Type) -> String {
    match t {
        decl::Type::Name(n, args) if args.is_empty() => n.clone(),
        decl::Type::Name(n, args) => format!("{n}[{}]", args.iter().map(show_type).collect::<Vec<_>>().join(", ")),
        decl::Type::Record(fields) => format!("{{ {} }}", fields.iter().map(|f| format!("{}: {}", f.name, show_type(&f.ty))).collect::<Vec<_>>().join(", ")),
        decl::Type::Distinct(base) => format!("distinct {}", show_type(base)),
    }
}

fn show_policy(p: &Policy) -> String {
    let list = |ps: &[Policy]| ps.iter().map(show_policy).collect::<Vec<_>>().join(", ");
    match p {
        Policy::AllowAll => "allowAll".into(),
        Policy::Service(s) => format!("service({s:?})"),
        Policy::Has(a) => format!("has({a:?})"),
        Policy::AnyOf(ps) => format!("anyOf({})", list(ps)),
        Policy::AllOf(ps) => format!("allOf({})", list(ps)),
    }
}

/// What the catalog holds and who owns it: every resource, query and type being served.
/// This is what the page at `/catalog` shows.
// ponytail: open to anyone who can reach etherd, like /v1/status. It shows names, owners,
// types and policies, never data. Put it behind the gateway's own login if that is too much.
async fn catalog_json(State(live): State<Live>) -> Json<J> {
    let app = current(&live);
    let d = &app.decls;
    let resources: Vec<J> = d
        .resources
        .iter()
        .map(|(name, r)| {
            let setting = |k: &str| match r.settings.get(k) {
                Some(Value::Str(s)) => J::String(s.clone()),
                _ => J::Null,
            };
            let types: Vec<String> = r.types.iter().map(show_type).collect();
            json!({
                "name": name, "operation": format!("{:?}", r.op), "types": types, "backing": r.backing,
                "service": setting("service"), "owner": setting("owner"), "contact": setting("contact"),
                "lifecycle": setting("lifecycle"), "description": setting("description"), "policy": show_policy(&r.policy),
                "http": match r.op {
                    decl::Operation::Fetch => Some(format!("POST /v1/fetch/{name}")),
                    decl::Operation::Execute => Some(format!("POST /v1/execute/{name}")),
                    decl::Operation::List | decl::Operation::Scan => None,
                },
                "grpc": (r.op == decl::Operation::Execute).then(|| ether_gen::command_rpc(name).0),
                "idempotent": r.settings.get("idempotent").map(|v| *v == Value::Bool(true)),
            })
        })
        .collect();
    let queries: Vec<J> = d
        .queries
        .iter()
        .map(|(name, q)| {
            let params: Vec<J> = q.params.iter().map(|(p, t)| json!({"name": p, "type": show_type(t)})).collect();
            json!({
                "name": name, "params": params, "result": show_type(&q.result), "policy": show_policy(&q.policy),
                "http": format!("POST /v1/query/{name}"), "grpc": ether_gen::rpc(name).0,
            })
        })
        .collect();
    let types: Vec<J> = d.types.iter().map(|(name, t)| json!({"name": name, "definition": show_type(t)})).collect();
    let operations: Vec<&String> = app.operations.keys().collect();
    Json(json!({"revision": app.revision, "resources": resources, "queries": queries, "types": types, "operations": operations}))
}

// ------------------------------------------------------------------------- gRPC

/// A gRPC reply that carries only a status. `message` is percent-encoded as gRPC requires.
fn grpc_status(code: u8, message: &str) -> Response {
    let encoded: String = message.bytes().map(|b| if (0x20..0x7f).contains(&b) && b != b'%' { (b as char).to_string() } else { format!("%{b:02X}") }).collect();
    ([("content-type", "application/grpc".to_string()), ("grpc-status", code.to_string()), ("grpc-message", encoded)], ()).into_response()
}

/// A successful reply: one length-prefixed message, then the status in the trailers.
fn grpc_reply(message: Vec<u8>) -> Response {
    let mut frame = vec![0];
    frame.extend((message.len() as u32).to_be_bytes());
    frame.extend(message);
    let trailers = HeaderMap::from_iter([(HeaderName::from_static("grpc-status"), HeaderValue::from_static("0"))]);
    let body = Full::new(Bytes::from(frame)).with_trailers(async move { Some(Ok(trailers)) });
    ([("content-type", "application/grpc")], Body::new(body)).into_response()
}

/// One unary call: a query or a command, with the request and response messages of the generated proto.
// ponytail: no compression, no deadline from `grpc-timeout` (the engine's own limit
// applies), no reflection service, and stats are only in the log.
async fn grpc(State(live): State<Live>, Path((service, method)): Path<(String, String)>, h: HeaderMap, body: Bytes) -> Response {
    let app = current(&live);
    if !h.get("content-type").and_then(|v| v.to_str().ok()).is_some_and(|t| t.starts_with("application/grpc")) {
        return StatusCode::NOT_FOUND.into_response();
    }
    let Some(m) = app.rpcs.get(&format!("/{service}/{method}")) else { return grpc_status(12, "no such method") };
    let Some(caller) = caller(&h) else { return grpc_status(16, "no caller identity") };
    // One length-prefixed message: a compression flag, four bytes of length, the message.
    let message = match body.as_ref() {
        [0, a, b, c, d, rest @ ..] if u32::from_be_bytes([*a, *b, *c, *d]) as usize == rest.len() => rest,
        [1, ..] => return grpc_status(12, "compressed messages are not supported"),
        _ => return grpc_status(3, "malformed gRPC message"),
    };
    if m.command {
        // The request message has the fields of the argument record.
        let declared = &app.decls.resources[&m.query];
        let argument = ether_grpc::decode(&m.input, message).and_then(|request| wire::from_wire(&app.decls, &declared.types[0], request, false));
        let result = match argument {
            Ok(argument) => run_command(&app, &m.query, &caller, argument).await,
            Err(e) => Err((StatusCode::BAD_REQUEST, "BadRequest", 3, e)),
        };
        let encoded = result.and_then(|v| {
            let reply = Value::Record([("data".to_string(), wire::to_wire(&app.decls, &declared.types[1], v, true))].into());
            ether_grpc::encode(&m.output, &reply).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, "Internal", 13, e))
        });
        return match encoded {
            Ok(message) => grpc_reply(message),
            Err((_, _, code, message)) => grpc_status(code, &message),
        };
    }
    let (q, decl) = (&app.queries[&m.query], &app.decls.queries[&m.query]);
    if !q.policy.allows(&caller) {
        log("grpc", &m.query, &caller, StatusCode::FORBIDDEN, Instant::now(), None);
        return grpc_status(7, "caller may not run this query");
    }
    let args = ether_grpc::decode(&m.input, message).and_then(|request| {
        let Value::Record(mut given) = request else { return Err("request is not a message".into()) };
        let arg = |((p, ty), (_, declared)): (&(String, Ty), &(String, decl::Type))| {
            let v = given.remove(p).unwrap_or(Value::none());
            wire::from_wire(&app.decls, declared, v, true).and_then(|v| ty.coerce(v)).map_err(|e| format!("parameter `{p}`: {e}"))
        };
        q.params.iter().zip(&decl.params).map(arg).collect::<R<Vec<_>>>()
    });
    let args = match args {
        Ok(args) => args,
        Err(e) => return grpc_status(3, &e),
    };

    let start = Instant::now();
    let (result, stats) = run(q.plan.clone(), app.catalog.clone(), caller.clone(), app.limits.clone(), args).await;
    let encoded = result.map_err(|e| classify(&e)).and_then(|v| {
        let data = wire::to_wire(&app.decls, &decl.result, v, true);
        let reply = Value::Record([("data".to_string(), data)].into());
        ether_grpc::encode(&m.output, &reply).map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, "Internal", 13, e))
    });
    match encoded {
        Ok(message) => {
            log("grpc", &m.query, &caller, StatusCode::OK, start, Some(stats));
            grpc_reply(message)
        }
        Err((status, _, code, message)) => {
            log("grpc", &m.query, &caller, status, start, Some(stats));
            grpc_status(code, &message)
        }
    }
}

/// One line per request. Keys and payloads are never logged.
// ponytail: stderr line, no spans. Move to OpenTelemetry when there is a collector to send to.
fn log(kind: &str, name: &str, caller: &Caller, status: StatusCode, start: Instant, stats: Option<Stats>) {
    record(kind, name, &caller.service, status, start.elapsed());
    let s = stats.unwrap_or_default();
    eprintln!(
        "etherd {kind}={name:?} caller={:?} status={} ms={} reads={} keys={} rpcs={}",
        caller.service,
        status.as_u16(),
        start.elapsed().as_millis(),
        s.reads,
        s.keys,
        s.rpcs
    );
}

// ponytail: JSON numbers. An Int64 above 2^53 is exact here but not in a JavaScript client;
// decide on string-encoded IDs when the HTTP interface is generated from types (Phase 5).
fn from_json(j: &J) -> Value {
    match j {
        J::Null => Value::none(),
        J::Bool(b) => Value::Bool(*b),
        J::Number(n) => n.as_i64().map_or_else(|| Value::from(n.as_f64().unwrap_or(f64::NAN)), Value::Int),
        J::String(s) => Value::Str(s.clone()),
        J::Array(a) => Value::Seq(a.iter().map(from_json).collect()),
        J::Object(o) => Value::Record(o.iter().map(|(k, v)| (k.clone(), from_json(v))).collect()),
    }
}

fn to_json(v: &Value) -> J {
    match v {
        Value::Unit | Value::Opt(None) => J::Null,
        Value::Opt(Some(v)) => to_json(v),
        Value::Bool(b) => J::Bool(*b),
        Value::Int(n) => json!(n),
        Value::Float(f) => json!(f.0), // NaN and infinities become null
        Value::Str(s) => J::String(s.clone()),
        Value::Seq(a) => J::Array(a.iter().map(to_json).collect()),
        Value::Record(m) => J::Object(m.iter().map(|(k, v)| (k.clone(), to_json(v))).collect()),
    }
}
