//! The registry: the one place that decides which catalog is live.
//!
//! A team publishes its namespace (declaration files plus the IDL files they refer to).
//! The registry puts it together with every other namespace, runs the same checks etherd
//! runs when it loads a catalog, refuses changes that break existing callers, and stores
//! the result as a new immutable revision. etherd instances poll for the active revision.
//!
//!   POST /v1/namespaces/{ns}/check     {"files": {path: content}}            -> {"ok", "errors"}
//!   POST /v1/namespaces/{ns}/publish   {"files", "note", "allow_breaking"}   -> {"revision"}
//!   GET  /v1/active[?after=N]          -> {"revision", "catalog"} or 204 if N is still active
//!   GET  /v1/revisions                 -> newest first
//!   POST /v1/rollback                  {"revision": N}
//!   GET  /v1/gen/{kind}                openapi | thrift | proto | graphql for the active revision -> {"revision", "files"}
//!
//! Every request needs `Authorization: Bearer <token>`.
// ponytail: one shared token, and `x-ether-publisher` is recorded as given. Add per-team
// credentials and namespace ownership when more than one team publishes.

use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use ether_catalog::decl::{Decls, Operation};
use ether_catalog::ty::Ty;
use etherd::{check_name, check_path, materialize, read_catalog, validate, Snapshot, NUMBERS};
use serde_json::{json, Value as J};
use sqlx::postgres::{PgPool, PgPoolOptions};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

const MAX_FILES: usize = 200;
const MAX_FILE_BYTES: usize = 1 << 20;

// ------------------------------------------------------------------ validation

/// A directory under the system temp dir, removed when dropped.
struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Scratch {
        static N: AtomicUsize = AtomicUsize::new(0);
        let name = format!("ether-registry-{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed));
        Scratch(std::env::temp_dir().join(name))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The catalog that results from publishing `files` as namespace `ns` on top of `old`, or
/// every reason it is refused. Publishing no files removes the namespace.
pub fn evaluate(old: &Snapshot, ns: &str, files: BTreeMap<String, String>, allow_breaking: bool) -> Result<Snapshot, Vec<String>> {
    let one = |e: String| vec![e];
    check_name(ns).map_err(one)?;
    if files.len() > MAX_FILES {
        return Err(one(format!("too many files: {} (limit {MAX_FILES})", files.len())));
    }
    for (path, content) in &files {
        check_path(path).map_err(one)?;
        if content.len() > MAX_FILE_BYTES {
            return Err(one(format!("{path} is larger than {MAX_FILE_BYTES} bytes")));
        }
    }
    let mut new = old.clone();
    if files.is_empty() {
        new.remove(ns);
    } else {
        new.insert(ns.to_string(), files);
    }

    // The whole catalog must load, not just this namespace: a change here can break a
    // query that another team published.
    let scratch = Scratch::new();
    let dir = scratch.0.join("new");
    materialize(&new, &dir).map_err(one)?;
    let sources = validate(&dir).map_err(one)?;
    let own = dir.join(ns);
    for (_, declared) in sources.decls.namespaces.iter().enumerate().filter(|(i, _)| sources.dirs[*i] == own) {
        if let Some(other) = declared.iter().find(|n| *n != ns && !n.starts_with(&format!("{ns}."))) {
            let shown = if other.is_empty() { "no namespace".to_string() } else { format!("namespace {other}") };
            return Err(one(format!("files published as {ns} may only declare namespace {ns}, found {shown}")));
        }
    }

    // Field numbers of the generated messages: every field keeps the number it had, new
    // fields get new ones. Stored with the revision, under the empty namespace.
    let numbers = ether_gen::assign(&sources.decls, &sources.numbers).map_err(one)?;
    new.insert(String::new(), [(NUMBERS.to_string(), serde_json::to_string(&numbers).unwrap())].into());

    if !allow_breaking && !old.is_empty() {
        let dir = scratch.0.join("old");
        materialize(old, &dir).map_err(one)?;
        let before = read_catalog(&dir).map_err(|e| one(format!("the active revision no longer parses: {e}")))?;
        let problems = breaking(&before.decls, &sources.decls);
        if !problems.is_empty() {
            return Err(problems);
        }
    }
    Ok(new)
}

/// Changes between two valid catalogs that would break a caller of the HTTP interface:
/// something it calls is gone, wants more input, or returns less.
// ponytail: views and policies are not compared. Usage-based checks (only refuse what a
// caller actually uses) need traffic data and come later.
pub fn breaking(old: &Decls, new: &Decls) -> Vec<String> {
    let mut out = Vec::new();
    // IDs are compared by what they carry on the wire, so renaming an ID type is not breaking.
    let ty = |d: &Decls, t| Ty::from_decl(d, t).map(|t| t.base()).ok();
    for (name, q) in &old.queries {
        let Some(n) = new.queries.get(name) else {
            out.push(format!("query {name} was removed"));
            continue;
        };
        for (p, t) in &q.params {
            match n.params.iter().find(|(np, _)| np == p) {
                None => out.push(format!("query {name}: parameter {p} was removed")),
                Some((_, nt)) => {
                    if let (Some(was), Some(now)) = (ty(old, t), ty(new, nt)) {
                        // An argument is wrapped into an Option on arrival, so making a
                        // parameter optional accepts everything it accepted before.
                        let inner = match &now {
                            Ty::Opt(t) => (**t).clone(),
                            t => t.clone(),
                        };
                        if !now.accepts(&was) && !inner.accepts(&was) {
                            out.push(format!("query {name}: parameter {p} changed from {was} to {now}"));
                        }
                    }
                }
            }
        }
        for (p, t) in n.params.iter().filter(|(p, _)| !q.params.iter().any(|(op, _)| op == p)) {
            if !matches!(ty(new, t), Some(Ty::Opt(_))) {
                out.push(format!("query {name}: new parameter {p} is required; make it an Option"));
            }
        }
        if let (Some(was), Some(now)) = (ty(old, &q.result), ty(new, &n.result)) {
            if !was.accepts(&now) {
                out.push(format!("query {name}: result changed from {was} to {now}"));
            }
        }
    }
    for (name, r) in old.resources.iter().filter(|(_, r)| r.op == Operation::Fetch) {
        let Some(n) = new.resources.get(name).filter(|n| n.op == Operation::Fetch) else {
            out.push(format!("resource {name} was removed"));
            continue;
        };
        if let (Some(was), Some(now)) = (ty(old, &r.types[0]), ty(new, &n.types[0])) {
            if !now.accepts(&was) {
                out.push(format!("resource {name}: key changed from {was} to {now}"));
            }
        }
        if let (Some(was), Some(now)) = (ty(old, &r.types[2]), ty(new, &n.types[2])) {
            if !was.accepts(&now) {
                out.push(format!("resource {name}: value changed from {was} to {now}"));
            }
        }
    }
    for (name, r) in old.resources.iter().filter(|(_, r)| r.op == Operation::Execute) {
        let Some(n) = new.resources.get(name).filter(|n| n.op == Operation::Execute) else {
            out.push(format!("command {name} was removed"));
            continue;
        };
        if let (Some(was), Some(now)) = (ty(old, &r.types[0]), ty(new, &n.types[0])) {
            // An unknown argument field is refused at run time, so a field cannot go away.
            let dropped = match (was.base(), now.base()) {
                (Ty::Record(a), Ty::Record(b)) => a.keys().any(|k| !b.contains_key(k)),
                _ => false,
            };
            if dropped || !now.accepts(&was) {
                out.push(format!("command {name}: argument changed from {was} to {now}"));
            }
        }
        if let (Some(was), Some(now)) = (ty(old, &r.types[1]), ty(new, &n.types[1])) {
            if !was.accepts(&now) {
                out.push(format!("command {name}: result changed from {was} to {now}"));
            }
        }
        // A client that retries on the strength of `idempotent = true` must not find
        // that withdrawn without anyone saying so.
        let flag = |d: &ether_catalog::decl::ResourceDecl| d.settings.get("idempotent") == Some(&ether_core::Value::Bool(true));
        if flag(r) && !flag(n) {
            out.push(format!("command {name} is no longer idempotent"));
        }
    }
    out
}

// --------------------------------------------------------------------- storage

type Db<T> = Result<T, sqlx::Error>;

/// Connect and create the tables if they are not there.
// ponytail: each revision stores the whole catalog as one JSON text. Store namespaces
// separately and share them between revisions if catalogs grow past a few megabytes.
pub async fn connect(database_url: &str) -> Db<PgPool> {
    let pool = PgPoolOptions::new().max_connections(5).connect(database_url).await?;
    let ddl = [
        "CREATE TABLE IF NOT EXISTS revisions (
            id BIGSERIAL PRIMARY KEY,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            publisher TEXT NOT NULL,
            namespace TEXT NOT NULL,
            note TEXT NOT NULL,
            catalog TEXT NOT NULL)",
        // One row: which revision is live. Publishers lock it, so publishes are serialized.
        "CREATE TABLE IF NOT EXISTS active (
            id BOOLEAN PRIMARY KEY DEFAULT true CHECK (id),
            revision BIGINT REFERENCES revisions(id))",
        "INSERT INTO active (id, revision) VALUES (true, NULL) ON CONFLICT DO NOTHING",
    ];
    for statement in ddl {
        sqlx::query(statement).execute(&pool).await?;
    }
    Ok(pool)
}

async fn snapshot_of<'e>(db: impl sqlx::PgExecutor<'e>, revision: Option<i64>) -> Db<Snapshot> {
    let Some(id) = revision else { return Ok(Snapshot::new()) };
    let text: String = sqlx::query_scalar("SELECT catalog FROM revisions WHERE id = $1").bind(id).fetch_one(db).await?;
    serde_json::from_str(&text).map_err(|e| sqlx::Error::Decode(Box::new(e)))
}

// ------------------------------------------------------------------------ HTTP

struct Registry {
    pool: PgPool,
    token: String,
}

pub fn router(pool: PgPool, token: String) -> Router {
    assert!(!token.is_empty(), "the registry token must not be empty");
    Router::new()
        .route("/v1/namespaces/{ns}/check", post(check))
        .route("/v1/namespaces/{ns}/publish", post(publish))
        .route("/v1/active", get(active))
        .route("/v1/revisions", get(revisions))
        .route("/v1/rollback", post(rollback))
        .route("/v1/gen/{kind}", get(generate))
        .layer(DefaultBodyLimit::max(16 << 20))
        .with_state(Arc::new(Registry { pool, token }))
}

type Reply = Result<Response, Response>;

fn error(status: StatusCode, errors: Vec<String>) -> Response {
    (status, Json(json!({"ok": false, "errors": errors}))).into_response()
}
fn internal(e: impl std::fmt::Display) -> Response {
    eprintln!("ether-registry: {e}");
    error(StatusCode::INTERNAL_SERVER_ERROR, vec!["internal error".into()])
}

impl Registry {
    fn authorize(&self, h: &HeaderMap) -> Result<(), Response> {
        let given = h.get("authorization").and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Bearer ")).unwrap_or("");
        // Compare without stopping at the first difference.
        let same = given.len() == self.token.len() && given.bytes().zip(self.token.bytes()).fold(0, |acc, (a, b)| acc | (a ^ b)) == 0;
        if same {
            Ok(())
        } else {
            Err(error(StatusCode::UNAUTHORIZED, vec!["missing or wrong registry token".into()]))
        }
    }
}

fn files_of(body: &J) -> Result<BTreeMap<String, String>, Response> {
    serde_json::from_value(body["files"].clone()).map_err(|_| error(StatusCode::BAD_REQUEST, vec!["`files` must map paths to file contents".into()]))
}

/// Validation reads and writes files and compiles protobuf, so it runs off the async threads.
async fn evaluate_blocking(old: Snapshot, ns: String, files: BTreeMap<String, String>, allow_breaking: bool) -> Result<Result<Snapshot, Vec<String>>, Response> {
    tokio::task::spawn_blocking(move || evaluate(&old, &ns, files, allow_breaking)).await.map_err(internal)
}

async fn check(State(r): State<Arc<Registry>>, Path(ns): Path<String>, h: HeaderMap, Json(body): Json<J>) -> Reply {
    r.authorize(&h)?;
    let files = files_of(&body)?;
    let current: Option<i64> = sqlx::query_scalar("SELECT revision FROM active").fetch_one(&r.pool).await.map_err(internal)?;
    let old = snapshot_of(&r.pool, current).await.map_err(internal)?;
    let errors = evaluate_blocking(old, ns, files, body["allow_breaking"] == true).await?.err().unwrap_or_default();
    Ok(Json(json!({"ok": errors.is_empty(), "errors": errors, "against": current})).into_response())
}

async fn publish(State(r): State<Arc<Registry>>, Path(ns): Path<String>, h: HeaderMap, Json(body): Json<J>) -> Reply {
    r.authorize(&h)?;
    let files = files_of(&body)?;
    let publisher = h.get("x-ether-publisher").and_then(|v| v.to_str().ok()).unwrap_or("unknown").to_string();
    let note = body["note"].as_str().unwrap_or("").to_string();

    let mut tx = r.pool.begin().await.map_err(internal)?;
    // The lock makes concurrent publishes take turns, each validated against the other's result.
    let current: Option<i64> = sqlx::query_scalar("SELECT revision FROM active FOR UPDATE").fetch_one(&mut *tx).await.map_err(internal)?;
    let mut old = snapshot_of(&mut *tx, current).await.map_err(internal)?;
    // Numbers continue from the newest revision, not the active one: after a rollback, a
    // number used by a later revision must not be handed to a different field.
    let newest: Option<i64> = sqlx::query_scalar("SELECT max(id) FROM revisions").fetch_one(&mut *tx).await.map_err(internal)?;
    if newest != current {
        if let Some(numbers) = snapshot_of(&mut *tx, newest).await.map_err(internal)?.remove("") {
            old.insert(String::new(), numbers);
        }
    }
    let new = match evaluate_blocking(old.clone(), ns.clone(), files, body["allow_breaking"] == true).await? {
        Ok(new) => new,
        Err(errors) => return Err(error(StatusCode::UNPROCESSABLE_ENTITY, errors)),
    };
    if new == old {
        return Ok(Json(json!({"ok": true, "revision": current, "unchanged": true})).into_response());
    }
    let catalog = serde_json::to_string(&new).map_err(internal)?;
    let id: i64 = sqlx::query_scalar("INSERT INTO revisions (publisher, namespace, note, catalog) VALUES ($1, $2, $3, $4) RETURNING id")
        .bind(&publisher)
        .bind(&ns)
        .bind(&note)
        .bind(&catalog)
        .fetch_one(&mut *tx)
        .await
        .map_err(internal)?;
    sqlx::query("UPDATE active SET revision = $1").bind(id).execute(&mut *tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    eprintln!("ether-registry: revision {id} published by {publisher:?}: namespace {ns}");
    Ok(Json(json!({"ok": true, "revision": id})).into_response())
}

async fn active(State(r): State<Arc<Registry>>, Query(q): Query<BTreeMap<String, String>>, h: HeaderMap) -> Reply {
    r.authorize(&h)?;
    let current: Option<i64> = sqlx::query_scalar("SELECT revision FROM active").fetch_one(&r.pool).await.map_err(internal)?;
    let after = q.get("after").and_then(|a| a.parse::<i64>().ok());
    match current {
        Some(id) if Some(id) != after => {
            let catalog = snapshot_of(&r.pool, current).await.map_err(internal)?;
            Ok(Json(json!({"revision": id, "catalog": catalog})).into_response())
        }
        _ => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}

async fn revisions(State(r): State<Arc<Registry>>, h: HeaderMap) -> Reply {
    r.authorize(&h)?;
    let current: Option<i64> = sqlx::query_scalar("SELECT revision FROM active").fetch_one(&r.pool).await.map_err(internal)?;
    let rows: Vec<(i64, String, String, String, String)> =
        sqlx::query_as("SELECT id, created_at::text, publisher, namespace, note FROM revisions ORDER BY id DESC LIMIT 100").fetch_all(&r.pool).await.map_err(internal)?;
    let list: Vec<J> = rows
        .into_iter()
        .map(|(id, at, publisher, namespace, note)| json!({"revision": id, "created_at": at, "publisher": publisher, "namespace": namespace, "note": note, "active": Some(id) == current}))
        .collect();
    Ok(Json(json!({"revisions": list})).into_response())
}

/// Make an earlier revision live again. It was valid when published and revisions never
/// change, so nothing is re-checked.
async fn rollback(State(r): State<Arc<Registry>>, h: HeaderMap, Json(body): Json<J>) -> Reply {
    r.authorize(&h)?;
    let Some(id) = body["revision"].as_i64() else { return Err(error(StatusCode::BAD_REQUEST, vec!["`revision` must be a number".into()])) };
    let mut tx = r.pool.begin().await.map_err(internal)?;
    let _: Option<i64> = sqlx::query_scalar("SELECT revision FROM active FOR UPDATE").fetch_one(&mut *tx).await.map_err(internal)?;
    let exists: Option<i64> = sqlx::query_scalar("SELECT id FROM revisions WHERE id = $1").bind(id).fetch_optional(&mut *tx).await.map_err(internal)?;
    if exists.is_none() {
        return Err(error(StatusCode::NOT_FOUND, vec![format!("no revision {id}")]));
    }
    sqlx::query("UPDATE active SET revision = $1").bind(id).execute(&mut *tx).await.map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    eprintln!("ether-registry: rolled back to revision {id}");
    Ok(Json(json!({"ok": true, "revision": id})).into_response())
}

/// Interface files generated from the active revision.
// ponytail: regenerated on every request. Store them with the revision if this gets slow.
async fn generate(State(r): State<Arc<Registry>>, Path(kind): Path<String>, h: HeaderMap) -> Reply {
    r.authorize(&h)?;
    let current: Option<i64> = sqlx::query_scalar("SELECT revision FROM active").fetch_one(&r.pool).await.map_err(internal)?;
    let Some(revision) = current else { return Err(error(StatusCode::NOT_FOUND, vec!["nothing is published yet".into()])) };
    let snapshot = snapshot_of(&r.pool, current).await.map_err(internal)?;
    let files = tokio::task::spawn_blocking(move || {
        let scratch = Scratch::new();
        materialize(&snapshot, &scratch.0)?;
        let sources = read_catalog(&scratch.0)?;
        if kind == "graphql" {
            return Ok([("schema.graphql".to_string(), ether_gql::schema(&sources.decls)?)].into());
        }
        ether_gen::generate(&kind, &sources.decls, &ether_gen::assign(&sources.decls, &sources.numbers)?)
    })
    .await
    .map_err(internal)?;
    match files {
        Ok(files) => Ok(Json(json!({"ok": true, "revision": revision, "files": files})).into_response()),
        Err(e) => Err(error(StatusCode::UNPROCESSABLE_ENTITY, vec![e])),
    }
}
