//! ether check   <dir> --namespace NS [--allow-breaking]     would this publish be accepted?
//! ether publish <dir> --namespace NS [--note TEXT] [--allow-breaking]
//! ether revisions                                           history, newest first
//! ether rollback <revision>
//! ether gen (openapi|thrift|proto|graphql) [--out DIR]           interface files for the active revision
//! ether lsp [--catalog DIR]                                language server on stdin/stdout; needs no registry
//!
//! <dir> holds the namespace's .ether files, the .thrift/.proto files they refer to, and
//! any .graphql operations to persist (run as POST /v1/gql/<namespace>.<OperationName>).
//! The registry is --registry URL or ETHER_REGISTRY_URL; the token is ETHER_REGISTRY_TOKEN.

mod lsp;

use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::Path;

const USAGE: &str = "usage: ether (check|publish) <dir> --namespace NS [--note TEXT] [--allow-breaking] | ether revisions | ether rollback <revision> | ether gen (openapi|thrift|proto|graphql) [--out DIR] | ether lsp [--catalog DIR]   [--registry URL]";

#[tokio::main(flavor = "current_thread")]
async fn main() {
    match run().await {
        Ok(true) => {}
        Ok(false) => std::process::exit(1),
        Err(e) => {
            eprintln!("ether: {e}");
            std::process::exit(2);
        }
    }
}

/// Every catalog file under `dir`, by path relative to it.
fn collect(dir: &Path, base: &Path, out: &mut BTreeMap<String, String>) -> Result<(), String> {
    let io = |e: std::io::Error| format!("{}: {e}", dir.display());
    for entry in std::fs::read_dir(dir).map_err(io)? {
        let path = entry.map_err(io)?.path();
        if path.is_dir() {
            collect(&path, base, out)?;
        } else if path.extension().and_then(|e| e.to_str()).is_some_and(|e| ["ether", "thrift", "proto", "graphql"].contains(&e)) {
            let relative = path.strip_prefix(base).unwrap().to_string_lossy().replace('\\', "/");
            out.insert(relative, std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?);
        }
    }
    Ok(())
}

/// Ok(true) when the registry accepted, Ok(false) when it refused.
async fn run() -> Result<bool, String> {
    let mut first = std::env::args().skip(1);
    if first.next().as_deref() == Some("lsp") {
        let catalog = match (first.next().as_deref(), first.next()) {
            (None, _) => None,
            (Some("--catalog"), Some(dir)) => Some(dir.into()),
            _ => return Err("usage: ether lsp [--catalog DIR]".into()),
        };
        lsp::serve(std::io::stdin().lock(), std::io::stdout().lock(), catalog).map_err(|e| e.to_string())?;
        return Ok(true);
    }
    let (mut positional, mut namespace, mut note, mut allow_breaking) = (Vec::new(), None, String::new(), false);
    let mut out = ".".to_string();
    let mut registry = std::env::var("ETHER_REGISTRY_URL").ok();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or(USAGE);
        match a.as_str() {
            "--namespace" => namespace = Some(value()?),
            "--note" => note = value()?,
            "--out" => out = value()?,
            "--registry" => registry = Some(value()?),
            "--allow-breaking" => allow_breaking = true,
            _ if a.starts_with('-') => return Err(USAGE.into()),
            _ => positional.push(a),
        }
    }
    let registry = registry.filter(|r| !r.is_empty()).ok_or("no registry: pass --registry URL or set ETHER_REGISTRY_URL")?;
    let registry = registry.trim_end_matches('/');
    let token = std::env::var("ETHER_REGISTRY_TOKEN").ok().filter(|t| !t.is_empty()).ok_or("ETHER_REGISTRY_TOKEN is not set")?;
    let publisher = std::env::var("USER").unwrap_or_else(|_| "unknown".into());
    let http = reqwest::Client::new();
    let send = |request: reqwest::RequestBuilder| async {
        let response = request.bearer_auth(&token).header("x-ether-publisher", &publisher).send().await.map_err(|e| format!("{registry}: {e}"))?;
        let status = response.status();
        let body: Value = response.json().await.map_err(|e| format!("{registry}: HTTP {status}: {e}"))?;
        Ok::<_, String>((status, body))
    };
    let refused = |body: &Value| {
        for e in body["errors"].as_array().into_iter().flatten() {
            eprintln!("  {}", e.as_str().unwrap_or("?"));
        }
        Ok(false)
    };

    match positional.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
        [command @ ("check" | "publish"), dir] => {
            let namespace = namespace.ok_or(USAGE)?;
            let mut files = BTreeMap::new();
            collect(dir.as_ref(), dir.as_ref(), &mut files)?;
            if files.is_empty() {
                return Err(format!("{dir}: no .ether, .thrift, .proto or .graphql files"));
            }
            let body = json!({"files": files, "note": note, "allow_breaking": allow_breaking});
            let (_, reply) = send(http.post(format!("{registry}/v1/namespaces/{namespace}/{command}")).json(&body)).await?;
            if reply["ok"] != true {
                eprintln!("{namespace}: refused");
                return refused(&reply);
            }
            match (*command, reply["unchanged"] == true) {
                ("check", _) => println!("{namespace}: ok ({} files)", files.len()),
                (_, true) => println!("{namespace}: unchanged, revision {} stays active", reply["revision"]),
                _ => println!("{namespace}: published as revision {}", reply["revision"]),
            }
            Ok(true)
        }
        ["revisions"] => {
            let (_, reply) = send(http.get(format!("{registry}/v1/revisions"))).await?;
            for r in reply["revisions"].as_array().ok_or("unexpected reply")? {
                let text = |k: &str| r[k].as_str().unwrap_or("").to_string();
                let mark = if r["active"] == true { "*" } else { " " };
                println!("{mark} {:>5}  {}  {:<16} {:<16} {}", r["revision"], text("created_at"), text("namespace"), text("publisher"), text("note"));
            }
            Ok(true)
        }
        ["gen", kind] => {
            let (_, reply) = send(http.get(format!("{registry}/v1/gen/{kind}"))).await?;
            if reply["ok"] != true {
                return refused(&reply);
            }
            std::fs::create_dir_all(&out).map_err(|e| format!("{out}: {e}"))?;
            for (name, content) in reply["files"].as_object().ok_or("unexpected reply")? {
                // The name comes from the network: a plain file name or nothing.
                let plain = !name.starts_with('.') && name.chars().all(|c| c.is_ascii_alphanumeric() || "._-".contains(c));
                let (true, Some(content)) = (plain, content.as_str()) else { return Err(format!("refusing to write file {name:?}")) };
                let path = Path::new(&out).join(name);
                std::fs::write(&path, content).map_err(|e| format!("{}: {e}", path.display()))?;
                println!("{}", path.display());
            }
            Ok(true)
        }
        ["rollback", revision] => {
            let revision: i64 = revision.parse().map_err(|_| USAGE)?;
            let (_, reply) = send(http.post(format!("{registry}/v1/rollback")).json(&json!({"revision": revision}))).await?;
            if reply["ok"] != true {
                return refused(&reply);
            }
            println!("revision {revision} is active");
            Ok(true)
        }
        _ => Err(USAGE.into()),
    }
}
