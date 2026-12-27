//! etherd <catalog-dir> [options]            serve a catalog directory
//! etherd --registry URL [options]           follow the registry's active revision
//!
//! Options:
//!   --listen ADDR              default 127.0.0.1:8080
//!   --service NAME=HOST:PORT   address of a service named in the catalog (repeatable)
//!   --cache DIR                where registry revisions are kept, default ./ether-cache
//!   --poll SECONDS             how often to ask the registry, default 5
//!   --rate-limit N             data requests per second allowed to each calling service
//!
//! With --registry, ETHER_REGISTRY_TOKEN must be set in the environment.

use etherd::{live, load, router, Follower};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

const USAGE: &str = "usage: etherd (<catalog-dir> | --registry URL) [--listen ADDR] [--service NAME=HOST:PORT]... [--cache DIR] [--poll SECONDS] [--rate-limit N]";

#[tokio::main]
async fn main() {
    if let Err(e) = serve().await {
        eprintln!("etherd: {e}");
        std::process::exit(1);
    }
}

async fn serve() -> Result<(), String> {
    let (mut dir, mut registry, mut listen, mut services) = (None, None, "127.0.0.1:8080".to_string(), BTreeMap::new());
    let (mut cache, mut poll) = ("ether-cache".to_string(), 5u64);
    let mut rate_limit: Option<f64> = None;
    // `--flag value` and `--flag=value` are both accepted.
    let mut args = std::env::args().skip(1).flat_map(|a| match a.split_once('=') {
        Some((flag, value)) if flag.starts_with("--") => vec![flag.to_string(), value.to_string()],
        _ => vec![a],
    });
    while let Some(a) = args.next() {
        let mut value = || args.next().ok_or(USAGE);
        match a.as_str() {
            "--listen" => listen = value()?,
            "--registry" => registry = Some(value()?),
            "--cache" => cache = value()?,
            "--rate-limit" => rate_limit = Some(value()?.parse().ok().filter(|r| *r > 0.0).ok_or(USAGE)?),
            "--poll" => poll = value()?.parse().ok().filter(|p| *p > 0).ok_or(USAGE)?,
            "--service" => {
                let pair = value()?;
                let (name, addr) = pair.split_once('=').ok_or(USAGE)?;
                services.insert(name.to_string(), addr.to_string());
            }
            _ if dir.is_none() && !a.starts_with('-') => dir = Some(a),
            _ => return Err(USAGE.into()),
        }
    }

    let live = match (dir, registry) {
        (Some(dir), None) => live(load(dir.as_ref(), &services)?),
        (None, Some(url)) => {
            let token = std::env::var("ETHER_REGISTRY_TOKEN").ok().filter(|t| !t.is_empty()).ok_or("ETHER_REGISTRY_TOKEN is not set")?;
            let follower = Arc::new(Follower::new(url, token, cache.into(), services));
            // Start from the last revision seen, so a registry outage does not stop a restart.
            let live = live(follower.cached().unwrap_or_else(Follower::empty));
            let following = live.clone();
            tokio::spawn(async move {
                loop {
                    match follower.poll(&following).await {
                        Ok(Some(n)) => eprintln!("etherd: now serving revision {n}"),
                        Ok(None) => {}
                        Err(e) => eprintln!("etherd: {e}"),
                    }
                    tokio::time::sleep(Duration::from_secs(poll)).await;
                }
            });
            live
        }
        _ => return Err(USAGE.into()),
    };
    {
        let app = live.read().unwrap();
        eprintln!("etherd: revision {:?}, {} resources, {} queries, listening on {listen}", app.revision, app.resources.len(), app.queries.len());
    }
    let listener = tokio::net::TcpListener::bind(&listen).await.map_err(|e| format!("{listen}: {e}"))?;
    let router = match rate_limit {
        Some(per_second) => etherd::rate_limited(router(live), per_second),
        None => router(live),
    };
    axum::serve(listener, router).await.map_err(|e| e.to_string())
}
