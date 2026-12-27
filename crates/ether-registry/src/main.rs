//! ether-registry [--listen ADDR]
//!
//! Reads DATABASE_URL (Postgres) and ETHER_REGISTRY_TOKEN from the environment.

#[tokio::main]
async fn main() {
    if let Err(e) = serve().await {
        eprintln!("ether-registry: {e}");
        std::process::exit(1);
    }
}

async fn serve() -> Result<(), String> {
    let mut listen = "127.0.0.1:8090".to_string();
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        match a.as_str() {
            "--listen" => listen = args.next().ok_or("usage: ether-registry [--listen ADDR]")?,
            _ => return Err("usage: ether-registry [--listen ADDR]".into()),
        }
    }
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty()).ok_or(format!("{name} is not set"));
    let (database_url, token) = (var("DATABASE_URL")?, var("ETHER_REGISTRY_TOKEN")?);

    // The database may still be starting; give it half a minute.
    let mut attempt = 0;
    let pool = loop {
        match ether_registry::connect(&database_url).await {
            Ok(pool) => break pool,
            Err(e) if attempt < 30 => {
                attempt += 1;
                eprintln!("ether-registry: waiting for the database ({e})");
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
            Err(e) => return Err(format!("database: {e}")),
        }
    };
    let listener = tokio::net::TcpListener::bind(&listen).await.map_err(|e| format!("{listen}: {e}"))?;
    eprintln!("ether-registry: listening on {listen}");
    axum::serve(listener, ether_registry::router(pool, token)).await.map_err(|e| e.to_string())
}
