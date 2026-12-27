//! Runs the mock inventory Thrift service of the pilot:
//!   MOCK_LATENCY_MS=5-25 MOCK_ERROR_RATE=0.01 cargo run --example mock_inventory
//! MOCK_ADDR sets the listen address (default 127.0.0.1:9090).

#[path = "../tests/mock_thrift/mod.rs"]
mod mock_thrift;

fn main() {
    let var = |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.into());
    let latency = var("MOCK_LATENCY_MS", "5-25");
    let (low, high) = latency.split_once('-').unwrap_or((&latency, &latency));
    let latency_ms = (low.parse().expect("MOCK_LATENCY_MS: LOW-HIGH"), high.parse().expect("MOCK_LATENCY_MS: LOW-HIGH"));
    let error_rate: f64 = var("MOCK_ERROR_RATE", "0").parse().expect("MOCK_ERROR_RATE: a number from 0 to 1");
    let listener = std::net::TcpListener::bind(var("MOCK_ADDR", "127.0.0.1:9090")).unwrap();
    println!("mock inventory Thrift service on {}: latency {latency} ms, error rate {error_rate}", listener.local_addr().unwrap());
    mock_thrift::serve(listener, mock_thrift::Options { latency_ms, error_rate, ..Default::default() });
}
