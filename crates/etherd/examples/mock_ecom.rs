//! Runs the mock e-commerce gRPC services for trying etherd by hand:
//!   cargo run --example mock_ecom
//!   cargo run --bin etherd -- crates/etherd/tests/catalog --service catalog.product=127.0.0.1:50051 \
//!       --service merchant.shop=127.0.0.1:50051

#[path = "../tests/mock_grpc/mod.rs"]
mod mock_grpc;

#[tokio::main]
async fn main() {
    // MOCK_ADDR lets a container listen on all interfaces.
    let addr = std::env::var("MOCK_ADDR").unwrap_or_else(|_| "127.0.0.1:50051".into());
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap();
    println!("mock ecom gRPC services on {}", listener.local_addr().unwrap());
    mock_grpc::serve(listener, Default::default()).await;
}
