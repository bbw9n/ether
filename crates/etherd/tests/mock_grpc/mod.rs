//! Mock e-commerce gRPC services: a tonic server with hand-written prost messages, so it
//! shares no encoding code with Ether. Used by tests/grpc.rs and examples/mock_ecom.rs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tonic::codegen::{http, Body, BoxFuture, Context, Poll, Service, StdError};
use tonic::{Request, Response, Status};

const CALLER_HEADER: &str = "x-ether-caller";

#[derive(Clone, PartialEq, prost::Message)]
struct BatchGetRequest {
    #[prost(int64, repeated, tag = "1")]
    ids: Vec<i64>,
    #[prost(string, tag = "2")]
    locale: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Product {
    #[prost(int64, tag = "1")]
    id: i64,
    #[prost(int64, tag = "2")]
    shop_id: i64,
    #[prost(string, tag = "3")]
    title: String,
    #[prost(int64, repeated, tag = "4")]
    sku_ids: Vec<i64>,
    #[prost(double, optional, tag = "5")]
    price: Option<f64>,
    #[prost(int32, tag = "6")]
    status: i32,
    /// A field the .proto given to Ether does not know.
    #[prost(string, tag = "99")]
    added_later: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Shop {
    #[prost(int64, tag = "1")]
    id: i64,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(double, optional, tag = "3")]
    rating: Option<f64>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct ProductsResponse {
    #[prost(message, repeated, tag = "1")]
    products: Vec<Product>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct ShopsResponse {
    #[prost(map = "int64, message", tag = "1")]
    shops: HashMap<i64, Shop>,
}

/// (method, ids, locale, caller header)
pub type Seen = Arc<Mutex<Vec<(&'static str, Vec<i64>, String, Option<String>)>>>;

fn record(seen: &Seen, method: &'static str, req: Request<BatchGetRequest>) -> Result<BatchGetRequest, Status> {
    let caller = req.metadata().get(CALLER_HEADER).map(|v| v.to_str().unwrap().to_string());
    let req = req.into_inner();
    seen.lock().unwrap().push((method, req.ids.clone(), req.locale.clone(), caller));
    if req.ids.contains(&666) {
        return Err(Status::permission_denied("no"));
    }
    Ok(req)
}

/// Products 0..45 exist (shop = id % 12, odd ids carry a price); every shop exists.
struct Products(Seen);
impl tonic::server::UnaryService<BatchGetRequest> for Products {
    type Response = ProductsResponse;
    type Future = BoxFuture<Response<ProductsResponse>, Status>;
    fn call(&mut self, req: Request<BatchGetRequest>) -> Self::Future {
        let out = record(&self.0, "BatchGetProducts", req).map(|req| {
            let product = |p: i64| Product {
                id: p,
                shop_id: p % 12,
                title: format!("product {p} ({})", req.locale),
                sku_ids: vec![p * 10, p * 10 + 1],
                price: (p % 2 == 1).then_some(p as f64 + 0.5),
                status: 1,
                added_later: "x".into(),
            };
            let products = req.ids.iter().rev().filter(|p| (0..45).contains(*p)).map(|p| product(*p)).collect();
            Response::new(ProductsResponse { products })
        });
        Box::pin(async move { out })
    }
}

struct Shops(Seen);
impl tonic::server::UnaryService<BatchGetRequest> for Shops {
    type Response = ShopsResponse;
    type Future = BoxFuture<Response<ShopsResponse>, Status>;
    fn call(&mut self, req: Request<BatchGetRequest>) -> Self::Future {
        let out = record(&self.0, "BatchGetShops", req).map(|req| {
            let shop = |s: i64| (s, Shop { id: s, name: format!("shop {s}"), rating: None });
            Response::new(ShopsResponse { shops: req.ids.iter().map(|s| shop(*s)).collect() })
        });
        Box::pin(async move { out })
    }
}

// ------------------------------------------------- finance: orders and payments

#[derive(Clone, PartialEq, prost::Message)]
struct Order {
    #[prost(int64, tag = "1")]
    id: i64,
    #[prost(int64, tag = "2")]
    shop_id: i64,
    #[prost(int64, tag = "3")]
    payment_id: i64,
    #[prost(string, tag = "4")]
    day: String,
    #[prost(string, tag = "5")]
    currency: String,
    #[prost(double, tag = "6")]
    total: f64,
}
#[derive(Clone, PartialEq, prost::Message)]
struct ListOrdersRequest {
    #[prost(string, tag = "1")]
    day: String,
    #[prost(string, tag = "2")]
    currency: String,
    #[prost(int64, optional, tag = "3")]
    shop_id: Option<i64>,
    #[prost(int64, tag = "4")]
    limit: i64,
    #[prost(string, tag = "5")]
    page_token: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct ListOrdersResponse {
    #[prost(message, repeated, tag = "1")]
    orders: Vec<Order>,
    #[prost(string, tag = "2")]
    next_page_token: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct Payment {
    #[prost(int64, tag = "1")]
    id: i64,
    #[prost(double, tag = "2")]
    amount: f64,
    #[prost(string, tag = "3")]
    status: String,
}
#[derive(Clone, PartialEq, prost::Message)]
struct PaymentsRequest {
    #[prost(int64, repeated, tag = "1")]
    ids: Vec<i64>,
}
#[derive(Clone, PartialEq, prost::Message)]
struct PaymentsResponse {
    #[prost(message, repeated, tag = "1")]
    payments: Vec<Payment>,
}

/// The orders of a day, the same every day: ids 1..=ORDERS, even ids in EUR and odd in
/// USD, shop = id % 5, total = id % 40 + 0.5, payment = 1000 + id.
pub const ORDERS: i64 = 400;
pub fn order_total(id: i64) -> f64 {
    (id % 40) as f64 + 0.5
}
/// What the payment of order `id` says was paid: nothing on record for every tenth
/// order, one unit short for every seventh.
pub fn paid(id: i64) -> Option<f64> {
    (id % 10 != 0).then(|| order_total(id) - if id % 7 == 0 { 1.0 } else { 0.0 })
}

/// A page is at most 100 orders. Seen as ("ListOrders", [limit, shop or -1], "day/currency/token").
struct Orders(Seen);
impl tonic::server::UnaryService<ListOrdersRequest> for Orders {
    type Response = ListOrdersResponse;
    type Future = BoxFuture<Response<ListOrdersResponse>, Status>;
    fn call(&mut self, req: Request<ListOrdersRequest>) -> Self::Future {
        let caller = req.metadata().get(CALLER_HEADER).map(|v| v.to_str().unwrap().to_string());
        let req = req.into_inner();
        self.0.lock().unwrap().push(("ListOrders", vec![req.limit, req.shop_id.unwrap_or(-1)], format!("{}/{}/{}", req.day, req.currency, req.page_token), caller));
        let out = if req.day.is_empty() || req.currency.is_empty() {
            Err(Status::invalid_argument("day and currency are required"))
        } else {
            let matching: Vec<i64> = (1..=ORDERS).filter(|id| (if id % 2 == 0 { "EUR" } else { "USD" }) == req.currency && req.shop_id.is_none_or(|s| id % 5 == s)).collect();
            let start: usize = req.page_token.parse().unwrap_or(0);
            let size = if req.limit > 0 { req.limit.min(100) } else { 100 } as usize;
            let order = |id: &i64| Order { id: *id, shop_id: id % 5, payment_id: 1000 + id, day: req.day.clone(), currency: req.currency.clone(), total: order_total(*id) };
            let orders: Vec<Order> = matching.iter().skip(start).take(size).map(order).collect();
            let next = start + orders.len();
            Ok(Response::new(ListOrdersResponse { orders, next_page_token: if next < matching.len() { next.to_string() } else { String::new() } }))
        };
        Box::pin(async move { out })
    }
}

struct Payments(Seen);
impl tonic::server::UnaryService<PaymentsRequest> for Payments {
    type Response = PaymentsResponse;
    type Future = BoxFuture<Response<PaymentsResponse>, Status>;
    fn call(&mut self, req: Request<PaymentsRequest>) -> Self::Future {
        let caller = req.metadata().get(CALLER_HEADER).map(|v| v.to_str().unwrap().to_string());
        let req = req.into_inner();
        self.0.lock().unwrap().push(("BatchGetPayments", req.ids.clone(), String::new(), caller));
        let payments = req.ids.iter().filter_map(|id| paid(id - 1000).map(|amount| Payment { id: *id, amount, status: "settled".into() })).collect();
        Box::pin(async move { Ok(Response::new(PaymentsResponse { payments })) })
    }
}

/// What tonic-build would generate, written out: one tower service per gRPC service.
#[derive(Clone)]
struct Mock<const KIND: u8>(Seen);
impl tonic::server::NamedService for Mock<0> {
    const NAME: &'static str = "ecom.ProductService";
}
impl tonic::server::NamedService for Mock<1> {
    const NAME: &'static str = "ecom.ShopService";
}
impl tonic::server::NamedService for Mock<2> {
    const NAME: &'static str = "finance.OrderService";
}
impl tonic::server::NamedService for Mock<3> {
    const NAME: &'static str = "finance.PaymentService";
}
impl<B, const KIND: u8> Service<http::Request<B>> for Mock<KIND>
where
    B: Body + Send + 'static,
    B::Error: Into<StdError> + Send + 'static,
{
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }
    fn call(&mut self, req: http::Request<B>) -> Self::Future {
        let seen = self.0.clone();
        Box::pin(async move {
            Ok(match KIND {
                0 => tonic::server::Grpc::new(tonic_prost::ProstCodec::default()).unary(Products(seen), req).await,
                1 => tonic::server::Grpc::new(tonic_prost::ProstCodec::default()).unary(Shops(seen), req).await,
                2 => tonic::server::Grpc::new(tonic_prost::ProstCodec::default()).unary(Orders(seen), req).await,
                _ => tonic::server::Grpc::new(tonic_prost::ProstCodec::default()).unary(Payments(seen), req).await,
            })
        })
    }
}

pub async fn serve(listener: tokio::net::TcpListener, seen: Seen) {
    tonic::transport::Server::builder()
        .add_service(Mock::<0>(seen.clone()))
        .add_service(Mock::<1>(seen.clone()))
        .add_service(Mock::<2>(seen.clone()))
        .add_service(Mock::<3>(seen))
        .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
        .await
        .unwrap()
}
