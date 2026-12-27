//! The fake catalog the EtherQL tests compile and run against.
#![allow(dead_code)]

use ether_core::{Call, Catalog, Connector, Outcome, Policy, ResourceId, Value};
use futures::future::{BoxFuture, FutureExt};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

/// In-memory backend: (resource, key) -> value. Records the view of every call.
#[derive(Default)]
pub struct Fake {
    pub data: BTreeMap<(String, Value), Value>,
    pub views: Mutex<Vec<Value>>,
}

impl Connector for Fake {
    fn fetch_many(&self, call: Call) -> BoxFuture<'static, Result<Vec<Outcome>, String>> {
        self.views.lock().unwrap().push(call.view.clone());
        if &*call.requests[0].0 == "commerce.flaky" {
            return async { Err("boom".to_string()) }.boxed();
        }
        let get = |(r, k): &(Arc<str>, Value)| self.data.get(&(r.to_string(), k.clone())).cloned();
        let out = call.requests.iter().map(|rk| get(rk).map_or(Outcome::Missing, Outcome::Found)).collect();
        async move { Ok(out) }.boxed()
    }
}

pub const META: &str = r#"thrift { owner = "o" contact = "c" lifecycle = Production description = "d" policy = service("t") }"#;

/// The declarations every test query is compiled against.
pub fn catalog_source() -> String {
    format!(
        r#"
namespace reco
type Candidate = {{ productId: commerce.ProductId, score: Float64 }}
resource candidates: Fetch[Int64, Unit, Seq[Candidate]] = {META}

namespace commerce
type ProductId = distinct Int64
type ShopId    = distinct Int64
type Product = {{ id: ProductId, title: String, shopId: ShopId }}
type Shop    = {{ id: ShopId, name: String }}
type Order   = {{ status: String, amount: Float64 }}
type ProductView = {{ locale: String = "en-US", currency: String = "USD" }}
type StrictView  = {{ locale: String }}
resource product: Fetch[ProductId, Unit, Product] = {META}
resource shop: Fetch[ShopId, Unit, Shop] = {META}
resource shopOrders: Fetch[ShopId, Unit, Seq[Order]] = {META}
resource localized: Fetch[ProductId, ProductView, Product] = {META}
resource strict: Fetch[ProductId, StrictView, Product] = {META}
resource flaky: Fetch[ShopId, Unit, Shop] = {META}

type Card = {{ id: ProductId, title: String, seller: String }}
resource card: Fetch[ProductId, Unit, Card] = computed {{
  owner = "o" contact = "c" lifecycle = Production description = "d" policy = service("t")
  fetch = (id, view) => product.fetch(id) match {{
    case None    => None
    case Some(p) => Some({{ id = p.id, title = p.title, seller = shop.get(p.shopId).name }})
  }}
}}
"#
    )
}

/// 50 candidates over 45 products (product 7 deleted) over 12 shops, and one day of orders.
pub fn world() -> (Catalog, BTreeMap<String, ResourceId>, Arc<Fake>) {
    let rec = |fields: Vec<(&str, Value)>| Value::record(fields);
    let mut fake = Fake::default();
    let candidates = (0..50i64).map(|i| rec(vec![("productId", (i % 45).into()), ("score", (i as f64).into())]));
    fake.data.insert(("reco.candidates".into(), 1.into()), Value::Seq(candidates.collect()));
    for p in (0..45i64).filter(|p| *p != 7) {
        let v = rec(vec![("id", p.into()), ("title", format!("product {p}").into()), ("shopId", (p % 12).into())]);
        for r in ["commerce.product", "commerce.localized", "commerce.strict"] {
            fake.data.insert((r.into(), p.into()), v.clone());
        }
    }
    for s in 0..12i64 {
        fake.data.insert(("commerce.shop".into(), s.into()), rec(vec![("id", s.into()), ("name", format!("shop {s}").into())]));
    }
    let order = |status: &str, amount: f64| rec(vec![("status", status.into()), ("amount", amount.into())]);
    let orders = vec![order("paid", 10.0), order("shipped", 7.5), order("paid", 2.5), order("cancelled", 99.0), order("paid", 4.0)];
    fake.data.insert(("commerce.shopOrders".into(), 3.into()), Value::Seq(orders));

    let fake = Arc::new(fake);
    let (mut catalog, mut ids) = (Catalog::default(), BTreeMap::new());
    for name in ["reco.candidates", "commerce.product", "commerce.shop", "commerce.shopOrders", "commerce.localized", "commerce.strict", "commerce.flaky"] {
        ids.insert(name.to_string(), catalog.add(name, name, fake.clone(), 100, Policy::AllowAll));
    }
    (catalog, ids, fake)
}
