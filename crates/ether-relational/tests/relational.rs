//! The relational backend against a fake listing service that records what it is asked.

use ether_catalog::adapter::{Rpc, Scanner, Shape};
use ether_catalog::decl::parse;
use ether_catalog::ty::Ty;
use ether_core::{Call, Caller, Connector, Outcome, Value};
use ether_relational::{Relational, RpcScan};
use futures::future::{BoxFuture, FutureExt};
use std::sync::{Arc, Mutex};

const CATALOG: &str = r#"
namespace finance
type Order = { id: Int64, shopId: Int64, day: String, total: Float64, note: Option[String] }
type OrderFilter = { day: String, shopId: Option[Int64] }
resource orders: Scan[OrderFilter, Order] = grpc {
  service = "s" idl = "i" scan = ListOrders results = "orders"
  filters = { day = "day", shopId = "shop_id" } limit = "limit"
  pageToken = "page_token" nextPageToken = "next_page_token"
  rename = { shop_id = "shopId" } maxRows = 500
  owner = "o" contact = "c" lifecycle = Production description = "d" policy = service("x")
}
"#;

/// 300 orders a day, ids 1..=300, shop = id % 5, total = id; pages of at most 100.
#[derive(Default)]
struct Service {
    requests: Mutex<Vec<Value>>,
}

impl Rpc for Service {
    fn target(&self) -> String {
        "fake".into()
    }
    fn shape(&self, _: &str) -> Result<Shape, String> {
        let record = |fields: &[(&str, Ty)]| fields.iter().map(|(n, t)| (n.to_string(), t.clone())).collect::<std::collections::BTreeMap<_, _>>();
        let opt = |t: Ty| Ty::Opt(Box::new(t));
        let order = Ty::Record(record(&[("id", Ty::Int), ("shop_id", Ty::Int), ("day", Ty::Str), ("total", Ty::Float), ("note", opt(Ty::Str))]));
        Ok(Shape {
            request: record(&[("day", Ty::Str), ("shop_id", opt(Ty::Int)), ("limit", Ty::Int), ("page_token", Ty::Str)]),
            response: record(&[("orders", Ty::Seq(Box::new(order))), ("next_page_token", Ty::Str)]),
        })
    }
    fn call(&self, _: &str, request: Value, _: &Caller) -> BoxFuture<'static, Result<Value, String>> {
        self.requests.lock().unwrap().push(request.clone());
        let int = |name: &str| match request.field(name) {
            Ok(Value::Int(n)) => Some(n),
            _ => None,
        };
        let Ok(Value::Str(day)) = request.field("day") else { return futures::future::ready(Err("day is required".into())).boxed() };
        let start = match request.field("page_token") {
            Ok(Value::Str(t)) => t.parse::<i64>().unwrap(),
            _ => 0,
        };
        let matching: Vec<i64> = (1..=300).filter(|id| int("shop_id").is_none_or(|s| id % 5 == s)).collect();
        let page: Vec<Value> = matching.iter().skip(start as usize).take(int("limit").unwrap_or(100).min(100) as usize).map(|id| {
            let note = if id % 2 == 0 { Value::some(Value::Str(format!("n{id}"))) } else { Value::none() };
            Value::record([("id", Value::Int(*id)), ("shop_id", Value::Int(id % 5)), ("day", Value::Str(day.clone())), ("total", Value::from(*id as f64)), ("note", note)])
        }).collect();
        let next = start + page.len() as i64;
        let token = if (next as usize) < matching.len() { next.to_string() } else { String::new() };
        futures::future::ready(Ok(Value::record([("orders", Value::Seq(page)), ("next_page_token", Value::Str(token))]))).boxed()
    }
}

struct Fixture {
    service: Arc<Service>,
    scanner: Arc<Scanner>,
}

fn fixture() -> Fixture {
    let decls = parse(&[CATALOG]).unwrap();
    let service = Arc::new(Service::default());
    let scanner = Scanner::from_decl(&decls.resources["finance.orders"], &decls, service.clone()).unwrap();
    Fixture { service, scanner: Arc::new(scanner) }
}

impl Fixture {
    fn resource(&self, key: &[(&str, Ty)], sql: &str, max_rows: usize) -> Result<(Relational, Ty), String> {
        let key = Ty::Record(key.iter().map(|(n, t)| (n.to_string(), t.clone())).collect());
        Relational::new(sql, &key, vec![("orders".into(), Arc::new(RpcScan(self.scanner.clone())))], vec![], max_rows, 64 << 20)
    }
    /// Run for one key; returns the rows and the requests the service saw.
    async fn run(&self, resource: &Relational, key: Value) -> (Result<Vec<Value>, String>, Vec<Value>) {
        self.service.requests.lock().unwrap().clear();
        let call = Call { caller: Arc::new(Caller::default()), view: Value::Unit, requests: vec![("r".into(), key)] };
        let out = match resource.fetch_many(call).await.unwrap().remove(0) {
            Outcome::Found(Value::Seq(rows)) => Ok(rows),
            Outcome::Failed(e) => Err(e),
            other => panic!("{other:?}"),
        };
        (out, self.service.requests.lock().unwrap().clone())
    }
}

fn day(extra: &[(&str, Value)]) -> Value {
    Value::record([("day", Value::Str("2026-01-05".into()))].into_iter().chain(extra.iter().cloned()))
}

#[tokio::test]
async fn filters_and_limits_reach_the_source_only_when_declared() {
    let f = fixture();
    let str_day = ("day", Ty::Str);

    // `day` and `shopId` are declared filters: the service applies them. `total` is not:
    // it is applied here, on the 60 rows of shop 3, and the service is not given a limit
    // smaller than its cap.
    let (r, ty) = f.resource(&[str_day.clone(), ("shop", Ty::Int), ("min", Ty::Float)], "SELECT id, total, note FROM orders WHERE day = $day AND shopId = $shop AND total >= $min ORDER BY id", 500).unwrap();
    assert_eq!(ty.to_string(), "Seq[{ id: Int64, note: Option[String], total: Float64 }]");
    let (rows, requests) = f.run(&r, day(&[("shop", Value::Int(3)), ("min", Value::from(250.0))])).await;
    let rows = rows.unwrap();
    assert_eq!(rows.len(), 10);
    assert_eq!(rows[0], Value::record([("id", Value::Int(253)), ("total", Value::from(253.0)), ("note", Value::none())]));
    assert_eq!(rows[1].field("note").unwrap(), Value::some(Value::Str("n258".into())));
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0], Value::record([("day", Value::Str("2026-01-05".into())), ("shop_id", Value::Int(3)), ("limit", Value::Int(501))]));

    // With nothing left to filter here, LIMIT goes to the service: one call for 7 rows.
    let (r, _) = f.resource(&[str_day.clone()], "SELECT id FROM orders WHERE day = $day LIMIT 7", 500).unwrap();
    let (rows, requests) = f.run(&r, day(&[])).await;
    assert_eq!((rows.unwrap().len(), requests.len()), (7, 1));
    assert_eq!(requests[0].field("limit").unwrap(), Value::Int(7));

    // Without a limit the scan follows the pages: 300 rows in three calls.
    let (r, ty) = f.resource(&[str_day.clone()], "SELECT shopId, count(*) AS orders, sum(total) AS total FROM orders WHERE day = $day GROUP BY shopId ORDER BY shopId", 500).unwrap();
    assert_eq!(ty.to_string(), "Seq[{ orders: Int64, shopId: Int64, total: Option[Float64] }]");
    let (rows, requests) = f.run(&r, day(&[])).await;
    let rows = rows.unwrap();
    assert_eq!((rows.len(), requests.len()), (5, 3));
    assert_eq!(rows[1], Value::record([("shopId", Value::Int(1)), ("orders", Value::Int(60)), ("total", Value::some(Value::from((1..=300).filter(|i| i % 5 == 1).sum::<i64>() as f64)))]));
    assert_eq!(requests[2].field("page_token").unwrap(), Value::Str("200".into()));
}

#[tokio::test]
async fn bounds_are_enforced() {
    let f = fixture();
    let str_day = ("day", Ty::Str);
    let error = |sql: &str| f.resource(&[str_day.clone()], sql, 500).err().unwrap_or_else(|| panic!("accepted: {sql}"));

    // Found when the catalog is loaded, before any call.
    assert!(error("SELECT id FROM orders").contains("the query must pin day"), "{}", error("SELECT id FROM orders"));
    assert!(error("SELECT id FROM orders WHERE day > $day").contains("the query must pin day"));
    assert!(error("SELECT nope FROM orders WHERE day = $day").contains("nope"));
    assert!(error("SELECT id FROM payments WHERE day = $day").contains("payments"));
    assert!(error("SELECT id, id FROM orders WHERE day = $day").contains("id"));
    for statement in ["CREATE TABLE t (a INT)", "DROP TABLE orders", "INSERT INTO orders SELECT * FROM orders", "SET datafusion.execution.batch_size = 1", "COPY orders TO 'x.csv'"] {
        assert!(f.resource(&[], statement, 500).is_err(), "accepted: {statement}");
    }

    // More result rows than maxRows is an error, not a shorter answer.
    let (r, _) = f.resource(&[str_day.clone()], "SELECT id FROM orders WHERE day = $day", 299).unwrap();
    assert!(f.run(&r, day(&[])).await.0.unwrap_err().contains("more than maxRows = 299"));
    let (r, _) = f.resource(&[str_day.clone()], "SELECT id FROM orders WHERE day = $day", 300).unwrap();
    assert_eq!(f.run(&r, day(&[])).await.0.unwrap().len(), 300);

    // So is a scan that matches more rows than the source's own cap.
    let decls = parse(&[&CATALOG.replace("maxRows = 500", "maxRows = 250")]).unwrap();
    let small = Arc::new(Scanner::from_decl(&decls.resources["finance.orders"], &decls, f.service.clone()).unwrap());
    let key = Ty::Record([("day".to_string(), Ty::Str)].into());
    let (r, _) = Relational::new("SELECT count(*) AS n FROM orders WHERE day = $day", &key, vec![("orders".into(), Arc::new(RpcScan(small)))], vec![], 10, 64 << 20).unwrap();
    assert!(f.run(&r, day(&[])).await.0.unwrap_err().contains("more than maxRows = 250 rows match"));

    // A parameter is a value, whatever it contains.
    let (r, _) = f.resource(&[str_day], "SELECT id FROM orders WHERE day = $day", 500).unwrap();
    let (rows, requests) = f.run(&r, Value::record([("day", Value::Str("x' OR '1'='1".into()))])).await;
    assert_eq!((rows.unwrap().len(), requests[0].field("day").unwrap()), (300, Value::Str("x' OR '1'='1".into())));
}

/// Rows the query already holds are a table too: the second stage of a pipeline.
#[tokio::test]
async fn rows_in_the_key_are_a_table() {
    let row = Ty::Record([("shopId".to_string(), Ty::Int), ("total".to_string(), Ty::Float), ("paid".to_string(), Ty::Opt(Box::new(Ty::Float)))].into());
    let key = Ty::Record([("checked".to_string(), Ty::Seq(Box::new(row))), ("floor".to_string(), Ty::Int)].into());
    let sql = "SELECT shopId, count(*) AS mismatches FROM checked WHERE paid IS NULL OR paid <> total GROUP BY shopId HAVING count(*) >= $floor ORDER BY mismatches DESC, shopId";
    let (r, ty) = Relational::new(sql, &key, vec![], vec![], 100, 64 << 20).unwrap();
    assert_eq!(ty.to_string(), "Seq[{ mismatches: Int64, shopId: Int64 }]");
    let checked = |shop: i64, total: f64, paid: Option<f64>| Value::record([("shopId", Value::Int(shop)), ("total", Value::from(total)), ("paid", paid.map_or(Value::none(), |p| Value::some(Value::from(p))))]);
    let rows = vec![checked(1, 5.0, Some(5.0)), checked(1, 6.0, None), checked(2, 7.0, Some(6.0)), checked(2, 8.0, None), checked(3, 9.0, Some(9.0))];
    let call = Call { caller: Arc::new(Caller::default()), view: Value::Unit, requests: vec![("r".into(), Value::record([("checked", Value::Seq(rows)), ("floor", Value::Int(1))]))] };
    let Outcome::Found(out) = r.fetch_many(call).await.unwrap().remove(0) else { panic!() };
    let row = |shop: i64, n: i64| Value::record([("shopId", Value::Int(shop)), ("mismatches", Value::Int(n))]);
    assert_eq!(out, Value::Seq(vec![row(2, 2), row(1, 1)]));

    // Nested data has no column form.
    let nested = Ty::Record([("t".to_string(), Ty::Seq(Box::new(Ty::Record([("tags".to_string(), Ty::Seq(Box::new(Ty::Str)))].into()))))].into());
    assert!(Relational::new("SELECT * FROM t", &nested, vec![], vec![], 10, 64 << 20).err().unwrap().contains("column tags"));
}
