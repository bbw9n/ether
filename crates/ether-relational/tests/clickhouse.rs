//! The ClickHouse source: what it asks ClickHouse, and how it reads the answer.
//! A stub HTTP server stands in for ClickHouse here; `real_clickhouse` runs the same
//! resource against a real one when ETHER_TEST_CLICKHOUSE (host:port) is set.

// `ident` keeps a name as written; `col` would lower-case `shopId`.
use datafusion::prelude::{ident as col, lit};
use ether_catalog::decl::parse;
use ether_catalog::ty::Ty;
use ether_core::{Call, Caller, Connector, Outcome, Value};
use ether_relational::clickhouse::{ClickHouse, Credentials};
use ether_relational::{Relational, Source};
use std::sync::{Arc, Mutex};

const CATALOG: &str = r#"
namespace analytics
type ShopId = distinct Int64
type DailySale = { day: String, shopId: ShopId, currency: String, orders: Int64, revenue: Float64, note: Option[String] }
type DailySaleFilter = { day: String }
resource dailySales: Scan[DailySaleFilter, DailySale] = clickhouse {
  service = "ch" table = "analytics.daily_sales" rename = { shop_id = "shopId" } maxRows = 1000
  owner = "o" contact = "c" lifecycle = Production description = "d" policy = service("x")
}
"#;

fn source(catalog: &str, addr: &str, credentials: Credentials) -> Result<ClickHouse, String> {
    let decls = parse(&[catalog])?;
    ClickHouse::from_decl(&decls.resources["analytics.dailySales"], &decls, addr, credentials)
}

#[test]
fn filters_become_parameterized_sql() {
    let ch = source(CATALOG, "unused:1", Credentials::default()).unwrap();
    let day = col("day").gt_eq(lit("2026-01-01"));
    let filters = [
        day.clone(),
        lit("2026-01-31").gt(col("day")),
        col("shopId").in_list(vec![lit(1i64), lit(2i64)], false),
        col("currency").eq(lit("EUR")).or(col("revenue").gt(lit(100.5)).and(col("note").is_not_null())),
        col("note").not_like(lit("x' OR 1=1 --\t%")),
    ];
    for f in &filters {
        assert!(ch.pushes(f), "{f}");
    }
    let (sql, params) = ch.query(&filters, &["shopId".to_string(), "revenue".to_string()], Some(50)).unwrap();
    assert_eq!(
        sql,
        "SELECT `shop_id`, `revenue` FROM `analytics`.`daily_sales` WHERE `day` >= {p0:String} AND `day` < {p1:String} AND `shop_id` IN ({p2:Int64}, {p3:Int64}) \
         AND (`currency` = {p4:String} OR (`revenue` > {p5:Float64} AND `note` IS NOT NULL)) AND `note` NOT LIKE {p6:String} LIMIT 50 FORMAT JSONCompactEachRow"
    );
    // Values travel as parameters, escaped the way ClickHouse reads them.
    let values: Vec<&str> = params.iter().map(|(_, v)| v.as_str()).collect();
    assert_eq!(values, ["2026-01-01", "2026-01-31", "1", "2", "EUR", "100.5", "x' OR 1=1 --\\t%"]);
    // No limit asked: the cap plus one, to notice "too many".
    assert!(ch.query(&[day.clone()], &["day".to_string()], None).unwrap().0.ends_with("LIMIT 1001 FORMAT JSONCompactEachRow"));

    // What ClickHouse is not given: these run in Ether on the rows that come back.
    for f in [col("orders").eq(col("shopId")), (col("orders") + lit(1i64)).gt(lit(5i64)), col("nope").eq(lit(1i64)), datafusion::prelude::lower(col("currency")).eq(lit("eur"))] {
        assert!(!ch.pushes(&f), "{f}");
    }
    // `day` must be narrowed, not merely mentioned.
    assert!(ch.check(&[day]).is_ok());
    assert!(ch.check(&[col("day").eq(lit("2026-01-05"))]).is_ok());
    for f in [col("currency").eq(lit("EUR")), col("day").not_eq(lit("x")), col("day").eq(lit("a")).or(col("currency").eq(lit("EUR"))), col("day").is_not_null()] {
        assert!(ch.check(&[f.clone()]).unwrap_err().contains("must constrain day"), "{f}");
    }

    // Names are identifiers or the catalog is refused.
    assert!(source(&CATALOG.replace("analytics.daily_sales", "daily_sales; DROP TABLE x"), "a:1", Credentials::default()).err().unwrap().contains("plain identifiers"));
    assert!(source(&CATALOG.replace("shop_id = \"shopId\"", "\"shop id`\" = \"shopId\""), "a:1", Credentials::default()).is_err());
    assert!(source(&CATALOG.replace("{ day: String }\nresource", "{ week: String }\nresource"), "a:1", Credentials::default()).err().unwrap().contains("not a field of the row"));
}

type Seen = Arc<Mutex<Vec<(String, Option<String>, String)>>>;

/// Answers every query with `reply`, and records (query string, user header, body).
async fn stub(status: u16, reply: &'static str) -> (String, Seen) {
    use axum::extract::{RawQuery, State};
    let seen = Seen::default();
    let handler = move |State(seen): State<Seen>, RawQuery(query): RawQuery, headers: axum::http::HeaderMap, body: String| async move {
        let user = headers.get("x-clickhouse-user").map(|v| v.to_str().unwrap().to_string());
        assert_eq!(headers.get("x-clickhouse-key").is_some(), user.is_some());
        seen.lock().unwrap().push((query.unwrap_or_default(), user, body));
        (axum::http::StatusCode::from_u16(status).unwrap(), reply)
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let app = axum::Router::new().route("/", axum::routing::post(handler)).with_state(seen.clone());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (addr, seen)
}

fn revenue(ch: ClickHouse) -> Relational {
    let key = Ty::Record([("since".to_string(), Ty::Str), ("currency".to_string(), Ty::Str)].into());
    let sql = "SELECT shopId, sum(revenue) AS revenue, sum(orders) AS orders FROM sales WHERE day >= $since AND currency = $currency AND orders + 0 > 1 GROUP BY shopId ORDER BY shopId";
    let (r, ty) = Relational::new(sql, &key, vec![("sales".into(), Arc::new(ch))], vec![], 100, 64 << 20).unwrap();
    assert_eq!(ty.to_string(), "Seq[{ orders: Option[Int64], revenue: Option[Float64], shopId: analytics.ShopId }]");
    r
}

async fn run(r: &Relational, since: &str) -> Result<Vec<Value>, String> {
    let key = Value::record([("since", Value::Str(since.into())), ("currency", Value::Str("EUR".into()))]);
    let call = Call { caller: Arc::new(Caller::default()), view: Value::Unit, requests: vec![("r".into(), key)] };
    match r.fetch_many(call).await.unwrap().remove(0) {
        Outcome::Found(Value::Seq(rows)) => Ok(rows),
        Outcome::Failed(e) => Err(e),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn reads_over_http() {
    // Three columns are used, so three are asked for, in the row type's field order
    // (orders, revenue, shopId). 64-bit integers come as strings.
    let (addr, seen) = stub(200, "[\"3\", 31.5, \"1\"]\n[2, 21, 1]\n[\"7\", 73.5, \"2\"]\n[1, 10.5, 2]\n").await;
    let credentials = Credentials { user: Some("reader".into()), password: Some("not-a-real-secret".into()) };
    let rows = run(&revenue(source(CATALOG, &addr, credentials).unwrap()), "2026-01-05").await.unwrap();
    let row = |shop: i64, revenue: f64, orders: i64| Value::record([("shopId", Value::Int(shop)), ("revenue", Value::some(Value::from(revenue))), ("orders", Value::some(Value::Int(orders)))]);
    // `orders + 0 > 1` is not ClickHouse's to apply: it dropped the last row here.
    assert_eq!(rows, [row(1, 52.5, 5), row(2, 73.5, 7)]);
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].2, "SELECT `orders`, `revenue`, `shop_id` FROM `analytics`.`daily_sales` WHERE `day` >= {p0:String} AND `currency` = {p1:String} LIMIT 1001 FORMAT JSONCompactEachRow");
    assert_eq!((seen[0].0.as_str(), seen[0].1.as_deref()), ("param_p0=2026-01-05&param_p1=EUR", Some("reader")));

    // ClickHouse's own error text is passed on; a wrong declared type is named.
    let (addr, _) = stub(404, "Code: 60. DB::Exception: Table analytics.daily_sales does not exist. (UNKNOWN_TABLE)").await;
    assert!(run(&revenue(source(CATALOG, &addr, Credentials::default()).unwrap()), "x").await.unwrap_err().contains("UNKNOWN_TABLE"));
    let (addr, seen) = stub(200, "[3, \"lots\", 1]\n").await;
    let error = run(&revenue(source(CATALOG, &addr, Credentials::default()).unwrap()), "x").await.unwrap_err();
    assert!(error.contains("column revenue: declared as Float64, but ClickHouse returned \"lots\""), "{error}");
    assert_eq!(seen.lock().unwrap()[0].1, None);
}

fn by_shop(ch: ClickHouse, sql: &str) -> Relational {
    let key = Ty::Record([("since".to_string(), Ty::Str), ("currency".to_string(), Ty::Str)].into());
    Relational::new(sql, &key, vec![("sales".into(), Arc::new(ch))], vec![], 100, 64 << 20).unwrap().0
}

const GROUPED: &str = "SELECT shopId, sum(revenue) AS revenue, count(*) AS days, count(DISTINCT currency) AS currencies, min(day) AS first, max(orders) AS most, avg(orders) AS mean \
    FROM sales WHERE day >= $since AND currency = $currency GROUP BY shopId HAVING count(*) > 1 ORDER BY shopId";

/// A GROUP BY directly on the table goes to ClickHouse whole; HAVING and ORDER BY stay.
#[tokio::test]
async fn aggregates_are_sent_whole() {
    // shopId, sum, count, uniq, min, max, avg: one row per shop comes back.
    let (addr, seen) = stub(200, "[\"1\", 52.5, \"2\", \"1\", \"2026-01-05\", \"3\", 2.5]\n[\"2\", 10.5, \"1\", \"1\", \"2026-01-06\", \"1\", 1]\n[\"0\", 21, \"4\", \"1\", \"2026-01-05\", 2, 1.5]\n").await;
    let rows = run(&by_shop(source(CATALOG, &addr, Credentials::default()).unwrap(), GROUPED), "2026-01-05").await.unwrap();
    let some = Value::some;
    let row = |shop: i64, revenue: f64, days: i64, first: &str, most: i64, mean: f64| {
        Value::record([("shopId", Value::Int(shop)), ("revenue", some(Value::from(revenue))), ("days", Value::Int(days)), ("currencies", Value::Int(1)), ("first", some(Value::Str(first.into()))), ("most", some(Value::Int(most))), ("mean", some(Value::from(mean)))])
    };
    // Shop 2 has one day: HAVING drops it here. The order is made here too.
    assert_eq!(rows, [row(0, 21.0, 4, "2026-01-05", 2, 1.5), row(1, 52.5, 2, "2026-01-05", 3, 2.5)]);
    let seen = seen.lock().unwrap().clone();
    assert_eq!(seen.len(), 1);
    assert_eq!(
        seen[0].2,
        "SELECT `shop_id`, sumOrNull(`revenue`), count(), uniqExact(`currency`), minOrNull(`day`), maxOrNull(`orders`), avgOrNull(`orders`) FROM `analytics`.`daily_sales` \
         WHERE `day` >= {p0:String} AND `currency` = {p1:String} GROUP BY `shop_id` LIMIT 1001 FORMAT JSONCompactEachRow"
    );

    // Not sent whole: a filter ClickHouse is not given, or an aggregate of an expression.
    // ClickHouse is asked for rows and the grouping is done here.
    for sql in [
        "SELECT shopId, sum(revenue) AS r FROM sales WHERE day >= $since AND currency = $currency AND orders + 0 > 1 GROUP BY shopId",
        "SELECT shopId, sum(revenue * 2) AS r FROM sales WHERE day >= $since AND currency = $currency GROUP BY shopId",
        "SELECT shopId % 2 AS half, sum(revenue) AS r FROM sales WHERE day >= $since AND currency = $currency GROUP BY shopId % 2",
    ] {
        let (addr, seen) = stub(200, "").await;
        assert_eq!(run(&by_shop(source(CATALOG, &addr, Credentials::default()).unwrap(), sql), "2026-01-05").await.unwrap(), []);
        let body = seen.lock().unwrap()[0].2.clone();
        assert!(!body.contains("GROUP BY") && !body.contains("OrNull"), "{sql}\n{body}");
    }
    // The table still cannot be read without its required column, grouped or not.
    let key = Ty::Record([("currency".to_string(), Ty::Str)].into());
    let ch = source(CATALOG, "unused:1", Credentials::default()).unwrap();
    let error = Relational::new("SELECT shopId, sum(revenue) AS r FROM sales WHERE currency = $currency GROUP BY shopId", &key, vec![("sales".into(), Arc::new(ch))], vec![], 100, 64 << 20).err().unwrap();
    assert!(error.contains("must constrain day"), "{error}");
}

/// Against a real ClickHouse holding crates/etherd/tests/analytics/clickhouse.sql.
#[tokio::test]
async fn real_clickhouse() {
    let Ok(addr) = std::env::var("ETHER_TEST_CLICKHOUSE") else { return eprintln!("skipped: ETHER_TEST_CLICKHOUSE is not set") };
    let credentials = Credentials { user: std::env::var("ETHER_TEST_CLICKHOUSE_USER").ok(), password: std::env::var("ETHER_TEST_CLICKHOUSE_PASSWORD").ok() };
    let rows = run(&revenue(source(CATALOG, &addr, credentials.clone()).unwrap()), "2026-01-29").await.unwrap();
    // Days 29 and 30 (d = 28, 29), EUR: orders = (s + 29) + (s + 30), revenue = orders * 10.5.
    assert_eq!(rows.len(), 12);
    for (s, row) in rows.iter().enumerate() {
        let orders = 2 * s as i64 + 59;
        assert_eq!(*row, Value::record([("shopId", Value::Int(s as i64)), ("revenue", Value::some(Value::from(orders as f64 * 10.5))), ("orders", Value::some(Value::Int(orders)))]));
    }

    // The same sums done by ClickHouse: identical answers, and SQL's nulls over no rows.
    let rows = run(&by_shop(source(CATALOG, &addr, credentials.clone()).unwrap(), GROUPED), "2026-01-29").await.unwrap();
    assert_eq!(rows.len(), 12);
    let some = Value::some;
    assert_eq!(rows[3], Value::record([
        ("shopId", Value::Int(3)), ("revenue", some(Value::from(65.0 * 10.5))), ("days", Value::Int(2)), ("currencies", Value::Int(1)),
        ("first", some(Value::Str("2026-01-29".into()))), ("most", some(Value::Int(33))), ("mean", some(Value::from(32.5))),
    ]));
    let total = "SELECT sum(revenue) AS revenue, count(*) AS n, min(day) AS first FROM sales WHERE day >= $since AND currency = $currency";
    let rows = run(&by_shop(source(CATALOG, &addr, credentials.clone()).unwrap(), total), "2030-01-01").await.unwrap();
    assert_eq!(rows, [Value::record([("revenue", Value::none()), ("n", Value::Int(0)), ("first", Value::none())])]);
    let rows = run(&by_shop(source(CATALOG, &addr, credentials.clone()).unwrap(), total), "2026-01-30").await.unwrap();
    let orders: i64 = (0..12).map(|s| s + 30).sum();
    assert_eq!(rows, [Value::record([("revenue", some(Value::from(orders as f64 * 10.5))), ("n", Value::Int(12)), ("first", some(Value::Str("2026-01-30".into())))])]);

    // Every kind of filter ClickHouse is given, on real data, with awkward values.
    let ch = source(CATALOG, &addr, credentials.clone()).unwrap();
    let filters = [
        col("day").between(lit("2026-01-10"), lit("2026-01-12")),
        col("shopId").in_list(vec![lit(3i64), lit(4i64)], false),
        col("currency").not_eq(lit("it's \\ a\ttab")),
        col("currency").like(lit("U%")).or(col("revenue").lt(lit(0.5))),
        col("orders").is_not_null(),
    ];
    let rows = ch.scan(&filters, &["day".to_string(), "shopId".to_string(), "orders".to_string(), "currency".to_string()], None, Arc::new(Caller::default())).await.unwrap();
    assert_eq!(rows.len(), 6, "{rows:?}");
    assert!(rows.contains(&Value::record([("day", Value::Str("2026-01-10".into())), ("shopId", Value::Int(3)), ("orders", Value::Int(13)), ("currency", Value::Str("USD".into()))])), "{rows:?}");
    // A limit is ClickHouse's to apply; more rows than the cap is an error.
    assert_eq!(ch.scan(&filters[..1], &["day".to_string()], Some(5), Arc::new(Caller::default())).await.unwrap().len(), 5);
    let small = source(&CATALOG.replace("maxRows = 1000", "maxRows = 10"), &addr, credentials).unwrap();
    assert!(small.scan(&filters[..1], &["day".to_string()], None, Arc::new(Caller::default())).await.unwrap_err().contains("more than maxRows = 10"));
}
