use ether_core::{builtins, run, Call, Caller, Catalog, Connector, Error, Limits, Outcome, Plan, PlanBuilder, Policy,
            RegionBuilder, ResourceId, Stats, Value};
use futures::future::{BoxFuture, FutureExt};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// In-memory connector that records every native call it receives.
#[derive(Default)]
struct Fake {
    data: BTreeMap<(String, Value), Value>,
    calls: Mutex<Vec<Vec<(String, Value)>>>,
    delay: Duration,
}

impl Fake {
    fn put(&mut self, resource: &str, key: impl Into<Value>, value: Value) {
        self.data.insert((resource.to_string(), key.into()), value);
    }
    fn calls(&self) -> Vec<Vec<(String, Value)>> {
        self.calls.lock().unwrap().clone()
    }
}

impl Connector for Fake {
    fn fetch_many(&self, call: Call) -> BoxFuture<'static, Result<Vec<Outcome>, String>> {
        let reqs: Vec<(String, Value)> = call.requests.iter().map(|(r, k)| (r.to_string(), k.clone())).collect();
        let out = reqs
            .iter()
            .map(|rk| self.data.get(rk).cloned().map_or(Outcome::Missing, Outcome::Found))
            .collect();
        self.calls.lock().unwrap().push(reqs);
        let delay = self.delay;
        async move {
            tokio::time::sleep(delay).await;
            Ok(out)
        }
        .boxed()
    }
}

fn caller(service: &str) -> Caller {
    Caller { service: service.to_string(), ..Default::default() }
}

async fn exec(plan: Plan, catalog: Catalog, service: &str, args: Vec<Value>) -> (Result<Value, Error>, Stats) {
    run(Arc::new(plan), Arc::new(catalog), caller(service), Limits::default(), args).await
}

struct Feed {
    catalog: Catalog,
    plan: Plan,
    reco: Arc<Fake>,
    products: Arc<Fake>,
    shops: Arc<Fake>,
}

/// 50 candidates over 45 distinct products over 12 distinct shops.
///
/// query feed(viewer) =
///   for { c <- candidates.get(viewer); Some(p) = product.fetch(c.productId)
///         shop = shop.get(p.shopId) }
///   yield { id = p.id, title = p.title, seller = shop.name, score = c.score }
fn feed(skip_product: Option<i64>, product_batch: usize, shop_policy: Policy) -> Feed {
    let (mut reco, mut products, mut shops) = (Fake::default(), Fake::default(), Fake::default());
    let candidates = (0..50i64)
        .map(|i| Value::record([("productId", Value::Int(i % 45)), ("score", Value::from(i as f64))]))
        .collect();
    reco.put("candidates", 1, Value::Seq(candidates));
    for pid in (0..45i64).filter(|p| Some(*p) != skip_product) {
        let rec = [("id", pid.into()), ("title", format!("product {pid}").into()), ("shopId", (pid % 12).into())];
        products.put("product", pid, Value::record(rec));
    }
    for sid in 0..12i64 {
        shops.put("shop", sid, Value::record([("id", sid.into()), ("name", format!("shop {sid}").into())]));
    }
    let (reco, products, shops) = (Arc::new(reco), Arc::new(products), Arc::new(shops));

    let mut catalog = Catalog::default();
    let r_cand = catalog.add("candidates", "reco", reco.clone(), 100, Policy::AllowAll);
    let r_prod = catalog.add("product", "catalog", products.clone(), product_batch, Policy::AllowAll);
    let r_shop = catalog.add("shop", "merchant", shops.clone(), 100, shop_policy);

    let mut pb = PlanBuilder::default();

    // then(c, p): product exists
    let mut r = RegionBuilder::new();
    let (c, p) = (r.param(0), r.param(1));
    let pv = r.pure(builtins::unwrap, &[p]);
    let shop_id = r.field(pv, "shopId");
    let shop = r.get(r_shop, shop_id);
    let (id, title, seller, score) =
        (r.field(pv, "id"), r.field(pv, "title"), r.field(shop, "name"), r.field(c, "score"));
    let card = r.record(&[("id", id), ("title", title), ("seller", seller), ("score", score)]);
    let out = r.pure(builtins::some, &[card]);
    let then = pb.region(r, out);

    // else: product missing, drop the element
    let mut r = RegionBuilder::new();
    let none = r.konst(Value::none());
    let els = pb.region(r, none);

    // body(c): one candidate
    let mut r = RegionBuilder::new();
    let c = r.param(0);
    let pid = r.field(c, "productId");
    let p = r.fetch(r_prod, pid);
    let has = r.pure(builtins::is_some, &[p]);
    let out = r.branch(has, then, els, &[c, p]);
    let body = pb.region(r, out);

    // entry(viewer)
    let mut r = RegionBuilder::new();
    let viewer = r.param(0);
    let cands = r.get(r_cand, viewer);
    let mapped = r.map(cands, body, &[]);
    let out = r.pure(builtins::compact, &[mapped]);
    let entry = pb.region(r, out);

    Feed { catalog, plan: pb.finish(entry), reco, products, shops }
}

fn ids(v: &Value) -> Vec<Value> {
    let Value::Seq(cards) = v else { panic!("not a sequence: {v:?}") };
    cards.iter().map(|c| c.field("id").unwrap()).collect()
}

#[tokio::test]
async fn feed_runs_in_three_batches_and_keeps_order() {
    let f = feed(None, 100, Policy::AllowAll);
    let (out, stats) = exec(f.plan, f.catalog, "feed-api", vec![1.into()]).await;
    let out = out.unwrap();

    assert_eq!(ids(&out), (0..50i64).map(|i| Value::Int(i % 45)).collect::<Vec<_>>());
    let Value::Seq(cards) = &out else { unreachable!() };
    assert_eq!(cards[13].field("seller").unwrap(), Value::from("shop 1"));
    assert_eq!(cards[49].field("score").unwrap(), Value::from(49.0));

    // 1 candidate read + 50 product reads + 50 shop reads, as 3 native calls.
    assert_eq!(stats, Stats { reads: 101, keys: 1 + 45 + 12, rpcs: 3 });
    assert_eq!(f.reco.calls().len(), 1);
    assert_eq!(f.products.calls().iter().map(Vec::len).collect::<Vec<_>>(), [45]);
    assert_eq!(f.shops.calls().iter().map(Vec::len).collect::<Vec<_>>(), [12]);
}

#[tokio::test]
async fn missing_product_drops_one_card() {
    let f = feed(Some(7), 100, Policy::AllowAll);
    let (out, _) = exec(f.plan, f.catalog, "feed-api", vec![1.into()]).await;
    let got = ids(&out.unwrap());
    assert_eq!(got.len(), 49);
    assert!(!got.contains(&Value::Int(7)));
}

#[tokio::test]
async fn large_batch_is_chunked_without_losing_keys() {
    let f = feed(None, 20, Policy::AllowAll);
    let (out, stats) = exec(f.plan, f.catalog, "feed-api", vec![1.into()]).await;
    assert_eq!(ids(&out.unwrap()).len(), 50);
    assert_eq!(f.products.calls().iter().map(Vec::len).collect::<Vec<_>>(), [20, 20, 5]);
    assert_eq!(stats.keys, 1 + 45 + 12);
}

#[tokio::test]
async fn policy_denial_fails_the_query_before_any_backend_call() {
    let f = feed(None, 100, Policy::Service("storefront-api".into()));
    let (out, _) = exec(f.plan, f.catalog, "feed-api", vec![1.into()]).await;
    assert_eq!(out, Err(Error::Denied("shop".into())));
    assert!(f.shops.calls().is_empty());
}

#[tokio::test]
async fn get_on_missing_key_is_not_found() {
    let f = feed(None, 100, Policy::AllowAll);
    let (out, _) = exec(f.plan, f.catalog, "feed-api", vec![999.into()]).await;
    assert_eq!(out, Err(Error::NotFound("candidates".into())));
}

#[tokio::test(start_paused = true)]
async fn deadline_fails_the_query() {
    let mut slow = Fake { delay: Duration::from_millis(500), ..Default::default() };
    slow.put("slow", 1, Value::Unit);
    let mut catalog = Catalog::default();
    let res = catalog.add("slow", "slow", Arc::new(slow), 10, Policy::AllowAll);
    let plan = single_read(res);
    let limits = Limits { deadline: Duration::from_millis(100), ..Default::default() };
    let (out, _) = run(Arc::new(plan), Arc::new(catalog), caller("x"), limits, vec![1.into()]).await;
    assert_eq!(out, Err(Error::Deadline));
}

#[tokio::test]
async fn read_limit_fails_the_query() {
    let f = feed(None, 100, Policy::AllowAll);
    let limits = Limits { max_reads: 20, ..Default::default() };
    let (out, _) = run(Arc::new(f.plan), Arc::new(f.catalog), caller("feed-api"), limits, vec![1.into()]).await;
    assert_eq!(out, Err(Error::Limit("reads")));
}

/// entry(key) = res.get(key)
fn single_read(res: ResourceId) -> Plan {
    let mut pb = PlanBuilder::default();
    let mut r = RegionBuilder::new();
    let k = r.param(0);
    let out = r.get(res, k);
    let entry = pb.region(r, out);
    pb.finish(entry)
}

#[tokio::test]
async fn memo_views_shared_groups_and_untaken_branches() {
    let mut fake = Fake::default();
    fake.put("core", 1, "core".into());
    fake.put("lang", 1, "en".into());
    fake.put("never", 1, "x".into());
    let fake = Arc::new(fake);
    let mut catalog = Catalog::default();
    // Two resources backed by one RPC share a group.
    let core = catalog.add("core", "tweets", fake.clone(), 100, Policy::AllowAll);
    let lang = catalog.add("lang", "tweets", fake.clone(), 100, Policy::AllowAll);
    let never = catalog.add("never", "other", fake.clone(), 100, Policy::AllowAll);

    let mut pb = PlanBuilder::default();
    let mut r = RegionBuilder::new();
    let k = r.param(0);
    let out = r.get(never, k);
    let untaken = pb.region(r, out);
    let mut r = RegionBuilder::new();
    let unit = r.konst(Value::Unit);
    let taken = pb.region(r, unit);

    let mut r = RegionBuilder::new();
    let k = r.param(0);
    let a = r.get(core, k);
    let b = r.get(core, k); // same key and view: one physical request
    let l = r.get(lang, k); // other resource, same group: same native call
    let view = r.konst("fr");
    let c = r.read(core, k, view, false); // other view: separate call
    let no = r.konst(Value::Bool(false));
    let br = r.branch(no, untaken, taken, &[k]);
    let out = r.record(&[("a", a), ("b", b), ("l", l), ("c", c), ("br", br)]);
    let entry = pb.region(r, out);

    let (out, stats) = exec(pb.finish(entry), catalog, "x", vec![1.into()]).await;
    let out = out.unwrap();
    assert_eq!(out.field("a").unwrap(), out.field("b").unwrap());
    assert_eq!(out.field("l").unwrap(), Value::from("en"));
    assert_eq!(out.field("c").unwrap(), Value::some("core".into()));

    let mut sizes: Vec<usize> = fake.calls().iter().map(Vec::len).collect();
    sizes.sort();
    assert_eq!(sizes, [1, 2]); // {core@fr} and {core, lang}@unit
    assert!(fake.calls().iter().flatten().all(|(res, _)| res != "never"));
    assert_eq!(stats, Stats { reads: 4, keys: 3, rpcs: 2 });
}
