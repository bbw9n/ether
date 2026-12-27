//! The engine against a reference interpreter that does the obvious thing: evaluate each
//! node in order, one backend call per read, no batching, no memo, no concurrency. Both
//! must produce the same value or the same error for every query.

mod world;

use ether_catalog::decl::parse;
use ether_core::{run, Backing, Call, Caller, Catalog, Error, Limits, Op, Outcome, Plan, RegionId, ResourceId, Value};
use futures::future::{BoxFuture, FutureExt};
use std::sync::Arc;
use world::{catalog_source, world};

struct Reference<'a> {
    catalog: &'a Catalog,
    caller: Arc<Caller>,
}

impl Reference<'_> {
    fn region<'a>(&'a self, plan: &'a Plan, rid: RegionId, params: Vec<Value>) -> BoxFuture<'a, Result<Value, Error>> {
        async move {
            let region = &plan.regions[rid];
            let mut vals: Vec<Value> = Vec::new();
            for op in &region.nodes {
                let args = |ns: &[usize]| ns.iter().map(|n| vals[*n].clone()).collect::<Vec<_>>();
                let v = match op {
                    Op::Param(i) => params[*i].clone(),
                    Op::Const(v) => v.clone(),
                    Op::Field(n, name) => vals[*n].field(name)?,
                    Op::Record(fields) => Value::record(fields.iter().map(|(k, n)| (k.clone(), vals[*n].clone()))),
                    Op::Pure(f, ns) => f(&args(ns))?,
                    Op::Read { resource, key, view, require } => {
                        self.read(*resource, vals[*key].clone(), vals[*view].clone(), *require).await?
                    }
                    Op::Branch { cond, then, els, captures } => {
                        let chosen = if vals[*cond] == Value::Bool(true) { then } else { els };
                        self.region(plan, *chosen, args(captures)).await?
                    }
                    Op::Map { input, body, captures } => {
                        let Value::Seq(items) = vals[*input].clone() else { panic!("map over a non-sequence") };
                        let mut out = Vec::new();
                        for item in items {
                            let params = [vec![item], args(captures)].concat();
                            out.push(self.region(plan, *body, params).await?);
                        }
                        Value::Seq(out)
                    }
                    Op::Attempt { body, captures } => match self.region(plan, *body, args(captures)).await {
                        Ok(v) => Value::record([("ok", v)]),
                        Err(Error::Transport(m)) => Value::record([("error", Value::Str(m))]),
                        Err(e) => return Err(e),
                    },
                };
                vals.push(v);
            }
            Ok(vals[region.result].clone())
        }
        .boxed()
    }

    async fn read(&self, id: ResourceId, key: Value, view: Value, require: bool) -> Result<Value, Error> {
        let res = &self.catalog.resources[id];
        if !res.policy.allows(&self.caller) {
            return Err(Error::Denied(res.name.to_string()));
        }
        let found = match &res.backing {
            Backing::Connector { connector, .. } => {
                let call = Call { caller: self.caller.clone(), view, requests: vec![(res.name.clone(), key)] };
                match connector.fetch_many(call).await.map_err(Error::Transport)?.remove(0) {
                    Outcome::Found(v) => Some(v),
                    Outcome::Missing => None,
                    Outcome::Failed(e) => return Err(Error::Transport(e)),
                }
            }
            Backing::Computed(plan) => {
                let plan = plan.as_ref().unwrap();
                match self.region(plan, plan.entry, vec![key, view]).await? {
                    Value::Opt(v) => v.map(|v| *v),
                    other => panic!("computed resource returned {other:?}"),
                }
            }
        };
        match (found, require) {
            (Some(v), true) => Ok(v),
            (Some(v), false) => Ok(Value::some(v)),
            (None, false) => Ok(Value::none()),
            (None, true) => Err(Error::NotFound(res.name.to_string())),
        }
    }
}

fn ints(xs: &[i64]) -> Value {
    Value::Seq(xs.iter().map(|x| Value::Int(*x)).collect())
}

#[tokio::test]
async fn engine_matches_the_sequential_reference() {
    let feed = "for { c <- reco.candidates.get(viewer) |> take(50)
                      Some(p) = product.fetch(c.productId)
                      s = shop.get(p.shopId) }
                yield { id = p.id, title = p.title, seller = s.name, score = c.score }";
    let stats = "shopOrders.get(s) |> filter(o => o.status != \"cancelled\") |> groupBy(o => o.status)
                 |> map(g => { status = g.key, n = count(g.items), total = sum(g.items, o => o.amount) })
                 |> sortBy(r => r.n, Desc)";
    let handled = "match { case Ok(n) => n case Err(e) => \"fallback: \" + e }";
    let flaky = format!("for {{ id <- ids }} yield {{ a = shop.get(id).name, b = attempt(flaky.get(id).name) {handled} }}");
    let ids = || ints(&[5, 3, 5, 8, 1, 7, 11, 3]);
    // (caller, signature, body, arguments)
    let cases: Vec<(&str, &str, &str, Vec<Value>)> = vec![
        ("t", "(viewer: Int64): Seq[{ id: ProductId, title: String, seller: String, score: Float64 }]", feed, vec![1.into()]),
        ("t", "(viewer: Int64): Seq[{ id: ProductId }]", feed, vec![2.into()]), // no candidates: NotFound
        ("t", "(s: ShopId): Seq[{ status: String, n: Int64, total: Float64 }]", stats, vec![3.into()]),
        ("t", "(ids: Seq[ProductId]): Seq[Option[Card]]", "for { id <- ids } yield card.fetch(id)", vec![ids()]),
        ("t", "(ids: Seq[ProductId]): Seq[String]", "for { id <- ids; Some(c) = card.fetch(id) } yield c.seller + \"/\" + product.get(id).title", vec![ids()]),
        ("t", "(ids: Seq[ProductId]): Seq[String]", "ids |> map(id => card.get(id).title)", vec![ids()]), // 7 is missing
        ("stranger", "(ids: Seq[ProductId]): Seq[Option[Card]]", "for { id <- ids } yield card.fetch(id)", vec![ids()]), // denied
        ("t", "(ids: Seq[ShopId]): Seq[{ a: String, b: String }]", &flaky, vec![ints(&[1, 2, 1])]),
        ("t", "(ids: Seq[ShopId]): Seq[String]", "ids |> map(id => flaky.get(id).name)", vec![ints(&[1])]), // transport
        ("t", "(ids: Seq[ProductId]): Seq[String]", "ids |> distinct |> map(id => localized.fetch(id, { currency = \"IDR\" }) match { case Some(p) => p.title case None => \"-\" })", vec![ids()]),
        ("t", "(ids: Seq[Int64], k: Int64): Seq[Int64]", "for { x <- ids; y = x * k } yield if x > 4 then y + k else (if x == 1 then k else 0 - y)", vec![ids(), 2.into()]),
        ("t", "(ids: Seq[Int64], k: Int64): Int64", "ids |> map(x => x / (x - k)) |> sum", vec![ids(), 2.into()]),
        ("t", "(ids: Seq[Int64], k: Int64): Int64", "ids |> map(x => x / (x - k)) |> sum", vec![ids(), 5.into()]), // division by zero
        ("t", "(flag: Bool): String", "if flag then product.get(7).title else shop.get(1).name", vec![Value::Bool(false)]),
        ("t", "(flag: Bool): String", "if flag then product.get(7).title else shop.get(1).name", vec![Value::Bool(true)]),
    ];

    let (mut total_engine, mut total_reference) = (0, 0);
    for (caller, sig, body, args) in cases {
        let src = format!("{}query q{sig} policy service(\"t\") =\n{body}", catalog_source());
        let decls = parse(&[&src]).unwrap();
        let caller = Caller { service: caller.into(), ..Default::default() };
        let compile = |catalog: &mut Catalog, ids: &mut _| {
            ether_ql::compile(&decls, catalog, ids).unwrap_or_else(|e| panic!("{body}\n  {e}")).remove("commerce.q").unwrap().plan
        };

        // Separate worlds, so each side's backend calls are counted on their own.
        let (mut catalog, mut ids, engine_backend) = world();
        let plan = compile(&mut catalog, &mut ids);
        let (engine, stats) = run(plan, Arc::new(catalog), caller.clone(), Limits::default(), args.clone()).await;

        let (mut catalog, mut ids, reference_backend) = world();
        let plan = compile(&mut catalog, &mut ids);
        let reference = Reference { catalog: &catalog, caller: Arc::new(caller) };
        let expected = reference.region(&plan, plan.entry, args).await;

        assert_eq!(engine, expected, "{body}");
        let (e, r) = (engine_backend.views.lock().unwrap().len(), reference_backend.views.lock().unwrap().len());
        assert_eq!(e, stats.rpcs, "{body}");
        // A request that fails stops early on either side, so only compare successes.
        if engine.is_ok() {
            assert!(e <= r, "{body}: engine made {e} calls, the reference {r}");
            total_engine += e;
            total_reference += r;
        }
    }
    // Same answers for a fraction of the backend calls.
    assert!(total_engine * 5 < total_reference, "{total_engine} vs {total_reference}");
    println!("backend calls: engine {total_engine}, sequential reference {total_reference}");
}
