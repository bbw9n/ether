mod world;

use ether_catalog::decl::parse;
use ether_core::{run, Caller, Limits, Stats, Value};
use std::sync::Arc;
use world::{catalog_source, world, Fake};

/// Compile `query q<sig> = <body>` and run it. `sig` is written as in source: `(x: Int64): Int64`.
async fn eval(sig: &str, body: &str, args: Vec<Value>) -> (Result<Value, String>, Stats, Arc<Fake>) {
    eval_as("t", sig, body, args).await
}

async fn eval_as(caller: &str, sig: &str, body: &str, args: Vec<Value>) -> (Result<Value, String>, Stats, Arc<Fake>) {
    let (mut catalog, mut ids, fake) = world();
    let src = format!("{}query q{sig} policy service(\"t\") =\n{body}", catalog_source());
    let queries = match parse(&[&src]).and_then(|d| ether_ql::compile(&d, &mut catalog, &mut ids)) {
        Ok(q) => q,
        Err(e) => return (Err(e), Stats::default(), fake),
    };
    let caller = Caller { service: caller.into(), ..Default::default() };
    let (out, stats) = run(queries["commerce.q"].plan.clone(), Arc::new(catalog), caller, Limits::default(), args).await;
    (out.map_err(|e| e.to_string()), stats, fake)
}

async fn value(result: &str, body: &str) -> Value {
    eval(&format!("(): {result}"), body, vec![]).await.0.unwrap_or_else(|e| panic!("{body}\n  {e}"))
}

fn ints(xs: &[i64]) -> Value {
    Value::Seq(xs.iter().map(|x| Value::Int(*x)).collect())
}

/// The feed from section 10 of the plan, as written there: three native calls.
#[tokio::test]
async fn feed_from_source_runs_in_three_batches() {
    let sig = "(viewer: Int64): Seq[{ id: ProductId, title: String, seller: String, score: Float64 }]";
    let body = r#"
  for {
    c <- reco.candidates.get(viewer) |> take(50)
    Some(p) = commerce.product.fetch(c.productId)     // a deleted product drops the element
    shop = shop.get(p.shopId)
  } yield { id = p.id, title = p.title, seller = shop.name, score = c.score }"#;
    let (out, stats, _) = eval(sig, body, vec![1.into()]).await;
    let Value::Seq(cards) = out.unwrap() else { panic!() };

    // Only candidate 7 points at the deleted product (45..49 map to 0..4).
    assert_eq!(cards.len(), 49);
    let ids: Vec<Value> = cards.iter().map(|c| c.field("id").unwrap()).collect();
    assert_eq!(ids, (0..50i64).map(|i| i % 45).filter(|p| *p != 7).map(Value::Int).collect::<Vec<_>>());
    assert_eq!(cards[12].field("seller").unwrap(), Value::from("shop 1")); // product 13
    assert_eq!(cards[48].field("score").unwrap(), Value::from(49.0));
    assert_eq!(stats, Stats { reads: 1 + 50 + 49, keys: 1 + 45 + 12, rpcs: 3 });
}

/// Tier 1 computation from section 10.1: group, aggregate and sort fetched records.
#[tokio::test]
async fn collection_builtins_over_fetched_data() {
    let sig = "(shopId: ShopId): Seq[{ status: String, orders: Int64, total: Float64 }]";
    let body = r#"
  commerce.shopOrders.get(shopId)
    |> filter(o => o.status != "cancelled")
    |> groupBy(o => o.status)
    |> map(g => { status = g.key, orders = count(g.items), total = sum(g.items, o => o.amount) })
    |> sortBy(r => r.orders, Desc)"#;
    let (out, stats, _) = eval(sig, body, vec![3.into()]).await;
    let row = |status: &str, orders: i64, total: f64| {
        Value::record([("status", Value::from(status)), ("orders", orders.into()), ("total", total.into())])
    };
    assert_eq!(out.unwrap(), Value::Seq(vec![row("paid", 3, 16.5), row("shipped", 1, 7.5)]));
    assert_eq!(stats.rpcs, 1);
}

#[tokio::test]
async fn expressions() {
    assert_eq!(value("Int64", "1 + 2 * 3 - 8 / 4").await, Value::Int(5));
    assert_eq!(value("Int64", "(1 + 2) * 3").await, Value::Int(9));
    assert_eq!(value("Float64", "1.5 + 1").await, Value::from(2.5));
    assert_eq!(value("Bool", "-3 + 1 < 0 && !(2 >= 3) || false").await, Value::Bool(true));
    assert_eq!(value("Bool", r#""a" + "b" == "ab""#).await, Value::Bool(true));
    assert_eq!(value("Int64", "let x = 2 in let y = x * x in { a = x, b = { c = y } }.b.c").await, Value::Int(4));
    assert_eq!(value("String", "if 1 < 2 then \"yes\" else \"no\"").await, Value::from("yes"));
    assert_eq!(value("Int64", "Some(3) match { case Some(n) => n + 1\n case None => 0 }").await, Value::Int(4));
    assert_eq!(value("Int64", "None match { case Some(n) => n; case _ => 0 }").await, Value::Int(0));
    assert_eq!(value("Int64", "(1 == 2) match { case true => 1 case false => 2 }").await, Value::Int(2));
    // A record with more fields fits a narrower declared type; an integer fits a float.
    assert_eq!(value("{ a: Float64 }", "{ a = 1, b = \"extra\" }").await.field("a").unwrap(), Value::Int(1));
    assert_eq!(value("Option[Float64]", "if true then None else Some(2)").await, Value::none());
}

/// Values from the enclosing scope are visible inside functions, branches and loops.
#[tokio::test]
async fn sequences_and_closures() {
    let run = |result: &'static str, body: &'static str| async move {
        let args = vec![ints(&[5, 3, 5, 8, 1]), 2.into()];
        let sig = format!("(ids: Seq[Int64], k: Int64): {result}");
        eval(&sig, body, args).await.0.unwrap_or_else(|e| panic!("{body}\n  {e}"))
    };
    assert_eq!(run("Seq[Int64]", "ids |> distinct |> sortBy(x => x)").await, ints(&[1, 3, 5, 8]));
    assert_eq!(run("Seq[Int64]", "ids |> sortBy(x => x, Desc) |> take(k)").await, ints(&[8, 5]));
    assert_eq!(run("Option[Int64]", "{ lo = min(ids), hi = max(ids), n = count(ids) }.hi").await, Value::some(8.into()));
    assert_eq!(run("Int64", "ids |> map(x => x * k) |> filter(x => x > 6) |> sum").await, Value::Int(36));
    assert_eq!(run("Seq[Int64]", "intersect(ids, for { x <- ids } yield x + k)").await, ints(&[5, 3, 5]));
    assert_eq!(run("Int64", "let xs = for { x <- take(distinct(ids), 3) } yield x * 10 in sum(xs)").await, Value::Int(160));
    // A branch inside a loop, each side using a different outer value.
    let body = "for { x <- ids; y = x * k } yield if x > 4 then y + k else (if x == 1 then k else 0 - y)";
    assert_eq!(run("Seq[Int64]", body).await, ints(&[12, -6, 12, 18, 2]));
    // Reads inside a function are batched like any other: 4 distinct shops, one call.
    let body = "ids |> distinct |> map(id => commerce.shop.get(id).name) |> count";
    let (out, stats, _) = eval("(ids: Seq[ShopId]): Int64", body, vec![ints(&[5, 3, 5, 8, 1])]).await;
    assert_eq!((out.unwrap(), stats.rpcs, stats.keys), (Value::Int(4), 1, 4));
}

/// Only the chosen side of a branch reads, and a missing key under `get` fails the query.
#[tokio::test]
async fn branches_and_missing_keys() {
    let body = "if flag then commerce.product.get(7).title else \"skipped\"";
    let (out, stats, _) = eval("(flag: Bool): String", body, vec![Value::Bool(false)]).await;
    assert_eq!((out.unwrap(), stats.rpcs), (Value::from("skipped"), 0));
    let (out, stats, _) = eval("(flag: Bool): String", body, vec![Value::Bool(true)]).await;
    assert!(out.unwrap_err().contains("NotFound"));
    assert_eq!(stats.rpcs, 1);
    let body = "commerce.product.fetch(7) match { case Some(p) => p.title case None => \"gone\" }";
    assert_eq!(value("String", body).await, Value::from("gone"));
}

/// A view field left out takes its declared default.
#[tokio::test]
async fn view_defaults_are_filled_in() {
    let view = |locale: &str, currency: &str| Value::record([("locale", Value::from(locale)), ("currency", currency.into())]);
    let seen = |body: &'static str| async move {
        let (out, _, fake) = eval("(): String", body, vec![]).await;
        out.unwrap_or_else(|e| panic!("{body}\n  {e}"));
        let views = fake.views.lock().unwrap().clone();
        views
    };
    assert_eq!(seen("localized.get(1).title").await, vec![view("en-US", "USD")]);
    assert_eq!(seen("localized.get(1, { currency = \"IDR\" }).title").await, vec![view("en-US", "IDR")]);
    assert_eq!(seen("localized.get(1, { locale = \"th-TH\", currency = \"THB\" }).title").await, vec![view("th-TH", "THB")]);
    assert_eq!(seen("product.get(1).title").await, vec![Value::Unit]);
}

#[tokio::test]
async fn type_errors() {
    let cases = [
        // IDs are nominal: a shop ID or a computed integer is not a product ID.
        ("(s: ShopId): String", "product.get(s).title", "commerce.product is keyed by commerce.ProductId, got commerce.ShopId"),
        ("(n: Int64): String", "product.get(n + 1).title", "keyed by commerce.ProductId, got Int64"),
        ("(p: ProductId): Int64", "p + 1", "`+` cannot be applied to (commerce.ProductId, Int64)"),
        ("(p: ProductId, s: ShopId): Bool", "p == s", "`==` cannot be applied to (commerce.ProductId, commerce.ShopId)"),
        // Options must be opened before use.
        ("(): String", "product.fetch(1).title", "match on it first, or use `get` instead of `fetch`"),
        ("(): String", "product.get(1).nope", "no field `nope` in { id: commerce.ProductId"),
        ("(): String", "product.get(1).title.x", "`.x` on String, which is not a record"),
        ("(): Int64", "for { Some(x) = 1 } yield x", "must start with a generator"),
        ("(ids: Seq[Int64]): Seq[Int64]", "for { i <- ids; Some(x) = i } yield x", "`Some(x) = ...` needs an Option, got Int64"),
        ("(): Int64", "1 match { case Some(x) => x case None => 0 }", "need an Option, got Int64"),
        ("(): Int64", "1 match { case true => 1 case false => 0 }", "need a Bool, got Int64"),
        // Results.
        ("(): Int64", "\"text\"", "the body is String, but the query is declared to return Int64"),
        ("(): Int64", "1.5", "the body is Float64"),
        ("(): { a: Int64, b: Int64 }", "{ a = 1 }", "declared to return { a: Int64, b: Int64 }"),
        ("(): Int64", "if true then 1 else \"x\"", "the branches have different types: Int64 and String"),
        ("(): Int64", "if 1 then 1 else 2", "the condition of `if` is Int64, not Bool"),
        // Built-ins.
        ("(): Bool", "1 < \"a\"", "`<` cannot be applied to (Int64, String)"),
        ("(): Bool", "!1", "`!` cannot be applied to (Int64)"),
        ("(): Int64", "take(1)", "`take` cannot be applied to (Int64)"),
        ("(): Int64", "count(3)", "`count` cannot be applied to (Int64)"),
        ("(ids: Seq[String]): Int64", "sum(ids)", "`sum` cannot be applied to (Seq[String])"),
        ("(ids: Seq[Int64]): Seq[Int64]", "compact(ids)", "compact needs a sequence of options"),
        ("(ids: Seq[Int64]): Seq[Int64]", "ids |> filter(x => x + 1)", "a filter predicate must be Bool, got Int64"),
        ("(n: Int64): Seq[Int64]", "n |> map(x => x)", "`map` needs a sequence, got Int64"),
        ("(n: Int64): Seq[Int64]", "for { x <- n } yield x", "`x <- ...` needs a sequence, got Int64"),
        // Views.
        ("(): String", "strict.get(1).title", "the view of commerce.strict needs { locale: String }"),
        ("(): String", "localized.get(1, { locale = 5 }).title", "the view of commerce.localized needs { locale: String }"),
        ("(): String", "product.get(1, { locale = \"x\" }).title", "the view of commerce.product needs Unit"),
    ];
    for (sig, body, want) in cases {
        let err = eval(sig, body, vec![]).await.0.err().unwrap_or_else(|| panic!("accepted: {body}"));
        assert!(err.contains(want), "{body}\n  got: {err}\n  want: {want}");
    }
}

#[tokio::test]
async fn compile_errors_name_the_line() {
    let cases = [
        ("\n\n  nope + 1", "nope` (line", "unknown name `nope`"),
        ("commerce.nope.get(1)", "", "unknown resource `commerce.nope`"),
        ("let p = 1 in p.get(1)", "", "`p` is a value, not a resource"),
        ("commerce.shop.list(1)", "", "`list` is not supported"),
        ("commerce.shop.get()", "", "takes a key and an optional view"),
        ("frobnicate(1)", "", "unknown function `frobnicate`"),
        ("Some(1) match { case Some(x) => x }", "", "no case for None"),
        ("true match { case true => 1 }", "", "no case for false"),
        ("ids |> filter(id => commerce.shop.get(1).name == \"x\")", "", "must be pure"),
        ("ids |> count(x => x)", "", "`count` does not take a function"),
        ("let f = x => x in 1", "", "only allowed as an argument"),
        ("for { y = 1 } yield y", "", "must start with a generator"),
        ("for { x <- ids; y <- ids } yield x", "", "only one generator"),
        ("{ a = 1, a = 2 }", "", "field a set twice"),
        ("1 + ", "", "expected an expression"),
        ("1 2", "", "after the expression"),
        ("let x = 1", "", "expected `in`"),
    ];
    let first_line = catalog_source().lines().count() + 2; // the body starts after the `query` line
    for (body, _, want) in cases {
        let err = eval("(ids: Seq[Int64]): Int64", body, vec![]).await.0.err().unwrap_or_else(|| panic!("accepted: {body}"));
        assert!(err.contains(want), "{body}\n  got: {err}\n  want: {want}");
    }
    let err = eval("(): Int64", "\n\n  nope + 1", vec![]).await.0.unwrap_err();
    assert!(err.contains(&format!("line {}: unknown name", first_line + 2)), "{err}");
    // A declaration needs a policy, and its types must exist.
    assert!(parse(&["query q(): Int64 = 1"]).unwrap_err().contains("missing policy"));
    assert!(parse(&["query q(x: Nope): Int64 policy service(\"t\") = 1"]).unwrap_err().contains("unknown type Nope"));
}

/// Arguments that arrive from outside are shaped to the declared parameter types.
#[test]
fn arguments_are_coerced_to_parameter_types() {
    let (mut catalog, mut ids, _) = world();
    let sig = "(id: ProductId, ratio: Float64, tag: Option[String], page: { size: Int64, after: Option[Int64] }): Int64";
    let src = format!("{}query q{sig} policy service(\"t\") = 1", catalog_source());
    let q = ether_ql::compile(&parse(&[&src]).unwrap(), &mut catalog, &mut ids).unwrap().remove("commerce.q").unwrap();
    let ty = |name: &str| &q.params.iter().find(|(n, _)| n == name).unwrap().1;

    assert_eq!(ty("id").coerce(7.into()), Ok(Value::Int(7)));
    assert!(ty("id").coerce("7".into()).unwrap_err().contains("expected commerce.ProductId, got a string"));
    assert_eq!(ty("ratio").coerce(2.into()), Ok(Value::from(2.0)));
    assert_eq!(ty("tag").coerce("x".into()), Ok(Value::some("x".into())));
    assert_eq!(ty("tag").coerce(Value::none()), Ok(Value::none()));
    assert!(ty("id").coerce(Value::none()).is_err());
    let page = Value::record([("size", Value::Int(20)), ("junk", Value::Bool(true))]);
    let want = Value::record([("size", Value::Int(20)), ("after", Value::none())]);
    assert_eq!(ty("page").coerce(page), Ok(want));
    assert!(ty("page").coerce(Value::record([("size", Value::from("big"))])).unwrap_err().contains("size: expected Int64"));
}

/// `attempt` turns a transport failure into a value, and nothing else.
#[tokio::test]
async fn attempt_captures_transport_failures_only() {
    let handled = "match { case Ok(n) => n case Err(e) => \"fallback: \" + e }";
    assert_eq!(value("String", &format!("attempt(shop.get(1).name) {handled}")).await, Value::from("shop 1"));
    assert_eq!(value("String", &format!("attempt(flaky.get(1).name) {handled}")).await, Value::from("fallback: boom"));
    // The rest of the query is unaffected by the failed part.
    let body = "{ shop = shop.get(2).name, extra = attempt(flaky.fetch(2)) match { case Ok(s) => 1 case _ => 0 } }";
    let out = value("{ shop: String, extra: Int64 }", body).await;
    assert_eq!((out.field("shop").unwrap(), out.field("extra").unwrap()), (Value::from("shop 2"), Value::Int(0)));
    // As a value it is `{ ok }` or `{ error }`.
    assert_eq!(value("Result[String]", "attempt(shop.get(1).name)").await, Value::record([("ok", Value::from("shop 1"))]));
    // A missing key or a refused read is not a transport failure.
    let (out, _, _) = eval("(): String", &format!("attempt(product.get(7).title) {handled}"), vec![]).await;
    assert!(out.unwrap_err().contains("NotFound"));
    let (out, _, _) = eval_as("stranger", "(): String", &format!("attempt(card.get(1).title) {handled}"), vec![]).await;
    assert!(out.unwrap_err().contains("Denied"));

    for (body, want) in [
        ("1 match { case Ok(x) => x case Err(e) => 0 }", "need the result of `attempt`, got Int64"),
        ("attempt(1) match { case Ok(x) => x }", "no case for Err"),
        ("attempt(1) + 1", "`+` cannot be applied to (Result[Int64], Int64)"),
        ("attempt(1, 2)", "attempt takes one expression"),
    ] {
        let err = eval("(): Int64", body, vec![]).await.0.unwrap_err();
        assert!(err.contains(want), "{body}\n  got: {err}\n  want: {want}");
    }
}

/// A computed resource reads like any other, and its own reads join the caller's batches.
#[tokio::test]
async fn computed_resources() {
    let body = "for { c <- reco.candidates.get(1); Some(k) = card.fetch(c.productId) } yield k.seller";
    let (out, stats, _) = eval("(): Seq[String]", body, vec![]).await;
    let Value::Seq(sellers) = out.unwrap() else { panic!() };
    assert_eq!((sellers.len(), &sellers[12]), (49, &Value::from("shop 1")));
    // 50 card reads over 45 products, each product and shop fetched once, in 3 native calls.
    assert_eq!(stats, Stats { reads: 1 + 50 + 45 + 44, keys: 1 + 45 + 12, rpcs: 3 });

    // The same product through the computed resource and directly is one fetch.
    let (out, stats, _) = eval("(): Bool", "card.get(3).title == product.get(3).title", vec![]).await;
    assert_eq!((out.unwrap(), stats.keys, stats.rpcs), (Value::Bool(true), 2, 2));

    assert!(eval("(): String", "card.get(7).title", vec![]).await.0.unwrap_err().contains("NotFound"));
    // Its policy is checked against the caller of the query.
    assert!(eval_as("stranger", "(): String", "card.get(1).title", vec![]).await.0.unwrap_err().contains("Denied"));
    let err = eval("(s: ShopId): String", "card.get(s).title", vec![]).await.0.unwrap_err();
    assert!(err.contains("commerce.card is keyed by commerce.ProductId, got commerce.ShopId"), "{err}");
}

#[test]
fn computed_resource_errors() {
    let meta = r#"owner = "o" contact = "c" lifecycle = Production description = "d" policy = service("t")"#;
    let compile = |extra: String| {
        let (mut catalog, mut ids, _) = world();
        let src = format!("{}{extra}", catalog_source());
        parse(&[&src]).and_then(|d| ether_ql::compile(&d, &mut catalog, &mut ids).map(|_| ())).unwrap_err()
    };
    let one = |name: &str, body: &str| format!("resource {name}: Fetch[ProductId, Unit, Card] = computed {{ {meta} fetch = (id, view) => {body} }}\n");

    let err = compile(one("bad", "product.get(id)"));
    assert!(err.contains("resource commerce.bad") && err.contains("fetch must return Option[{ id: commerce.ProductId, seller: String, title: String }]"), "{err}");
    let err = compile(one("bad", "nope.fetch(id)"));
    assert!(err.contains("unknown resource `nope`"), "{err}");
    // Reading each other in a ring, or itself, would never finish.
    let err = compile(one("a", "b.fetch(id)") + &one("b", "c.fetch(id)") + &one("c", "a.fetch(id)"));
    assert!(err.contains("depend on each other in a cycle"), "{err}");
    assert!(compile(one("selfish", "selfish.fetch(id)")).contains("cycle"));
    // Declared later is fine.
    let (mut catalog, mut ids, _) = world();
    let src = format!("{}{}{}", catalog_source(), one("first", "second.fetch(id)"), one("second", "card.fetch(id)"));
    ether_ql::compile(&parse(&[&src]).unwrap(), &mut catalog, &mut ids).unwrap();
}
