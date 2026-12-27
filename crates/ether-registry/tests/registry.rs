use axum::body::Body;
use axum::http::{Request, StatusCode};
use ether_registry::evaluate;
use etherd::Snapshot;
use serde_json::{json, Value as Json};
use std::collections::BTreeMap;
use tower::ServiceExt;

const COMMERCE: &str = include_str!("../../etherd/tests/catalog/commerce.ether");
const PROTO: &str = include_str!("../../etherd/tests/catalog/ecom.proto");
/// A second team's namespace that reads the first one's resources.
const ADS: &str = r#"
namespace ads
type Promo = { title: String, seller: String }
query promo(id: commerce.ProductId): Promo policy service("ads-api") =
  let card = commerce.productCard.get(id) in { title = card.title, seller = card.seller }
"#;

fn files(list: &[(&str, &str)]) -> BTreeMap<String, String> {
    list.iter().map(|(p, c)| (p.to_string(), c.to_string())).collect()
}
fn commerce(source: &str) -> BTreeMap<String, String> {
    files(&[("commerce.ether", source), ("ecom.proto", PROTO)])
}
/// A version of the commerce declarations with one piece of text replaced.
fn edited(from: &str, to: &str) -> String {
    assert!(COMMERCE.contains(from), "fixture changed: {from}");
    COMMERCE.replacen(from, to, 1)
}
fn refused(result: Result<Snapshot, Vec<String>>, want: &str) {
    let errors = result.err().unwrap_or_else(|| panic!("accepted, expected: {want}"));
    assert!(errors.iter().any(|e| e.contains(want)), "got: {errors:#?}\n want: {want}");
}

#[test]
fn publish_is_validated_against_the_whole_catalog() {
    let empty = Snapshot::new();
    let v1 = evaluate(&empty, "commerce", commerce(COMMERCE), false).unwrap();
    assert_eq!(v1["commerce"].len(), 2);
    // The registry adds the field numbers of the generated messages to the revision.
    let numbers: serde_json::Value = serde_json::from_str(&v1[""]["numbers.json"]).unwrap();
    assert_eq!(numbers["commerce.Product"]["title"], 3);
    // Publishing the same files again changes nothing.
    assert_eq!(evaluate(&v1, "commerce", commerce(COMMERCE), false).unwrap(), v1);

    // What etherd would refuse at startup, the registry refuses at publish.
    refused(evaluate(&empty, "commerce", files(&[("commerce.ether", COMMERCE)]), false), "ecom.proto");
    refused(evaluate(&empty, "commerce", commerce(&edited("s = shop.get(p.shopId)\n", "s = shop.get(p.id)\n")), false), "commerce.shop is keyed by commerce.ShopId");
    refused(evaluate(&empty, "commerce", commerce(&edited("price: Option[Float64], status", "price: Float64, status")), false), "but BatchGetProducts returns");
    refused(evaluate(&empty, "commerce", commerce("namespace commerce\ntype A = {"), false), "commerce/commerce.ether: line 2");

    // A namespace owns its names and its directory.
    refused(evaluate(&empty, "shop", commerce(COMMERCE), false), "files published as shop may only declare namespace shop, found namespace commerce");
    refused(evaluate(&empty, "misc", files(&[("a.ether", "type A = Int64")]), false), "found no namespace");
    refused(evaluate(&empty, "Commerce", commerce(COMMERCE), false), "bad namespace name");
    refused(evaluate(&empty, "commerce", files(&[("../commerce.ether", COMMERCE)]), false), "bad file path");
    refused(evaluate(&empty, "commerce", files(&[("/etc/x.ether", COMMERCE)]), false), "bad file path");
    refused(evaluate(&empty, "commerce", files(&[("run.sh", "echo")]), false), "bad file path");

    // Another team builds on commerce; commerce can then not pull a field out from under it.
    let v2 = evaluate(&v1, "ads", files(&[("ads.ether", ADS)]), false).unwrap();
    let narrower = edited("type ProductCard = { id: ProductId, title: String, seller: String }", "type ProductCard = { id: ProductId, title: String }");
    refused(evaluate(&v2, "commerce", commerce(&narrower), true), "query ads.promo");
    refused(evaluate(&v2, "commerce", BTreeMap::new(), true), "query ads.promo");
    // Without the dependent namespace the same change only breaks outside callers.
    refused(evaluate(&v1, "commerce", commerce(&narrower), false), "resource commerce.productCard: value changed");
    assert!(evaluate(&v2, "ads", BTreeMap::new(), true).unwrap().get("ads").is_none());
}

#[test]
fn breaking_changes_need_to_be_allowed() {
    let v1 = evaluate(&Snapshot::new(), "commerce", commerce(COMMERCE), false).unwrap();
    let without_query = COMMERCE[..COMMERCE.find("// Degrades instead").unwrap()].to_string();
    let cases = [
        (without_query, "query commerce.sellerName was removed"),
        (edited("type FeedCard = { id: ProductId, title: String, seller: String }", "type FeedCard = { id: ProductId, title: String }"), "query commerce.feed: result changed"),
        (edited("query productDetail(id: ProductId, locale: String)", "query productDetail(id: ProductId, locale: String, currency: String)"), "new parameter currency is required"),
        (edited("query sellerName(id: ShopId)", "query sellerName(shop: ShopId)").replace("shop.get(id).name", "commerce.shop.get(shop).name"), "parameter id was removed"),
        (edited("query feed(ids: Seq[ProductId], locale: String)", "query feed(ids: Seq[ProductId], locale: Option[String])").replace("{ locale = locale })\n    s =", "{ locale = \"en-US\" })\n    s ="), ""),
    ];
    for (source, want) in cases {
        if want.is_empty() {
            // Accepting more than before is fine.
            evaluate(&v1, "commerce", commerce(&source), false).unwrap();
            continue;
        }
        refused(evaluate(&v1, "commerce", commerce(&source), false), want);
        evaluate(&v1, "commerce", commerce(&source), true).unwrap_or_else(|e| panic!("{want}: {e:?}"));
    }
    // A field keeps its number when another is put in front of it.
    let reordered = edited("type FeedCard = { id: ProductId, title: String, seller: String }", "type FeedCard = { seller: String, id: ProductId, title: String }");
    let v2 = evaluate(&v1, "commerce", commerce(&reordered), false).unwrap();
    let numbers: Json = serde_json::from_str(&v2[""]["numbers.json"]).unwrap();
    assert_eq!(numbers["commerce.FeedCard"], json!({"id": 1, "title": 2, "seller": 3}));

    // Adding is never breaking: a field, an optional parameter, a query.
    let more = edited("type FeedCard = { id: ProductId, title: String, seller: String }", "type FeedCard = { id: ProductId, title: String, seller: String, shop: ShopId }")
        .replace("yield { id = p.id, title = p.title, seller = s.name }", "yield { id = p.id, title = p.title, seller = s.name, shop = s.id }")
        .replace("query sellerName(id: ShopId)", "query sellerName(id: ShopId, fallback: Option[String])")
        + "\nquery shopName(id: ShopId): String policy service(\"feed-api\") = shop.get(id).name\n";
    evaluate(&v1, "commerce", commerce(&more), false).unwrap();
}

/// The HTTP API against a real Postgres. Runs when ETHER_TEST_DATABASE_URL is set; that
/// database's registry tables are emptied first.
#[tokio::test]
async fn publish_poll_and_rollback_over_http() {
    let Ok(url) = std::env::var("ETHER_TEST_DATABASE_URL") else {
        eprintln!("skipped: ETHER_TEST_DATABASE_URL is not set");
        return;
    };
    let pool = ether_registry::connect(&url).await.unwrap();
    sqlx::query("UPDATE active SET revision = NULL").execute(&pool).await.unwrap();
    sqlx::query("TRUNCATE revisions CASCADE").execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO active (id, revision) VALUES (true, NULL) ON CONFLICT DO NOTHING").execute(&pool).await.unwrap();
    let app = ether_registry::router(pool, "test-token".into());
    let call = |method: &str, path: &str, token: &str, body: Json| {
        let request = Request::builder().method(method).uri(path).header("content-type", "application/json").header("authorization", format!("Bearer {token}"));
        let (app, request) = (app.clone(), request.body(Body::from(body.to_string())).unwrap());
        async move {
            let response = app.oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = axum::body::to_bytes(response.into_body(), 1 << 24).await.unwrap();
            (status, serde_json::from_slice::<Json>(&bytes).unwrap_or(Json::Null))
        }
    };
    let ok = "test-token";

    assert_eq!(call("GET", "/v1/active", "wrong", json!(null)).await.0, StatusCode::UNAUTHORIZED);
    assert_eq!(call("GET", "/v1/active", ok, json!(null)).await.0, StatusCode::NO_CONTENT);

    // check changes nothing; publish creates revision after revision.
    let v1 = json!({"files": commerce(COMMERCE), "note": "first"});
    let (status, body) = call("POST", "/v1/namespaces/commerce/check", ok, v1.clone()).await;
    assert_eq!((status, &body["ok"]), (StatusCode::OK, &json!(true)));
    assert_eq!(call("GET", "/v1/active", ok, json!(null)).await.0, StatusCode::NO_CONTENT);
    let (status, body) = call("POST", "/v1/namespaces/commerce/publish", ok, v1.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let first = body["revision"].as_i64().unwrap();
    let (_, body) = call("POST", "/v1/namespaces/commerce/publish", ok, v1).await;
    assert_eq!((&body["unchanged"], body["revision"].as_i64()), (&json!(true), Some(first)));
    let (status, body) = call("POST", "/v1/namespaces/ads/publish", ok, json!({"files": {"ads.ether": ADS}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let second = body["revision"].as_i64().unwrap();
    assert!(second > first);

    // A refused publish leaves the active revision alone.
    let (status, body) = call("POST", "/v1/namespaces/commerce/publish", ok, json!({"files": {}})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(body["errors"][0].as_str().unwrap().contains("query ads.promo"), "{body}");
    let (status, body) = call("POST", "/v1/namespaces/commerce/check", ok, json!({"files": {}})).await;
    assert_eq!((status, &body["ok"]), (StatusCode::OK, &json!(false)));

    // What etherd polls.
    let (status, body) = call("GET", "/v1/active", ok, json!(null)).await;
    assert_eq!((status, body["revision"].as_i64()), (StatusCode::OK, Some(second)));
    assert_eq!(body["catalog"]["ads"]["ads.ether"], ADS);
    assert_eq!(call("GET", &format!("/v1/active?after={second}"), ok, json!(null)).await.0, StatusCode::NO_CONTENT);

    // Interface files come from the active revision.
    let (status, body) = call("GET", "/v1/gen/proto", ok, json!(null)).await;
    assert_eq!((status, body["revision"].as_i64()), (StatusCode::OK, Some(second)));
    assert!(body["files"]["ads.proto"].as_str().unwrap().contains("rpc Promo(PromoRequest) returns (PromoResponse);"), "{body}");
    assert!(body["files"]["commerce.proto"].as_str().unwrap().contains("service CommerceQueries"));
    assert_eq!(call("GET", "/v1/gen/wsdl", ok, json!(null)).await.0, StatusCode::UNPROCESSABLE_ENTITY);

    // Rollback makes an earlier revision the active one; history is kept.
    let (status, _) = call("POST", "/v1/rollback", ok, json!({"revision": first})).await;
    assert_eq!(status, StatusCode::OK);
    let (status, body) = call("GET", &format!("/v1/active?after={second}"), ok, json!(null)).await;
    assert_eq!((status, body["revision"].as_i64()), (StatusCode::OK, Some(first)));
    assert!(body["catalog"].get("ads").is_none());
    assert_eq!(call("POST", "/v1/rollback", ok, json!({"revision": 999999})).await.0, StatusCode::NOT_FOUND);
    let (_, body) = call("GET", "/v1/revisions", ok, json!(null)).await;
    let list = body["revisions"].as_array().unwrap();
    assert_eq!((list.len(), &list[0]["namespace"], &list[1]["active"], &list[1]["note"]), (2, &json!("ads"), &json!(true), &json!("first")));
}

/// A client team publishes a GraphQL operation; after that, the teams whose data it
/// selects cannot take those fields away.
#[test]
fn published_graphql_operations_guard_the_fields_they_select() {
    let inventory = files(&[("inventory.ether", include_str!("../../etherd/tests/pilot/inventory.ether")), ("inventory.thrift", include_str!("../../etherd/tests/pilot/inventory.thrift"))]);
    let page = include_str!("../../etherd/tests/storefront/productPage.graphql");
    let v1 = evaluate(&Snapshot::new(), "commerce", commerce(COMMERCE), false).unwrap();
    let v2 = evaluate(&v1, "inventory", inventory.clone(), false).unwrap();

    // The operation is checked like everything else at publish.
    refused(evaluate(&v2, "storefront", files(&[("page.graphql", &page.replace("shop { name rating }", "shop { name stars }"))]), false), "storefront/page.graphql: line 9: field stars: no such field");
    refused(evaluate(&v2, "storefront", files(&[("page.graphql", "{ commerce_shop(id: 1) { name } }")]), false), "a persisted operation needs a name");
    // This version of the page also shows the product's status.
    let page = page.replace("    skus\n", "    skus status\n");
    let v3 = evaluate(&v2, "storefront", files(&[("page.graphql", &page)]), false).unwrap();

    // commerce drops a field the page selects: refused, naming the operation's file, even
    // when breaking changes are allowed.
    let without_status = edited("price: Option[Float64], status: Int64 }", "price: Option[Float64] }");
    refused(evaluate(&v3, "commerce", commerce(&without_status), true), "storefront/page.graphql: line 8: field status: no such field");
    // inventory stops attaching stock to Product: same.
    let mut detached = inventory.clone();
    let source = detached["inventory.ether"].replace("attach commerce.Product.stock = inventory.stockCached\n", "");
    detached.insert("inventory.ether".into(), source);
    refused(evaluate(&v3, "inventory", detached, true), "storefront/page.graphql: line 10: field stock: no such field");
    // Without the page, the same change goes through.
    evaluate(&v2, "commerce", commerce(&without_status), true).unwrap();

    // One query may call another; a query may not call itself.
    let calls = |body: &str| files(&[("ads.ether", &format!("namespace ads\nquery top(ids: Seq[commerce.ProductId]): Seq[commerce.FeedCard] policy service(\"ads-api\") = {body}\n"))]);
    evaluate(&v1, "ads", calls("commerce.feed(ids, \"en-GB\")"), false).unwrap();
    refused(evaluate(&v1, "ads", calls("ads.top(ids)"), false), "query ads.top calls itself");
    refused(evaluate(&v1, "ads", calls("commerce.feed(ids)"), false), "query commerce.feed takes 2 arguments, got 1");
}

/// Writes are declared with care and their promises to clients are kept.
#[test]
fn commands_are_checked_at_publish() {
    const ETHER: &str = include_str!("../../etherd/tests/pilot/inventory.ether");
    let inventory = |source: &str| files(&[("inventory.ether", source), ("inventory.thrift", include_str!("../../etherd/tests/pilot/inventory.thrift"))]);
    let change = |from: &str, to: &str| {
        assert!(ETHER.contains(from), "{from}");
        inventory(&ETHER.replace(from, to))
    };
    let v1 = evaluate(&Snapshot::new(), "commerce", commerce(COMMERCE), false).unwrap();
    let v2 = evaluate(&v1, "inventory", inventory(ETHER), false).unwrap();

    // The owner must say whether the command may be sent twice.
    refused(evaluate(&v1, "inventory", change("method = ReserveStock idempotent = false", "method = ReserveStock"), false), "must say `idempotent = true` or `idempotent = false`");
    // The declaration is checked against the service definition.
    refused(evaluate(&v1, "inventory", change("orderRef: String, region", "orderRef: Int64, region"), false), "ReserveStock: request field orderRef is String, but the argument has Int64");
    refused(evaluate(&v1, "inventory", change("quantity: Int64, orderRef", "orderRef"), false), "the request field quantity is required");
    refused(evaluate(&v1, "inventory", change("{ reserved: Bool, remaining: Int64 }", "{ reserved: Bool, left: Int64 }"), false), "declared to return");
    refused(evaluate(&v1, "inventory", change("method = ReserveStock", "method = Nope"), false), "unknown method Nope");
    // A write is not data: it cannot be read, cached or attached.
    let read = "\nquery hold(id: commerce.ProductId): Option[Reservation] policy service(\"checkout-api\") = reserve.fetch(id)\n";
    refused(evaluate(&v1, "inventory", inventory(&format!("{ETHER}{read}")), false), "`inventory.reserve` is a write (Execute); a query can only read");
    refused(evaluate(&v1, "inventory", change("source = stock ttl = 2s", "source = reserve ttl = 2s"), false), "type differs from its source");
    refused(evaluate(&v1, "inventory", change("attach commerce.Product.stock = inventory.stockCached", "attach commerce.Product.stock = inventory.reserve"), false), "is not a Fetch resource");

    // Compatibility: clients may keep sending what they send and reading what they read.
    let breaks = |files, want: &str| {
        refused(evaluate(&v2, "inventory", files, false), want);
    };
    breaks(change("orderRef: String, region: Option[String] }", "orderRef: String }"), "command inventory.reserve: argument changed");
    breaks(change("\nresource reserve", "\nresource hold"), "command inventory.reserve was removed");
    // Declaring it idempotent later is fine; taking that back is breaking.
    let v3 = evaluate(&v2, "inventory", change("idempotent = false", "idempotent = true"), false).unwrap();
    refused(evaluate(&v3, "inventory", inventory(ETHER), false), "command inventory.reserve is no longer idempotent");
    evaluate(&v3, "inventory", inventory(ETHER), true).unwrap();
}
