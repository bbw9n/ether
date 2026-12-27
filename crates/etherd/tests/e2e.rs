//! The runtime protobuf codec and HTTP/2 client against an independent implementation
//! (tests/mock_grpc), through the catalog loader, the engine and the HTTP server.

mod mock_grpc;
mod mock_thrift;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use ether_catalog::adapter::Adapter;
use ether_catalog::decl::parse;
use ether_grpc::GrpcRpc;
use etherd::{load, router, App};
use ether_core::{run, Caller, Stats, Value};
use mock_grpc::Seen;
use serde_json::{json, Value as Json};
use std::sync::Arc;
use tower::ServiceExt;

/// Starts the mock services and loads tests/catalog against them.
async fn app() -> (App, Seen) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Seen::default();
    tokio::spawn(mock_grpc::serve(listener, seen.clone()));

    let services = [("catalog.product".to_string(), addr.clone()), ("merchant.shop".to_string(), addr)].into();
    (load("tests/catalog".as_ref(), &services).unwrap(), seen)
}

async fn cards(ids: Vec<i64>) -> (ether_core::Result<Value>, Stats, Seen) {
    let (app, seen) = app().await;
    let caller = Caller { service: "feed-api".into(), ..Default::default() };
    let args = vec![Value::Seq(ids.into_iter().map(Value::Int).collect())];
    let (out, stats) = run(app.queries["commerce.cards"].plan.clone(), app.catalog, caller, app.limits, args).await;
    (out, stats, seen)
}

#[tokio::test]
async fn feed_over_real_grpc() {
    let ids: Vec<i64> = (0..30).chain([1000]).chain(0..15).collect();
    let (out, stats, seen) = cards(ids).await;
    let Value::Seq(cards) = out.unwrap() else { panic!() };

    assert_eq!(cards.len(), 46);
    assert_eq!(cards[30], Value::none());
    let card = |i: usize| match &cards[i] {
        Value::Opt(Some(c)) => (**c).clone(),
        c => panic!("{c:?}"),
    };
    assert_eq!(card(13).field("title").unwrap(), Value::from("product 13 (fr-FR)"));
    assert_eq!(card(13).field("seller").unwrap(), Value::from("shop 1"));
    assert_eq!(card(13).field("price").unwrap(), Value::some(Value::from(13.5)));
    assert_eq!(card(12).field("price").unwrap(), Value::none());
    assert_eq!(card(12).field("skus").unwrap(), Value::Seq(vec![120.into(), 121.into()]));
    assert_eq!(card(31), card(0));

    // 31 distinct product keys at maxBatch 20 = 2 calls, then 12 shops in 1 call.
    assert_eq!(stats, Stats { reads: 46 + 45, keys: 31 + 12, rpcs: 3 });
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().all(|c| c.3.as_deref() == Some("feed-api")), "caller identity reaches the backend");
    assert!(seen.iter().filter(|c| c.0 == "BatchGetProducts").all(|c| c.2 == "fr-FR"));
    let shops = seen.iter().find(|c| c.0 == "BatchGetShops").unwrap();
    assert_eq!((shops.1.len(), shops.2.as_str()), (12, ""));
}

#[tokio::test]
async fn grpc_status_fails_the_query() {
    let (out, _, _) = cards(vec![1, 666]).await;
    let err = format!("{:?}", out.unwrap_err());
    assert!(err.contains("grpc status 7: no"), "{err}");
}

#[test]
fn rejects_bad_mappings() {
    let rpc = Arc::new(GrpcRpc::new("ecom.proto", "tests/catalog", "x:1").unwrap());
    let bad = include_str!("catalog/commerce.ether").replace("results = \"shops\"", "results = \"shopz\"");
    let decls = parse(&[&bad]).unwrap();
    let err = Adapter::from_decl(&decls.resources["commerce.shop"], &decls, rpc).err().unwrap();
    assert!(err.contains("response field shopz is not a list or map"), "{err}");
    assert!(GrpcRpc::new("nope.proto", "tests/catalog", "x:1").is_err());
    assert!(load("tests/catalog".as_ref(), &Default::default()).err().unwrap().contains("no address for service"));
}

#[tokio::test]
async fn http_front_door() {
    let (app, seen) = app().await;
    let app = router(etherd::live(app));
    let call = |path: &str, caller: Option<&str>, body: Json| {
        let mut req = Request::post(path).header("content-type", "application/json");
        if let Some(c) = caller {
            req = req.header("x-ether-caller", c);
        }
        let (app, req) = (app.clone(), req.body(Body::from(body.to_string())).unwrap());
        async move {
            let resp = app.oneshot(req).await.unwrap();
            let status = resp.status();
            let bytes = axum::body::to_bytes(resp.into_body(), 1 << 20).await.unwrap();
            (status, serde_json::from_slice::<Json>(&bytes).unwrap())
        }
    };

    // A registered query: arguments by name, result and stats back as JSON.
    let (status, body) = call("/v1/query/commerce.cards", Some("feed-api"), json!({"ids": [3, 1000, 3]})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"][0]["title"], "product 3 (fr-FR)");
    assert_eq!(body["data"][0]["price"], 3.5);
    assert_eq!(body["data"][0]["seller"], "shop 3");
    assert_eq!(body["data"][1], Json::Null);
    assert_eq!(body["stats"], json!({"reads": 5, "keys": 3, "rpcs": 2}));

    // Any resource is fetchable by key, in request order, with the view passed through.
    let fetch = json!({"keys": [7, 99, 2], "view": {"locale": "th-TH"}});
    let (status, body) = call("/v1/fetch/commerce.product", Some("feed-api"), fetch).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"][0]["title"], "product 7 (th-TH)");
    assert_eq!(body["data"][0]["shopId"], 7);
    assert_eq!(body["data"][1], Json::Null);
    assert_eq!(body["data"][2]["skus"], json!([20, 21]));
    assert_eq!(body["stats"]["rpcs"], 1);

    // Identity and policy: no caller, a caller the query refuses, a caller the resource refuses.
    let calls_before = seen.lock().unwrap().len();
    let (status, _) = call("/v1/query/commerce.cards", None, json!({"ids": [1]})).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _) = call("/v1/query/commerce.cards", Some("other"), json!({"ids": [1]})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = call("/v1/fetch/commerce.shop", Some("other"), json!({"keys": [1]})).await;
    assert_eq!((status, body["error"]["kind"].as_str()), (StatusCode::FORBIDDEN, Some("Denied")));
    assert_eq!(seen.lock().unwrap().len(), calls_before, "refused requests reach no backend");

    // Bad requests and backend failures.
    let (status, _) = call("/v1/query/nope", Some("feed-api"), json!({})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, body) = call("/v1/query/commerce.cards", Some("feed-api"), json!({})).await;
    assert_eq!((status, body["error"]["kind"].as_str()), (StatusCode::BAD_REQUEST, Some("BadRequest")));
    let (status, _) = call("/v1/fetch/commerce.product", Some("feed-api"), json!({"keys": 5})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let (status, body) = call("/v1/fetch/commerce.product", Some("feed-api"), json!({"keys": [1, "2"]})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["message"], "key: expected commerce.ProductId, got a string");
    let (status, body) = call("/v1/fetch/commerce.product", Some("feed-api"), json!({"keys": [1], "view": {"locale": 5}})).await;
    assert_eq!((status, body["error"]["message"].as_str()), (StatusCode::BAD_REQUEST, Some("view: locale: expected String, got an integer")));
    let (status, _) = call("/v1/fetch/commerce.shop", Some("feed-api"), json!({"keys": [1], "view": {"x": 1}})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // With no view, the declared default locale is sent.
    let (status, body) = call("/v1/fetch/commerce.product", Some("feed-api"), json!({"keys": [5]})).await;
    assert_eq!((status, &body["data"][0]["title"]), (StatusCode::OK, &json!("product 5 (en-US)")));

    // The queries that used to be built by hand in Rust, now from source in the catalog.
    let (status, body) = call("/v1/query/commerce.productDetail", Some("storefront-api"), json!({"id": 7, "locale": "en-GB"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let seller = json!({"name": "shop 7", "rating": null});
    assert_eq!(body["data"], json!({"id": 7, "title": "product 7 (en-GB)", "price": 7.5, "skus": [70, 71], "seller": seller}));
    assert_eq!(body["stats"]["rpcs"], 2);
    let feed = json!({"ids": [1, 2, 1000, 14, 2], "locale": "th-TH"});
    let (status, body) = call("/v1/query/commerce.feed", Some("feed-api"), feed).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"].as_array().unwrap().len(), 4);
    assert_eq!(body["data"][2], json!({"id": 14, "title": "product 14 (th-TH)", "seller": "shop 2"}));
    assert_eq!(body["stats"], json!({"reads": 9, "keys": 6, "rpcs": 2}));
    let (status, _) = call("/v1/query/commerce.productDetail", Some("storefront-api"), json!({"id": 1000, "locale": "x"})).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A computed resource is fetched like any other; its reads batch across keys.
    let fetch = json!({"keys": [3, 1000, 15, 3], "view": {"locale": "th-TH"}});
    let (status, body) = call("/v1/fetch/commerce.productCard", Some("feed-api"), fetch).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"][0], json!({"id": 3, "title": "product 3 (th-TH)", "seller": "shop 3"}));
    assert_eq!(body["data"][1], Json::Null);
    assert_eq!(body["data"][2]["seller"], "shop 3");
    assert_eq!(body["stats"], json!({"reads": 4 + 3 + 2, "keys": 3 + 1, "rpcs": 2}));
    let (status, _) = call("/v1/fetch/commerce.productCard", Some("storefront-api"), json!({"keys": [3]})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // `attempt` turns a backend failure into a value; the mock refuses id 666.
    let (status, body) = call("/v1/query/commerce.sellerName", Some("feed-api"), json!({"id": 4})).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &json!("shop 4")));
    let (status, body) = call("/v1/query/commerce.sellerName", Some("feed-api"), json!({"id": 666})).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &json!("unavailable")));

    let (status, body) = call("/v1/fetch/commerce.product", Some("feed-api"), json!({"keys": [666]})).await;
    assert_eq!((status, body["error"]["kind"].as_str()), (StatusCode::BAD_GATEWAY, Some("Transport")));
}

/// etherd follows a registry: it switches when the active revision changes, keeps serving
/// what it has when a revision does not load or the registry is gone, and restarts from
/// the revision it last served.
#[tokio::test]
async fn follows_the_registry() {
    use etherd::{live, Follower};
    use std::sync::Mutex;

    let commerce = json!({
        "commerce.ether": include_str!("catalog/commerce.ether"),
        "ecom.proto": include_str!("catalog/ecom.proto"),
    });
    let extra = "namespace extra\nquery one(): Int64 policy service(\"x\") = 1\n";
    let revisions = Arc::new(vec![
        json!(null),
        json!({"commerce": commerce}),
        json!({"commerce": commerce, "extra": {"extra.ether": extra}}),
        json!({"commerce": {"commerce.ether": "namespace commerce\ntype A = Missing"}}),
    ]);
    // A stand-in registry: serves whichever revision `active` names.
    let active = Arc::new(Mutex::new(1usize));
    let (state, all) = (active.clone(), revisions.clone());
    let stub = axum::Router::new().route(
        "/v1/active",
        axum::routing::get(move |q: axum::extract::Query<std::collections::BTreeMap<String, String>>, h: axum::http::HeaderMap| {
            let (n, all) = (*state.lock().unwrap(), all.clone());
            async move {
                use axum::response::IntoResponse;
                if h.get("authorization").and_then(|v| v.to_str().ok()) != Some("Bearer t") {
                    StatusCode::UNAUTHORIZED.into_response()
                } else if q.get("after") == Some(&n.to_string()) {
                    StatusCode::NO_CONTENT.into_response()
                } else {
                    axum::Json(json!({"revision": n, "catalog": all[n]})).into_response()
                }
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(async move { axum::serve(listener, stub).await.unwrap() });

    let cache = std::env::temp_dir().join(format!("etherd-follow-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache);
    let services: std::collections::BTreeMap<String, String> =
        [("catalog.product", "127.0.0.1:1"), ("merchant.shop", "127.0.0.1:1")].map(|(k, v)| (k.to_string(), v.to_string())).into();
    let follower = |token: &str| Arc::new(Follower::new(url.clone(), token.into(), cache.clone(), services.clone()));
    let serving = |l: &etherd::Live| (l.read().unwrap().revision, l.read().unwrap().queries.len());

    let f = follower("t");
    assert!(f.cached().is_none());
    let l = live(Follower::empty());
    assert!(follower("wrong").poll(&l).await.unwrap_err().contains("401"));
    assert_eq!(f.poll(&l).await, Ok(Some(1)));
    assert_eq!(serving(&l), (Some(1), 4));
    assert_eq!(f.poll(&l).await, Ok(None));

    *active.lock().unwrap() = 2;
    assert_eq!(f.poll(&l).await, Ok(Some(2)));
    assert_eq!(serving(&l), (Some(2), 5));

    // A revision that does not load here is reported once and never served.
    *active.lock().unwrap() = 3;
    assert!(f.poll(&l).await.unwrap_err().contains("revision 3 does not load here"));
    assert_eq!(f.poll(&l).await, Ok(None));
    assert_eq!(serving(&l), (Some(2), 5));

    // Rollback, then the registry goes away: a restart comes back on revision 1, not 2.
    *active.lock().unwrap() = 1;
    assert_eq!(f.poll(&l).await, Ok(Some(1)));
    server.abort();
    let _ = server.await;
    assert!(f.poll(&l).await.is_err());
    assert_eq!(serving(&l), (Some(1), 4));
    assert_eq!(follower("t").cached().map(|app| app.revision), Some(Some(1)));
    let _ = std::fs::remove_dir_all(&cache);
}

/// The generated proto's messages, written by hand for a tonic client: a real gRPC stack
/// that shares no code with etherd's front door.
mod generated {
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct IdsRequest {
        #[prost(int64, repeated, tag = "1")]
        pub ids: Vec<i64>,
        #[prost(string, tag = "2")]
        pub locale: String,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FeedCard {
        #[prost(int64, tag = "1")]
        pub id: i64,
        #[prost(string, tag = "2")]
        pub title: String,
        #[prost(string, tag = "3")]
        pub seller: String,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct FeedResponse {
        #[prost(message, repeated, tag = "1")]
        pub data: Vec<FeedCard>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Card {
        #[prost(string, tag = "1")]
        pub title: String,
        #[prost(double, optional, tag = "2")]
        pub price: Option<f64>,
        #[prost(int64, repeated, tag = "3")]
        pub skus: Vec<i64>,
        #[prost(string, tag = "4")]
        pub seller: String,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct OptionalCard {
        #[prost(message, optional, tag = "1")]
        pub value: Option<Card>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    pub struct CardsResponse {
        #[prost(message, repeated, tag = "1")]
        pub data: Vec<OptionalCard>,
    }
}

#[tokio::test]
async fn grpc_front_door() {
    use generated::*;
    use tonic::Code;

    let (app, seen) = app().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router(etherd::live(app))).await.unwrap() });

    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}")).unwrap().connect().await.unwrap();
    async fn call<Reply: prost::Message + Default + Send + 'static>(channel: &tonic::transport::Channel, path: &'static str, caller: Option<&str>, ids: Vec<i64>) -> Result<Reply, tonic::Status> {
        let mut request = tonic::Request::new(IdsRequest { ids, locale: "en-GB".into() });
        if let Some(caller) = caller {
            request.metadata_mut().insert("x-ether-caller", caller.parse().unwrap());
        }
        let mut client = tonic::client::Grpc::new(channel.clone());
        client.ready().await.unwrap();
        let codec = tonic_prost::ProstCodec::<IdsRequest, Reply>::default();
        client.unary(request, tonic::codegen::http::uri::PathAndQuery::from_static(path), codec).await.map(|r| r.into_inner())
    }
    const FEED: &str = "/commerce.CommerceQueries/Feed";

    // A query over gRPC, batched like any other: one product call, one shop call.
    let feed: FeedResponse = call(&channel, FEED, Some("feed-api"), vec![1, 2, 13]).await.unwrap();
    let card = |id: i64, shop: i64| FeedCard { id, title: format!("product {id} (en-GB)"), seller: format!("shop {shop}") };
    assert_eq!(feed.data, [card(1, 1), card(2, 2), card(13, 1)]);
    assert_eq!(seen.lock().unwrap().len(), 2);

    // Seq[Option[Card]]: a wrapper message per element, empty where there is no product.
    let cards: CardsResponse = call(&channel, "/commerce.CommerceQueries/Cards", Some("feed-api"), vec![3, 999, 4]).await.unwrap();
    let values: Vec<_> = cards.data.iter().map(|c| c.value.as_ref().map(|c| (c.title.as_str(), c.price, c.seller.as_str()))).collect();
    assert_eq!(values, [Some(("product 3 (fr-FR)", Some(3.5), "shop 3")), None, Some(("product 4 (fr-FR)", None, "shop 4"))]);

    // Failures are gRPC statuses.
    let status = |r: Result<FeedResponse, tonic::Status>| r.unwrap_err().code();
    assert_eq!(status(call(&channel, FEED, Some("someone-else"), vec![1]).await), Code::PermissionDenied);
    assert_eq!(status(call(&channel, FEED, None, vec![1]).await), Code::Unauthenticated);
    assert_eq!(status(call(&channel, "/commerce.CommerceQueries/Nope", Some("feed-api"), vec![1]).await), Code::Unimplemented);

    // The catalog browser: the page, and the data it shows.
    let page = reqwest::get(format!("http://{addr}/catalog")).await.unwrap().text().await.unwrap();
    assert!(page.contains("<title>Ether catalog</title>"));
    let catalog: Json = reqwest::get(format!("http://{addr}/v1/catalog")).await.unwrap().json().await.unwrap();
    let product = catalog["resources"].as_array().unwrap().iter().find(|r| r["name"] == "commerce.product").unwrap();
    assert_eq!((&product["owner"], &product["backing"], &product["http"]), (&json!("catalog-team"), &json!("grpc"), &json!("POST /v1/fetch/commerce.product")));
    assert_eq!(product["types"], json!(["commerce.ProductId", "commerce.ProductView", "commerce.Product"]));
    assert_eq!(product["policy"], r#"anyOf(service("feed-api"), service("storefront-api"))"#);
    let feed = catalog["queries"].as_array().unwrap().iter().find(|q| q["name"] == "commerce.feed").unwrap();
    assert_eq!((&feed["grpc"], &feed["result"]), (&json!("/commerce.CommerceQueries/Feed"), &json!("Seq[commerce.FeedCard]")));

    // HTTP is still served on the same port.
    let status: Json = reqwest::get(format!("http://{addr}/v1/status")).await.unwrap().json().await.unwrap();
    assert_eq!(status["queries"], 4);
}

/// A cached resource reads through to its source, then answers from memory until the
/// entry expires.
#[tokio::test]
async fn cached_resource() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Seen::default();
    tokio::spawn(mock_grpc::serve(listener, seen.clone()));

    let dir = std::env::temp_dir().join(format!("etherd-cached-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for name in ["commerce.ether", "ecom.proto"] {
        std::fs::copy(format!("tests/catalog/{name}"), dir.join(name)).unwrap();
    }
    let extra = r#"
namespace commerce
resource shopCached: Fetch[ShopId, Unit, Shop] = cached { source = shop ttl = 300ms }
query shopNames(ids: Seq[ShopId]): Seq[String] policy service("feed-api") =
  for { id <- ids } yield shopCached.get(id).name
"#;
    std::fs::write(dir.join("zz_cache.ether"), extra).unwrap();
    let services = [("catalog.product".to_string(), addr.clone()), ("merchant.shop".to_string(), addr)].into();
    let app = load(&dir, &services);
    std::fs::remove_dir_all(&dir).unwrap();
    let app = app.unwrap();

    let names = |ids: &[i64]| {
        let caller = Caller { service: "feed-api".into(), ..Default::default() };
        let args = vec![Value::Seq(ids.iter().map(|i| Value::Int(*i)).collect())];
        run(app.queries["commerce.shopNames"].plan.clone(), app.catalog.clone(), caller, app.limits.clone(), args)
    };
    let shop_calls = || seen.lock().unwrap().iter().filter(|(method, ..)| *method == "BatchGetShops").map(|(_, ids, ..)| ids.clone()).collect::<Vec<_>>();
    let text = |names: &[&str]| Ok(Value::Seq(names.iter().map(|n| Value::Str(n.to_string())).collect()));

    assert_eq!(names(&[1, 2]).await.0, text(&["shop 1", "shop 2"]));
    assert_eq!(shop_calls(), [vec![1, 2]]);
    // Only the key that is not cached yet goes to the backend.
    assert_eq!(names(&[2, 3, 1]).await.0, text(&["shop 2", "shop 3", "shop 1"]));
    assert_eq!(shop_calls(), [vec![1, 2], vec![3]]);
    assert_eq!(names(&[1, 2, 3]).await.0, text(&["shop 1", "shop 2", "shop 3"]));
    assert_eq!(shop_calls().len(), 2);
    let (_, state) = &app.caches[0];
    let count = |c: &std::sync::atomic::AtomicU64| c.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!((app.caches[0].0.as_str(), count(&state.hits), count(&state.misses)), ("commerce.shopCached", 5, 3));
    // The cached resource has its source's policy: nobody gets in through the cache.
    let outsider = Caller { service: "someone-else".into(), ..Default::default() };
    assert!(!app.decls.resources["commerce.shopCached"].policy.allows(&outsider));

    tokio::time::sleep(std::time::Duration::from_millis(350)).await;
    assert_eq!(names(&[1]).await.0, text(&["shop 1"]));
    assert_eq!(shop_calls().len(), 3, "expired entries are fetched again");

    // What may not be cached.
    let base = "namespace c\ntype Id = distinct Int64\ntype V = { n: Int64 }\n";
    let meta = r#"owner = "o" contact = "c" lifecycle = Production description = "d""#;
    let service = |policy: &str| format!("resource a: Fetch[Id, Unit, V] = grpc {{ service = \"s\" idl = \"i\" batch = B keys = \"ids\" results = \"vs\" {meta} policy = {policy} }}\n");
    let cached = "resource b: Fetch[Id, Unit, V] = cached { source = a ttl = 1s }\n";
    let err = |src: String| parse(&[src.as_str()]).unwrap_err();
    assert!(parse(&[format!("{base}{}{cached}", service("service(\"x\")")).as_str()]).is_ok());
    assert!(err(format!("{base}{}{cached}", service("has(\"verified-user\")"))).contains("cannot be cached"));
    assert!(err(format!("{base}{}{cached}resource d: Fetch[Id, Unit, V] = cached {{ source = b ttl = 1s }}\n", service("service(\"x\")"))).contains("must be backed by a service"));
    assert!(err(format!("{base}{}resource b: Fetch[Id, Unit, V] = cached {{ source = a }}\n", service("service(\"x\")"))).contains("positive ttl"));
}

#[tokio::test]
async fn rate_limit_and_metrics() {
    let (app, _) = app().await;
    let app = etherd::rate_limited(router(etherd::live(app)), 2.0);
    let post = |caller: &'static str| {
        let request = Request::post("/v1/query/commerce.sellerName").header("content-type", "application/json").header("x-ether-caller", caller);
        let app = app.clone();
        async move { app.oneshot(request.body(Body::from(r#"{"id": 1}"#)).unwrap()).await.unwrap().status() }
    };
    // Two a second for each caller; the third is refused, another caller is not affected.
    assert_eq!([post("feed-api").await, post("feed-api").await, post("feed-api").await], [StatusCode::OK, StatusCode::OK, StatusCode::TOO_MANY_REQUESTS]);
    assert_eq!(post("limit-test-caller").await, StatusCode::FORBIDDEN);
    tokio::time::sleep(std::time::Duration::from_millis(600)).await;
    assert_eq!(post("feed-api").await, StatusCode::OK, "tokens come back with time");

    let get = Request::get("/metrics").body(Body::empty()).unwrap();
    let response = app.clone().oneshot(get).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK, "GETs are not rate limited");
    let text = String::from_utf8(axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap().to_vec()).unwrap();
    // Other tests in this process count too, so only this test's own caller is exact.
    for line in [
        r#"ether_requests_total{kind="query",name="commerce.sellerName",caller="limit-test-caller",status="403"} 1"#,
        r#"ether_request_duration_ms_bucket{kind="query",name="commerce.sellerName",caller="limit-test-caller",status="403",le="+Inf"} 1"#,
        r#"ether_requests_total{kind="limited",name="",caller="feed-api",status="429"} 1"#,
        "ether_catalog_revision 0",
    ] {
        assert!(text.contains(line), "missing {line}\n{text}");
    }
}

/// The pilot: a second namespace whose backend speaks Thrift, joined with the gRPC-backed
/// commerce resources in one query. Returns the router and the inventory mock's counters.
async fn pilot(error_rate: f64) -> (axum::Router, mock_thrift::Options) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc = listener.local_addr().unwrap().to_string();
    tokio::spawn(mock_grpc::serve(listener, Seen::default()));
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let thrift = listener.local_addr().unwrap().to_string();
    let options = mock_thrift::Options { latency_ms: (1, 3), error_rate, ..Default::default() };
    let serving = options.clone();
    std::thread::spawn(move || mock_thrift::serve(listener, serving));

    // The layout the registry gives etherd: one directory per namespace.
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!("etherd-pilot-{}-{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
    let layout: [(&str, &str, &[&str]); 4] = [
        ("commerce", "tests/catalog", &["commerce.ether", "ecom.proto"]),
        ("inventory", "tests/pilot", &["inventory.ether", "inventory.thrift"]),
        ("storefront", "tests/storefront", &["productPage.graphql"]),
        ("checkout", "tests/checkout", &["reserveStock.graphql"]),
    ];
    for (namespace, from, files) in layout {
        std::fs::create_dir_all(dir.join(namespace)).unwrap();
        for file in files {
            std::fs::copy(format!("{from}/{file}"), dir.join(namespace).join(file)).unwrap();
        }
    }
    let services = [("catalog.product", &grpc), ("merchant.shop", &grpc), ("inventory.stock", &thrift)].map(|(k, v)| (k.to_string(), v.clone())).into();
    let app = load(&dir, &services);
    std::fs::remove_dir_all(&dir).unwrap();
    (router(etherd::live(app.unwrap())), options)
}

async fn listing(app: &axum::Router, query: &str, ids: Json) -> (StatusCode, Json) {
    let request = Request::post(format!("/v1/query/inventory.{query}")).header("content-type", "application/json").header("x-ether-caller", "storefront-api");
    let response = app.clone().oneshot(request.body(Body::from(json!({"ids": ids, "region": "eu"}).to_string())).unwrap()).await.unwrap();
    let status = response.status();
    (status, serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap())
}

#[tokio::test]
async fn pilot_joins_grpc_and_thrift() {
    use std::sync::atomic::Ordering::Relaxed;
    let (app, inventory) = pilot(0.0).await;

    // Product 7 has no stock record; product 999 does not exist and is left out.
    let (status, body) = listing(&app, "listing", json!([1, 2, 7, 999])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"],
        json!([
            {"id": 1, "title": "product 1 (en-GB)", "seller": "shop 1", "available": 3},
            {"id": 2, "title": "product 2 (en-GB)", "seller": "shop 2", "available": 6},
            {"id": 7, "title": "product 7 (en-GB)", "seller": "shop 7", "available": null},
        ])
    );
    // One call to each backend, whatever the number of products.
    assert_eq!(body["stats"]["rpcs"], 3, "{body}");
    assert_eq!((inventory.calls.load(Relaxed), inventory.keys.load(Relaxed)), (1, 3));

    // Later calls reuse the Thrift connection.
    for _ in 0..5 {
        assert_eq!(listing(&app, "listing", json!([3, 4])).await.0, StatusCode::OK);
    }
    assert_eq!((inventory.calls.load(Relaxed), inventory.connections.load(Relaxed)), (6, 1));

    // Through the cache, a repeated listing does not reach the inventory service.
    let before = inventory.calls.load(Relaxed);
    let (_, first) = listing(&app, "listingCached", json!([10, 11])).await;
    let (_, again) = listing(&app, "listingCached", json!([11, 10])).await;
    assert_eq!((first["data"][0]["available"].as_i64(), again["data"][1]["available"].as_i64()), (Some(30), Some(30)));
    assert_eq!(inventory.calls.load(Relaxed), before + 1);
}

#[tokio::test]
async fn pilot_degrades_when_inventory_fails() {
    let (app, inventory) = pilot(1.0).await;
    let (status, body) = listing(&app, "listing", json!([1, 2])).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"], json!([
        {"id": 1, "title": "product 1 (en-GB)", "seller": "shop 1", "available": null},
        {"id": 2, "title": "product 2 (en-GB)", "seller": "shop 2", "available": null},
    ]));
    assert!(inventory.calls.load(std::sync::atomic::Ordering::Relaxed) >= 1);
    // A failure is not cached: every listing asks again.
    let before = inventory.calls.load(std::sync::atomic::Ordering::Relaxed);
    listing(&app, "listingCached", json!([1])).await;
    listing(&app, "listingCached", json!([1])).await;
    assert!(inventory.calls.load(std::sync::atomic::Ordering::Relaxed) >= before + 2);
}

async fn product_page(app: &axum::Router, caller: &str, variables: Json) -> (StatusCode, Json) {
    let request = Request::post("/v1/gql/storefront.ProductPage").header("content-type", "application/json").header("x-ether-caller", caller);
    let response = app.clone().oneshot(request.body(Body::from(json!({"variables": variables}).to_string())).unwrap()).await.unwrap();
    let status = response.status();
    (status, serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap())
}

/// A client screen served by one persisted GraphQL operation.
#[tokio::test]
async fn graphql_persisted_operation() {
    let (app, _) = pilot(0.0).await;
    let (status, body) = product_page(&app, "storefront-api", json!({"id": "3", "region": "eu", "related": [1, 2]})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"],
        json!({
            "product": {
                "id": "3", "title": "product 3 (en-GB)", "price": 3.5, "skus": ["30", "31"],
                "shop": {"name": "shop 3", "rating": null},
                "stock": {"available": "9", "backorder": false},
            },
            "related": [
                {"id": "1", "title": "product 1 (en-GB)", "seller": "shop 1", "available": "3"},
                {"id": "2", "title": "product 2 (en-GB)", "seller": "shop 2", "available": "6"},
            ],
        })
    );
    assert!(body.get("errors").is_none(), "{body}");
    // The page's own product and the related ones share one product call and one shop
    // call; stock is read through the cache for the page and directly for the listing.
    assert_eq!(body["extensions"]["stats"]["rpcs"], 4, "{body}");

    // A product that does not exist is null, not an error.
    let (status, body) = product_page(&app, "storefront-api", json!({"id": 999, "region": "eu", "related": []})).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &json!({"product": null, "related": []})), "{body}");
    assert!(body.get("errors").is_none(), "{body}");

    // The operation calls inventory.listing, so that query's policy applies.
    assert_eq!(product_page(&app, "feed-api", json!({"id": 3, "region": "eu", "related": []})).await.0, StatusCode::FORBIDDEN);
    let (status, body) = product_page(&app, "storefront-api", json!({"id": 3})).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["errors"][0]["message"].as_str().unwrap().contains("variable $region"), "{body}");
    // Only published operations run: there is nowhere to send a document.
    let request = Request::post("/v1/gql/storefront.Other").header("content-type", "application/json").header("x-ether-caller", "storefront-api");
    let response = app.clone().oneshot(request.body(Body::from(r#"{"query": "{ commerce_shop(id: 1) { name } }"}"#)).unwrap()).await.unwrap();
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

/// A failing backend costs only the fields that read it.
#[tokio::test]
async fn graphql_partial_failure() {
    let (app, _) = pilot(1.0).await;
    let (status, body) = product_page(&app, "storefront-api", json!({"id": 3, "region": "eu", "related": [1]})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["product"]["title"], "product 3 (en-GB)");
    assert_eq!(body["data"]["product"]["shop"]["name"], "shop 3");
    assert_eq!(body["data"]["product"]["stock"], Json::Null);
    assert_eq!(body["data"]["related"][0]["available"], Json::Null);
    let errors = body["errors"].as_array().unwrap();
    assert_eq!(errors.len(), 1, "{body}");
    assert_eq!(errors[0]["path"], json!(["product", "stock"]));
}

async fn reserve(app: &axum::Router, caller: &str, body: Json) -> (StatusCode, Json) {
    let request = Request::post("/v1/execute/inventory.reserve").header("content-type", "application/json").header("x-ether-caller", caller);
    let response = app.clone().oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
    let status = response.status();
    (status, serde_json::from_slice(&axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap())
}

/// A write goes to the service exactly once, for callers the policy allows.
#[tokio::test]
async fn execute_sends_one_command() {
    use std::sync::atomic::Ordering::Relaxed;
    let (app, inventory) = pilot(0.0).await;
    let order = json!({"productId": 3, "quantity": 4, "orderRef": "order-1"});
    let (status, body) = reserve(&app, "checkout-api", order.clone()).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &json!({"reserved": true, "remaining": 5})), "{body}");
    assert_eq!((inventory.reserves.load(Relaxed), inventory.reserved.load(Relaxed)), (1, 4));
    // The service says no: that is a result, not an error.
    let (status, body) = reserve(&app, "checkout-api", json!({"productId": 3, "quantity": 40, "orderRef": "order-2", "region": "eu"})).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &json!({"reserved": false, "remaining": 9})), "{body}");

    // Nothing below reaches the service.
    let before = inventory.reserves.load(Relaxed);
    assert_eq!(reserve(&app, "storefront-api", order.clone()).await.0, StatusCode::FORBIDDEN);
    assert_eq!(reserve(&app, "checkout-api", json!({"productId": 3, "orderRef": "order-3"})).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(reserve(&app, "checkout-api", json!({"productId": 3, "quantity": "many", "orderRef": "order-3"})).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(reserve(&app, "checkout-api", json!({"productId": 3, "quantity": 1, "orderRef": "order-3", "extra": 1})).await.0, StatusCode::BAD_REQUEST);
    let request = Request::post("/v1/execute/inventory.stock").header("content-type", "application/json").header("x-ether-caller", "checkout-api");
    assert_eq!(app.clone().oneshot(request.body(Body::from("{}")).unwrap()).await.unwrap().status(), StatusCode::NOT_FOUND);
    // A write cannot be reached as a read.
    let request = Request::post("/v1/fetch/inventory.reserve").header("content-type", "application/json").header("x-ether-caller", "checkout-api");
    assert_eq!(app.clone().oneshot(request.body(Body::from(r#"{"keys": [1]}"#)).unwrap()).await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(inventory.reserves.load(Relaxed), before);
}

/// When the service hangs up, a write that is not idempotent is not sent again, and the
/// caller is told the outcome is unknown. (A read on the same service is retried.)
#[tokio::test]
async fn execute_is_not_retried() {
    use std::sync::atomic::Ordering::Relaxed;
    let (app, inventory) = pilot(1.0).await;
    let (status, body) = reserve(&app, "checkout-api", json!({"productId": 3, "quantity": 4, "orderRef": "order-1"})).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY, "{body}");
    assert!(body["error"]["message"].as_str().unwrap().contains("may or may not have been applied"), "{body}");
    assert_eq!((inventory.reserves.load(Relaxed), inventory.calls.load(Relaxed)), (1, 1));
}

/// The same command over gRPC, as the generated `InventoryCommands` service describes it.
#[tokio::test]
async fn execute_over_grpc() {
    #[derive(Clone, PartialEq, prost::Message)]
    struct ReserveRequest {
        #[prost(int64, tag = "1")]
        product_id: i64,
        #[prost(int64, tag = "2")]
        quantity: i64,
        #[prost(string, tag = "3")]
        order_ref: String,
        #[prost(string, optional, tag = "4")]
        region: Option<String>,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct Reservation {
        #[prost(bool, tag = "1")]
        reserved: bool,
        #[prost(int64, tag = "2")]
        remaining: i64,
    }
    #[derive(Clone, PartialEq, prost::Message)]
    struct ReserveResponse {
        #[prost(message, optional, tag = "1")]
        data: Option<Reservation>,
    }

    let (app, inventory) = pilot(0.0).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let channel = tonic::transport::Channel::from_shared(format!("http://{addr}")).unwrap().connect().await.unwrap();
    let call = |caller: &'static str, quantity: i64| {
        let channel = channel.clone();
        async move {
            let mut request = tonic::Request::new(ReserveRequest { product_id: 3, quantity, order_ref: "order-9".into(), region: None });
            request.metadata_mut().insert("x-ether-caller", caller.parse().unwrap());
            let mut client = tonic::client::Grpc::new(channel);
            client.ready().await.unwrap();
            let codec = tonic_prost::ProstCodec::<ReserveRequest, ReserveResponse>::default();
            client.unary(request, tonic::codegen::http::uri::PathAndQuery::from_static("/inventory.InventoryCommands/Reserve"), codec).await.map(|r| r.into_inner())
        }
    };
    assert_eq!(call("checkout-api", 2).await.unwrap().data, Some(Reservation { reserved: true, remaining: 7 }));
    assert_eq!(call("storefront-api", 2).await.unwrap_err().code(), tonic::Code::PermissionDenied);
    assert_eq!(inventory.reserves.load(std::sync::atomic::Ordering::Relaxed), 1);
}

/// A persisted GraphQL mutation runs its command once and selects from the result.
#[tokio::test]
async fn graphql_mutation() {
    use std::sync::atomic::Ordering::Relaxed;
    let (app, inventory) = pilot(0.0).await;
    let run = |caller: &'static str, variables: Json| {
        let app = app.clone();
        async move {
            let request = Request::post("/v1/gql/checkout.ReserveStock").header("content-type", "application/json").header("x-ether-caller", caller);
            let response = app.oneshot(request.body(Body::from(json!({"variables": variables}).to_string())).unwrap()).await.unwrap();
            let status = response.status();
            (status, serde_json::from_slice::<Json>(&axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap())
        }
    };
    let (status, body) = run("checkout-api", json!({"product": "3", "quantity": "4", "order": "order-1"})).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &json!({"hold": {"reserved": true, "remaining": "5"}})), "{body}");
    assert_eq!((inventory.reserves.load(Relaxed), inventory.reserved.load(Relaxed)), (1, 4));
    // The command's policy applies; bad variables stop before the write.
    assert_eq!(run("storefront-api", json!({"product": 3, "quantity": 1, "order": "o"})).await.0, StatusCode::FORBIDDEN);
    assert_eq!(run("checkout-api", json!({"product": 3, "order": "o"})).await.0, StatusCode::BAD_REQUEST);
    assert_eq!(inventory.reserves.load(Relaxed), 1);
}

/// The relational backend: a payment audit over a day of orders. The order service
/// filters by day and currency, payments are looked up by ID, DataFusion does the rest.
#[cfg(feature = "relational")]
#[tokio::test]
async fn relational_payment_audit() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Seen::default();
    tokio::spawn(mock_grpc::serve(listener, seen.clone()));
    let dir = std::env::temp_dir().join(format!("etherd-finance-{}", std::process::id()));
    for (namespace, from, files) in [("commerce", "tests/catalog", ["commerce.ether", "ecom.proto"]), ("finance", "tests/finance", ["finance.ether", "finance.proto"])] {
        std::fs::create_dir_all(dir.join(namespace)).unwrap();
        for file in files {
            std::fs::copy(format!("{from}/{file}"), dir.join(namespace).join(file)).unwrap();
        }
    }
    let services = ["catalog.product", "merchant.shop", "finance.order", "finance.payment"].map(|s| (s.to_string(), addr.clone())).into();
    let app = load(&dir, &services);
    std::fs::remove_dir_all(&dir).unwrap();
    let app = router(etherd::live(app.unwrap()));
    let post = |path: &'static str, caller: &'static str, body: Json| {
        let app = app.clone();
        async move {
            let request = Request::post(path).header("content-type", "application/json").header("x-ether-caller", caller);
            let response = app.oneshot(request.body(Body::from(body.to_string())).unwrap()).await.unwrap();
            let status = response.status();
            (status, serde_json::from_slice::<Json>(&axum::body::to_bytes(response.into_body(), 1 << 22).await.unwrap()).unwrap())
        }
    };

    let (status, body) = post("/v1/query/finance.paymentAudit", "finance-api", json!({"day": "2026-01-05", "currency": "EUR", "minTotal": 20.0})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // The same audit, worked out here from the mock's rules.
    let mut by_shop = std::collections::BTreeMap::<i64, (i64, f64)>::new();
    for id in (1..=mock_grpc::ORDERS).filter(|id| id % 2 == 0 && mock_grpc::order_total(*id) >= 20.0) {
        if mock_grpc::paid(id) != Some(mock_grpc::order_total(id)) {
            let entry = by_shop.entry(id % 5).or_default();
            *entry = (entry.0 + 1, entry.1 + mock_grpc::order_total(id));
        }
    }
    let mut want: Vec<(i64, i64, f64)> = by_shop.into_iter().map(|(shop, (n, total))| (shop, n, total)).collect();
    want.sort_by_key(|(shop, n, _)| (-n, *shop));
    assert!(want.len() > 1);
    let want: Vec<Json> = want.into_iter().map(|(shop, n, total)| json!({"shopId": shop, "mismatches": n, "atRisk": total})).collect();

    assert_eq!(body["data"], Json::Array(want.clone()), "{body}");

    // What it cost: the scan in two pages (200 EUR orders, 100 a page), with the filters
    // sent to the service and read once although the join looks at it twice; then the
    // 100 payments in two batches of 50.
    let calls = std::mem::take(&mut *seen.lock().unwrap());
    let scans: Vec<_> = calls.iter().filter(|c| c.0 == "ListOrders").collect();
    assert_eq!(scans.len(), 2, "{calls:?}");
    assert_eq!((scans[0].1.clone(), scans[0].2.as_str()), (vec![10001, -1], "2026-01-05/EUR/"));
    assert_eq!(scans[1].2.as_str(), "2026-01-05/EUR/100");
    let lookups: Vec<_> = calls.iter().filter(|c| c.0 == "BatchGetPayments").collect();
    assert_eq!((lookups.len(), lookups.iter().map(|c| c.1.len()).sum::<usize>()), (2, 100));

    // The same audit with the lookup written in EtherQL between two SQL steps.
    let (status, body) = post("/v1/query/finance.paymentAuditStaged", "finance-api", json!({"day": "2026-01-05", "currency": "EUR", "minTotal": 20.0})).await;
    assert_eq!((status, &body["data"]), (StatusCode::OK, &Json::Array(want)), "{body}");
    assert_eq!(body["stats"]["rpcs"], 4, "{body}");

    // A relational resource is a resource: it can be fetched, and its policy and the
    // policy of the source it scans both apply.
    let key = json!({"keys": [{"day": "2026-01-05", "currency": "USD", "minTotal": 39.0}]});
    let (status, body) = post("/v1/fetch/finance.largeOrders", "finance-api", key.clone()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["data"][0].as_array().unwrap_or_else(|| panic!("{body}"));
    assert_eq!(rows.len(), 10, "{body}"); // odd ids with id % 40 == 39
    assert_eq!(rows[0], json!({"id": 39, "shopId": 4, "paymentId": 1039, "total": 39.5}));
    assert_eq!(post("/v1/fetch/finance.largeOrders", "storefront-api", key).await.0, StatusCode::FORBIDDEN);
    // A scan is not readable on its own.
    assert_eq!(post("/v1/fetch/finance.orders", "finance-api", json!({"keys": [1]})).await.0, StatusCode::NOT_FOUND);
}

/// A catalog with a relational resource is checked like any other when it is loaded.
#[cfg(feature = "relational")]
#[test]
fn relational_resources_are_checked_at_load() {
    let finance = std::fs::read_to_string("tests/finance/finance.ether").unwrap();
    let check = |from: &str, to: &str| {
        assert!(finance.contains(from), "{from}");
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let dir = std::env::temp_dir().join(format!("etherd-finance-check-{}-{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
        for (namespace, from_dir, files) in [("commerce", "tests/catalog", ["commerce.ether", "ecom.proto"]), ("finance", "tests/finance", ["finance.ether", "finance.proto"])] {
            std::fs::create_dir_all(dir.join(namespace)).unwrap();
            for file in files {
                std::fs::copy(format!("{from_dir}/{file}"), dir.join(namespace).join(file)).unwrap();
            }
        }
        std::fs::write(dir.join("finance/finance.ether"), finance.replace(from, to)).unwrap();
        let result = etherd::validate(&dir);
        std::fs::remove_dir_all(&dir).unwrap();
        result.err().unwrap_or_default()
    };
    assert_eq!(check("total >= $minTotal", "total >= $minTotal "), "");
    let has = |got: String, want: &str| assert!(got.contains(want), "got: {got}\nwant: {want}");
    // The scan's required filters must be pinned by the SQL.
    has(check("WHERE day = $day AND currency = $currency AND", "WHERE day = $day AND"), "the query must pin currency");
    // The declared value must be what the SQL returns.
    has(check("type LargeOrder    = { id: OrderId, shopId: commerce.ShopId, paymentId: PaymentId, total: Float64 }", "type LargeOrder    = { id: OrderId, shopId: commerce.ShopId, paymentId: PaymentId, total: String }"), "but the SQL returns");
    has(check("atRisk: Option[Float64] }", "atRisk: Float64 }"), "but the SQL returns");
    has(check("SELECT id, shopId, paymentId, total FROM orders", "SELECT id, shopId, paymentId, total FROM nope"), "nope");
    has(check("tables = { orders = \"orders\" }", "tables = { orders = \"largeOrders\" }"), "table source finance.largeOrders is not a Scan resource or a Fetch resource backed by a service");
    // A keyed resource can only be joined on its key, and with the right kind of ID.
    has(check("LEFT JOIN payment p ON p._key = o.paymentId", "LEFT JOIN payment p ON p.amount = o.total"), "cannot be listed; join it with `<table>._key = <expression>`");
    has(check("LEFT JOIN payment p ON p._key = o.paymentId", "LEFT JOIN payment p ON p._key = o.shopId"), "o.shopId is a commerce.ShopId and p._key is a finance.PaymentId: they cannot be compared");
    has(check("LEFT JOIN payment p ON p._key = o.paymentId", "LEFT JOIN payment p ON p._key = o.paymentId AND o.id <> o.shopId"), "they cannot be compared");
    has(check("SELECT id, shopId, paymentId, total FROM orders WHERE", "SELECT id, id AS shopId, paymentId, total FROM orders WHERE"), "column shopId is a finance.OrderId, but is declared as commerce.ShopId");
    // Bounds are not optional, and the mapping is checked against the service definition.
    has(check("maxRows = 10000 timeout = 2000ms", "timeout = 2000ms"), "needs `maxRows`");
    has(check("filters = { day = \"day\", currency = \"currency\", shopId = \"shop_id\" }", "filters = { day = \"day\", currency = \"currency\" }"), "does not say which request field carries shopId");
    has(check("type OrderFilter = { day: String, currency: String, shopId: Option[commerce.ShopId] }", "type OrderFilter = { day: Option[String], currency: Option[String], shopId: Option[commerce.ShopId] }"), "at least one required filter");
    // A scan cannot be read from a query.
    has(check("let large = largeOrders.get({ day = day, currency = currency, minTotal = minTotal }) in", "let all = orders.get({ day = day }) in\n  let large = largeOrders.get({ day = day, currency = currency, minTotal = minTotal }) in"), "orders");
}

/// A ClickHouse table joined with a microservice. The catalog is checked without
/// ClickHouse; the query itself runs when ETHER_TEST_CLICKHOUSE (host:port) names a
/// ClickHouse holding tests/analytics/clickhouse.sql.
#[cfg(feature = "relational")]
#[tokio::test]
async fn clickhouse_joined_with_a_service() {
    let analytics = std::fs::read_to_string("tests/analytics/analytics.ether").unwrap();
    let layout = |dir: &std::path::Path, source: &str| {
        std::fs::create_dir_all(dir.join("commerce")).unwrap();
        std::fs::create_dir_all(dir.join("analytics")).unwrap();
        for file in ["commerce.ether", "ecom.proto"] {
            std::fs::copy(format!("tests/catalog/{file}"), dir.join("commerce").join(file)).unwrap();
        }
        std::fs::write(dir.join("analytics/analytics.ether"), source).unwrap();
    };
    let dir = std::env::temp_dir().join(format!("etherd-analytics-{}", std::process::id()));
    let check = |from: &str, to: &str| {
        assert!(analytics.contains(from), "{from}");
        layout(&dir, &analytics.replace(from, to));
        let result = etherd::validate(&dir).err().unwrap_or_default();
        std::fs::remove_dir_all(&dir).unwrap();
        result
    };
    assert_eq!(check("maxRows = 1000", "maxRows = 1001"), "");
    let has = |got: String, want: &str| assert!(got.contains(want), "got: {got}\nwant: {want}");
    has(check("day >= $since AND day <= $until AND ", ""), "the query must constrain day");
    has(check("table = \"analytics.daily_sales\"", "table = \"daily sales\""), "plain identifiers");
    has(check("LEFT JOIN shop sh ON sh._key = t.shopId", "LEFT JOIN shop sh ON sh.name = t.shopId"), "cannot be listed");

    let Ok(clickhouse) = std::env::var("ETHER_TEST_CLICKHOUSE") else { return eprintln!("skipped the query: ETHER_TEST_CLICKHOUSE is not set") };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Seen::default();
    tokio::spawn(mock_grpc::serve(listener, seen.clone()));
    layout(&dir, &analytics);
    let services = [("catalog.product", &addr), ("merchant.shop", &addr), ("analytics.clickhouse", &clickhouse)].map(|(k, v)| (k.to_string(), v.clone())).into();
    let app = load(&dir, &services);
    std::fs::remove_dir_all(&dir).unwrap();
    let app = router(etherd::live(app.unwrap()));
    let top = |caller: &'static str, since: &'static str, until: &'static str| {
        let app = app.clone();
        async move {
            let request = Request::post("/v1/query/analytics.topShops").header("content-type", "application/json").header("x-ether-caller", caller);
            let response = app.oneshot(request.body(Body::from(json!({"since": since, "until": until, "currency": "EUR"}).to_string())).unwrap()).await.unwrap();
            let status = response.status();
            (status, serde_json::from_slice::<Json>(&axum::body::to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap())
        }
    };
    // Three days, EUR: shop s sold (s+10) + (s+11) + (s+12) orders at 10.5 each.
    let (status, body) = top("storefront-api", "2026-01-10", "2026-01-12").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let want: Vec<Json> = (0..12).rev().map(|s: i64| json!({"shopId": s, "shop": format!("shop {s}"), "orders": 3 * s + 33, "revenue": (3 * s + 33) as f64 * 10.5})).collect();
    assert_eq!(body["data"], Json::Array(want), "{body}");
    // The twelve shop names came in one call to the shop service.
    let lookups: Vec<_> = seen.lock().unwrap().iter().filter(|c| c.0 == "BatchGetShops").map(|c| c.1.len()).collect();
    assert_eq!(lookups, [12]);
    // No sales in range is an empty answer; the policies of both sources apply.
    assert_eq!(top("storefront-api", "2027-01-01", "2027-01-02").await.1["data"], json!([]));
    assert_eq!(top("finance-api", "2026-01-10", "2026-01-12").await.0, StatusCode::FORBIDDEN);
}
