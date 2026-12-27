use ether_catalog::decl::{parse, Decls};
use ether_gen::{assign, generate, openapi, Numbers};
use std::collections::BTreeMap;

const COMMERCE: &str = include_str!("../../etherd/tests/catalog/commerce.ether");
/// A second namespace that uses the first one's types, and the awkward shapes: optional
/// lists, lists of lists, an inline record, a Result, an alias.
const ADS: &str = r#"
namespace ads
type Slots = Seq[Seq[commerce.ProductId]]
type Promo = { title: String, shop: commerce.Shop, tags: Option[Seq[String]], grid: Slots, size: { w: Int64, h: Int64 } }
query promo(id: commerce.ProductId, limit: Option[Int64]): Result[Promo] policy service("ads-api") =
  attempt({ title = "t", shop = commerce.shop.get(1), tags = None, grid = [[id]], size = { w = 1, h = 2 } })
"#;

fn decls() -> Decls {
    parse(&[COMMERCE, ADS]).unwrap()
}

fn files(kind: &str) -> BTreeMap<String, String> {
    let decls = decls();
    generate(kind, &decls, &assign(&decls, &Numbers::new()).unwrap()).unwrap()
}

#[test]
fn field_numbers_survive_edits() {
    let first = assign(&decls(), &Numbers::new()).unwrap();
    assert_eq!(first["commerce.Product"]["title"], 3);
    // Remove `title`, put a new field first, and add one at the end.
    let from = "type Product = { id: ProductId, shopId: ShopId, title: String, skus";
    assert!(COMMERCE.contains(from));
    let edited = COMMERCE
        .replace(from, "type Product = { brand: Option[String], id: ProductId, shopId: ShopId, skus")
        .replace("status: Int64 }", "status: Int64, weight: Option[Float64] }")
        .replace("p.title", "\"t\"");
    let edited = parse(&[edited.as_str()]).unwrap();
    let second = assign(&edited, &first).unwrap();
    let product = &second["commerce.Product"];
    for (field, number) in [("id", 1), ("shopId", 2), ("skus", 4), ("price", 5), ("status", 6), ("brand", 7), ("weight", 8)] {
        assert_eq!(product[field], number, "{field}");
    }
    assert_eq!(product["title"], 3, "a removed field keeps its number reserved");
    let proto = ether_gen::proto(&edited, "commerce", &second).unwrap();
    assert!(proto.contains("  optional string brand = 7;\n  int64 id = 1; // ProductId"), "{proto}");
    assert!(!proto.contains("title = 3"));
    // Assigning again changes nothing.
    assert_eq!(assign(&edited, &second).unwrap(), second);
}

#[test]
fn thrift_files_parse() {
    let files = files("thrift");
    assert_eq!(files.keys().collect::<Vec<_>>(), ["ads.thrift", "commerce.thrift"]);
    let commerce = &files["commerce.thrift"];
    // Parsed by Ether's own Thrift reader (the one that talks to real services).
    ether_thrift::Idl::parse(commerce).unwrap_or_else(|e| panic!("{e}\n{commerce}"));
    for line in [
        "typedef i64 ProductId",
        "  5: optional double price,",
        "  1: list<OptionalCard> data,", // cards returns Seq[Option[Card]]
        "  FeedResponse feed(1: FeedRequest request) throws (1: EtherError error),",
    ] {
        assert!(commerce.contains(line), "missing {line:?} in\n{commerce}");
    }
    // A struct is written after the structs it uses, as the Thrift compiler requires.
    assert!(commerce.find("struct Card {").unwrap() < commerce.find("struct OptionalCard {").unwrap());

    let ads = &files["ads.thrift"];
    for line in ["include \"commerce.thrift\"", "  2: commerce.Shop shop,", "  3: optional list<string> tags,", "  4: list<list<commerce.ProductId>> grid,", "  5: PromoSize size,", "  1: PromoResult data,"] {
        assert!(ads.contains(line), "missing {line:?} in\n{ads}");
    }
}

#[test]
fn proto_files_compile() {
    let files = files("proto");
    let dir = std::env::temp_dir().join(format!("ether-gen-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, content) in &files {
        std::fs::write(dir.join(name), content).unwrap();
    }
    // Compiled by a real protobuf compiler, imports included.
    let compiled = protox::compile(files.keys(), [&dir]);
    std::fs::remove_dir_all(&dir).unwrap();
    let set = compiled.unwrap_or_else(|e| panic!("{e}\n{}\n{}", files["commerce.proto"], files["ads.proto"]));
    let mut services: Vec<_> = set.file.iter().flat_map(|f| &f.service).map(|s| (s.name().to_string(), s.method.len())).collect();
    services.sort();
    assert_eq!(services, [("AdsQueries".to_string(), 1), ("CommerceQueries".to_string(), 4)]);

    let ads = &files["ads.proto"];
    for line in ["import \"commerce.proto\";", "  .commerce.Shop shop = 2;", "  optional StringList tags = 3;", "  repeated CommerceProductIdList grid = 4;", "  int64 id = 1; // ProductId"] {
        assert!(ads.contains(line), "missing {line:?} in\n{ads}");
    }
}

#[test]
fn openapi_describes_what_etherd_serves() {
    let doc = openapi(&decls());
    let post = &doc["paths"]["/v1/query/commerce.productDetail"]["post"];
    let body = &post["requestBody"]["content"]["application/json"]["schema"];
    assert_eq!(body["required"], serde_json::json!(["id", "locale"]));
    assert_eq!(body["properties"]["id"]["$ref"], "#/components/schemas/commerce.ProductId");
    assert_eq!(doc["components"]["schemas"]["commerce.ProductId"]["format"], "int64");
    // An Option parameter and a view with defaults may be left out.
    assert_eq!(doc["paths"]["/v1/query/ads.promo"]["post"]["requestBody"]["content"]["application/json"]["schema"]["required"], serde_json::json!(["id"]));
    let fetch = &doc["paths"]["/v1/fetch/commerce.product"]["post"];
    assert_eq!(fetch["summary"], "Product by ID");
    assert_eq!(fetch["requestBody"]["content"]["application/json"]["schema"]["required"], serde_json::json!(["keys"]));
    assert!(doc["paths"]["/v1/fetch/commerce.shop"]["post"]["requestBody"]["content"]["application/json"]["schema"]["properties"].get("view").is_none());

    // Every $ref points at a schema that exists.
    fn refs(v: &serde_json::Value, out: &mut Vec<String>) {
        match v {
            serde_json::Value::Object(m) => m.iter().for_each(|(k, v)| match (k.as_str(), v.as_str()) {
                ("$ref", Some(r)) => out.push(r.to_string()),
                _ => refs(v, out),
            }),
            serde_json::Value::Array(a) => a.iter().for_each(|v| refs(v, out)),
            _ => {}
        }
    }
    let mut all = Vec::new();
    refs(&doc, &mut all);
    assert!(all.len() > 20);
    for r in all {
        let pointer = r.trim_start_matches('#');
        let found = pointer.split('/').skip(1).try_fold(&doc, |v, key| v.get(key));
        assert!(found.is_some(), "dangling {r}");
    }
}

/// Writes get a service of their own in each interface, compiled by the real compilers.
#[test]
fn commands_are_generated() {
    let decls = parse(&[COMMERCE, include_str!("../../etherd/tests/pilot/inventory.ether")]).unwrap();
    let numbers = assign(&decls, &Numbers::new()).unwrap();
    let proto = generate("proto", &decls, &numbers).unwrap();
    let inventory = &proto["inventory.proto"];
    for part in [
        "message ReserveRequest {\n  int64 productId = 1; // ProductId\n  int64 quantity = 2;\n  string orderRef = 3;\n  optional string region = 4;\n}",
        "message ReserveResponse {\n  Reservation data = 1;\n}",
        "service InventoryCommands {\n  rpc Reserve(ReserveRequest) returns (ReserveResponse);\n}",
    ] {
        assert!(inventory.contains(part), "missing {part:?} in\n{inventory}");
    }
    let dir = std::env::temp_dir().join(format!("ether-gen-commands-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    for (name, content) in &proto {
        std::fs::write(dir.join(name), content).unwrap();
    }
    let compiled = protox::compile(proto.keys(), [&dir]);
    std::fs::remove_dir_all(&dir).unwrap();
    compiled.unwrap_or_else(|e| panic!("{e}\n{inventory}"));
    assert_eq!(ether_gen::command_rpc("inventory.reserve"), ("/inventory.InventoryCommands/Reserve".to_string(), "inventory.ReserveRequest".to_string(), "inventory.ReserveResponse".to_string()));

    let thrift = &generate("thrift", &decls, &numbers).unwrap()["inventory.thrift"];
    assert!(thrift.contains("service InventoryCommands {\n  ReserveResponse reserve(1: ReserveRequest request) throws (1: EtherError error),\n}"), "{thrift}");
    ether_thrift::Idl::parse(thrift).unwrap_or_else(|e| panic!("{e}\n{thrift}"));

    let openapi: serde_json::Value = serde_json::from_str(&generate("openapi", &decls, &numbers).unwrap()["openapi.json"]).unwrap();
    let post = &openapi["paths"]["/v1/execute/inventory.reserve"]["post"];
    assert_eq!((&post["x-idempotent"], &post["operationId"]), (&serde_json::json!(false), &serde_json::json!("execute.inventory.reserve")), "{post}");
}
