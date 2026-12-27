use ether_catalog::decl::{parse, Operation, Type};
use ether_core::{Caller, Value};

const COMMERCE: &str = r#"
namespace commerce

type ProductId = distinct Int64
type ShopId    = distinct Int64
type SkuId     = distinct Int64

type Product = { id: ProductId, shopId: ShopId, title: String, skus: Seq[SkuId] }
type Shop    = { id: ShopId, name: String, rating: Option[Float64] }
type ProductView = { locale: String = "en-US" }
type ReviewSummary = { count: Int64 }

entity Product { key: ProductId, core: commerce.product }
entity Shop    { key: ShopId,    core: shop }

resource product: Fetch[ProductId, ProductView, Product] =
  thrift {
    service = "catalog.product"          // discovery name
    idl     = "idl/catalog.thrift"
    batch   = BatchGetProducts
    keys    = "ids"
    view    = { locale = "locale" }
    rename  = { shop_id = "shopId", sku_ids = "skus" }
    maxBatch = 100
    timeout  = 80ms
    owner       = "catalog-team"
    contact     = "catalog-oncall"
    lifecycle   = Production
    description = "Product core record by ID"
    policy      = allOf(anyOf(service("storefront-api"), service("feed-api")), has(userAuthenticated))
  }

resource shop: Fetch[ShopId, Unit, Shop] = thrift {
  service = "shop.core" batch = BatchGetShops
  owner = "shop-team" contact = "shop-oncall" lifecycle = Production description = "Shop by ID"
  policy = service("feed-api")
}

resource shopCached: Fetch[ShopId, Unit, Shop] =
  cached { source = commerce.shop, ttl = 30s, store = "memcache-main" }

resource reviewSummary: Fetch[ProductId, Unit, ReviewSummary] = grpc {
  service = "reviews" single = GetSummary
  owner = "reviews-team" contact = "reviews-oncall" lifecycle = Production description = "Review counts"
  policy = service("storefront-api")
}
attach Product.reviews = commerce.reviewSummary
"#;

#[test]
fn parses_the_plan_examples() {
    let d = parse(&[COMMERCE]).unwrap();
    assert_eq!(d.types.len(), 7);
    assert!(matches!(d.types["commerce.ProductId"], Type::Distinct(_)));
    let Type::Record(view) = &d.types["commerce.ProductView"] else { panic!() };
    assert_eq!(view[0].default, Some(Value::from("en-US")));

    let p = &d.resources["commerce.product"];
    assert_eq!(p.op, Operation::Fetch);
    assert_eq!(p.backing, "thrift");
    assert_eq!(*p.key(), Type::Name("commerce.ProductId".into(), vec![]));
    assert_eq!(p.settings["timeout"], Value::Int(80));
    assert_eq!(p.settings["batch"], Value::from("BatchGetProducts"));
    assert_eq!(p.settings["rename"].field("shop_id").unwrap(), Value::from("shopId"));

    let caller = |service: &str, attrs: &[&str]| Caller {
        service: service.into(),
        attrs: attrs.iter().map(|a| a.to_string()).collect(),
    };
    assert!(p.policy.allows(&caller("feed-api", &["userAuthenticated"])));
    assert!(!p.policy.allows(&caller("feed-api", &[])));
    assert!(!p.policy.allows(&caller("other", &["userAuthenticated"])));

    assert_eq!(d.resources["commerce.shopCached"].settings["ttl"], Value::Int(30_000));
    assert_eq!(d.entities["commerce.Shop"].core, "commerce.shop");
    assert_eq!(d.entities["commerce.Product"].attached["reviews"], "commerce.reviewSummary");
}

#[test]
fn second_file_can_reference_the_first() {
    let more = r#"
namespace ads
resource shopFast: Fetch[commerce.ShopId, Unit, commerce.Shop] = cached { source = commerce.shop ttl = 5s }
"#;
    assert!(parse(&[COMMERCE, more]).unwrap().resources.contains_key("ads.shopFast"));
}

#[test]
fn rejects_bad_declarations() {
    let meta = r#"owner = "o" contact = "c" lifecycle = Production description = "d""#;
    let cases = [
        ("type A = { x: Nope }", "unknown type Nope"),
        ("type A = Option[Int64, Int64]", "Option takes 1"),
        ("type A = Int64 type A = Int64", "declared twice"),
        ("type A = { x: Int64, x: Int64 }", "field x declared twice"),
        ("resource r: Fetch[Int64, Unit] = thrift {}", "takes 3 types"),
        ("resource r: Fetch[Int64, Unit, Int64] = thrift { owner = \"o\" }", "missing contact"),
        (&format!("resource r: Fetch[Int64, Unit, Int64] = thrift {{ {meta} }}"), "missing policy"),
        (&format!("resource r: Fetch[Int64, Unit, Int64] = soap {{ {meta} policy = service(\"a\") }}"), "unknown backing"),
        (&format!("resource r: Fetch[Int64, Unit, Int64] = thrift {{ {meta} maxBatch = 0 policy = service(\"a\") }}"), "maxBatch"),
        (&format!("resource r: Fetch[Int64, Unit, Int64] = thrift {{ {meta} policy = sudo(\"a\") }}"), "unknown policy rule"),
        ("resource r: Fetch[Int64, Unit, Int64] = computed { fetch = 1 }", "one needs it"),
        ("resource r: Fetch[Int64, Unit, Int64] = thrift { fetch = (k, v) => 1 }", "belongs to a computed resource"),
        ("resource r: Fetch[Int64, Unit, Int64] = cached { source = nope ttl = 1s }", "unknown source"),
        ("entity E { key: Int64, core: nope }", "unknown resource nope"),
        ("attach E.f = nope", "unknown resource nope"),
        ("type A = \"oops", "unterminated string"),
        ("resource r: Fetch[Int64, Unit, Int64] = thrift { timeout = 5h }", "unknown unit"),
    ];
    for (src, want) in cases {
        let err = parse(&[src]).err().unwrap_or_else(|| panic!("accepted: {src}"));
        assert!(err.contains(want), "{src}\n  got: {err}\n  want: {want}");
    }
    // An entity or attach whose resource is keyed by another ID type is rejected.
    let wrong = COMMERCE.replace("core: shop }", "core: product }");
    assert!(parse(&[&wrong]).unwrap_err().contains("not a Fetch keyed by"));
    let wrong = COMMERCE.replace("attach Product.reviews", "attach Shop.reviews");
    assert!(parse(&[&wrong]).unwrap_err().contains("not keyed by"));
}
