use ether_catalog::decl::{parse, Decls};
use ether_gql::{compile, schema};
use ether_ql::Resources;

const COMMERCE: &str = include_str!("../../etherd/tests/catalog/commerce.ether");
const INVENTORY: &str = include_str!("../../etherd/tests/pilot/inventory.ether");
const PRODUCT_PAGE: &str = include_str!("../../etherd/tests/storefront/productPage.graphql");

/// The catalog, with made-up resource ids: nothing here runs a plan.
fn catalog() -> (Decls, Resources) {
    let decls = parse(&[COMMERCE, INVENTORY]).unwrap();
    let resources = decls.resources.keys().enumerate().map(|(i, name)| (name.clone(), i)).collect();
    (decls, resources)
}

#[test]
fn schema_follows_the_catalog() {
    let sdl = schema(&catalog().0).unwrap();
    for part in [
        "scalar Long",
        // A record; Int64 is Long, an ID type is ID, Option is nullable.
        "type CommerceProduct {\n  id: ID!\n  shopId: ID!\n  title: String!\n  skus: [Long!]!\n  price: Float\n  status: Long!\n",
        // shopId is the key of the entity Shop: an edge. Stock is attached by another team.
        "  shop: CommerceShop\n  stock(region: String! = \"default\"): InventoryStock\n}",
        "type InventoryStock {\n  productId: ID!\n  available: Long!\n  warehouse: String\n  backorder: Boolean!\n  product(locale: String! = \"en-US\"): CommerceProduct\n}",
        // One root field per entity and per query, named with the namespace.
        "  commerce_product(id: ID!, locale: String! = \"en-US\"): CommerceProduct\n",
        "  commerce_shop(id: ID!): CommerceShop\n",
        "  commerce_feed(ids: [ID!]!, locale: String!): [CommerceFeedCard!]\n",
        "  commerce_cards(ids: [ID!]!): [CommerceCard]\n",
        "  inventory_listing(ids: [ID!]!, region: String!): [InventoryListing!]\n",
        "  commerce_sellerName(id: ID!): String\n",
        "type Mutation {\n  inventory_reserve(productId: ID!, quantity: Long!, orderRef: String!, region: String): InventoryReservation!\n}",
        "type InventoryReservation {\n  reserved: Boolean!\n  remaining: Long!\n}",
    ] {
        assert!(sdl.contains(part), "missing {part:?} in\n{sdl}");
    }
}

#[test]
fn documents_are_checked_against_the_catalog() {
    let (decls, resources) = catalog();
    let page = compile(&decls, &resources, PRODUCT_PAGE).unwrap_or_else(|e| panic!("{e}"));
    assert_eq!(page.name.as_deref(), Some("ProductPage"));
    // Three variables and one literal ("en-GB") feed the plan.
    assert_eq!(page.query.params.len(), 4);
    let args = page.args(&serde_json::json!({"id": "3", "region": "eu", "related": [1, "2"]})).unwrap();
    assert_eq!(args.len(), 4);
    assert!(page.args(&serde_json::json!({"id": "3", "related": []})).unwrap_err().contains("variable $region"));
    assert!(page.args(&serde_json::json!({"id": "abc", "region": "eu", "related": []})).unwrap_err().contains("variable $id: expected commerce.ProductId"));

    let error = |doc: &str| compile(&decls, &resources, doc).err().unwrap_or_else(|| panic!("accepted: {doc}"));
    let cases = [
        ("{ commerce_product(id: 1) { nope } }", "line 1: field nope: no such field"),
        ("{ commerce_nope(id: 1) { id } }", "field commerce_nope: no such field on Query"),
        ("{ commerce_product(id: 1) { title { x } } }", "field title: has no subfields"),
        ("{ commerce_product(id: 1) { shop } }", "field shop: is an object; select some of its fields"),
        ("{ commerce_product { id } }", "needs the argument `id`"),
        ("{ commerce_product(id: 1, colour: 2) { id } }", "no argument `colour`"),
        ("{ commerce_product(id: \"abc\") { id } }", "expected commerce.ProductId"),
        ("{ commerce_feed(ids: [1]) { id } }", "needs the argument `locale`"),
        ("query Q($id: ID) { commerce_product(id: $id) { id } }", "declare it with `!`"),
        ("query Q($id: ID!) { commerce_product(id: 1) { id } }", "variable $id is declared but never used"),
        ("{ commerce_product(id: $id) { id } }", "variable $id is not declared"),
        ("query Q($x: ID!) { commerce_product(id: $x) { id } commerce_shop(id: $x) { id } }", "used as commerce.ProductId and as commerce.ShopId"),
        ("{ a: commerce_shop(id: 1) { id } a: commerce_shop(id: 2) { id } }", "`a` is selected twice"),
        ("{ commerce_product(id: 1) { id ...F } }", "fragments are not supported"),
        ("{ commerce_product(id: 1) { __typename } }", "__typename is not supported"),
        ("{ commerce_product(id: 1) @skip(if: true) { id } }", "directives are not supported"),
        ("mutation { x }", "field x: no such field on Mutation"),
        ("subscription { x }", "only `query` and `mutation` operations are supported"),
        ("mutation { inventory_reserve(productId: 1, quantity: 1) { reserved } }", "needs the argument `orderRef`"),
        ("mutation { inventory_reserve(productId: 1, quantity: 1, orderRef: \"o\", n: 1) { reserved } }", "no argument `n`"),
        ("mutation { inventory_reserve(productId: 1, quantity: 1, orderRef: \"o\") { nope } }", "field nope: no such field"),
        ("mutation { inventory_reserve(productId: 1, quantity: 1, orderRef: \"o\") }", "is an object; select some of its fields"),
        ("mutation { a: inventory_reserve(productId: 1, quantity: 1, orderRef: \"o\") { reserved } b: inventory_reserve(productId: 1, quantity: 1, orderRef: \"o\") { reserved } }", "a mutation runs exactly one command"),
        ("{ inventory_reserve(productId: 1, quantity: 1, orderRef: \"o\") { reserved } }", "no such field on Query"),
        ("{ commerce_product(id: 1) { id }", "expected a name"),
        ("{ commerce_product(id: 1) { id } } { x }", "one operation per document"),
    ];
    for (doc, want) in cases {
        let got = error(doc);
        assert!(got.contains(want), "{doc}\n got: {got}\nwant: {want}");
    }
}
