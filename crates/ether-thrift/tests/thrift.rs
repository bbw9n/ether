//! The runtime Thrift codec against an independent implementation: the mock e-commerce
//! services below are written by hand with the Apache `thrift` crate.

use ether_catalog::decl::parse;
use ether_catalog::adapter::Adapter;
use ether_thrift::{Idl, ThriftRpc};
use ether_core::{run, Caller, Catalog, Limits, Stats, Value};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use thrift::protocol::*;
use thrift::transport::{TFramedReadTransport, TFramedWriteTransport, TIoChannel, TTcpChannel};

const IDL: &str = r#"
namespace go ecom.catalog
/* product catalog and merchant services */
typedef i64 ProductId
enum Status { ACTIVE = 1, DELISTED = 2 }

struct Product {
  1: required ProductId id,
  2: required i64 shop_id (go.tag = 'json:"shop_id"'),
  3: required string title,
  4: optional list<i64> sku_ids,
  5: optional double price,
  6: Status status = Status.ACTIVE,
}
struct Shop { 1: i64 id; 2: string name; 3: optional double rating }

struct BatchGetRequest { 1: required list<i64> ids, 2: optional string locale }
struct BatchGetProductsResponse { 1: required list<Product> products }
struct BatchGetShopsResponse { 1: map<i64, Shop> shops }
exception NotAllowed { 1: string reason }

service ProductService {
  BatchGetProductsResponse BatchGetProducts(1: BatchGetRequest req) throws (1: NotAllowed denied),
}
service ShopService {
  BatchGetShopsResponse BatchGetShops(1: BatchGetRequest req)
}
"#;

const CATALOG: &str = r#"
namespace commerce
type ProductId = distinct Int64
type ShopId    = distinct Int64
type Product = { id: ProductId, shopId: ShopId, title: String, skus: Option[Seq[Int64]], price: Option[Float64], status: Int64 }
type Shop    = { id: ShopId, name: String, rating: Option[Float64] }
type ProductView = { locale: String = "en-US" }

resource product: Fetch[ProductId, ProductView, Product] = thrift {
  service = "catalog.product" idl = "idl/ecom.thrift"
  batch = BatchGetProducts keys = "ids" view = { locale = "locale" }
  results = "products" resultKey = "id"
  rename = { shop_id = "shopId", sku_ids = "skus" }
  maxBatch = 20 timeout = 500ms
  owner = "catalog-team" contact = "catalog-oncall" lifecycle = Production description = "Product by ID"
  policy = service("feed-api")
}
resource shop: Fetch[ShopId, Unit, Shop] = thrift {
  service = "merchant.shop" idl = "idl/ecom.thrift"
  batch = BatchGetShops keys = "ids" results = "shops"
  owner = "shop-team" contact = "shop-oncall" lifecycle = Production description = "Shop by ID"
  policy = service("feed-api")
}

type Card = { title: String, price: Option[Float64], skus: Option[Seq[Int64]], seller: String }

// One entry per id, in order; None where the product does not exist.
query cards(ids: Seq[ProductId]): Seq[Option[Card]] policy service("feed-api") =
  for { id <- ids } yield
    product.fetch(id, { locale = "fr-FR" }) match {
      case None    => None
      case Some(p) => Some({ title = p.title, price = p.price, skus = p.skus,
                             seller = commerce.shop.get(p.shopId).name })
    }
"#;

type Seen = Arc<Mutex<Vec<(String, Vec<i64>, Option<String>)>>>;

/// Products 0..45 exist (shop = id % 12, odd ids carry a price); every shop exists.
fn serve(stream: TcpStream, seen: &Seen) -> thrift::Result<()> {
    let (r, w) = TTcpChannel::with_stream(stream).split()?;
    let mut i = TBinaryInputProtocol::new(TFramedReadTransport::new(r), true);
    let mut o = TBinaryOutputProtocol::new(TFramedWriteTransport::new(w), true);

    let msg = i.read_message_begin()?;
    let (mut ids, mut locale) = (vec![], None);
    i.read_struct_begin()?;
    while i.read_field_begin()?.field_type != TType::Stop {
        i.read_struct_begin()?; // the single `req` argument
        loop {
            let f = i.read_field_begin()?;
            match (f.field_type, f.id) {
                (TType::Stop, _) => break,
                (TType::List, Some(1)) => {
                    let l = i.read_list_begin()?;
                    for _ in 0..l.size {
                        ids.push(i.read_i64()?);
                    }
                    i.read_list_end()?;
                }
                (TType::String, Some(2)) => locale = Some(i.read_string()?),
                (t, _) => i.skip(t)?,
            }
            i.read_field_end()?;
        }
        i.read_struct_end()?;
        i.read_field_end()?;
    }
    i.read_struct_end()?;
    i.read_message_end()?;
    seen.lock().unwrap().push((msg.name.clone(), ids.clone(), locale.clone()));

    let field = |o: &mut TBinaryOutputProtocol<_>, t, id| o.write_field_begin(&TFieldIdentifier::new("f", t, id));
    o.write_message_begin(&TMessageIdentifier::new(msg.name.clone(), TMessageType::Reply, msg.sequence_number))?;
    o.write_struct_begin(&TStructIdentifier::new("result"))?;
    if ids.contains(&666) {
        field(&mut o, TType::Struct, 1)?; // throws NotAllowed
        field(&mut o, TType::String, 1)?;
        o.write_string("no")?;
        o.write_field_stop()?;
    } else {
        field(&mut o, TType::Struct, 0)?;
        if msg.name == "BatchGetProducts" {
            let found: Vec<i64> = ids.into_iter().filter(|p| (0..45).contains(p)).collect();
            field(&mut o, TType::List, 1)?;
            o.write_list_begin(&TListIdentifier::new(TType::Struct, found.len() as i32))?;
            for p in found.into_iter().rev() {
                field(&mut o, TType::I64, 1)?;
                o.write_i64(p)?;
                field(&mut o, TType::I64, 2)?;
                o.write_i64(p % 12)?;
                field(&mut o, TType::String, 3)?;
                o.write_string(&format!("product {p} ({})", locale.as_deref().unwrap_or("-")))?;
                field(&mut o, TType::List, 4)?;
                o.write_list_begin(&TListIdentifier::new(TType::I64, 2))?;
                o.write_i64(p * 10)?;
                o.write_i64(p * 10 + 1)?;
                if p % 2 == 1 {
                    field(&mut o, TType::Double, 5)?;
                    o.write_double(p as f64 + 0.5)?;
                }
                field(&mut o, TType::I32, 6)?;
                o.write_i32(1)?;
                field(&mut o, TType::Map, 99)?; // a field the IDL does not know
                o.write_map_begin(&TMapIdentifier::new(TType::String, TType::I32, 1))?;
                o.write_string("new")?;
                o.write_i32(7)?;
                o.write_field_stop()?;
            }
        } else {
            field(&mut o, TType::Map, 1)?;
            o.write_map_begin(&TMapIdentifier::new(TType::I64, TType::Struct, ids.len() as i32))?;
            for s in ids {
                o.write_i64(s)?;
                field(&mut o, TType::I64, 1)?;
                o.write_i64(s)?;
                field(&mut o, TType::String, 2)?;
                o.write_string(&format!("shop {s}"))?;
                o.write_field_stop()?;
            }
        }
        o.write_field_stop()?;
    }
    o.write_field_stop()?;
    o.write_message_end()?;
    o.flush()
}

fn mock() -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let seen = Seen::default();
    let s = seen.clone();
    std::thread::spawn(move || listener.incoming().for_each(|c| serve(c.unwrap(), &s).unwrap()));
    (addr, seen)
}

async fn cards(ids: Vec<i64>) -> (ether_core::Result<Value>, Stats, Seen) {
    let (addr, seen) = mock();
    let decls = parse(&[CATALOG]).unwrap();
    let idl = Arc::new(Idl::parse(IDL).unwrap());
    let mut catalog = Catalog::default();
    let add = |catalog: &mut Catalog, name: &str| {
        let d = &decls.resources[name];
        let c = Adapter::from_decl(d, &decls, Arc::new(ThriftRpc::new(idl.clone(), addr.clone()))).unwrap();
        let max = match d.settings.get("maxBatch") {
            Some(Value::Int(n)) => *n as usize,
            _ => 100,
        };
        catalog.add(name, &c.group(), Arc::new(c), max, d.policy.clone())
    };
    let (r_prod, r_shop) = (add(&mut catalog, "commerce.product"), add(&mut catalog, "commerce.shop"));

    let mut resources = [("commerce.product".to_string(), r_prod), ("commerce.shop".to_string(), r_shop)].into();
    let plan = ether_ql::compile(&decls, &mut catalog, &mut resources).unwrap().remove("commerce.cards").unwrap().plan;
    let caller = Caller { service: "feed-api".into(), ..Default::default() };
    let args = vec![Value::Seq(ids.into_iter().map(Value::Int).collect())];
    let (out, stats) = run(plan, Arc::new(catalog), caller, Limits::default(), args).await;
    (out, stats, seen)
}

#[tokio::test]
async fn feed_over_real_thrift() {
    // 45 real products (30 distinct after the repeat), one missing id.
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
    assert_eq!(card(12).field("skus").unwrap(), Value::some(Value::Seq(vec![120.into(), 121.into()])));
    assert_eq!(card(31), card(0));

    // 31 distinct product keys at maxBatch 20 = 2 calls, then 12 shops in 1 call.
    assert_eq!(stats, Stats { reads: 46 + 45, keys: 31 + 12, rpcs: 3 });
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    assert!(seen.iter().filter(|c| c.0 == "BatchGetProducts").all(|c| c.2.as_deref() == Some("fr-FR")));
    let shops = seen.iter().find(|c| c.0 == "BatchGetShops").unwrap();
    assert_eq!((shops.1.len(), &shops.2), (12, &None));
}

#[tokio::test]
async fn declared_exception_fails_the_query() {
    let (out, _, _) = cards(vec![1, 666]).await;
    let err = format!("{:?}", out.unwrap_err());
    assert!(err.contains("threw denied"), "{err}");
}

#[test]
fn rejects_malformed_replies_and_bad_mappings() {
    let idl = Arc::new(Idl::parse(IDL).unwrap());
    // version 1 reply "m" seq 1, then: truncated; a list claiming 2^31-1 elements.
    let head = [0x80, 1, 0, 2, 0, 0, 0, 1, b'm', 0, 0, 0, 1];
    let reply = |tail: &[u8]| idl.decode_reply("BatchGetProducts", &[&head[..], tail].concat());
    assert!(reply(&[12, 0, 0]).unwrap_err().contains("truncated"));
    assert!(reply(&[12, 0, 0, 15, 0, 1, 12, 0x7f, 0xff, 0xff, 0xff]).unwrap_err().contains("bad length"));
    assert!(reply(&[0]).unwrap_err().contains("no result"));
    assert!(idl.decode_reply("BatchGetProducts", b"HTTP/1.1 200").unwrap_err().contains("strict binary"));

    let bad = CATALOG.replace("keys = \"ids\" view", "keys = \"idz\" view");
    let decls = parse(&[&bad]).unwrap();
    let rpc = Arc::new(ThriftRpc::new(idl, "x:1".into()));
    let err = Adapter::from_decl(&decls.resources["commerce.product"], &decls, rpc.clone()).err().unwrap();
    assert!(err.contains("no request field idz"), "{err}");

    // A declared type that the IDL does not back is refused when the catalog loads.
    let cases = [
        ("commerce.product", "title: String, skus", "title: Int64, skus", "declared as"),
        ("commerce.product", "skus: Option[Seq[Int64]], price", "skus: Seq[Int64], price", "but BatchGetProducts returns"),
        ("commerce.product", "title: String, skus", "title: String, weight: Float64, skus", "declared as"),
        ("commerce.shop", "type ShopId    = distinct Int64", "type ShopId    = distinct String", "cannot carry keys of type String"),
        ("commerce.product", "view = { locale = \"locale\" }", "view = { lang = \"locale\" }", "the view type has no field lang"),
        ("commerce.product", "rename = { shop_id", "rename = { shopid", "returns no field shopid"),
        ("commerce.product", "resultKey = \"id\"", "resultKey = \"title\"", "result field title is String, not Int64"),
    ];
    for (resource, from, to, want) in cases {
        assert!(CATALOG.contains(from), "{from}");
        let decls = parse(&[&CATALOG.replacen(from, to, 1)]).unwrap();
        let err = Adapter::from_decl(&decls.resources[resource], &decls, rpc.clone()).err().unwrap_or_else(|| panic!("accepted: {to}"));
        assert!(err.contains(want), "{to}\n  got: {err}\n  want: {want}");
    }
}
