//! gRPC backing with no generated code: compile the .proto at runtime, convert `Value`s to
//! and from dynamic messages, and make unary calls over HTTP/2.

use ether_catalog::adapter::{Rpc, Shape};
use ether_catalog::ty::Ty;
use std::collections::BTreeMap;
use ether_core::{Caller, Value};
use futures::future::{BoxFuture, FutureExt};
use prost_reflect::prost::Message;
use prost_reflect::{DynamicMessage, FieldDescriptor, Kind, MapKey, MethodDescriptor};
use prost_reflect::{ReflectMessage, Value as PV};
use std::path::Path;

type R<T> = std::result::Result<T, String>;

const MAX_REPLY: usize = 16 << 20;
/// Metadata key that carries the calling service to the backend.
pub use prost_reflect::{DescriptorPool, MessageDescriptor};

/// Compile .proto sources given as file name -> content. Imports resolve among them.
pub fn compile(files: &BTreeMap<String, String>) -> R<DescriptorPool> {
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("ether-proto-{}-{n}", std::process::id()));
    let io = |e: std::io::Error| format!("{}: {e}", dir.display());
    std::fs::create_dir_all(&dir).map_err(io)?;
    let written = files.iter().try_for_each(|(name, content)| std::fs::write(dir.join(name), content));
    let compiled = written.map_err(io).and_then(|()| protox::compile(files.keys(), [&dir]).map_err(|e| e.to_string()));
    let _ = std::fs::remove_dir_all(&dir);
    DescriptorPool::from_file_descriptor_set(compiled?).map_err(|e| e.to_string())
}

/// A record as the bytes of the message `desc`. An absent Option leaves its field unset.
pub fn encode(desc: &MessageDescriptor, v: &Value) -> R<Vec<u8>> {
    Ok(to_msg(desc, v)?.encode_to_vec())
}

/// The bytes of a message as a record. A field with explicit presence is an Option.
pub fn decode(desc: &MessageDescriptor, bytes: &[u8]) -> R<Value> {
    from_msg(&DynamicMessage::decode(desc.clone(), bytes).map_err(|e| e.to_string())?)
}

pub const CALLER_HEADER: &str = "x-ether-caller";

/// A gRPC endpoint at one address, described by its .proto file.
// ponytail: plaintext HTTP/2, no compression, methods found by bare name across services.
// One shared connection per address, reopened when it breaks: calls are multiplexed on it,
// but an address that resolves to several backends is not balanced across them. Add TLS
// and client-side load balancing when a deployment has no mesh doing both.
pub struct GrpcRpc {
    pool: DescriptorPool,
    addr: String,
    connection: Connection,
}

type Connection = std::sync::Arc<std::sync::Mutex<Option<h2::client::SendRequest<bytes::Bytes>>>>;

impl GrpcRpc {
    /// `proto` is resolved against `include`, as with protoc's `-I`.
    pub fn new(proto: impl AsRef<Path>, include: impl AsRef<Path>, addr: &str) -> R<GrpcRpc> {
        let files = protox::compile([proto], [include]).map_err(|e| e.to_string())?;
        let pool = DescriptorPool::from_file_descriptor_set(files).map_err(|e| e.to_string())?;
        Ok(GrpcRpc { pool, addr: addr.into(), connection: Connection::default() })
    }

    fn method(&self, name: &str) -> R<MethodDescriptor> {
        let mut found = self.pool.services().flat_map(|s| s.methods().collect::<Vec<_>>()).filter(|m| m.name() == name);
        match (found.next(), found.next()) {
            (Some(m), None) => Ok(m),
            (None, _) => Err(format!("unknown method {name}")),
            _ => Err(format!("method {name} exists in more than one service")),
        }
    }
}

impl Rpc for GrpcRpc {
    fn target(&self) -> String {
        format!("grpc:{}", self.addr)
    }

    fn shape(&self, method: &str) -> R<Shape> {
        let m = self.method(method)?;
        if m.is_client_streaming() || m.is_server_streaming() {
            return Err(format!("{method} is a streaming method"));
        }
        Ok(Shape { request: message(&m.input(), 0), response: message(&m.output(), 0) })
    }

    fn call(&self, method: &str, request: Value, caller: &Caller) -> BoxFuture<'static, R<Value>> {
        let prepared = self.method(method).and_then(|m| {
            let body = to_msg(&m.input(), &request)?.encode_to_vec();
            Ok((format!("/{}/{}", m.parent_service().full_name(), m.name()), body, m.output()))
        });
        let (addr, caller, connection) = (self.addr.clone(), caller.service.clone(), self.connection.clone());
        async move {
            let (path, body, output) = prepared?;
            let reply = unary(&connection, &addr, &path, &caller, body).await.map_err(|e| format!("{addr}{path}: {e}"))?;
            let msg = DynamicMessage::decode(output, reply.as_slice()).map_err(|e| e.to_string())?;
            from_msg(&msg)
        }
        .boxed()
    }
}

/// The type a decoded message has. A field with explicit presence is an Option.
// ponytail: a message that contains itself is cut off at a fixed depth.
fn message(desc: &MessageDescriptor, depth: usize) -> BTreeMap<String, Ty> {
    fn kind(k: &Kind, depth: usize) -> Ty {
        match k {
            _ if depth > 16 => Ty::Never,
            Kind::Bool => Ty::Bool,
            Kind::Double | Kind::Float => Ty::Float,
            Kind::String | Kind::Bytes => Ty::Str,
            Kind::Message(m) => Ty::Record(message(m, depth + 1)),
            _ => Ty::Int, // every integer width, and enums
        }
    }
    let field = |f: FieldDescriptor| {
        let t = match f.kind() {
            Kind::Message(entry) if f.is_map() => {
                let (k, v) = (entry.map_entry_key_field().kind(), entry.map_entry_value_field().kind());
                let pair = [("key".to_string(), kind(&k, depth + 1)), ("value".to_string(), kind(&v, depth + 1))];
                Ty::Seq(Box::new(Ty::Record(pair.into())))
            }
            k if f.is_list() => Ty::Seq(Box::new(kind(&k, depth + 1))),
            k if f.supports_presence() => Ty::Opt(Box::new(kind(&k, depth + 1))),
            k => kind(&k, depth + 1),
        };
        (f.name().to_string(), t)
    };
    desc.fields().map(field).collect()
}

/// One unary gRPC call: a length-prefixed message each way, status in the trailers.
async fn unary(connection: &Connection, addr: &str, path: &str, caller: &str, body: Vec<u8>) -> R<Vec<u8>> {
    let e = |e: h2::Error| e.to_string();
    // Use the open connection if it still works; otherwise open one and share it.
    let open = connection.lock().unwrap().clone();
    let usable = match open {
        Some(send) => send.ready().await.ok(),
        None => None,
    };
    let send = match usable {
        Some(send) => send,
        None => {
            let tcp = tokio::net::TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
            let _ = tcp.set_nodelay(true);
            let (send, conn) = h2::client::handshake(tcp).await.map_err(e)?;
            tokio::spawn(async move {
                let _ = conn.await;
            });
            *connection.lock().unwrap() = Some(send.clone());
            send
        }
    };
    let mut req = http::Request::post(format!("http://{addr}{path}"))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    if !caller.is_empty() {
        req = req.header(CALLER_HEADER, caller);
    }
    let req = req.body(()).map_err(|e| e.to_string())?;
    let (resp, mut stream) = send.ready().await.map_err(e)?.send_request(req, false).map_err(e)?;
    let mut frame = vec![0u8]; // not compressed
    frame.extend((body.len() as u32).to_be_bytes());
    frame.extend(body);
    stream.send_data(frame.into(), true).map_err(e)?;

    let resp = resp.await.map_err(e)?;
    if resp.status() != http::StatusCode::OK {
        return Err(format!("HTTP {}", resp.status()));
    }
    let status = |h: &http::HeaderMap| match h.get("grpc-status").map(|s| s.as_bytes()) {
        None => None,
        Some(b"0") => Some(Ok(())),
        Some(code) => {
            let msg = h.get("grpc-message").and_then(|m| m.to_str().ok()).unwrap_or("");
            Some(Err(format!("grpc status {}: {msg}", String::from_utf8_lossy(code))))
        }
    };
    // An error with no body arrives as headers only.
    if let Some(Err(e)) = status(resp.headers()) {
        return Err(e);
    }
    let mut stream = resp.into_body();
    let mut buf = Vec::new();
    while let Some(chunk) = stream.data().await {
        let chunk = chunk.map_err(e)?;
        if buf.len() + chunk.len() > MAX_REPLY {
            return Err("reply exceeds the size limit".into());
        }
        let _ = stream.flow_control().release_capacity(chunk.len());
        buf.extend_from_slice(&chunk);
    }
    let trailers = stream.trailers().await.map_err(e)?.unwrap_or_default();
    status(&trailers).unwrap_or(Err("no grpc-status in the reply".into()))?;
    match buf.as_slice() {
        [0, a, b, c, d, msg @ ..] if u32::from_be_bytes([*a, *b, *c, *d]) as usize == msg.len() => Ok(msg.to_vec()),
        [1, ..] => Err("compressed reply is not supported".into()),
        _ => Err("malformed reply frame".into()),
    }
}

// ------------------------------------------------------------------ Value <-> protobuf

fn to_msg(desc: &MessageDescriptor, v: &Value) -> R<DynamicMessage> {
    let Value::Record(fields) = v else { return Err(format!("expected a record, got {v:?}")) };
    let mut msg = DynamicMessage::new(desc.clone());
    for (name, v) in fields {
        let f = desc.get_field_by_name(name).ok_or_else(|| format!("no field {name} in {}", desc.full_name()))?;
        if *v != Value::none() {
            msg.set_field(&f, to_field(&f, v).map_err(|e| format!("{name}: {e}"))?);
        }
    }
    Ok(msg)
}

fn to_field(f: &FieldDescriptor, v: &Value) -> R<PV> {
    match (v, f.kind()) {
        (Value::Opt(Some(v)), _) => to_field(f, v),
        // A map is a sequence of [key, value] pairs.
        (Value::Seq(pairs), Kind::Message(entry)) if f.is_map() => {
            let (kk, vk) = (entry.map_entry_key_field().kind(), entry.map_entry_value_field().kind());
            let mut map = std::collections::HashMap::new();
            for p in pairs {
                let Value::Seq(kv) = p else { return Err(format!("expected a [key, value] pair, got {p:?}")) };
                let [k, v] = kv.as_slice() else { return Err(format!("expected a [key, value] pair, got {p:?}")) };
                let key = match to_scalar(&kk, k)? {
                    PV::Bool(x) => MapKey::Bool(x),
                    PV::I32(x) => MapKey::I32(x),
                    PV::I64(x) => MapKey::I64(x),
                    PV::U32(x) => MapKey::U32(x),
                    PV::U64(x) => MapKey::U64(x),
                    PV::String(x) => MapKey::String(x),
                    k => return Err(format!("bad map key {k:?}")),
                };
                map.insert(key, to_scalar(&vk, v)?);
            }
            Ok(PV::Map(map))
        }
        (Value::Seq(items), kind) if f.is_list() => Ok(PV::List(items.iter().map(|i| to_scalar(&kind, i)).collect::<R<_>>()?)),
        (_, kind) => to_scalar(&kind, v),
    }
}

fn to_scalar(kind: &Kind, v: &Value) -> R<PV> {
    let bad = || format!("cannot encode {v:?} as {kind:?}");
    Ok(match (kind, v) {
        (_, Value::Opt(Some(v))) => return to_scalar(kind, v),
        (Kind::Bool, Value::Bool(b)) => PV::Bool(*b),
        (Kind::String, Value::Str(s)) => PV::String(s.clone()),
        (Kind::Bytes, Value::Str(s)) => PV::Bytes(s.clone().into_bytes().into()),
        (Kind::Double, Value::Float(f)) => PV::F64(f.0),
        (Kind::Double, Value::Int(n)) => PV::F64(*n as f64),
        (Kind::Float, Value::Float(f)) => PV::F32(f.0 as f32),
        (Kind::Int32 | Kind::Sint32 | Kind::Sfixed32, Value::Int(n)) => PV::I32((*n).try_into().map_err(|_| bad())?),
        (Kind::Int64 | Kind::Sint64 | Kind::Sfixed64, Value::Int(n)) => PV::I64(*n),
        (Kind::Uint32 | Kind::Fixed32, Value::Int(n)) => PV::U32((*n).try_into().map_err(|_| bad())?),
        (Kind::Uint64 | Kind::Fixed64, Value::Int(n)) => PV::U64((*n).try_into().map_err(|_| bad())?),
        (Kind::Enum(_), Value::Int(n)) => PV::EnumNumber((*n).try_into().map_err(|_| bad())?),
        (Kind::Message(d), Value::Record(_)) => PV::Message(to_msg(d, v)?),
        _ => return Err(bad()),
    })
}

/// A field with explicit presence (`optional`, a message, a oneof member) becomes `Opt`.
fn from_msg(msg: &DynamicMessage) -> R<Value> {
    let mut out = BTreeMap::new();
    for f in msg.descriptor().fields() {
        let v = if !f.supports_presence() {
            from_pv(&msg.get_field(&f))?
        } else if msg.has_field(&f) {
            Value::some(from_pv(&msg.get_field(&f))?)
        } else {
            Value::none()
        };
        out.insert(f.name().to_string(), v);
    }
    Ok(Value::Record(out))
}

fn from_pv(v: &PV) -> R<Value> {
    Ok(match v {
        PV::Bool(b) => Value::Bool(*b),
        PV::I32(n) => Value::Int(*n as i64),
        PV::I64(n) => Value::Int(*n),
        PV::U32(n) => Value::Int(*n as i64),
        PV::U64(n) => Value::Int((*n).try_into().map_err(|_| "uint64 value does not fit Int64")?),
        PV::F32(f) => Value::from(*f as f64),
        PV::F64(f) => Value::from(*f),
        PV::String(s) => Value::Str(s.clone()),
        PV::Bytes(b) => Value::Str(String::from_utf8(b.to_vec()).map_err(|_| "bytes field is not UTF-8")?),
        PV::EnumNumber(n) => Value::Int(*n as i64),
        PV::Message(m) => from_msg(m)?,
        PV::List(items) => Value::Seq(items.iter().map(from_pv).collect::<R<_>>()?),
        PV::Map(m) => {
            let mut pairs = Vec::new();
            for (k, v) in m {
                let k = match k {
                    MapKey::Bool(x) => Value::Bool(*x),
                    MapKey::I32(x) => Value::Int(*x as i64),
                    MapKey::I64(x) => Value::Int(*x),
                    MapKey::U32(x) => Value::Int(*x as i64),
                    MapKey::U64(x) => Value::Int((*x).try_into().map_err(|_| "uint64 key does not fit Int64")?),
                    MapKey::String(x) => Value::Str(x.clone()),
                };
                pairs.push(Value::Seq(vec![k, from_pv(v)?]));
            }
            pairs.sort(); // the source is a hash map
            Value::Seq(pairs)
        }
    })
}
