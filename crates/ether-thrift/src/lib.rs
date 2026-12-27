//! Thrift backing with no generated code: parse the IDL at runtime, encode and decode
//! `Value`s against it (binary protocol, framed transport). See ether-implementation-plan.md, section 6.1.

use ether_catalog::adapter::{Rpc, Shape};
use ether_catalog::decl::{lex, Tok};
use ether_catalog::ty::Ty;
use ether_core::{Caller, Value};
use futures::future::{BoxFuture, FutureExt};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

type R<T> = std::result::Result<T, String>;

const MAX_FRAME: usize = 16 << 20;
const MAX_DEPTH: usize = 64;

#[derive(Clone, Debug, PartialEq)]
pub enum TType {
    Bool,
    I8,
    I16,
    I32,
    I64,
    Double,
    /// `string` and `binary`. Binary must be UTF-8 for now.
    Str,
    List(Box<TType>),
    Map(Box<TType>, Box<TType>),
    Named(String),
}

#[derive(Clone, Debug)]
pub struct TField {
    pub id: i16,
    pub name: String,
    pub ty: TType,
    /// Some(true) = `optional`, Some(false) = `required`, None = default requiredness.
    pub optional: Option<bool>,
}

#[derive(Debug)]
pub struct Method {
    pub args: Vec<TField>,
    /// None = void.
    pub ret: Option<TType>,
    pub throws: Vec<TField>,
}

// ponytail: one IDL file, no `include`, methods keyed by bare name across services.
// Add include resolution and Service.method keys when a real IDL tree needs them.
#[derive(Debug, Default)]
pub struct Idl {
    pub structs: BTreeMap<String, Vec<TField>>,
    pub enums: BTreeSet<String>,
    pub typedefs: BTreeMap<String, TType>,
    pub methods: BTreeMap<String, Method>,
}

// ---------------------------------------------------------------- IDL parser

struct P {
    t: Vec<(Tok, usize)>,
    i: usize,
}

impl P {
    fn next(&mut self) -> Tok {
        let t = self.t[self.i].0.clone();
        if t != Tok::Eof {
            self.i += 1;
        }
        t
    }
    fn err<T>(&self, m: impl std::fmt::Display) -> R<T> {
        Err(format!("idl line {}: {m}", self.t[self.i.min(self.t.len() - 1)].1))
    }
    fn eat(&mut self, c: char) -> bool {
        let hit = self.t[self.i].0 == Tok::P(c);
        self.i += hit as usize;
        hit
    }
    fn expect(&mut self, c: char) -> R<()> {
        if self.eat(c) {
            Ok(())
        } else {
            self.err(format!("expected '{c}', found {:?}", self.t[self.i].0))
        }
    }
    fn word(&mut self, w: &str) -> bool {
        let hit = self.t[self.i].0 == Tok::Ident(w.into());
        self.i += hit as usize;
        hit
    }
    /// Dotted name, keeping only the last segment (`base.Extra` -> `Extra`).
    fn name(&mut self) -> R<String> {
        loop {
            match self.next() {
                Tok::Ident(s) if !self.eat('.') => return Ok(s),
                Tok::Ident(_) => {}
                t => return self.err(format!("expected a name, found {t:?}")),
            }
        }
    }
    /// Skip a bracketed group whose opening bracket was just consumed.
    fn skip_group(&mut self, open: char, close: char) -> R<()> {
        let mut depth = 1;
        while depth > 0 {
            match self.next() {
                Tok::P(c) if c == open => depth += 1,
                Tok::P(c) if c == close => depth -= 1,
                Tok::Eof => return self.err(format!("unclosed '{open}'")),
                _ => {}
            }
        }
        Ok(())
    }
    fn skip_const(&mut self) -> R<()> {
        self.eat('-');
        if self.eat('{') {
            return self.skip_group('{', '}');
        }
        if self.eat('[') {
            return self.skip_group('[', ']');
        }
        self.next();
        if self.eat('.') {
            self.next();
        }
        Ok(())
    }
    /// Annotations `(a = "b")` and the `,` / `;` separators.
    fn trailer(&mut self) -> R<()> {
        if self.eat('(') {
            self.skip_group('(', ')')?;
        }
        while self.eat(',') || self.eat(';') {}
        Ok(())
    }

    fn ty(&mut self) -> R<TType> {
        let n = self.name()?;
        let t = match n.as_str() {
            "bool" => TType::Bool,
            "byte" | "i8" => TType::I8,
            "i16" => TType::I16,
            "i32" => TType::I32,
            "i64" => TType::I64,
            "double" => TType::Double,
            "string" | "binary" => TType::Str,
            "list" | "set" => {
                self.expect('<')?;
                let e = self.ty()?;
                self.expect('>')?;
                TType::List(Box::new(e))
            }
            "map" => {
                self.expect('<')?;
                let k = self.ty()?;
                self.expect(',')?;
                let v = self.ty()?;
                self.expect('>')?;
                TType::Map(Box::new(k), Box::new(v))
            }
            _ => TType::Named(n),
        };
        if self.eat('(') {
            self.skip_group('(', ')')?;
        }
        Ok(t)
    }

    fn fields(&mut self, close: char) -> R<Vec<TField>> {
        let mut out: Vec<TField> = Vec::new();
        while !self.eat(close) {
            let id = match self.next() {
                Tok::Int(n) if (1..=i16::MAX as i64).contains(&n) => n as i16,
                t => return self.err(format!("expected a field id, found {t:?}")),
            };
            self.expect(':')?;
            let optional = if self.word("optional") {
                Some(true)
            } else if self.word("required") {
                Some(false)
            } else {
                None
            };
            let ty = self.ty()?;
            let name = self.name()?;
            if out.iter().any(|f| f.id == id || f.name == name) {
                return self.err(format!("field {id}: {name} declared twice"));
            }
            if self.eat('=') {
                self.skip_const()?;
            }
            self.trailer()?;
            out.push(TField { id, name, ty, optional });
        }
        Ok(out)
    }
}

impl Idl {
    pub fn parse(src: &str) -> R<Idl> {
        let mut p = P { t: lex(src)?, i: 0 };
        let mut idl = Idl::default();
        loop {
            let kw = match p.next() {
                Tok::Eof => break,
                Tok::Ident(s) => s,
                t => return p.err(format!("unexpected {t:?}")),
            };
            match kw.as_str() {
                "namespace" => {
                    p.next(); // language scope, or `*`
                    p.name()?;
                }
                "include" | "cpp_include" => {
                    p.next();
                }
                "typedef" => {
                    let t = p.ty()?;
                    idl.typedefs.insert(p.name()?, t);
                }
                "const" => {
                    p.ty()?;
                    p.name()?;
                    p.expect('=')?;
                    p.skip_const()?;
                }
                "enum" => {
                    idl.enums.insert(p.name()?);
                    p.expect('{')?;
                    p.skip_group('{', '}')?;
                }
                "struct" | "union" | "exception" => {
                    let name = p.name()?;
                    p.expect('{')?;
                    let fields = p.fields('}')?;
                    idl.structs.insert(name, fields);
                }
                "service" => {
                    p.name()?;
                    if p.word("extends") {
                        p.name()?;
                    }
                    p.expect('{')?;
                    while !p.eat('}') {
                        p.word("oneway");
                        let ret = if p.word("void") { None } else { Some(p.ty()?) };
                        let name = p.name()?;
                        p.expect('(')?;
                        let args = p.fields(')')?;
                        let throws = if p.word("throws") {
                            p.expect('(')?;
                            p.fields(')')?
                        } else {
                            vec![]
                        };
                        p.trailer()?;
                        if idl.methods.insert(name.clone(), Method { args, ret, throws }).is_some() {
                            return p.err(format!("method {name} declared twice"));
                        }
                    }
                }
                k => return p.err(format!("unexpected {k}")),
            }
            p.trailer()?;
        }
        Ok(idl)
    }

    /// Follow typedefs; enums travel as i32.
    fn resolve<'a>(&'a self, mut t: &'a TType) -> R<&'a TType> {
        for _ in 0..MAX_DEPTH {
            match t {
                TType::Named(n) if self.enums.contains(n) => return Ok(&TType::I32),
                TType::Named(n) if self.structs.contains_key(n) => return Ok(t),
                TType::Named(n) => t = self.typedefs.get(n).ok_or_else(|| format!("unknown IDL type {n}"))?,
                _ => return Ok(t),
            }
        }
        Err("typedef cycle".into())
    }

    fn wire(&self, t: &TType) -> R<u8> {
        Ok(match self.resolve(t)? {
            TType::Bool => 2,
            TType::I8 => 3,
            TType::Double => 4,
            TType::I16 => 6,
            TType::I32 => 8,
            TType::I64 => 10,
            TType::Str => 11,
            TType::Named(_) => 12,
            TType::Map(..) => 13,
            TType::List(_) => 15,
        })
    }

    // ------------------------------------------------------------ encoding

    pub fn encode(&self, t: &TType, v: &Value, out: &mut Vec<u8>) -> R<()> {
        let bad = || Err(format!("cannot encode {v:?} as {t:?}"));
        let int = |lo: i64, hi: i64| match v {
            Value::Int(n) if (lo..=hi).contains(n) => Ok(*n),
            _ => Err(format!("cannot encode {v:?} as {t:?}")),
        };
        match (self.resolve(t)?, v) {
            (_, Value::Opt(Some(inner))) => return self.encode(t, inner, out),
            (TType::Bool, Value::Bool(b)) => out.push(*b as u8),
            (TType::I8, _) => out.push(int(i8::MIN as i64, i8::MAX as i64)? as u8),
            (TType::I16, _) => out.extend((int(i16::MIN as i64, i16::MAX as i64)? as i16).to_be_bytes()),
            (TType::I32, _) => out.extend((int(i32::MIN as i64, i32::MAX as i64)? as i32).to_be_bytes()),
            (TType::I64, _) => out.extend(int(i64::MIN, i64::MAX)?.to_be_bytes()),
            (TType::Double, Value::Float(f)) => out.extend(f.0.to_be_bytes()),
            (TType::Double, Value::Int(n)) => out.extend((*n as f64).to_be_bytes()),
            (TType::Str, Value::Str(s)) => put_len(out, s.len()).map(|_| out.extend(s.as_bytes()))?,
            (TType::List(e), Value::Seq(items)) => {
                out.push(self.wire(e)?);
                put_len(out, items.len())?;
                for i in items {
                    self.encode(e, i, out)?;
                }
            }
            // A map is a sequence of [key, value] pairs, since keys need not be strings.
            (TType::Map(k, val), Value::Seq(pairs)) => {
                out.extend([self.wire(k)?, self.wire(val)?]);
                put_len(out, pairs.len())?;
                for p in pairs {
                    let Value::Seq(kv) = p else { return bad() };
                    let [key, value] = kv.as_slice() else { return bad() };
                    self.encode(k, key, out)?;
                    self.encode(val, value, out)?;
                }
            }
            (TType::Named(n), Value::Record(_)) => self.encode_struct(&self.structs[n], v, out)?,
            _ => return bad(),
        }
        Ok(())
    }

    pub fn encode_struct(&self, fields: &[TField], v: &Value, out: &mut Vec<u8>) -> R<()> {
        let Value::Record(m) = v else { return Err(format!("expected a record, got {v:?}")) };
        if let Some(k) = m.keys().find(|k| !fields.iter().any(|f| f.name == **k)) {
            return Err(format!("no field {k} in the IDL struct"));
        }
        for f in fields {
            match m.get(&f.name) {
                None | Some(Value::Opt(None)) if f.optional == Some(false) => {
                    return Err(format!("required field {} is missing", f.name))
                }
                None | Some(Value::Opt(None)) => {}
                Some(v) => {
                    out.push(self.wire(&f.ty)?);
                    out.extend(f.id.to_be_bytes());
                    self.encode(&f.ty, v, out).map_err(|e| format!("{}: {e}", f.name))?;
                }
            }
        }
        out.push(0);
        Ok(())
    }

    // ------------------------------------------------------------ decoding

    pub fn decode(&self, t: &TType, b: &mut &[u8], depth: usize) -> R<Value> {
        if depth > MAX_DEPTH {
            return Err("message nested too deeply".into());
        }
        Ok(match self.resolve(t)? {
            TType::Bool => Value::Bool(take(b, 1)?[0] != 0),
            TType::I8 => Value::Int(take(b, 1)?[0] as i8 as i64),
            TType::I16 => Value::Int(i16::from_be_bytes(arr(b)?) as i64),
            TType::I32 => Value::Int(i32::from_be_bytes(arr(b)?) as i64),
            TType::I64 => Value::Int(i64::from_be_bytes(arr(b)?)),
            TType::Double => Value::from(f64::from_be_bytes(arr(b)?)),
            TType::Str => Value::Str(get_str(b)?),
            TType::List(e) => {
                let (wire, n) = (take(b, 1)?[0], get_len(b)?);
                // Thrift does not distinguish list from set on the wire except by this tag.
                if wire != self.wire(e)? && n > 0 {
                    return Err(format!("list element wire type {wire} does not match the IDL"));
                }
                Value::Seq((0..n).map(|_| self.decode(e, b, depth + 1)).collect::<R<_>>()?)
            }
            TType::Map(k, v) => {
                let (kw, vw, n) = (take(b, 1)?[0], take(b, 1)?[0], get_len(b)?);
                if n > 0 && (kw != self.wire(k)? || vw != self.wire(v)?) {
                    return Err("map wire types do not match the IDL".into());
                }
                let pair = |b: &mut &[u8]| {
                    Ok(Value::Seq(vec![self.decode(k, b, depth + 1)?, self.decode(v, b, depth + 1)?]))
                };
                Value::Seq((0..n).map(|_| pair(b)).collect::<R<_>>()?)
            }
            TType::Named(n) => self.decode_struct(&self.structs[n], b, depth + 1)?,
        })
    }

    /// Unknown fields are skipped. An `optional` field decodes to `Opt`; a `required` field
    /// must be present; a field with default requiredness is left out when absent.
    pub fn decode_struct(&self, fields: &[TField], b: &mut &[u8], depth: usize) -> R<Value> {
        let mut m = BTreeMap::new();
        loop {
            let wire = take(b, 1)?[0];
            if wire == 0 {
                break;
            }
            let id = i16::from_be_bytes(arr(b)?);
            match fields.iter().find(|f| f.id == id) {
                Some(f) if self.wire(&f.ty)? == wire || (wire == 14 && self.wire(&f.ty)? == 15) => {
                    let v = self.decode(&f.ty, b, depth).map_err(|e| format!("{}: {e}", f.name))?;
                    m.insert(f.name.clone(), v);
                }
                _ => skip(wire, b, depth)?,
            }
        }
        for f in fields {
            match (f.optional, m.remove(&f.name)) {
                (Some(true), v) => m.insert(f.name.clone(), Value::Opt(v.map(Box::new))),
                (Some(false), None) => return Err(format!("required field {} is missing", f.name)),
                (_, Some(v)) => m.insert(f.name.clone(), v),
                (_, None) => None,
            };
        }
        Ok(Value::Record(m))
    }

    // ---------------------------------------------------------------- call

    /// Strict binary protocol call message. `args` is a record of the method's arguments.
    pub fn encode_call(&self, method: &str, args: &Value) -> R<Vec<u8>> {
        let m = self.methods.get(method).ok_or_else(|| format!("unknown method {method}"))?;
        let mut out = vec![0x80, 0x01, 0x00, 0x01]; // version 1, type CALL
        put_len(&mut out, method.len())?;
        out.extend(method.as_bytes());
        out.extend(1i32.to_be_bytes()); // sequence id: one call per connection
        self.encode_struct(&m.args, args, &mut out)?;
        Ok(out)
    }

    pub fn decode_reply(&self, method: &str, mut b: &[u8]) -> R<Value> {
        let m = self.methods.get(method).ok_or_else(|| format!("unknown method {method}"))?;
        let b = &mut b;
        let head: [u8; 4] = arr(b)?;
        if head[..2] != [0x80, 0x01] {
            return Err("not a strict binary protocol reply".into());
        }
        get_str(b)?;
        take(b, 4)?;
        if head[3] == 3 {
            let exc = [TField { id: 1, name: "message".into(), ty: TType::Str, optional: Some(true) }];
            return Err(format!("server exception: {:?}", self.decode_struct(&exc, b, 0)?));
        }
        // The reply is a struct: field 0 is the return value, other fields are declared exceptions.
        let mut fields = m.throws.clone();
        fields.iter_mut().for_each(|f| f.optional = None);
        if let Some(ret) = &m.ret {
            fields.push(TField { id: 0, name: "success".into(), ty: ret.clone(), optional: None });
        }
        let Value::Record(mut r) = self.decode_struct(&fields, b, 0)? else { unreachable!() };
        match (r.remove("success"), r.into_iter().next(), &m.ret) {
            (Some(v), _, _) => Ok(v),
            (None, Some((name, e)), _) => Err(format!("{method} threw {name}: {e:?}")),
            (None, None, None) => Ok(Value::Unit),
            (None, None, Some(_)) => Err(format!("{method} returned no result")),
        }
    }

    /// One call on a new connection, which is then closed. Nothing is sent twice.
    pub async fn call(&self, addr: &str, method: &str, args: &Value) -> R<Value> {
        let msg = self.encode_call(method, args)?;
        let io = |e: std::io::Error| format!("{addr}: {e}");
        let stream = tokio::net::TcpStream::connect(addr).await.map_err(io)?;
        let _ = stream.set_nodelay(true);
        let (_, buf) = exchange(stream, &msg).await.map_err(io)?;
        self.decode_reply(method, &buf)
    }

    /// One call on an idle connection from `pool` if there is one, else on a new one. A
    /// connection that worked goes back to the pool.
    // ponytail: framed binary only, no caller identity on the wire (that needs a header
    // protocol such as TTHeader). At most 64 idle connections are kept per address, and
    // nothing closes idle ones: the server does when it wants to.
    pub async fn call_pooled(&self, pool: &Pool, addr: &str, method: &str, args: &Value) -> R<Value> {
        let msg = self.encode_call(method, args)?;
        let idle = pool.lock().unwrap().pop();
        let reused = idle.is_some();
        let reply = match idle {
            Some(stream) => exchange(stream, &msg).await,
            None => Err(std::io::ErrorKind::NotConnected.into()),
        };
        let reply = match reply {
            Ok(done) => Ok(done),
            // Nothing was tried yet, or an idle connection had gone stale (the server
            // closed it, or closes it now). These are reads, so asking again is safe.
            Err(_) => match tokio::net::TcpStream::connect(addr).await {
                Ok(stream) => {
                    let _ = stream.set_nodelay(true);
                    exchange(stream, &msg).await
                }
                Err(e) => Err(e),
            },
        };
        let (stream, buf) = reply.map_err(|e| format!("{addr}: {e}{}", if reused { " (after retrying on a new connection)" } else { "" }))?;
        let mut idle = pool.lock().unwrap();
        if idle.len() < 64 {
            idle.push(stream);
        }
        drop(idle);
        self.decode_reply(method, &buf)
    }
}

/// Idle connections to one address.
pub type Pool = Arc<std::sync::Mutex<Vec<tokio::net::TcpStream>>>;

/// Send one framed message and read one framed reply.
async fn exchange(mut s: tokio::net::TcpStream, msg: &[u8]) -> std::io::Result<(tokio::net::TcpStream, Vec<u8>)> {
    let mut frame = (msg.len() as u32).to_be_bytes().to_vec();
    frame.extend_from_slice(msg);
    s.write_all(&frame).await?;
    let n = s.read_u32().await? as usize;
    if n > MAX_FRAME {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, format!("reply frame of {n} bytes exceeds the limit")));
    }
    let mut buf = vec![0; n];
    s.read_exact(&mut buf).await?;
    Ok((s, buf))
}

fn take<'a>(b: &mut &'a [u8], n: usize) -> R<&'a [u8]> {
    if b.len() < n {
        return Err("message truncated".into());
    }
    let (head, rest) = b.split_at(n);
    *b = rest;
    Ok(head)
}
fn arr<const N: usize>(b: &mut &[u8]) -> R<[u8; N]> {
    Ok(take(b, N)?.try_into().unwrap())
}
/// A length or element count. Every element takes at least one byte, so a count larger
/// than what is left in the buffer is rejected before anything is allocated.
fn get_len(b: &mut &[u8]) -> R<usize> {
    let n = i32::from_be_bytes(arr(b)?);
    if n < 0 || n as usize > b.len() {
        return Err(format!("bad length {n}"));
    }
    Ok(n as usize)
}
fn get_str(b: &mut &[u8]) -> R<String> {
    let n = get_len(b)?;
    String::from_utf8(take(b, n)?.to_vec()).map_err(|_| "string is not UTF-8".to_string())
}
fn put_len(out: &mut Vec<u8>, n: usize) -> R<()> {
    let n = i32::try_from(n).map_err(|_| "value too large for Thrift")?;
    out.extend(n.to_be_bytes());
    Ok(())
}
fn skip(wire: u8, b: &mut &[u8], depth: usize) -> R<()> {
    if depth > MAX_DEPTH {
        return Err("message nested too deeply".into());
    }
    match wire {
        2 | 3 => take(b, 1).map(drop)?,
        6 => take(b, 2).map(drop)?,
        8 => take(b, 4).map(drop)?,
        4 | 10 => take(b, 8).map(drop)?,
        11 => {
            let n = get_len(b)?;
            take(b, n)?;
        }
        12 => loop {
            let w = take(b, 1)?[0];
            if w == 0 {
                break;
            }
            take(b, 2)?;
            skip(w, b, depth + 1)?;
        },
        13 => {
            let (k, v, n) = (take(b, 1)?[0], take(b, 1)?[0], get_len(b)?);
            for _ in 0..n {
                skip(k, b, depth + 1)?;
                skip(v, b, depth + 1)?;
            }
        }
        14 | 15 => {
            let (e, n) = (take(b, 1)?[0], get_len(b)?);
            for _ in 0..n {
                skip(e, b, depth + 1)?;
            }
        }
        w => return Err(format!("unknown wire type {w}")),
    }
    Ok(())
}

// ------------------------------------------------------------------------ rpc

/// A Thrift service at one address, described by its IDL.
// ponytail: the address is given by the caller. A Kubernetes service resolves through its
// DNS name as-is; add a resolver hook when Consul or another registry is needed.
pub struct ThriftRpc {
    pub idl: Arc<Idl>,
    pub addr: String,
    pool: Pool,
}

impl ThriftRpc {
    pub fn new(idl: Arc<Idl>, addr: String) -> ThriftRpc {
        ThriftRpc { idl, addr, pool: Pool::default() }
    }
}

impl ThriftRpc {
    /// The struct behind a method that takes one request struct: (argument name, fields).
    fn wrapped(&self, m: &Method) -> R<Option<(String, &[TField])>> {
        Ok(match m.args.as_slice() {
            [a] => match self.idl.resolve(&a.ty)? {
                TType::Named(s) => Some((a.name.clone(), self.idl.structs[s].as_slice())),
                _ => None,
            },
            _ => None,
        })
    }
    fn method(&self, name: &str) -> R<&Method> {
        self.idl.methods.get(name).ok_or_else(|| format!("unknown method {name}"))
    }
}

impl ThriftRpc {
    /// The type a decoded value of `t` has. An `optional` field is an Option.
    // ponytail: a struct that contains itself is cut off at a fixed depth.
    fn ty(&self, t: &TType, depth: usize) -> R<Ty> {
        Ok(match self.idl.resolve(t)? {
            _ if depth > 16 => Ty::Never,
            TType::Bool => Ty::Bool,
            TType::I8 | TType::I16 | TType::I32 | TType::I64 => Ty::Int,
            TType::Double => Ty::Float,
            TType::Str => Ty::Str,
            TType::List(e) => Ty::Seq(Box::new(self.ty(e, depth + 1)?)),
            TType::Map(k, v) => {
                let pair = [("key".to_string(), self.ty(k, depth + 1)?), ("value".to_string(), self.ty(v, depth + 1)?)];
                Ty::Seq(Box::new(Ty::Record(pair.into())))
            }
            TType::Named(s) => Ty::Record(self.fields(&self.idl.structs[s], depth + 1)?),
        })
    }
    fn fields(&self, fields: &[TField], depth: usize) -> R<BTreeMap<String, Ty>> {
        let field = |f: &TField| {
            let t = self.ty(&f.ty, depth)?;
            Ok((f.name.clone(), if f.optional == Some(true) { Ty::Opt(Box::new(t)) } else { t }))
        };
        fields.iter().map(field).collect()
    }
}

impl Rpc for ThriftRpc {
    fn target(&self) -> String {
        format!("thrift:{}", self.addr)
    }

    fn shape(&self, method: &str) -> R<Shape> {
        let m = self.method(method)?;
        let request = match self.wrapped(m)? {
            Some((_, fields)) => self.fields(fields, 0)?,
            None => self.fields(&m.args, 0)?,
        };
        let response = match m.ret.as_ref().map(|t| self.idl.resolve(t)).transpose()? {
            Some(TType::Named(s)) => self.fields(&self.idl.structs[s], 0)?,
            _ => return Err(format!("{method} must return a struct")),
        };
        Ok(Shape { request, response })
    }

    // Plain framed binary has no header channel, so the caller is not sent.
    fn call(&self, method: &str, request: Value, _caller: &Caller) -> BoxFuture<'static, R<Value>> {
        let args = self.method(method).and_then(|m| self.wrapped(m)).map(|w| match w {
            Some((arg, _)) => Value::record([(arg, request)]),
            None => request,
        });
        let (idl, addr, method, pool) = (self.idl.clone(), self.addr.clone(), method.to_string(), self.pool.clone());
        async move { idl.call_pooled(&pool, &addr, &method, &args?).await }.boxed()
    }

    /// On a connection of its own, with no second attempt.
    fn call_once(&self, method: &str, request: Value, _caller: &Caller) -> BoxFuture<'static, R<Value>> {
        let args = self.method(method).and_then(|m| self.wrapped(m)).map(|w| match w {
            Some((arg, _)) => Value::record([(arg, request)]),
            None => request,
        });
        let (idl, addr, method) = (self.idl.clone(), self.addr.clone(), method.to_string());
        async move { idl.call(&addr, &method, &args?).await }.boxed()
    }
}
