//! Catalog declarations: types, entities, resources, attaches. No expressions.
//! See ether-implementation-plan.md, sections 5, 6 and 8.

use ether_core::{Policy, Value};
use std::collections::{BTreeMap, BTreeSet};

type R<T> = std::result::Result<T, String>;

#[derive(Clone, Debug, PartialEq)]
pub enum Type {
    /// Built-in or declared name (declared names are namespace-qualified), with type arguments.
    Name(String, Vec<Type>),
    Record(Vec<Field>),
    Distinct(Box<Type>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Field {
    pub name: String,
    pub ty: Type,
    pub default: Option<Value>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Operation {
    Fetch,
    List,
    /// A write: `Execute[Argument, Result]`. One call per command, never batched,
    /// cached or repeated. It cannot be read from a query.
    Execute,
    /// A filtered listing: `Scan[Filter, Row]`. Only a `relational` resource can read it.
    Scan,
}

#[derive(Debug)]
pub struct ResourceDecl {
    pub op: Operation,
    /// Fetch: [key, view, value]. List: [partition, local key, view, value].
    pub types: Vec<Type>,
    /// thrift | grpc | http | cached | computed
    pub backing: String,
    /// Set for a computed resource.
    pub computed: Option<Computed>,
    /// Durations are Int milliseconds; bare identifiers and paths are Str.
    pub settings: BTreeMap<String, Value>,
    pub policy: Policy,
    pub line: usize,
    /// Index of the source (as given to `parse`) that declares it.
    pub source: usize,
}

/// `fetch = (key, view) => <EtherQL expression>`, the last setting of a `computed` block.
/// The body is kept as tokens; the `ether-ql` crate compiles it.
#[derive(Debug)]
pub struct Computed {
    pub key: String,
    pub view: String,
    /// Ends with `Tok::Eof`.
    pub body: Vec<(Tok, usize)>,
}

impl ResourceDecl {
    pub fn key(&self) -> &Type {
        &self.types[0]
    }
}

#[derive(Debug)]
pub struct Entity {
    pub key: Type,
    pub core: String,
    /// Extra fields added with `attach`: field name -> resource path.
    pub attached: BTreeMap<String, String>,
    line: usize,
}

/// Everything is keyed by qualified path, `namespace.name`.
#[derive(Debug, Default)]
pub struct Decls {
    pub types: BTreeMap<String, Type>,
    pub entities: BTreeMap<String, Entity>,
    pub resources: BTreeMap<String, ResourceDecl>,
    pub queries: BTreeMap<String, QueryDecl>,
    /// For each source, the namespaces it declares into. A declaration before any
    /// `namespace` statement counts as the empty namespace.
    pub namespaces: Vec<BTreeSet<String>>,
}

/// `query name(param: Type, ...): Type policy <rule> = <EtherQL expression>`
///
/// The body is kept as tokens; the `ether-ql` crate parses and compiles it.
#[derive(Debug)]
pub struct QueryDecl {
    /// Namespace the query was declared in, for resolving bare resource names.
    pub namespace: String,
    pub params: Vec<(String, Type)>,
    pub result: Type,
    pub policy: Policy,
    /// Ends with `Tok::Eof`.
    pub body: Vec<(Tok, usize)>,
    pub line: usize,
    /// Index of the source (as given to `parse`) that declares it.
    pub source: usize,
}

const KEYWORDS: &[&str] = &["namespace", "type", "entity", "resource", "attach", "query"];

impl Decls {
    /// The fields of a record type, following aliases; empty for anything else.
    pub fn record_fields<'a>(&'a self, t: &'a Type) -> &'a [Field] {
        match t {
            Type::Record(fields) => fields,
            Type::Name(n, _) => self.types.get(n).map_or(&[], |t| self.record_fields(t)),
            Type::Distinct(_) => &[],
        }
    }
}

const BUILTINS: &[(&str, usize)] = &[
    ("Int64", 0),
    ("Float64", 0),
    ("String", 0),
    ("Bool", 0),
    ("Unit", 0),
    ("Option", 1),
    ("Seq", 1),
    ("Result", 1),
];
const BACKINGS: &[&str] = &["thrift", "grpc", "http", "cached", "computed", "relational", "clickhouse"];
const REQUIRED: &[&str] = &["owner", "contact", "lifecycle", "description"];

/// Parse and check a set of declaration files as one catalog.
pub fn parse(sources: &[&str]) -> R<Decls> {
    let mut d = Decls::default();
    let mut attaches = Vec::new();
    for (n, src) in sources.iter().enumerate() {
        let mut p = Parser { toks: lex(src)?, i: 0, ns: String::new(), fetch: None, source: n };
        d.namespaces.push(BTreeSet::new());
        p.file(&mut d, &mut attaches).map_err(|e| format!("source {n}: {e}"))?;
    }
    for (line, entity, field, resource) in attaches {
        let at = |m: String| format!("line {line}: {m}");
        let attached = d.resources.get(&resource).ok_or_else(|| at(format!("unknown resource {resource}")))?;
        if attached.op != Operation::Fetch {
            return Err(at(format!("{resource} is not a Fetch resource")));
        }
        let key = attached.key().clone();
        let e = d.entities.get_mut(&entity).ok_or_else(|| at(format!("unknown entity {entity}")))?;
        if key != e.key {
            return Err(at(format!("{resource} is not keyed by the key of {entity}")));
        }
        if e.attached.insert(field.clone(), resource).is_some() {
            return Err(at(format!("{entity}.{field} attached twice")));
        }
    }
    check(&d)?;
    // A cached resource is its source seen through a cache: same policy, same owner.
    let inherited: Vec<_> = d
        .resources
        .iter()
        .filter(|(_, r)| r.backing == "cached")
        .filter_map(|(name, r)| match r.settings.get("source") {
            Some(Value::Str(s)) => Some((name.clone(), d.resources[s].policy.clone(), d.resources[s].settings.clone())),
            _ => None,
        })
        .collect();
    for (name, policy, settings) in inherited {
        let r = d.resources.get_mut(&name).unwrap();
        r.policy = policy;
        for k in REQUIRED {
            if let (false, Some(v)) = (r.settings.contains_key(*k), settings.get(*k)) {
                r.settings.insert(k.to_string(), v.clone());
            }
        }
    }
    Ok(d)
}

/// The `tables` of a relational resource: (table name in the SQL, resource).
/// A source without a namespace is in the resource's own.
pub fn tables(name: &str, r: &ResourceDecl) -> R<Vec<(String, String)>> {
    let ns = name.rsplit_once('.').map_or("", |(ns, _)| ns);
    match r.settings.get("tables") {
        None => Ok(vec![]),
        Some(Value::Record(m)) => m
            .iter()
            .map(|(table, source)| match source {
                Value::Str(s) if s.contains('.') || ns.is_empty() => Ok((table.clone(), s.clone())),
                Value::Str(s) => Ok((table.clone(), format!("{ns}.{s}"))),
                _ => Err(format!("`tables.{table}` must name a Scan resource")),
            })
            .collect(),
        Some(_) => Err("`tables` must be a record of table = \"resource\"".into()),
    }
}

fn check(d: &Decls) -> R<()> {
    for t in d.types.values() {
        check_type(d, t)?;
    }
    for (name, r) in &d.resources {
        let at = |m: String| format!("line {}: resource {name}: {m}", r.line);
        r.types.iter().try_for_each(|t| check_type(d, t)).map_err(&at)?;
        if !BACKINGS.contains(&r.backing.as_str()) {
            return Err(at(format!("unknown backing {}", r.backing)));
        }
        if r.op == Operation::Execute {
            if !matches!(r.backing.as_str(), "thrift" | "grpc") {
                return Err(at("an Execute resource must be backed by a service (thrift or grpc)".into()));
            }
            // Whether a command may be sent twice is the owner's call, so it is never assumed.
            if !matches!(r.settings.get("idempotent"), Some(Value::Bool(_))) {
                return Err(at("an Execute resource must say `idempotent = true` or `idempotent = false`".into()));
            }
        }
        // Bounds are mandatory for anything that can return many rows.
        if (r.op == Operation::Scan || r.backing == "relational") && !matches!(r.settings.get("maxRows"), Some(Value::Int(n)) if *n > 0) {
            return Err(at("needs `maxRows`, a positive integer".into()));
        }
        if r.op == Operation::Scan && !matches!(r.backing.as_str(), "thrift" | "grpc" | "clickhouse") {
            return Err(at("a Scan resource must be backed by thrift, grpc or clickhouse".into()));
        }
        if r.backing == "clickhouse" && (r.op != Operation::Scan || !["service", "table"].iter().all(|k| matches!(r.settings.get(*k), Some(Value::Str(_))))) {
            return Err(at("a clickhouse resource is a Scan with `service` and `table`".into()));
        }
        if r.backing == "relational" {
            if r.op != Operation::Fetch || !matches!(r.settings.get("sql"), Some(Value::Str(_))) {
                return Err(at("a relational resource is a Fetch with `sql`".into()));
            }
            for (_, source) in tables(name, r).map_err(&at)? {
                // A Scan is listed; a Fetch on a service is looked up by key in a join.
                let usable = |s: &ResourceDecl| s.op == Operation::Scan || (s.op == Operation::Fetch && matches!(s.backing.as_str(), "thrift" | "grpc"));
                if !d.resources.get(&source).is_some_and(usable) {
                    return Err(at(format!("table source {source} is not a Scan resource or a Fetch resource backed by a service")));
                }
            }
        }
        if r.backing == "cached" {
            // A cached resource takes metadata and policy from its source.
            let src = match r.settings.get("source") {
                Some(Value::Str(s)) => d.resources.get(s).ok_or_else(|| at(format!("unknown source {s}")))?,
                _ => return Err(at("cached needs source".into())),
            };
            if src.types != r.types || src.op != r.op {
                return Err(at("type differs from its source".into()));
            }
            if !matches!(r.settings.get("ttl"), Some(Value::Int(t)) if *t > 0) {
                return Err(at("cached needs a positive ttl".into()));
            }
            if matches!(r.settings.get("maxEntries"), Some(v) if !matches!(v, Value::Int(n) if *n > 0)) {
                return Err(at("maxEntries must be a positive integer".into()));
            }
            if src.computed.is_some() || src.backing == "cached" || src.op != Operation::Fetch {
                return Err(at("the source of a cached resource must be backed by a service".into()));
            }
            // A cached value is served to every caller the policy lets in. A policy on
            // caller attributes says the answer may depend on who asks.
            fn on_attributes(p: &Policy) -> bool {
                match p {
                    Policy::Has(_) => true,
                    Policy::AnyOf(ps) | Policy::AllOf(ps) => ps.iter().any(on_attributes),
                    Policy::AllowAll | Policy::Service(_) => false,
                }
            }
            if on_attributes(&src.policy) {
                return Err(at("its source has a policy on caller attributes (`has`), so its results may differ per caller and cannot be cached".into()));
            }
            continue;
        }
        for k in REQUIRED {
            if !r.settings.contains_key(*k) {
                return Err(at(format!("missing {k}")));
            }
        }
        if r.computed.is_some() && r.op != Operation::Fetch {
            return Err(at("a computed resource must be a Fetch".into()));
        }
        if matches!(r.policy, Policy::AllOf(ref v) if v.is_empty()) {
            return Err(at("missing policy".into()));
        }
        if matches!(r.settings.get("maxBatch"), Some(v) if !matches!(v, Value::Int(n) if *n > 0)) {
            return Err(at("maxBatch must be a positive integer".into()));
        }
    }
    for (name, q) in &d.queries {
        let at = |m: String| format!("line {}: query {name}: {m}", q.line);
        q.params.iter().map(|(_, t)| t).chain([&q.result]).try_for_each(|t| check_type(d, t)).map_err(at)?;
    }
    for (name, e) in &d.entities {
        let at = |m: String| format!("line {}: entity {name}: {m}", e.line);
        let core = d.resources.get(&e.core).ok_or_else(|| at(format!("unknown resource {}", e.core)))?;
        if core.op != Operation::Fetch || *core.key() != e.key {
            return Err(at(format!("{} is not a Fetch keyed by {:?}", e.core, e.key)));
        }
    }
    Ok(())
}

// ponytail: types compare as written; an alias is not equal to what it names. Resolve aliases
// when the EtherQL type checker lands (Phase 4).
fn check_type(d: &Decls, t: &Type) -> R<()> {
    match t {
        Type::Distinct(t) => check_type(d, t),
        Type::Record(fs) => fs.iter().try_for_each(|f| check_type(d, &f.ty)),
        Type::Name(n, args) => {
            let arity = match BUILTINS.iter().find(|(b, _)| b == n) {
                Some((_, a)) => *a,
                None if d.types.contains_key(n) => 0,
                None => return Err(format!("unknown type {n}")),
            };
            if args.len() != arity {
                return Err(format!("{n} takes {arity} type argument(s)"));
            }
            args.iter().try_for_each(|a| check_type(d, a))
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Tok {
    Ident(String),
    Str(String),
    Int(i64),
    Float(f64),
    P(char),
    Eof,
}

pub fn lex(src: &str) -> R<Vec<(Tok, usize)>> {
    let cs: Vec<char> = src.chars().collect();
    let (mut i, mut line, mut out) = (0, 1, Vec::new());
    let run = |i: &mut usize, f: fn(char) -> bool| {
        let s = *i;
        while *i < cs.len() && f(cs[*i]) {
            *i += 1;
        }
        cs[s..*i].iter().collect::<String>()
    };
    while i < cs.len() {
        let c = cs[i];
        if c == '\n' {
            line += 1;
            i += 1;
        } else if c.is_whitespace() {
            i += 1;
        } else if c == '#' || (c == '/' && cs.get(i + 1) == Some(&'/')) {
            run(&mut i, |c| c != '\n');
        } else if c == '/' && cs.get(i + 1) == Some(&'*') {
            // Block comment (Thrift IDL).
            while i < cs.len() && !(cs[i] == '*' && cs.get(i + 1) == Some(&'/')) {
                line += (cs[i] == '\n') as usize;
                i += 1;
            }
            i += 2;
        } else if c == '"' || c == '\'' {
            i += 1;
            let s = if c == '"' { run(&mut i, |c| c != '"' && c != '\n') } else { run(&mut i, |c| c != '\'' && c != '\n') };
            if cs.get(i) != Some(&c) {
                return Err(format!("line {line}: unterminated string"));
            }
            i += 1;
            out.push((Tok::Str(s), line));
        } else if c.is_ascii_digit() {
            let n: i64 = run(&mut i, |c| c.is_ascii_digit()).parse().map_err(|e| format!("line {line}: {e}"))?;
            if cs.get(i) == Some(&'.') && cs.get(i + 1).is_some_and(|c| c.is_ascii_digit()) {
                i += 1;
                let frac = run(&mut i, |c| c.is_ascii_digit());
                out.push((Tok::Float(format!("{n}.{frac}").parse().unwrap()), line));
                continue;
            }
            let unit = run(&mut i, |c| c.is_alphabetic());
            let ms = match unit.as_str() {
                "" | "ms" => 1,
                "s" => 1000,
                "m" => 60_000,
                u => return Err(format!("line {line}: unknown unit {u}")),
            };
            out.push((Tok::Int(n * ms), line));
        } else if c.is_alphabetic() || c == '_' {
            out.push((Tok::Ident(run(&mut i, |c| c.is_alphanumeric() || c == '_')), line));
        } else {
            out.push((Tok::P(c), line));
            i += 1;
        }
    }
    out.push((Tok::Eof, line));
    Ok(out)
}

struct Parser {
    toks: Vec<(Tok, usize)>,
    i: usize,
    ns: String,
    /// The `fetch` function of the resource being parsed, if it has one.
    fetch: Option<Computed>,
    source: usize,
}

type Attach = (usize, String, String, String);

impl Parser {
    fn peek(&self) -> &Tok {
        &self.toks[self.i].0
    }
    fn line(&self) -> usize {
        self.toks[self.i].1
    }
    fn next(&mut self) -> Tok {
        let t = self.toks[self.i].0.clone();
        if t != Tok::Eof {
            self.i += 1;
        }
        t
    }
    fn err<T>(&self, m: impl std::fmt::Display) -> R<T> {
        Err(format!("line {}: {m}", self.line()))
    }
    fn eat(&mut self, c: char) -> bool {
        let hit = *self.peek() == Tok::P(c);
        if hit {
            self.i += 1;
        }
        hit
    }
    fn expect(&mut self, c: char) -> R<()> {
        if self.eat(c) {
            Ok(())
        } else {
            self.err(format!("expected '{c}', found {:?}", self.peek()))
        }
    }
    fn ident(&mut self) -> R<String> {
        match self.next() {
            Tok::Ident(s) => Ok(s),
            t => self.err(format!("expected a name, found {t:?}")),
        }
    }
    fn path(&mut self) -> R<String> {
        let mut s = self.ident()?;
        while self.eat('.') {
            s = format!("{s}.{}", self.ident()?);
        }
        Ok(s)
    }
    /// A bare name refers to the current namespace.
    fn qualify(&self, name: String) -> String {
        if name.contains('.') || self.ns.is_empty() {
            name
        } else {
            format!("{}.{name}", self.ns)
        }
    }
    fn qpath(&mut self) -> R<String> {
        let p = self.path()?;
        Ok(self.qualify(p))
    }

    fn file(&mut self, d: &mut Decls, attaches: &mut Vec<Attach>) -> R<()> {
        while *self.peek() != Tok::Eof {
            let line = self.line();
            let dup = |name: &str| Err(format!("line {line}: {name} declared twice"));
            let keyword = self.ident()?;
            if keyword != "namespace" {
                d.namespaces[self.source].insert(self.ns.clone());
            }
            match keyword.as_str() {
                "namespace" => self.ns = self.path()?,
                "type" => {
                    let name = self.qpath()?;
                    self.expect('=')?;
                    let t = self.ty()?;
                    if d.types.insert(name.clone(), t).is_some() {
                        return dup(&name);
                    }
                }
                "entity" => {
                    let name = self.qpath()?;
                    self.expect('{')?;
                    let (mut key, mut core) = (None, None);
                    while !self.eat('}') {
                        let k = self.ident()?;
                        self.expect(':')?;
                        match k.as_str() {
                            "key" => key = Some(self.ty()?),
                            "core" => core = Some(self.qpath()?),
                            k => return self.err(format!("unknown entity field {k}")),
                        }
                        self.eat(',');
                    }
                    let (Some(key), Some(core)) = (key, core) else {
                        return Err(format!("line {line}: entity {name} needs key and core"));
                    };
                    let e = Entity { key, core, attached: BTreeMap::new(), line };
                    if d.entities.insert(name.clone(), e).is_some() {
                        return dup(&name);
                    }
                }
                "resource" => {
                    let name = self.qpath()?;
                    self.expect(':')?;
                    let op = match self.ident()?.as_str() {
                        "Fetch" => Operation::Fetch,
                        "List" => Operation::List,
                        "Execute" => Operation::Execute,
                        "Scan" => Operation::Scan,
                        o => return Err(format!("line {line}: unknown operation {o}")),
                    };
                    let types = self.type_args()?;
                    let want = match op {
                        Operation::Fetch => 3,
                        Operation::List => 4,
                        Operation::Execute | Operation::Scan => 2,
                    };
                    if types.len() != want {
                        return Err(format!("line {line}: {op:?} takes {want} types"));
                    }
                    self.expect('=')?;
                    let backing = self.ident()?;
                    self.expect('{')?;
                    let mut policy = None;
                    self.fetch = None;
                    let settings = self.settings(Some(&mut policy))?;
                    let computed = self.fetch.take();
                    if (backing == "computed") != computed.is_some() {
                        return Err(format!("line {line}: `fetch = (key, view) => ...` belongs to a computed resource, and one needs it"));
                    }
                    let policy = policy.unwrap_or(Policy::AllOf(vec![])); // empty = not declared
                    let r = ResourceDecl { op, types, backing, computed, settings, policy, line, source: self.source };
                    if d.resources.insert(name.clone(), r).is_some() {
                        return dup(&name);
                    }
                }
                "attach" => {
                    let target = self.path()?;
                    let Some((entity, field)) = target.rsplit_once('.') else {
                        return Err(format!("line {line}: attach needs Entity.field"));
                    };
                    self.expect('=')?;
                    let resource = self.qpath()?;
                    attaches.push((line, self.qualify(entity.into()), field.into(), resource));
                }
                "query" => {
                    let name = self.qpath()?;
                    self.expect('(')?;
                    let mut params: Vec<(String, Type)> = Vec::new();
                    while !self.eat(')') {
                        let p = self.ident()?;
                        if params.iter().any(|(n, _)| *n == p) {
                            return Err(format!("line {line}: parameter {p} declared twice"));
                        }
                        self.expect(':')?;
                        params.push((p, self.ty()?));
                        self.eat(',');
                    }
                    self.expect(':')?;
                    let result = self.ty()?;
                    if *self.peek() != Tok::Ident("policy".into()) {
                        return Err(format!("line {line}: query {name}: missing policy"));
                    }
                    self.i += 1;
                    let policy = self.policy()?;
                    self.expect('=')?;
                    // The body runs to the next declaration keyword outside any bracket.
                    let (mut body, mut depth) = (Vec::new(), 0i32);
                    loop {
                        match self.peek() {
                            Tok::Eof => break,
                            Tok::Ident(k) if depth == 0 && KEYWORDS.contains(&k.as_str()) => break,
                            Tok::P('{' | '(' | '[') => depth += 1,
                            Tok::P('}' | ')' | ']') => depth -= 1,
                            _ => {}
                        }
                        body.push(self.toks[self.i].clone());
                        self.i += 1;
                    }
                    body.push((Tok::Eof, self.line()));
                    let q = QueryDecl { namespace: self.ns.clone(), params, result, policy, body, line, source: self.source };
                    if d.queries.insert(name.clone(), q).is_some() {
                        return dup(&name);
                    }
                }
                k => return Err(format!("line {line}: unexpected {k}")),
            }
        }
        Ok(())
    }

    fn type_args(&mut self) -> R<Vec<Type>> {
        let mut args = Vec::new();
        if self.eat('[') {
            while !self.eat(']') {
                args.push(self.ty()?);
                self.eat(',');
            }
        }
        Ok(args)
    }

    fn ty(&mut self) -> R<Type> {
        if self.eat('{') {
            let mut fields: Vec<Field> = Vec::new();
            while !self.eat('}') {
                let name = self.ident()?;
                if fields.iter().any(|f| f.name == name) {
                    return self.err(format!("field {name} declared twice"));
                }
                self.expect(':')?;
                let ty = self.ty()?;
                let default = if self.eat('=') { Some(self.value(None)?) } else { None };
                fields.push(Field { name, ty, default });
                self.eat(',');
            }
            return Ok(Type::Record(fields));
        }
        let name = self.path()?;
        if name == "distinct" {
            return Ok(Type::Distinct(Box::new(self.ty()?)));
        }
        let name = if BUILTINS.iter().any(|(b, _)| *b == name) { name } else { self.qualify(name) };
        Ok(Type::Name(name, self.type_args()?))
    }

    /// `key = value` pairs up to the closing brace. `policy` is only legal at the top level.
    fn settings(&mut self, mut policy: Option<&mut Option<Policy>>) -> R<BTreeMap<String, Value>> {
        let mut m = BTreeMap::new();
        while !self.eat('}') {
            let k = self.ident()?;
            self.expect('=')?;
            if k == "policy" {
                match policy.as_deref_mut() {
                    Some(slot @ None) => *slot = Some(self.policy()?),
                    _ => return self.err("policy not allowed here"),
                }
            } else if k == "fetch" && policy.is_some() && *self.peek() == Tok::P('(') {
                self.i += 1;
                let key = self.ident()?;
                self.expect(',')?;
                let view = self.ident()?;
                self.expect(')')?;
                self.expect('=')?;
                self.expect('>')?;
                // The body runs to the brace that closes the block.
                let (mut body, mut depth) = (Vec::new(), 0i32);
                loop {
                    match self.peek() {
                        Tok::Eof => return self.err("unclosed computed block"),
                        Tok::P('}') if depth == 0 => break,
                        Tok::P('{' | '(' | '[') => depth += 1,
                        Tok::P('}' | ')' | ']') => depth -= 1,
                        _ => {}
                    }
                    body.push(self.toks[self.i].clone());
                    self.i += 1;
                }
                body.push((Tok::Eof, self.line()));
                self.fetch = Some(Computed { key, view, body });
            } else {
                let v = self.value(Some(&k))?;
                if m.insert(k.clone(), v).is_some() {
                    return self.err(format!("{k} set twice"));
                }
            }
            self.eat(',');
        }
        Ok(m)
    }

    fn value(&mut self, key: Option<&str>) -> R<Value> {
        Ok(match self.next() {
            Tok::Str(s) => Value::Str(s),
            Tok::Int(n) => Value::Int(n),
            Tok::P('{') => Value::Record(self.settings(None)?),
            Tok::Ident(s) if s == "true" || s == "false" => Value::Bool(s == "true"),
            Tok::Ident(_) => {
                self.i -= 1;
                let p = self.path()?;
                // Only `source` names a resource; other identifiers (Production) are plain words.
                Value::Str(if key == Some("source") { self.qualify(p) } else { p })
            }
            t => return self.err(format!("expected a value, found {t:?}")),
        })
    }

    fn policy(&mut self) -> R<Policy> {
        let f = self.ident()?;
        self.expect('(')?;
        let p = match f.as_str() {
            "service" | "has" => {
                let arg = match self.next() {
                    Tok::Str(s) | Tok::Ident(s) => s,
                    t => return self.err(format!("expected a name, found {t:?}")),
                };
                self.expect(')')?;
                if f == "service" { Policy::Service(arg) } else { Policy::Has(arg) }
            }
            "anyOf" | "allOf" => {
                let mut ps = Vec::new();
                while !self.eat(')') {
                    ps.push(self.policy()?);
                    self.eat(',');
                }
                if ps.is_empty() {
                    return self.err(format!("{f} needs at least one rule"));
                }
                if f == "anyOf" { Policy::AnyOf(ps) } else { Policy::AllOf(ps) }
            }
            f => return self.err(format!("unknown policy rule {f}")),
        };
        Ok(p)
    }
}
