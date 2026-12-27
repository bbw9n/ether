//! EtherQL: type-checks the queries declared in a catalog and compiles them to plans.
//!
//! ```text
//! query feed(viewer: UserId): Seq[FeedCard] policy service("feed-api") =
//!   for { c <- recommendation.candidates.get(viewer) |> take(50)
//!         Some(p) = commerce.product.fetch(c.productId)
//!         shop = commerce.shop.get(p.shopId) }
//!   yield { id = p.id, title = p.title, seller = shop.name, score = c.score }
//! ```
//!
//! Independent expressions run concurrently and reads are batched by the engine; nothing
//! in the source says so. Checking and lowering are one pass: every expression yields its
//! plan node and its type.
// ponytail: still to come from plan section 10: the formatter.

mod parse;

use ether_catalog::decl::{Decls, Operation, QueryDecl, ResourceDecl, Tok, Type};
pub use ether_catalog::ty::Ty;
use ether_core::{builtins as b, Catalog, NodeId, Plan, PlanBuilder, Policy, PureFn, RegionBuilder, RegionId, ResourceId, Value};
use parse::{Bind, Expr, Pat, R};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// A compiled, published query.
pub struct Query {
    pub plan: Arc<Plan>,
    /// The plan's parameters, in order. Use `Ty::coerce` on arguments that come from outside.
    pub params: Vec<(String, Ty)>,
    pub result: Ty,
    /// Checked before the query runs; each resource it reads still checks its own.
    pub policy: Policy,
}

/// Resource path -> id in the catalog.
pub type Resources = BTreeMap<String, ResourceId>;

/// Compile the computed resources and the queries in `decls`.
///
/// `catalog` and `resources` already hold every resource that has a backend; the computed
/// ones are added to both here.
pub fn compile(decls: &Decls, catalog: &mut Catalog, resources: &mut Resources) -> R<BTreeMap<String, Query>> {
    // Ids first, so computed resources can read each other in any declaration order.
    let computed: Vec<_> = decls.resources.iter().filter_map(|(name, d)| Some((name, d, d.computed.as_ref()?))).collect();
    for (name, d, _) in &computed {
        resources.insert((*name).clone(), catalog.add_computed(name, d.policy.clone()));
    }
    let mut reads = BTreeMap::new();
    for (name, d, _) in &computed {
        let (plan, deps) = compile_computed(decls, name, d, resources).map_err(|e| format!("resource {name}: {e}"))?;
        catalog.set_computed(resources[*name], Arc::new(plan));
        reads.insert((*name).clone(), deps);
    }
    // A computed resource that reads itself, directly or not, would never finish.
    for name in reads.keys() {
        let (mut todo, mut seen) = (vec![name], BTreeSet::new());
        while let Some(n) = todo.pop() {
            for dep in reads.get(n).into_iter().flatten().filter(|d| reads.contains_key(*d)) {
                if dep == name {
                    return Err(format!("resource {name}: computed resources depend on each other in a cycle"));
                }
                if seen.insert(dep) {
                    todo.push(dep);
                }
            }
        }
    }
    decls.queries.iter().map(|(name, q)| Ok((name.clone(), compile_query(decls, q, resources).map_err(|e| format!("query {name}: {e}"))?))).collect()
}

pub fn compile_query(decls: &Decls, q: &QueryDecl, resources: &Resources) -> R<Query> {
    let result = Ty::from_decl(decls, &q.result)?;
    let params = q.params.iter().map(|(n, t)| Ok((n.clone(), Ty::from_decl(decls, t)?))).collect::<R<Vec<_>>>()?;
    let (plan, ty, _, mut called) = lower(decls, resources, &q.namespace, &params, &q.body)?;
    if !result.accepts(&ty) {
        return Err(format!("line {}: the body is {ty}, but the query is declared to return {result}", q.line));
    }
    // A caller of this query must also be allowed to run every query it calls.
    called.insert(0, q.policy.clone());
    let policy = if called.len() == 1 { called.remove(0) } else { Policy::AllOf(called) };
    Ok(Query { plan: Arc::new(plan), params, result, policy })
}

/// Compile a bare expression whose free names are `params`. Generated code uses this: a
/// GraphQL operation becomes one expression. The policy is that of the queries it calls;
/// each resource it reads still checks its own.
pub fn compile_expr(decls: &Decls, resources: &Resources, params: Vec<(String, Ty)>, source: &str) -> R<Query> {
    let (plan, result, _, called) = lower(decls, resources, "", &params, &ether_catalog::decl::lex(source)?)?;
    Ok(Query { plan: Arc::new(plan), params, result, policy: Policy::AllOf(called) })
}

/// The plan of `fetch = (key, view) => body`, and the resources it reads.
fn compile_computed(decls: &Decls, name: &str, d: &ResourceDecl, resources: &Resources) -> R<(Plan, BTreeSet<String>)> {
    let c = d.computed.as_ref().unwrap();
    let ty = |i: usize| Ty::from_decl(decls, &d.types[i]);
    let params = [(c.key.clone(), ty(0)?), (c.view.clone(), ty(1)?)];
    let namespace = name.rsplit_once('.').map_or("", |(ns, _)| ns);
    let (plan, body, reads, _) = lower(decls, resources, namespace, &params, &c.body)?;
    let want = Ty::Opt(Box::new(ty(2)?));
    if !want.accepts(&body) {
        return Err(format!("line {}: fetch must return {want}, but its body is {body}", d.line));
    }
    Ok((plan, reads))
}

/// Check and lower one expression whose free names are `params`.
fn lower(decls: &Decls, resources: &Resources, ns: &str, params: &[(String, Ty)], body: &[(Tok, usize)]) -> R<(Plan, Ty, BTreeSet<String>, Vec<Policy>)> {
    let body = parse::parse(body)?;
    let mut l = Lower { pb: PlanBuilder::default(), frames: vec![Frame::new(0)], decls, resources, ns, reads: 0, read_names: BTreeSet::new(), calling: vec![], policies: vec![] };
    for (i, (name, ty)) in params.iter().enumerate() {
        let n = l.rb().param(i);
        l.frames[0].locals.push((name.clone(), (n, ty.clone())));
    }
    let (node, ty) = l.expr(&body)?;
    let (entry, _) = l.close(node);
    Ok((l.pb.finish(entry), ty, l.read_names, l.policies))
}

/// A plan node and the type of its value.
type V = (NodeId, Ty);

/// Built-in name as the user wrote it, for messages.
fn shown(name: &str) -> &str {
    let ops = [("or", "||"), ("and", "&&"), ("eq", "=="), ("ne", "!="), ("lt", "<"), ("le", "<="), ("gt", ">"), ("ge", ">=")];
    let more = [("add", "+"), ("sub", "-"), ("mul", "*"), ("div", "/"), ("not", "!"), ("neg", "-")];
    ops.iter().chain(&more).find(|(n, _)| *n == name).map_or(name, |(_, s)| s)
}

/// Functions that take a function as their second argument.
const HIGHER_ORDER: &[&str] = &["map", "filter", "sortBy", "groupBy", "sum"];

/// A plain built-in applied to arguments of these types: its function and result type.
fn builtin(name: &str, args: &[Ty]) -> R<(PureFn, Ty)> {
    use Ty::*;
    let num = |x: &Ty, y: &Ty| x.numeric() && y.numeric();
    let wider = |x: &Ty, y: &Ty| if *x == Float || *y == Float { Float } else { Int };
    let ordered = |x: &Ty, y: &Ty| num(x, y) || (Str.accepts(x) && Str.accepts(y)) || x == y;
    let ok = |f: PureFn, t: Ty| (f, t);
    let found = match (name, args) {
        ("or", [x, y]) if *x == Bool && *y == Bool => ok(b::or, Bool),
        ("and", [x, y]) if *x == Bool && *y == Bool => ok(b::and, Bool),
        ("not", [Bool]) => ok(b::not, Bool),
        ("eq", [x, y]) if x.accepts(y) || y.accepts(x) => ok(b::eq, Bool),
        ("ne", [x, y]) if x.accepts(y) || y.accepts(x) => ok(b::ne, Bool),
        ("lt", [x, y]) if ordered(x, y) => ok(b::lt, Bool),
        ("le", [x, y]) if ordered(x, y) => ok(b::le, Bool),
        ("gt", [x, y]) if ordered(x, y) => ok(b::gt, Bool),
        ("ge", [x, y]) if ordered(x, y) => ok(b::ge, Bool),
        ("add", [x, y]) if Str.accepts(x) && Str.accepts(y) => ok(b::add, Str),
        ("add", [x, y]) if num(x, y) => ok(b::add, wider(x, y)),
        ("sub", [x, y]) if num(x, y) => ok(b::sub, wider(x, y)),
        ("mul", [x, y]) if num(x, y) => ok(b::mul, wider(x, y)),
        ("div", [x, y]) if num(x, y) => ok(b::div, wider(x, y)),
        ("neg", [x]) if x.numeric() => ok(b::neg, wider(x, x)),
        ("Some", [x]) => ok(b::some, Opt(Box::new(x.clone()))),
        ("take", [Seq(t), n]) if Int.accepts(n) => ok(b::take, Seq(t.clone())),
        ("compact", [Seq(t)]) => match &**t {
            Opt(inner) => ok(b::compact, Seq(inner.clone())),
            Never => ok(b::compact, Seq(Box::new(Never))),
            _ => return Err(format!("compact needs a sequence of options, got Seq[{t}]")),
        },
        ("count", [Seq(_)]) => ok(b::count, Int),
        ("sum", [Seq(t)]) if t.numeric() || **t == Never => ok(b::sum, wider(t, t)),
        ("min", [Seq(t)]) => ok(b::min, Opt(t.clone())),
        ("max", [Seq(t)]) => ok(b::max, Opt(t.clone())),
        ("distinct", [Seq(t)]) => ok(b::distinct, Seq(t.clone())),
        ("intersect", [Seq(t), Seq(u)]) if t.accepts(u) || u.accepts(t) => ok(b::intersect, Seq(t.clone())),
        _ => {
            let known = ["or", "and", "not", "eq", "ne", "lt", "le", "gt", "ge", "add", "sub", "mul", "div", "neg"];
            let known2 = ["attempt", "Some", "take", "compact", "count", "sum", "min", "max", "distinct", "intersect"];
            if !known.contains(&name) && !known2.contains(&name) && !HIGHER_ORDER.contains(&name) {
                return Err(format!("unknown function `{name}`"));
            }
            let types: Vec<String> = args.iter().map(|t| t.to_string()).collect();
            return Err(format!("`{}` cannot be applied to ({})", shown(name), types.join(", ")));
        }
    };
    Ok(found)
}

/// One region under construction. A nested region sees outer values through captures,
/// which become its parameters after `base` leading ones.
struct Frame {
    rb: RegionBuilder,
    locals: Vec<(String, V)>,
    /// Outer name -> the parameter node that carries it here.
    captured: BTreeMap<String, V>,
    /// Nodes of the enclosing region, in parameter order.
    captures: Vec<NodeId>,
    base: usize,
}

impl Frame {
    fn new(base: usize) -> Frame {
        Frame { rb: RegionBuilder::new(), locals: vec![], captured: BTreeMap::new(), captures: vec![], base }
    }
}

struct Lower<'a> {
    pb: PlanBuilder,
    frames: Vec<Frame>,
    decls: &'a Decls,
    resources: &'a Resources,
    ns: &'a str,
    /// Reads emitted so far, to tell whether an expression is pure.
    reads: usize,
    /// Resources read anywhere in the expression.
    read_names: BTreeSet<String>,
    /// Queries being inlined, outermost first, and the policy of every query called.
    calling: Vec<String>,
    policies: Vec<Policy>,
}

impl<'a> Lower<'a> {
    /// `namespace.query(args)`: the other query's body, with its parameters bound to the
    /// arguments. It runs as part of this plan, so its reads batch with everything else.
    fn call_query(&mut self, name: &str, args: &[Expr]) -> R<V> {
        let decls: &'a Decls = self.decls;
        let q = &decls.queries[name];
        if self.calling.iter().any(|n| n == name) {
            return Err(format!("query {name} calls itself"));
        }
        if args.len() != q.params.len() {
            return Err(format!("query {name} takes {} arguments, got {}", q.params.len(), args.len()));
        }
        let mut bound = Vec::new();
        for (arg, (p, t)) in args.iter().zip(&q.params) {
            let ((node, ty), want) = (self.expr(arg)?, Ty::from_decl(decls, t)?);
            if !want.accepts(&ty) {
                return Err(format!("query {name}: parameter {p} is {want}, got {ty}"));
            }
            bound.push((p.clone(), (node, want)));
        }
        let body = parse::parse(&q.body)?;
        // The body was checked on its own: every name in it is a parameter or its own local,
        // and bare resource names are relative to the namespace it was written in.
        let caller_ns = std::mem::replace(&mut self.ns, &q.namespace);
        self.calling.push(name.to_string());
        let n = bound.len();
        self.frames.last_mut().unwrap().locals.extend(bound);
        let out = self.expr(&body);
        let frame = self.frames.last_mut().unwrap();
        frame.locals.truncate(frame.locals.len() - n);
        self.calling.pop();
        self.ns = caller_ns;
        let (node, _) = out.map_err(|e| format!("in query {name}: {e}"))?;
        self.policies.push(q.policy.clone());
        Ok((node, Ty::from_decl(decls, &q.result)?))
    }

    fn rb(&mut self) -> &mut RegionBuilder {
        &mut self.frames.last_mut().unwrap().rb
    }
    fn pure(&mut self, f: PureFn, args: &[NodeId]) -> NodeId {
        self.rb().pure(f, args)
    }
    fn open(&mut self, base: usize) {
        self.frames.push(Frame::new(base));
    }
    fn close(&mut self, result: NodeId) -> (RegionId, Vec<NodeId>) {
        let f = self.frames.pop().unwrap();
        (self.pb.region(f.rb, result), f.captures)
    }
    /// Make a node of the enclosing region available in the current one.
    fn capture(&mut self, depth: usize, outer: NodeId) -> NodeId {
        let f = &mut self.frames[depth];
        f.captures.push(outer);
        f.rb.param(f.base + f.captures.len() - 1)
    }
    fn lookup(&mut self, depth: usize, name: &str) -> Option<V> {
        let f = &self.frames[depth];
        if let Some((_, v)) = f.locals.iter().rev().find(|(k, _)| k == name) {
            return Some(v.clone());
        }
        if let Some(v) = f.captured.get(name) {
            return Some(v.clone());
        }
        let (outer, ty) = self.lookup(depth.checked_sub(1)?, name)?;
        let v = (self.capture(depth, outer), ty);
        self.frames[depth].captured.insert(name.into(), v.clone());
        Some(v)
    }
    fn var(&mut self, name: &str) -> Option<V> {
        self.lookup(self.frames.len() - 1, name)
    }
    /// Lower `body` with `name` bound to `value`.
    fn with(&mut self, name: &str, value: V, body: impl FnOnce(&mut Self) -> R<V>) -> R<V> {
        self.frames.last_mut().unwrap().locals.push((name.into(), value));
        let out = body(self);
        self.frames.last_mut().unwrap().locals.pop();
        out
    }

    fn expr(&mut self, e: &Expr) -> R<V> {
        Ok(match e {
            Expr::Lit(v) => {
                let ty = match v {
                    Value::Int(_) => Ty::IntLit,
                    Value::Float(_) => Ty::Float,
                    Value::Str(_) => Ty::StrLit,
                    Value::Bool(_) => Ty::Bool,
                    Value::Unit => Ty::Unit,
                    _ => Ty::Opt(Box::new(Ty::Never)), // None
                };
                (self.rb().konst(v.clone()), ty)
            }
            Expr::Name(n, line) => self.var(n).ok_or_else(|| format!("line {line}: unknown name `{n}`"))?,
            Expr::Field(inner, f, line) => {
                let (n, ty) = self.expr(inner)?;
                let field = match &ty {
                    Ty::Record(fields) => fields.get(f).cloned().ok_or_else(|| format!("line {line}: no field `{f}` in {ty}"))?,
                    Ty::Opt(_) => return Err(format!("line {line}: `.{f}` on {ty}; match on it first, or use `get` instead of `fetch`")),
                    _ => return Err(format!("line {line}: `.{f}` on {ty}, which is not a record")),
                };
                (self.rb().field(n, f), field)
            }
            Expr::Record(fields) => {
                let (mut nodes, mut types) = (Vec::new(), BTreeMap::new());
                for (k, v) in fields {
                    let (n, t) = self.expr(v)?;
                    nodes.push((k.as_str(), n));
                    types.insert(k.clone(), t);
                }
                (self.rb().record(&nodes), Ty::Record(types))
            }
            Expr::Let(x, value, body) => {
                let v = self.expr(value)?;
                self.with(x, v, |l| l.expr(body))?
            }
            Expr::If(cond, then, els, line) => {
                let (c, ty) = self.expr(cond)?;
                if ty != Ty::Bool {
                    return Err(format!("line {line}: the condition of `if` is {ty}, not Bool"));
                }
                self.branch(c, |l| l.expr(then), |l| l.expr(els)).map_err(|e| at(*line, e))?
            }
            Expr::Lambda(..) => return Err("a function is only allowed as an argument of map, filter, sortBy, groupBy or sum".into()),
            Expr::Call(name, args, line) => self.call(name, args).map_err(|e| at(*line, e))?,
            Expr::Method(recv, name, args, line) => self.read(recv, name, args).map_err(|e| at(*line, e))?,
            Expr::Match(scrutinee, arms, line) => self.matching(scrutinee, arms).map_err(|e| at(*line, e))?,
            Expr::For(binds, body, line) => self.for_yield(binds, body).map_err(|e| at(*line, e))?,
        })
    }

    /// Only the chosen side runs. Both sides share one capture list, so the second side's
    /// parameters start after the first side's.
    fn branch(&mut self, cond: NodeId, then: impl FnOnce(&mut Self) -> R<V>, els: impl FnOnce(&mut Self) -> R<V>) -> R<V> {
        self.open(0);
        let (out, t1) = then(self)?;
        let (then, mut captures) = self.close(out);
        self.open(captures.len());
        let (out, t2) = els(self)?;
        let (els, more) = self.close(out);
        captures.extend(more);
        let ty = Ty::join(&t1, &t2).ok_or_else(|| format!("the branches have different types: {t1} and {t2}"))?;
        Ok((self.rb().branch(cond, then, els, &captures), ty))
    }

    /// `resource.path.fetch(key[, view])` or `.get(...)`.
    fn read(&mut self, recv: &Expr, method: &str, args: &[Expr]) -> R<V> {
        fn path(e: &Expr) -> Option<String> {
            match e {
                Expr::Name(n, _) => Some(n.clone()),
                Expr::Field(inner, f, _) => Some(format!("{}.{f}", path(inner)?)),
                _ => None,
            }
        }
        let path = path(recv).ok_or("only a resource has methods; use `x |> f(...)` for built-ins")?;
        let root = path.split('.').next().unwrap();
        if self.var(root).is_some() {
            return Err(format!("`{root}` is a value, not a resource; use `x |> f(...)` for built-ins"));
        }
        let qualified = format!("{}.{path}", self.ns);
        // Not a read after all, but a call of another query.
        let query = [format!("{path}.{method}"), format!("{qualified}.{method}")].into_iter().find(|q| self.decls.queries.contains_key(q));
        if let Some(query) = query.filter(|_| !self.resources.contains_key(&path) && !self.resources.contains_key(&qualified)) {
            return self.call_query(&query, args);
        }
        if let Some(write) = [&path, &qualified].into_iter().find(|p| self.decls.resources.get(*p).is_some_and(|d| d.op == Operation::Execute)) {
            return Err(format!("`{write}` is a write (Execute); a query can only read"));
        }
        let name = [&path, &qualified].into_iter().find(|p| self.resources.contains_key(*p)).ok_or_else(|| format!("unknown resource `{path}`"))?;
        let (id, decl) = (self.resources[name], self.decls.resources.get(name).ok_or_else(|| format!("resource `{name}` is not declared"))?);
        let require = match method {
            "get" => true,
            "fetch" => false,
            m => return Err(format!("`{m}` is not supported on a resource yet; use fetch or get")),
        };
        if decl.op != Operation::Fetch {
            return Err(format!("`{name}` is not a Fetch resource"));
        }
        let (key_ty, value_ty) = (Ty::from_decl(self.decls, &decl.types[0])?, Ty::from_decl(self.decls, &decl.types[2])?);
        let (key, view) = match args {
            [key] => (key, None),
            [key, view] => (key, Some(view)),
            _ => return Err(format!("{name}.{method} takes a key and an optional view")),
        };
        let (key, ty) = self.expr(key)?;
        if !key_ty.accepts(&ty) {
            return Err(format!("{name} is keyed by {key_ty}, got {ty}"));
        }
        let view = self.view(name, &decl.types[1], view)?;
        self.reads += 1;
        self.read_names.insert(name.clone());
        let ty = if require { value_ty } else { Ty::Opt(Box::new(value_ty)) };
        Ok((self.rb().read(id, key, view, require), ty))
    }

    /// The view argument, with the declared defaults filled in for fields left out.
    fn view(&mut self, name: &str, declared: &Type, given: Option<&Expr>) -> R<NodeId> {
        let mut want = Ty::from_decl(self.decls, declared)?;
        let (node, have) = match given {
            Some(e) => self.expr(e)?,
            None if want == Ty::Unit => return Ok(self.rb().konst(Value::Unit)),
            None => (self.rb().konst(Value::record::<String>([])), Ty::Record(BTreeMap::new())),
        };
        let mut defaults = BTreeMap::new();
        if let (Ty::Record(want), Ty::Record(have)) = (&mut want, &have) {
            for f in self.decls.record_fields(declared) {
                if let (Some(d), false) = (&f.default, have.contains_key(&f.name)) {
                    defaults.insert(f.name.clone(), d.clone());
                    want.remove(&f.name);
                }
            }
        }
        if !want.accepts(&have) {
            return Err(format!("the view of {name} needs {want}, got {have}"));
        }
        if defaults.is_empty() {
            return Ok(node);
        }
        let defaults = self.rb().konst(Value::Record(defaults));
        Ok(self.pure(b::with_defaults, &[node, defaults]))
    }

    fn call(&mut self, name: &str, args: &[Expr]) -> R<V> {
        // `attempt(e)`: a transport failure inside `e` becomes a value instead of failing the query.
        if name == "attempt" {
            let [e] = args else { return Err("attempt takes one expression".into()) };
            self.open(0);
            let (out, ty) = self.expr(e)?;
            let (region, captures) = self.close(out);
            return Ok((self.rb().attempt(region, &captures), Ty::Result(Box::new(ty))));
        }
        // Built-ins that take a function run it once per element as a Map.
        if let [xs, Expr::Lambda(x, body), extra @ ..] = args {
            if !HIGHER_ORDER.contains(&name) {
                return Err(format!("`{name}` does not take a function"));
            }
            let desc = match (name, extra) {
                (_, []) => false,
                ("sortBy", [Expr::Name(o, _)]) if o == "Asc" || o == "Desc" => o == "Desc",
                ("sortBy", _) => return Err("sortBy takes a function and an optional Asc or Desc".into()),
                _ => return Err(format!("{name} takes a sequence and a function")),
            };
            let (xs, xs_ty) = self.expr(xs)?;
            let Ty::Seq(item) = xs_ty.clone() else { return Err(format!("`{name}` needs a sequence, got {xs_ty}")) };
            let f = (x.as_str(), &**body);
            return Ok(match name {
                "map" => {
                    let (m, t) = self.each(xs, &item, f, |_, _, r| r)?;
                    (m, Ty::Seq(Box::new(t)))
                }
                "sum" => {
                    let (m, t) = self.each(xs, &item, f, |_, _, r| r)?;
                    let (sum, ty) = builtin("sum", &[Ty::Seq(Box::new(t))])?;
                    (self.pure(sum, &[m]), ty)
                }
                "filter" => {
                    let before = self.reads;
                    let (m, t) = self.each(xs, &item, f, |l, x, keep| l.pure(b::keep_if, &[x, keep]))?;
                    if t != Ty::Bool {
                        return Err(format!("a filter predicate must be Bool, got {t}"));
                    }
                    if self.reads != before {
                        return Err("a filter predicate must be pure: it cannot read a resource".into());
                    }
                    (self.pure(b::compact, &[m]), xs_ty)
                }
                "groupBy" => {
                    let (m, key) = self.each(xs, &item, f, |l, x, key| l.pure(b::pair, &[key, x]))?;
                    let group = Ty::Record([("key".to_string(), key), ("items".to_string(), xs_ty)].into());
                    (self.pure(b::group_pairs, &[m]), Ty::Seq(Box::new(group)))
                }
                _ => {
                    let (m, _) = self.each(xs, &item, f, |l, x, key| l.pure(b::pair, &[key, x]))?;
                    let desc = self.rb().konst(Value::Bool(desc));
                    (self.pure(b::sort_pairs, &[m, desc]), xs_ty)
                }
            });
        }
        let (mut nodes, mut types) = (Vec::new(), Vec::new());
        for a in args {
            let (n, t) = self.expr(a)?;
            nodes.push(n);
            types.push(t);
        }
        let (f, ty) = builtin(name, &types)?;
        Ok((self.pure(f, &nodes), ty))
    }

    /// `xs.map(x => finish(x, body))` as a Map node, with the type of `body`.
    fn each(&mut self, xs: NodeId, item: &Ty, (param, body): (&str, &Expr), finish: impl FnOnce(&mut Self, NodeId, NodeId) -> NodeId) -> R<V> {
        self.open(1);
        let x = self.rb().param(0);
        let (r, ty) = self.with(param, (x, item.clone()), |l| l.expr(body))?;
        let out = finish(self, x, r);
        let (region, captures) = self.close(out);
        Ok((self.rb().map(xs, region, &captures), ty))
    }

    fn matching(&mut self, scrutinee: &Expr, arms: &[(Pat, Expr)]) -> R<V> {
        let find = |want: fn(&Pat) -> bool| arms.iter().find(|(p, _)| want(p) || matches!(p, Pat::Wild));
        let (s, ty) = self.expr(scrutinee)?;
        if arms.iter().any(|(p, _)| matches!(p, Pat::Some(_) | Pat::None)) {
            let Ty::Opt(inner) = ty else { return Err(format!("Some and None cases need an Option, got {ty}")) };
            let some = find(|p| matches!(p, Pat::Some(_))).ok_or("match is not exhaustive: no case for Some")?;
            let none = find(|p| matches!(p, Pat::None)).ok_or("match is not exhaustive: no case for None")?;
            let cond = self.pure(b::is_some, &[s]);
            return self.branch(
                cond,
                |l| match &some.0 {
                    Pat::Some(x) => {
                        let opt = l.capture(l.frames.len() - 1, s);
                        let v = l.pure(b::unwrap, &[opt]);
                        l.with(x, (v, *inner), |l| l.expr(&some.1))
                    }
                    _ => l.expr(&some.1),
                },
                |l| l.expr(&none.1),
            );
        }
        if arms.iter().any(|(p, _)| matches!(p, Pat::Ok(_) | Pat::Err(_))) {
            let Ty::Result(inner) = ty else { return Err(format!("Ok and Err cases need the result of `attempt`, got {ty}")) };
            let ok = find(|p| matches!(p, Pat::Ok(_))).ok_or("match is not exhaustive: no case for Ok")?;
            let err = find(|p| matches!(p, Pat::Err(_))).ok_or("match is not exhaustive: no case for Err")?;
            let cond = self.pure(b::is_ok, &[s]);
            // Binds the pattern's name to a field of the captured result, then lowers the arm.
            let arm = |l: &mut Self, (pat, body): &(Pat, Expr), field: &str, ty: Ty| match pat {
                Pat::Ok(x) | Pat::Err(x) => {
                    let result = l.capture(l.frames.len() - 1, s);
                    let v = l.rb().field(result, field);
                    l.with(x, (v, ty), |l| l.expr(body))
                }
                _ => l.expr(body),
            };
            return self.branch(cond, |l| arm(l, ok, "ok", *inner), |l| arm(l, err, "error", Ty::Str));
        }
        if ty != Ty::Bool {
            return Err(format!("true and false cases need a Bool, got {ty}"));
        }
        let yes = find(|p| matches!(p, Pat::Bool(true))).ok_or("match is not exhaustive: no case for true")?;
        let no = find(|p| matches!(p, Pat::Bool(false))).ok_or("match is not exhaustive: no case for false")?;
        self.branch(s, |l| l.expr(&yes.1), |l| l.expr(&no.1))
    }

    // ponytail: one generator. Add nested generators (flatMap) when a query needs them.
    fn for_yield(&mut self, binds: &[Bind], body: &Expr) -> R<V> {
        let Some((Bind::Gen(x, source), rest)) = binds.split_first() else {
            return Err("`for` must start with a generator: x <- xs".into());
        };
        // An element whose `Some(x) = e` binding sees None is dropped from the result.
        let drops = rest.iter().any(|b| matches!(b, Bind::Some(..)));
        let (xs, xs_ty) = self.expr(source)?;
        let Ty::Seq(item) = xs_ty else { return Err(format!("`{x} <- ...` needs a sequence, got {xs_ty}")) };
        self.open(1);
        let x_node = self.rb().param(0);
        let (out, ty) = self.with(x, (x_node, *item), |l| l.bindings(rest, body, drops))?;
        let (region, captures) = self.close(out);
        let mapped = self.rb().map(xs, region, &captures);
        Ok((if drops { self.pure(b::compact, &[mapped]) } else { mapped }, Ty::Seq(Box::new(ty))))
    }

    /// The rest of a `for` body. With `wrap`, the node is an Option (so an element can be
    /// dropped) while the type is still that of the yielded value.
    fn bindings(&mut self, binds: &[Bind], body: &Expr, wrap: bool) -> R<V> {
        match binds.split_first() {
            None => {
                let (v, ty) = self.expr(body)?;
                Ok((if wrap { self.pure(b::some, &[v]) } else { v }, ty))
            }
            Some((Bind::Let(x, e), rest)) => {
                let v = self.expr(e)?;
                self.with(x, v, |l| l.bindings(rest, body, wrap))
            }
            Some((Bind::Some(x, e), rest)) => {
                let (opt, ty) = self.expr(e)?;
                let Ty::Opt(inner) = ty else { return Err(format!("`Some({x}) = ...` needs an Option, got {ty}")) };
                let cond = self.pure(b::is_some, &[opt]);
                self.branch(
                    cond,
                    |l| {
                        let opt = l.capture(l.frames.len() - 1, opt);
                        let v = l.pure(b::unwrap, &[opt]);
                        l.with(x, (v, *inner), |l| l.bindings(rest, body, wrap))
                    },
                    |l| Ok((l.rb().konst(Value::none()), Ty::Never)),
                )
            }
            Some((Bind::Gen(..), _)) => Err("only one generator per `for` is supported yet".into()),
        }
    }
}

fn at(line: usize, e: String) -> String {
    if e.starts_with("line ") {
        e
    } else {
        format!("line {line}: {e}")
    }
}
