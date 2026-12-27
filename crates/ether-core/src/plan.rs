use crate::catalog::ResourceId;
use crate::value::{Result, Value};

pub type NodeId = usize;
pub type RegionId = usize;

// ponytail: a fn pointer cannot be serialized. Replace with a PureFnId into a
// registry when plans are stored in the registry (plan Phase 5).
pub type PureFn = fn(&[Value]) -> Result<Value>;

/// A node may only refer to nodes with a lower id in the same region; the
/// builder guarantees this because ids are handed out as nodes are pushed.
#[derive(Clone, Debug)]
pub enum Op {
    Param(usize),
    Const(Value),
    Field(NodeId, String),
    Record(Vec<(String, NodeId)>),
    Pure(PureFn, Vec<NodeId>),
    /// `require = false` is `fetch` (yields an option); `true` is `get`
    /// (fails the query with NotFound on a missing key).
    Read { resource: ResourceId, key: NodeId, view: NodeId, require: bool },
    /// Runs exactly one region. Its parameters are `captures`.
    Branch { cond: NodeId, then: RegionId, els: RegionId, captures: Vec<NodeId> },
    /// Runs `body` once per element, concurrently, keeping input order.
    /// Body parameters are the element followed by `captures`.
    Map { input: NodeId, body: RegionId, captures: Vec<NodeId> },
    /// Runs `body` and turns a transport failure into a value: `{ ok = v }` or
    /// `{ error = message }`. Every other failure (denied, not found, limits) still
    /// fails the request.
    Attempt { body: RegionId, captures: Vec<NodeId> },
}

#[derive(Clone, Debug)]
pub struct Region {
    pub nodes: Vec<Op>,
    pub result: NodeId,
}

#[derive(Clone, Debug)]
pub struct Plan {
    pub regions: Vec<Region>,
    pub entry: RegionId,
}

#[derive(Default)]
pub struct PlanBuilder {
    regions: Vec<Region>,
}

impl PlanBuilder {
    pub fn region(&mut self, r: RegionBuilder, result: NodeId) -> RegionId {
        assert!(result < r.nodes.len(), "result node out of range");
        self.regions.push(Region { nodes: r.nodes, result });
        self.regions.len() - 1
    }
    pub fn finish(self, entry: RegionId) -> Plan {
        assert!(entry < self.regions.len(), "entry region out of range");
        Plan { regions: self.regions, entry }
    }
}

#[derive(Default)]
pub struct RegionBuilder {
    nodes: Vec<Op>,
}

impl RegionBuilder {
    pub fn new() -> Self {
        Self::default()
    }
    fn push(&mut self, op: Op) -> NodeId {
        self.nodes.push(op);
        self.nodes.len() - 1
    }
    pub fn param(&mut self, i: usize) -> NodeId {
        self.push(Op::Param(i))
    }
    pub fn konst(&mut self, v: impl Into<Value>) -> NodeId {
        self.push(Op::Const(v.into()))
    }
    pub fn field(&mut self, n: NodeId, name: &str) -> NodeId {
        self.push(Op::Field(n, name.to_string()))
    }
    pub fn record(&mut self, fields: &[(&str, NodeId)]) -> NodeId {
        self.push(Op::Record(fields.iter().map(|(k, n)| (k.to_string(), *n)).collect()))
    }
    pub fn pure(&mut self, f: PureFn, args: &[NodeId]) -> NodeId {
        self.push(Op::Pure(f, args.to_vec()))
    }
    /// `fetch` with a unit view.
    pub fn fetch(&mut self, resource: ResourceId, key: NodeId) -> NodeId {
        let view = self.push(Op::Const(Value::Unit));
        self.read(resource, key, view, false)
    }
    /// `get` with a unit view.
    pub fn get(&mut self, resource: ResourceId, key: NodeId) -> NodeId {
        let view = self.push(Op::Const(Value::Unit));
        self.read(resource, key, view, true)
    }
    pub fn read(&mut self, resource: ResourceId, key: NodeId, view: NodeId, require: bool) -> NodeId {
        self.push(Op::Read { resource, key, view, require })
    }
    pub fn branch(&mut self, cond: NodeId, then: RegionId, els: RegionId, captures: &[NodeId]) -> NodeId {
        self.push(Op::Branch { cond, then, els, captures: captures.to_vec() })
    }
    pub fn attempt(&mut self, body: RegionId, captures: &[NodeId]) -> NodeId {
        self.push(Op::Attempt { body, captures: captures.to_vec() })
    }
    pub fn map(&mut self, input: NodeId, body: RegionId, captures: &[NodeId]) -> NodeId {
        self.push(Op::Map { input, body, captures: captures.to_vec() })
    }
}

/// Pure functions over values: what EtherQL's operators and built-ins lower to.
pub mod builtins {
    use crate::value::{Error, Result, Value};
    use std::cmp::Ordering;
    use std::collections::{BTreeMap, BTreeSet};

    fn bad(name: &str, args: &[Value]) -> Error {
        Error::Type(format!("{name}: bad arguments {args:?}"))
    }

    pub fn is_some(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Opt(o)] => Ok(Value::Bool(o.is_some())),
            _ => Err(bad("is_some", a)),
        }
    }
    /// Whether an `attempt` result holds a value.
    pub fn is_ok(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Record(m)] => Ok(Value::Bool(m.contains_key("ok"))),
            _ => Err(bad("is_ok", a)),
        }
    }
    pub fn unwrap(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Opt(Some(v))] => Ok((**v).clone()),
            _ => Err(bad("unwrap", a)),
        }
    }
    pub fn some(a: &[Value]) -> Result<Value> {
        match a {
            [v] => Ok(Value::some(v.clone())),
            _ => Err(bad("some", a)),
        }
    }
    /// Drops `None` elements and unwraps the rest, keeping order.
    pub fn compact(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Seq(items)] => items
                .iter()
                .filter_map(|v| match v {
                    Value::Opt(Some(x)) => Some(Ok((**x).clone())),
                    Value::Opt(None) => None,
                    _ => Some(Err(bad("compact", a))),
                })
                .collect::<Result<Vec<_>>>()
                .map(Value::Seq),
            _ => Err(bad("compact", a)),
        }
    }
    pub fn take(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Seq(items), Value::Int(n)] if *n >= 0 => {
                Ok(Value::Seq(items.iter().take(*n as usize).cloned().collect()))
            }
            _ => Err(bad("take", a)),
        }
    }

    // ------------------------------------------------ comparison, logic, arithmetic

    /// Total order, except that an Int and a Float compare by numeric value.
    fn cmp(a: &Value, b: &Value) -> Ordering {
        match (a, b) {
            (Value::Int(x), Value::Float(y)) => (*x as f64).total_cmp(&y.0),
            (Value::Float(x), Value::Int(y)) => x.0.total_cmp(&(*y as f64)),
            _ => a.cmp(b),
        }
    }
    fn compare(name: &str, a: &[Value], ok: fn(Ordering) -> bool) -> Result<Value> {
        match a {
            [x, y] => Ok(Value::Bool(ok(cmp(x, y)))),
            _ => Err(bad(name, a)),
        }
    }
    pub fn eq(a: &[Value]) -> Result<Value> {
        compare("==", a, |o| o == Ordering::Equal)
    }
    pub fn ne(a: &[Value]) -> Result<Value> {
        compare("!=", a, |o| o != Ordering::Equal)
    }
    pub fn lt(a: &[Value]) -> Result<Value> {
        compare("<", a, |o| o == Ordering::Less)
    }
    pub fn le(a: &[Value]) -> Result<Value> {
        compare("<=", a, |o| o != Ordering::Greater)
    }
    pub fn gt(a: &[Value]) -> Result<Value> {
        compare(">", a, |o| o == Ordering::Greater)
    }
    pub fn ge(a: &[Value]) -> Result<Value> {
        compare(">=", a, |o| o != Ordering::Less)
    }
    // ponytail: `&&` and `||` evaluate both sides. Lower them to Branch if a side that
    // reads must be skipped.
    pub fn and(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Bool(x), Value::Bool(y)] => Ok(Value::Bool(*x && *y)),
            _ => Err(bad("&&", a)),
        }
    }
    pub fn or(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Bool(x), Value::Bool(y)] => Ok(Value::Bool(*x || *y)),
            _ => Err(bad("||", a)),
        }
    }
    pub fn not(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Bool(x)] => Ok(Value::Bool(!x)),
            _ => Err(bad("!", a)),
        }
    }

    /// Integer arithmetic is checked; mixing an Int with a Float gives a Float.
    fn arith(name: &str, a: &[Value], int: fn(i64, i64) -> Option<i64>, float: fn(f64, f64) -> f64) -> Result<Value> {
        match a {
            [Value::Int(x), Value::Int(y)] => {
                int(*x, *y).map(Value::Int).ok_or_else(|| Error::Type(format!("{name}: overflow or division by zero")))
            }
            [Value::Float(x), Value::Float(y)] => Ok(Value::from(float(x.0, y.0))),
            [Value::Int(x), Value::Float(y)] => Ok(Value::from(float(*x as f64, y.0))),
            [Value::Float(x), Value::Int(y)] => Ok(Value::from(float(x.0, *y as f64))),
            _ => Err(bad(name, a)),
        }
    }
    pub fn add(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Str(x), Value::Str(y)] => Ok(Value::Str(format!("{x}{y}"))),
            _ => arith("+", a, i64::checked_add, |x, y| x + y),
        }
    }
    pub fn sub(a: &[Value]) -> Result<Value> {
        arith("-", a, i64::checked_sub, |x, y| x - y)
    }
    pub fn mul(a: &[Value]) -> Result<Value> {
        arith("*", a, i64::checked_mul, |x, y| x * y)
    }
    pub fn div(a: &[Value]) -> Result<Value> {
        arith("/", a, i64::checked_div, |x, y| x / y)
    }
    pub fn neg(a: &[Value]) -> Result<Value> {
        match a {
            [x] => sub(&[Value::Int(0), x.clone()]),
            _ => Err(bad("-", a)),
        }
    }

    // ------------------------------------------------------------- collections

    fn seq<'a>(name: &str, a: &'a [Value]) -> Result<&'a [Value]> {
        match a {
            [Value::Seq(items)] => Ok(items),
            _ => Err(bad(name, a)),
        }
    }
    /// `[key, value]` pairs, as the lowering of `sortBy` and `groupBy` builds them.
    fn pairs<'a>(name: &str, v: &'a Value) -> Result<Vec<(&'a Value, &'a Value)>> {
        let err = || Error::Type(format!("{name}: expected [key, value] pairs"));
        let Value::Seq(items) = v else { return Err(err()) };
        items
            .iter()
            .map(|p| match p {
                Value::Seq(kv) if kv.len() == 2 => Ok((&kv[0], &kv[1])),
                _ => Err(err()),
            })
            .collect()
    }
    pub fn count(a: &[Value]) -> Result<Value> {
        Ok(Value::Int(seq("count", a)?.len() as i64))
    }
    pub fn sum(a: &[Value]) -> Result<Value> {
        seq("sum", a)?.iter().try_fold(Value::Int(0), |acc, x| add(&[acc, x.clone()]))
    }
    /// `None` for an empty sequence.
    pub fn min(a: &[Value]) -> Result<Value> {
        Ok(Value::Opt(seq("min", a)?.iter().min_by(|x, y| cmp(x, y)).cloned().map(Box::new)))
    }
    pub fn max(a: &[Value]) -> Result<Value> {
        // `max_by` returns the last of equal elements; keep the first, like `min`.
        Ok(Value::Opt(seq("max", a)?.iter().rev().max_by(|x, y| cmp(x, y)).cloned().map(Box::new)))
    }
    /// Keeps the first occurrence of each element, in order.
    pub fn distinct(a: &[Value]) -> Result<Value> {
        let mut seen = BTreeSet::new();
        Ok(Value::Seq(seq("distinct", a)?.iter().filter(|x| seen.insert(*x)).cloned().collect()))
    }
    /// Elements of the first sequence that also occur in the second, in order.
    pub fn intersect(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Seq(xs), Value::Seq(ys)] => {
                let ys: BTreeSet<&Value> = ys.iter().collect();
                Ok(Value::Seq(xs.iter().filter(|x| ys.contains(x)).cloned().collect()))
            }
            _ => Err(bad("intersect", a)),
        }
    }
    /// A record with the fields of the second argument filled in where the first has none.
    pub fn with_defaults(a: &[Value]) -> Result<Value> {
        match a {
            [Value::Record(given), Value::Record(defaults)] => {
                let mut out = defaults.clone();
                out.extend(given.clone());
                Ok(Value::Record(out))
            }
            _ => Err(bad("with_defaults", a)),
        }
    }
    pub fn pair(a: &[Value]) -> Result<Value> {
        Ok(Value::Seq(a.to_vec()))
    }
    /// `Some(x)` when the flag is true, else `None`: `filter` is this followed by `compact`.
    pub fn keep_if(a: &[Value]) -> Result<Value> {
        match a {
            [x, Value::Bool(keep)] => Ok(Value::Opt(keep.then(|| Box::new(x.clone())))),
            _ => Err(bad("filter", a)),
        }
    }
    /// Stable sort of `[key, value]` pairs by key; returns the values.
    pub fn sort_pairs(a: &[Value]) -> Result<Value> {
        let [ps, Value::Bool(desc)] = a else { return Err(bad("sortBy", a)) };
        let mut ps = pairs("sortBy", ps)?;
        ps.sort_by(|x, y| if *desc { cmp(y.0, x.0) } else { cmp(x.0, y.0) });
        Ok(Value::Seq(ps.into_iter().map(|(_, v)| v.clone()).collect()))
    }
    /// Groups `[key, value]` pairs into `{ key, items }`, in order of first appearance.
    pub fn group_pairs(a: &[Value]) -> Result<Value> {
        let [ps] = a else { return Err(bad("groupBy", a)) };
        let mut index = BTreeMap::new();
        let mut groups: Vec<(&Value, Vec<Value>)> = Vec::new();
        for (k, v) in pairs("groupBy", ps)? {
            let i = *index.entry(k).or_insert_with(|| {
                groups.push((k, Vec::new()));
                groups.len() - 1
            });
            groups[i].1.push(v.clone());
        }
        let group = |(k, items): (&Value, Vec<Value>)| Value::record([("key", k.clone()), ("items", Value::Seq(items))]);
        Ok(Value::Seq(groups.into_iter().map(group).collect()))
    }
}
