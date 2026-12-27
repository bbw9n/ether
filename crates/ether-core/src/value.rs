use std::cmp::Ordering;
use std::collections::BTreeMap;

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Error {
    /// `get` on a key that does not exist.
    NotFound(String),
    /// Policy refused the read. Never caught, never retried.
    Denied(String),
    Transport(String),
    Limit(&'static str),
    Deadline,
    Type(String),
    Internal(String),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}
impl std::error::Error for Error {}

// ponytail: owned tree, deep clones. Move to Arc'd nodes when profiling shows
// Value cloning matters. Total ordering lets a Value be a memo and batch key
// directly; switch to canonical bytes when keys must leave the process (cache).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Unit,
    Bool(bool),
    Int(i64),
    Float(F64),
    Str(String),
    Opt(Option<Box<Value>>),
    Seq(Vec<Value>),
    Record(BTreeMap<String, Value>),
}

/// f64 with a total order, so values holding floats can be compared and keyed.
#[derive(Clone, Copy, Debug)]
pub struct F64(pub f64);
impl PartialEq for F64 {
    fn eq(&self, o: &Self) -> bool {
        self.0.total_cmp(&o.0) == Ordering::Equal
    }
}
impl Eq for F64 {}
impl PartialOrd for F64 {
    fn partial_cmp(&self, o: &Self) -> Option<Ordering> {
        Some(self.cmp(o))
    }
}
impl Ord for F64 {
    fn cmp(&self, o: &Self) -> Ordering {
        self.0.total_cmp(&o.0)
    }
}

impl Value {
    pub fn some(v: Value) -> Value {
        Value::Opt(Some(Box::new(v)))
    }
    pub fn none() -> Value {
        Value::Opt(None)
    }
    pub fn record<K: Into<String>>(fields: impl IntoIterator<Item = (K, Value)>) -> Value {
        Value::Record(fields.into_iter().map(|(k, v)| (k.into(), v)).collect())
    }
    pub fn field(&self, name: &str) -> Result<Value> {
        match self {
            Value::Record(m) => m
                .get(name)
                .cloned()
                .ok_or_else(|| Error::Type(format!("no field `{name}`"))),
            other => Err(Error::Type(format!("field `{name}` of non-record {other:?}"))),
        }
    }
}

impl From<i64> for Value {
    fn from(v: i64) -> Self {
        Value::Int(v)
    }
}
impl From<f64> for Value {
    fn from(v: f64) -> Self {
        Value::Float(F64(v))
    }
}
impl From<&str> for Value {
    fn from(v: &str) -> Self {
        Value::Str(v.to_string())
    }
}
impl From<String> for Value {
    fn from(v: String) -> Self {
        Value::Str(v)
    }
}
