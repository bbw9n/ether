//! Types of values in the catalog and in EtherQL. Structural, with one nominal form: a
//! `distinct` ID type.

use crate::decl::{Decls, Type};
use ether_core::Value;
use std::collections::BTreeMap;
use std::fmt;

type R<T> = std::result::Result<T, String>;

#[derive(Clone, Debug, PartialEq)]
pub enum Ty {
    /// No value: the element type of `None`, and of a branch that yields nothing.
    Never,
    Unit,
    Bool,
    Int,
    Float,
    Str,
    /// An integer or string literal. It also fits an ID type over the same base, so
    /// `product.get(7)` works while an ordinary `Int64` expression is refused.
    IntLit,
    StrLit,
    Opt(Box<Ty>),
    Seq(Box<Ty>),
    /// What `attempt(e)` yields: the value, or the message of a transport failure.
    Result(Box<Ty>),
    Record(BTreeMap<String, Ty>),
    /// `type Name = distinct Base`
    Id(String, Box<Ty>),
}

impl Ty {
    pub fn from_decl(decls: &Decls, t: &Type) -> R<Ty> {
        Self::resolve(decls, t, 0)
    }

    fn resolve(decls: &Decls, t: &Type, depth: usize) -> R<Ty> {
        if depth > 32 {
            return Err("type refers to itself".into());
        }
        let go = |t: &Type| Self::resolve(decls, t, depth + 1);
        Ok(match t {
            Type::Distinct(inner) => go(inner)?,
            Type::Record(fields) => Ty::Record(fields.iter().map(|f| Ok((f.name.clone(), go(&f.ty)?))).collect::<R<_>>()?),
            Type::Name(n, args) => match (n.as_str(), args.as_slice()) {
                ("Int64", []) => Ty::Int,
                ("Float64", []) => Ty::Float,
                ("String", []) => Ty::Str,
                ("Bool", []) => Ty::Bool,
                ("Unit", []) => Ty::Unit,
                ("Option", [a]) => Ty::Opt(Box::new(go(a)?)),
                ("Seq", [a]) => Ty::Seq(Box::new(go(a)?)),
                ("Result", [a]) => Ty::Result(Box::new(go(a)?)),
                _ => match decls.types.get(n) {
                    Some(Type::Distinct(base)) => Ty::Id(n.clone(), Box::new(go(base)?)),
                    Some(alias) => go(alias)?,
                    None => return Err(format!("unknown type {n}")),
                },
            },
        })
    }

    /// The same type with every ID replaced by what it is made of: the shape on the wire.
    pub fn base(&self) -> Ty {
        match self {
            Ty::Id(_, base) => base.base(),
            Ty::Opt(t) => Ty::Opt(Box::new(t.base())),
            Ty::Seq(t) => Ty::Seq(Box::new(t.base())),
            Ty::Result(t) => Ty::Result(Box::new(t.base())),
            Ty::Record(fields) => Ty::Record(fields.iter().map(|(k, t)| (k.clone(), t.base())).collect()),
            t => t.clone(),
        }
    }

    pub fn numeric(&self) -> bool {
        matches!(self, Ty::Int | Ty::IntLit | Ty::Float)
    }

    /// Whether a value of type `from` may be used where `self` is expected. A record with
    /// extra fields fits a narrower one; an Int64 fits a Float64; an ID fits its base type
    /// but not another ID type.
    pub fn accepts(&self, from: &Ty) -> bool {
        match (self, from) {
            (_, Ty::Never) => true,
            (Ty::Int | Ty::Float | Ty::IntLit, Ty::IntLit) | (Ty::Float, Ty::Int) => true,
            (Ty::Str | Ty::StrLit, Ty::StrLit) => true,
            (Ty::Int, Ty::Int) | (Ty::Float, Ty::Float) | (Ty::Str, Ty::Str) => true,
            (Ty::Bool, Ty::Bool) | (Ty::Unit, Ty::Unit) => true,
            (Ty::Id(a, _), Ty::Id(b, _)) => a == b,
            (Ty::Id(_, base), Ty::IntLit | Ty::StrLit) => base.accepts(from),
            (_, Ty::Id(_, base)) => self.accepts(base),
            (Ty::Opt(a), Ty::Opt(b)) | (Ty::Seq(a), Ty::Seq(b)) | (Ty::Result(a), Ty::Result(b)) => a.accepts(b),
            (Ty::Record(want), Ty::Record(have)) => want.iter().all(|(k, t)| have.get(k).is_some_and(|h| t.accepts(h))),
            _ => false,
        }
    }

    /// The type of an expression that is one of two alternatives.
    pub fn join(a: &Ty, b: &Ty) -> Option<Ty> {
        if a.accepts(b) {
            Some(a.clone())
        } else if b.accepts(a) {
            Some(b.clone())
        } else {
            None
        }
    }

    /// Shape a value that arrived from outside (a JSON argument) to this type, or refuse
    /// it. A bare value becomes `Some` under `Option`, an integer becomes a float under
    /// `Float64`, and record fields that are not declared are dropped.
    pub fn coerce(&self, v: Value) -> R<Value> {
        let bad = |v: &Value| Err(format!("expected {self}, got {}", describe(v)));
        Ok(match (self, v) {
            (Ty::Opt(_), Value::Opt(None)) => Value::none(),
            (Ty::Opt(t), Value::Opt(Some(v))) => Value::some(t.coerce(*v)?),
            (Ty::Opt(t), v) => Value::some(t.coerce(v)?),
            (Ty::Id(_, base), v) => {
                let got = describe(&v);
                base.coerce(v).map_err(|_| format!("expected {self}, got {got}"))?
            }
            (Ty::Int | Ty::IntLit, v @ Value::Int(_)) => v,
            (Ty::Float, v @ Value::Float(_)) => v,
            (Ty::Float, Value::Int(n)) => Value::from(n as f64),
            (Ty::Str | Ty::StrLit, v @ Value::Str(_)) => v,
            (Ty::Bool, v @ Value::Bool(_)) => v,
            (Ty::Unit, Value::Unit | Value::Opt(None)) => Value::Unit,
            (Ty::Seq(t), Value::Seq(items)) => Value::Seq(items.into_iter().map(|i| t.coerce(i)).collect::<R<_>>()?),
            (Ty::Record(fields), Value::Record(mut given)) => {
                let field = |(k, t): (&String, &Ty)| {
                    let v = given.remove(k).unwrap_or(Value::none());
                    Ok((k.clone(), t.coerce(v).map_err(|e| format!("{k}: {e}"))?))
                };
                Value::Record(fields.iter().map(field).collect::<R<_>>()?)
            }
            (_, v) => return bad(&v),
        })
    }
}

fn describe(v: &Value) -> &'static str {
    match v {
        Value::Unit => "unit",
        Value::Bool(_) => "a boolean",
        Value::Int(_) => "an integer",
        Value::Float(_) => "a number",
        Value::Str(_) => "a string",
        Value::Opt(None) => "null",
        Value::Opt(Some(v)) => describe(v),
        Value::Seq(_) => "a list",
        Value::Record(_) => "an object",
    }
}

impl fmt::Display for Ty {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Ty::Never => write!(f, "Nothing"),
            Ty::Unit => write!(f, "Unit"),
            Ty::Bool => write!(f, "Bool"),
            Ty::Int | Ty::IntLit => write!(f, "Int64"),
            Ty::Float => write!(f, "Float64"),
            Ty::Str | Ty::StrLit => write!(f, "String"),
            Ty::Opt(t) => write!(f, "Option[{t}]"),
            Ty::Seq(t) => write!(f, "Seq[{t}]"),
            Ty::Result(t) => write!(f, "Result[{t}]"),
            Ty::Id(n, _) => write!(f, "{n}"),
            Ty::Record(fields) => {
                write!(f, "{{ ")?;
                for (i, (k, t)) in fields.iter().enumerate() {
                    write!(f, "{}{k}: {t}", if i > 0 { ", " } else { "" })?;
                }
                write!(f, " }}")
            }
        }
    }
}
