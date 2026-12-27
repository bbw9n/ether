//! Ether values <-> the shape the generated proto messages give them.
//!
//! The generated proto wraps what protobuf cannot say in place: an Option inside a Seq is
//! a message with an optional `value`, a list inside a list (or an optional list) is a
//! message with `items`, Unit is an empty message. These two functions add and remove
//! those wrappers, following the declared type exactly as `proto` does.

use crate::R;
use ether_catalog::decl::{Decls, Type};
use ether_core::Value;
use std::collections::BTreeMap;

/// Follow aliases and `distinct` down to a built-in type or a record.
fn resolve<'a>(decls: &'a Decls, mut t: &'a Type) -> &'a Type {
    loop {
        t = match t {
            Type::Distinct(base) => base,
            Type::Name(n, _) => match decls.types.get(n) {
                Some(declared) => declared,
                None => return t,
            },
            Type::Record(_) => return t,
        }
    }
}

fn is(decls: &Decls, t: &Type, name: &str) -> bool {
    matches!(resolve(decls, t), Type::Name(n, _) if n == name)
}

fn record(fields: impl IntoIterator<Item = (&'static str, Value)>) -> Value {
    Value::Record(fields.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn unwrapped(v: Value) -> Value {
    match v {
        Value::Opt(Some(v)) => *v,
        v => v,
    }
}

/// `field` says the value sits directly in a message field, where an Option is simply an
/// optional field.
pub fn to_wire(decls: &Decls, t: &Type, v: Value, field: bool) -> Value {
    let items = |t: &Type, v: Value| {
        let w = to_wire(decls, t, v, false);
        if is(decls, t, "Seq") { record([("items", w)]) } else { w }
    };
    match resolve(decls, t) {
        Type::Record(fields) => match v {
            Value::Record(mut given) => Value::Record(
                fields.iter().filter_map(|f| Some((f.name.clone(), to_wire(decls, &f.ty, given.remove(&f.name)?, true)))).collect(),
            ),
            v => v,
        },
        Type::Name(n, args) => match (n.as_str(), args.as_slice(), v) {
            ("Unit", [], _) => Value::Record(BTreeMap::new()),
            ("Seq", [e], Value::Seq(elements)) => Value::Seq(elements.into_iter().map(|v| items(e, v)).collect()),
            ("Option", [inner], v) => {
                let present = match v {
                    Value::Opt(None) => Value::none(),
                    v => Value::some(items(inner, unwrapped(v))),
                };
                if field { present } else { record([("value", present)]) }
            }
            ("Result", [ok], Value::Record(mut given)) => match given.remove("ok") {
                Some(v) if is(decls, ok, "Option") => record([("ok", to_wire(decls, ok, v, true))]),
                Some(v) => record([("ok", items(ok, v))]),
                None => Value::Record(given),
            },
            (_, _, v) => v,
        },
        Type::Distinct(_) => unreachable!("resolve removes distinct"),
    }
}

/// The inverse, for a decoded message. A decoded message field arrives as an Option
/// whether or not the type says so; one that the type requires must be there.
pub fn from_wire(decls: &Decls, t: &Type, v: Value, field: bool) -> R<Value> {
    let items = |t: &Type, v: Value| {
        let v = if is(decls, t, "Seq") {
            match unwrapped(v) {
                Value::Record(mut r) => r.remove("items").unwrap_or(Value::Seq(vec![])),
                v => v,
            }
        } else {
            v
        };
        from_wire(decls, t, v, false)
    };
    let resolved = resolve(decls, t);
    if is(decls, t, "Option") {
        let Type::Name(_, args) = resolved else { unreachable!() };
        let present = if field {
            v
        } else {
            match unwrapped(v) {
                Value::Record(mut r) => r.remove("value").unwrap_or(Value::none()),
                v => v,
            }
        };
        return Ok(match present {
            Value::Opt(None) => Value::none(),
            v => Value::some(items(&args[0], unwrapped(v))?),
        });
    }
    let v = match v {
        // An unset message where one is required: an empty one, so that its own required
        // fields are reported by name.
        Value::Opt(None) => Value::Record(BTreeMap::new()),
        v => unwrapped(v),
    };
    Ok(match resolved {
        Type::Record(fields) => {
            let Value::Record(mut given) = v else { return Err(format!("expected a message, got {v:?}")) };
            let mut out = BTreeMap::new();
            for f in fields {
                let v = given.remove(&f.name).unwrap_or(Value::none());
                out.insert(f.name.clone(), from_wire(decls, &f.ty, v, true).map_err(|e| format!("{}: {e}", f.name))?);
            }
            Value::Record(out)
        }
        Type::Name(n, args) => match (n.as_str(), args.as_slice(), v) {
            ("Unit", [], _) => Value::Unit,
            ("Seq", [e], Value::Seq(elements)) => Value::Seq(elements.into_iter().map(|v| items(e, v)).collect::<R<_>>()?),
            ("Result", [ok], Value::Record(mut given)) => match (given.remove("ok"), given.remove("error")) {
                (Some(v), _) if v != Value::none() => {
                    let v = if is(decls, ok, "Option") { from_wire(decls, ok, v, true)? } else { items(ok, unwrapped(v))? };
                    record([("ok", v)])
                }
                (_, Some(e)) if e != Value::none() => record([("error", unwrapped(e))]),
                _ => return Err("a Result needs `ok` or `error`".into()),
            },
            (_, _, v) => v,
        },
        Type::Distinct(_) => unreachable!("resolve removes distinct"),
    })
}
