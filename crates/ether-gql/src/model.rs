//! How the catalog looks as a GraphQL schema. The compiler and the schema printer both
//! read it from here, so they cannot disagree.

use ether_catalog::decl::{Decls, Field as RecordField, Operation, Type};
use ether_core::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;

type R<T> = Result<T, String>;

pub enum Kind<'a> {
    Scalar { name: &'static str, as_string: bool },
    Option(&'a Type),
    List(&'a Type),
    /// `owner` is the declared name of the record type, if it has one.
    Record { owner: Option<&'a str>, fields: &'a [RecordField] },
    /// Unit and Result have no GraphQL form; a field of such a type is left out.
    Unsupported,
}

pub fn kind<'a>(decls: &'a Decls, t: &'a Type) -> Kind<'a> {
    let scalar = |name, as_string| Kind::Scalar { name, as_string };
    match t {
        Type::Record(fields) => Kind::Record { owner: None, fields },
        Type::Distinct(_) => scalar("ID", true),
        Type::Name(n, args) => match (n.as_str(), args.as_slice()) {
            ("Int64", []) => scalar("Long", true),
            ("Float64", []) => scalar("Float", false),
            ("String", []) => scalar("String", false),
            ("Bool", []) => scalar("Boolean", false),
            ("Option", [inner]) => Kind::Option(inner),
            ("Seq", [inner]) => Kind::List(inner),
            _ => match decls.types.get(n) {
                Some(Type::Record(fields)) => Kind::Record { owner: Some(n), fields },
                Some(Type::Distinct(_)) => scalar("ID", true),
                Some(alias @ Type::Name(..)) => kind(decls, alias),
                None => Kind::Unsupported,
            },
        },
    }
}

pub enum Field<'a> {
    Plain(&'a Type),
    /// `shop` next to `shopId`: the entity whose key the field `key` holds.
    Edge { key: &'a str, entity: &'a str, list: bool, optional: bool },
    /// `attach Entity.field = resource`, read at the record's field `key`.
    Attached { key: &'a str, resource: &'a str },
}

/// The entity keyed by exactly this type.
fn entity_keyed_by<'a>(decls: &'a Decls, t: &Type) -> Option<&'a str> {
    decls.entities.iter().find(|(_, e)| e.key == *t).map(|(name, _)| name.as_str())
}

/// The GraphQL fields of a record: its own, then edges, then attached fields.
pub fn fields<'a>(decls: &'a Decls, owner: Option<&str>, record: &'a [RecordField]) -> Vec<(String, Field<'a>)> {
    fields_of(decls, owner, record)
}

fn fields_of<'a>(decls: &'a Decls, owner: Option<&str>, record: &'a [RecordField]) -> Vec<(String, Field<'a>)> {
    let mut out: Vec<(String, Field)> = record.iter().filter(|f| !matches!(kind(decls, &f.ty), Kind::Unsupported)).map(|f| (f.name.clone(), Field::Plain(&f.ty))).collect();
    let add = |out: &mut Vec<(String, Field<'a>)>, name: String, field| {
        if !name.is_empty() && !out.iter().any(|(n, _)| *n == name) {
            out.push((name, field));
        }
    };
    for f in record {
        let (inner, optional) = match &f.ty {
            Type::Name(n, args) if n == "Option" && args.len() == 1 => (&args[0], true),
            t => (t, false),
        };
        let (key_type, list, suffix) = match inner {
            Type::Name(n, args) if n == "Seq" && args.len() == 1 => (&args[0], true, "Ids"),
            t => (t, false, "Id"),
        };
        let (Some(entity), Some(stem)) = (entity_keyed_by(decls, key_type), f.name.strip_suffix(suffix)) else { continue };
        // An optional list of IDs gets no edge; nothing in the catalog needs one yet.
        if !(list && optional) {
            add(&mut out, if list { format!("{stem}s") } else { stem.to_string() }, Field::Edge { key: &f.name, entity, list, optional });
        }
    }
    // Attached fields belong to the record an entity's core resource returns.
    for e in decls.entities.values() {
        let core_value = &decls.resources[&e.core].types[2];
        let key = record.iter().find(|f| f.ty == e.key);
        if let (true, Some(key)) = (owner.is_some_and(|o| *core_value == Type::Name(o.to_string(), vec![])), key) {
            for (name, resource) in &e.attached {
                add(&mut out, name.clone(), Field::Attached { key: &key.name, resource });
            }
        }
    }
    out
}

pub enum Root<'a> {
    Entity(&'a str),
    Query(&'a str),
}

fn lower_first(s: &str) -> String {
    s.chars().take(1).flat_map(char::to_lowercase).chain(s.chars().skip(1)).collect()
}

/// The fields of `Query`: `commerce_product` for the entity `commerce.Product`,
/// `commerce_feed` for the query `commerce.feed`. The namespace is always part of the
/// name, so adding a namespace never renames a field.
pub fn roots(decls: &Decls) -> R<BTreeMap<String, Root<'_>>> {
    let field = |qualified: &str| {
        let (ns, local) = qualified.rsplit_once('.').unwrap_or(("", qualified));
        format!("{}{}{}", ns.replace('.', "_"), if ns.is_empty() { "" } else { "_" }, lower_first(local))
    };
    let mut out = BTreeMap::new();
    for name in decls.entities.keys() {
        out.insert(field(name), Root::Entity(name.as_str()));
    }
    for name in decls.queries.keys() {
        if out.insert(field(name), Root::Query(name.as_str())).is_some() {
            return Err(format!("the query {name} and an entity would both be the GraphQL field {}; rename one", field(name)));
        }
    }
    Ok(out)
}

/// The fields of `Mutation`: `inventory_reserve` for the Execute resource `inventory.reserve`.
pub fn commands(decls: &Decls) -> BTreeMap<String, &str> {
    let execute = decls.resources.iter().filter(|(_, r)| r.op == Operation::Execute);
    execute.map(|(name, _)| (name.replace('.', "_"), name.as_str())).collect()
}

/// `commerce.Product` -> `CommerceProduct`
fn type_name(qualified: &str) -> String {
    qualified.split('.').map(|s| s.chars().take(1).flat_map(char::to_uppercase).chain(s.chars().skip(1)).collect::<String>()).collect()
}

struct Printer<'a> {
    decls: &'a Decls,
    types: BTreeMap<String, String>,
    started: BTreeSet<String>,
}

impl<'a> Printer<'a> {
    /// The GraphQL type of `t`, declaring object types on the way. `hint` names a record
    /// that has no declared name. `non_null` is false directly under an Option.
    fn output(&mut self, t: &'a Type, hint: &str, non_null: bool) -> Option<String> {
        let bang = if non_null { "!" } else { "" };
        Some(match kind(self.decls, t) {
            Kind::Unsupported => return None,
            Kind::Scalar { name, .. } => format!("{name}{bang}"),
            Kind::Option(inner) => self.output(inner, hint, false)?,
            Kind::List(inner) => format!("[{}]{bang}", self.output(inner, hint, true)?),
            Kind::Record { owner, fields } => {
                let name = owner.map_or_else(|| hint.to_string(), type_name);
                if self.started.insert(name.clone()) {
                    let mut body = String::new();
                    for (field, f) in fields_of(self.decls, owner, fields) {
                        let hint = format!("{name}{}", type_name(&field));
                        let line = match f {
                            Field::Plain(t) => self.output(t, &hint, true).map(|t| format!("{field}: {t}")),
                            Field::Edge { entity, list, .. } => self.read(&self.decls.entities[entity].core, &hint, &[]).map(|(args, t)| if list { format!("{field}{args}: [{t}]!") } else { format!("{field}{args}: {t}") }),
                            Field::Attached { resource, .. } => self.read(resource, &hint, &[]).map(|(args, t)| format!("{field}{args}: {t}")),
                        };
                        if let Some(line) = line {
                            writeln!(body, "  {line}").unwrap();
                        }
                    }
                    self.types.insert(name.clone(), body);
                }
                format!("{name}{bang}")
            }
        })
    }

    /// The type of an argument: scalars, IDs and lists of them.
    fn input(&self, t: &Type, non_null: bool) -> Option<String> {
        let bang = if non_null { "!" } else { "" };
        Some(match kind(self.decls, t) {
            Kind::Scalar { name, .. } => format!("{name}{bang}"),
            Kind::Option(inner) => self.input(inner, false)?,
            Kind::List(inner) => format!("[{}]{bang}", self.input(inner, true)?),
            Kind::Record { .. } | Kind::Unsupported => return None,
        })
    }

    /// A read of `resource` as a field: its arguments (after `first`, from its view) and
    /// its nullable value type.
    fn read(&mut self, resource: &'a str, hint: &str, first: &[String]) -> Option<(String, String)> {
        let decl = &self.decls.resources[resource];
        let mut args = first.to_vec();
        for f in self.decls.record_fields(&decl.types[1]) {
            let default = match &f.default {
                Some(Value::Str(s)) => format!(" = {s:?}"),
                Some(Value::Int(n)) => format!(" = {n}"),
                Some(Value::Bool(b)) => format!(" = {b}"),
                _ => String::new(),
            };
            args.push(format!("{}: {}{default}", f.name, self.input(&f.ty, true)?));
        }
        let args = if args.is_empty() { String::new() } else { format!("({})", args.join(", ")) };
        Some((args, self.output(&decl.types[2], hint, false)?))
    }
}

/// The GraphQL schema of the catalog, in schema definition language.
pub fn schema(decls: &Decls) -> R<String> {
    let mut p = Printer { decls, types: BTreeMap::new(), started: BTreeSet::new() };
    let mut query = String::new();
    for (field, root) in roots(decls)? {
        let hint = type_name(&field.replace('_', "."));
        let line = match root {
            Root::Entity(entity) => {
                let e = &decls.entities[entity];
                p.input(&e.key, true).and_then(|id| p.read(&e.core, &hint, &[format!("id: {id}")]))
            }
            Root::Query(name) => {
                let q = &decls.queries[name];
                let args: Option<Vec<String>> = q.params.iter().map(|(param, t)| Some(format!("{param}: {}", p.input(t, true)?))).collect();
                let args = args.map(|a| if a.is_empty() { String::new() } else { format!("({})", a.join(", ")) });
                // A root field is null when its query fails.
                args.and_then(|args| Some((args, p.output(&q.result, &hint, false)?)))
            }
        };
        match line {
            Some((args, t)) => writeln!(query, "  {field}{args}: {t}").unwrap(),
            // Record-typed parameters, Unit and Result have no GraphQL form.
            None => writeln!(query, "  # {field}: left out, its types have no GraphQL form").unwrap(),
        }
    }
    let mut out = String::from("# Generated by Ether from the catalog. Do not edit.\n\n\"A 64-bit integer, written as a string.\"\nscalar Long\n");
    // One field per write; its arguments are the fields of the command's argument record.
    let mut mutation = String::new();
    for (field, resource) in commands(decls) {
        let r = &decls.resources[resource];
        let args: Option<Vec<String>> = decls.record_fields(&r.types[0]).iter().map(|f| Some(format!("{}: {}", f.name, p.input(&f.ty, true)?))).collect();
        let hint = type_name(resource);
        match args.and_then(|args| Some((args, p.output(&r.types[1], &hint, true)?))) {
            Some((args, t)) if !args.is_empty() => writeln!(mutation, "  {field}({}): {t}", args.join(", ")).unwrap(),
            _ => writeln!(mutation, "  # {field}: left out, its types have no GraphQL form").unwrap(),
        }
    }
    for (name, body) in &p.types {
        write!(out, "\ntype {name} {{\n{body}}}\n").unwrap();
    }
    write!(out, "\ntype Query {{\n{query}}}\n").unwrap();
    if !mutation.is_empty() {
        write!(out, "\ntype Mutation {{\n{mutation}}}\n").unwrap();
    }
    Ok(out)
}
