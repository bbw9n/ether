//! Thrift and proto files. Both are printed from one lowered form of a namespace.

use crate::{split, Numbers, R};
use ether_catalog::decl::{Decls, Field, Operation, Type};
use std::collections::BTreeSet;
use std::fmt::Write;

/// A type as an IDL can say it. Names are namespace-qualified.
#[derive(Clone, PartialEq)]
enum T {
    Int,
    Float,
    Str,
    Bool,
    List(Box<T>),
    /// A `distinct` type: a typedef in Thrift, its base type in proto.
    Id(String, Box<T>),
    Msg(String),
}

struct Msg {
    name: String,
    /// (name, type, optional), numbered from 1 in this order.
    fields: Vec<(String, T, bool)>,
}

struct Lower<'a> {
    decls: &'a Decls,
    ns: &'a str,
    /// Whether the IDL can say "list of lists" and "optional list" directly.
    nested_lists: bool,
    imports: BTreeSet<String>,
    ids: Vec<(String, T)>,
    /// In dependency order: a message comes after the messages its fields use.
    msgs: Vec<Msg>,
    /// (query, request message, response message)
    methods: Vec<(String, String, String)>,
    /// The same for Execute resources.
    commands: Vec<(String, String, String)>,
    declared: BTreeSet<String>,
}

fn cap(s: &str) -> String {
    s.chars().take(1).flat_map(char::to_uppercase).chain(s.chars().skip(1)).collect()
}

/// A name inside a namespace. Declarations before any `namespace` statement have none.
fn qualify(ns: &str, name: &str) -> String {
    if ns.is_empty() { name.to_string() } else { format!("{ns}.{name}") }
}

impl<'a> Lower<'a> {
    fn run(decls: &'a Decls, ns: &'a str, nested_lists: bool) -> R<Lower<'a>> {
        let mut l = Lower { decls, ns, nested_lists, imports: BTreeSet::new(), ids: vec![], msgs: vec![], methods: vec![], commands: vec![], declared: BTreeSet::new() };
        for name in decls.types.keys().filter(|n| split(n).0 == ns) {
            l.value(&Type::Name(name.clone(), vec![]), split(name).1)?;
        }
        for (name, q) in decls.queries.iter().filter(|(_, q)| q.namespace == ns) {
            let at = |e: String| format!("query {name}: {e}");
            let local = cap(split(name).1);
            let mut fields = Vec::new();
            for (p, t) in &q.params {
                let (t, optional) = l.field(t, &format!("{local}{}", cap(p))).map_err(at)?;
                fields.push((p.clone(), t, optional));
            }
            l.message(format!("{local}Request"), fields).map_err(at)?;
            let (t, optional) = l.field(&q.result, &format!("{local}Data")).map_err(at)?;
            l.message(format!("{local}Response"), vec![("data".into(), t, optional)]).map_err(at)?;
            l.methods.push((split(name).1.to_string(), format!("{local}Request"), format!("{local}Response")));
        }
        // A command's request message has the fields of its argument record.
        for (name, r) in decls.resources.iter().filter(|(name, r)| r.op == Operation::Execute && split(name).0 == ns) {
            let at = |e: String| format!("resource {name}: {e}");
            let local = cap(split(name).1);
            let fields = l.fields(decls.record_fields(&r.types[0]), &local).map_err(at)?;
            l.message(format!("{local}Request"), fields).map_err(at)?;
            let (t, optional) = l.field(&r.types[1], &format!("{local}Data")).map_err(at)?;
            l.message(format!("{local}Response"), vec![("data".into(), t, optional)]).map_err(at)?;
            l.commands.push((split(name).1.to_string(), format!("{local}Request"), format!("{local}Response")));
        }
        Ok(l)
    }

    /// Add a message to this namespace. The same name with the same fields is the same message.
    fn message(&mut self, name: String, fields: Vec<(String, T, bool)>) -> R<T> {
        match self.msgs.iter().find(|m| m.name == name) {
            Some(m) if m.fields == fields => {}
            Some(_) => return Err(format!("two different generated types would be named {name}; rename one of the declared types")),
            None if self.decls.types.contains_key(&qualify(self.ns, &name)) && !self.declared.contains(&qualify(self.ns, &name)) => {
                return Err(format!("a generated type would be named {name}, which is also a declared type; rename the declared type"));
            }
            None => self.msgs.push(Msg { name: name.clone(), fields }),
        }
        Ok(T::Msg(qualify(self.ns, &name)))
    }

    /// A name for a type, for building the names of wrapper messages.
    fn name_of(&self, t: &T) -> String {
        match t {
            T::Int => "Int64".into(),
            T::Float => "Float64".into(),
            T::Str => "String".into(),
            T::Bool => "Bool".into(),
            T::List(e) => self.name_of(e) + "List",
            T::Id(n, _) | T::Msg(n) => match split(n) {
                (ns, local) if ns == self.ns => local.to_string(),
                (ns, local) => ns.split('.').map(cap).collect::<String>() + local,
            },
        }
    }

    /// The type of a field or parameter: `Option` at this level becomes an optional field.
    fn field(&mut self, t: &Type, hint: &str) -> R<(T, bool)> {
        let Type::Name(n, args) = t else { return Ok((self.value(t, hint)?, false)) };
        let [inner] = args.as_slice() else { return Ok((self.value(t, hint)?, false)) };
        if n != "Option" {
            return Ok((self.value(t, hint)?, false));
        }
        let mut v = self.value(inner, hint)?;
        if matches!(v, T::List(_)) && !self.nested_lists {
            v = self.message(self.name_of(&v), vec![("items".into(), v, false)])?;
        }
        Ok((v, true))
    }

    fn fields(&mut self, fields: &[Field], hint: &str) -> R<Vec<(String, T, bool)>> {
        let mut out = Vec::new();
        for f in fields {
            let (t, optional) = self.field(&f.ty, &format!("{hint}{}", cap(&f.name)))?;
            out.push((f.name.clone(), t, optional));
        }
        Ok(out)
    }

    /// A type anywhere else. What an IDL cannot say in place gets a wrapper message.
    fn value(&mut self, t: &Type, hint: &str) -> R<T> {
        let (n, args) = match t {
            Type::Record(fields) => {
                let fields = self.fields(fields, hint)?;
                return self.message(hint.to_string(), fields);
            }
            Type::Distinct(_) => return Err("`distinct` is only allowed in a type declaration".into()),
            Type::Name(n, args) => (n.as_str(), args.as_slice()),
        };
        Ok(match (n, args) {
            ("Int64", []) => T::Int,
            ("Float64", []) => T::Float,
            ("String", []) => T::Str,
            ("Bool", []) => T::Bool,
            ("Unit", []) => self.message("Unit".into(), vec![])?,
            ("Seq", [e]) => {
                let mut e = self.value(e, hint)?;
                if matches!(e, T::List(_)) && !self.nested_lists {
                    e = self.message(self.name_of(&e), vec![("items".into(), e, false)])?;
                }
                T::List(Box::new(e))
            }
            // An Option that is not a field of its own, such as an element of a Seq.
            ("Option", [_]) => {
                let (v, _) = self.field(t, hint)?;
                self.message(format!("Optional{}", self.name_of(&v)), vec![("value".into(), v, true)])?
            }
            ("Result", [ok]) => {
                let (mut v, _) = self.field(ok, hint)?;
                if matches!(v, T::List(_)) && !self.nested_lists {
                    v = self.message(self.name_of(&v), vec![("items".into(), v, false)])?;
                }
                self.message(format!("{}Result", self.name_of(&v)), vec![("ok".into(), v, true), ("error".into(), T::Str, true)])?
            }
            _ => {
                let (ns, local) = split(n);
                let own = ns == self.ns;
                match self.decls.types.get(n) {
                    None => return Err(format!("unknown type {n}")),
                    // An alias for something that is not a record is written out in place.
                    Some(alias @ Type::Name(..)) => return self.value(alias, local),
                    Some(_) if !own => {
                        self.imports.insert(ns.to_string());
                    }
                    Some(_) => {}
                }
                match &self.decls.types[n] {
                    Type::Distinct(base) => {
                        let base = self.value(base, local)?;
                        if own && self.declared.insert(n.to_string()) {
                            self.ids.push((local.to_string(), base.clone()));
                        }
                        T::Id(n.to_string(), Box::new(base))
                    }
                    Type::Record(fields) => {
                        if own && self.declared.insert(n.to_string()) {
                            let fields = self.fields(fields, local)?;
                            self.message(local.to_string(), fields)?;
                        }
                        T::Msg(n.to_string())
                    }
                    Type::Name(..) => unreachable!(),
                }
            }
        })
    }
}

/// Field numbers for every message of the catalog, in both IDLs. A field that has a
/// number in `previous` keeps it; a new field gets the next number after every number its
/// message has ever used, so a removed field's number is not handed out again.
// ponytail: does not skip 19000-19999, which protobuf reserves. Nobody has 19000 fields.
pub fn assign(decls: &Decls, previous: &Numbers) -> R<Numbers> {
    let mut numbers = previous.clone();
    for ns in crate::namespaces(decls) {
        for nested_lists in [true, false] {
            let l = Lower::run(decls, &ns, nested_lists).map_err(|e| format!("namespace {ns}: {e}"))?;
            for m in &l.msgs {
                let fields = numbers.entry(qualify(&ns, &m.name)).or_default();
                for (name, _, _) in &m.fields {
                    if !fields.contains_key(name) {
                        let next = fields.values().max().map_or(1, |n| n + 1);
                        fields.insert(name.clone(), next);
                    }
                }
            }
        }
    }
    Ok(numbers)
}

fn number(numbers: &Numbers, ns: &str, msg: &str, field: &str) -> R<u32> {
    let found = numbers.get(&qualify(ns, msg)).and_then(|m| m.get(field));
    found.copied().ok_or_else(|| format!("no field number for {}.{field}; numbers must come from `assign`", qualify(ns, msg)))
}

/// The (gRPC path, request message, response message) of a query, as `proto` writes them.
pub fn rpc(query: &str) -> (String, String, String) {
    let (ns, local) = split(query);
    let name = cap(local);
    (format!("/{}/{name}", qualify(ns, &service_name(ns))), qualify(ns, &format!("{name}Request")), qualify(ns, &format!("{name}Response")))
}

/// The same for an Execute resource: commands are a service of their own.
pub fn command_rpc(resource: &str) -> (String, String, String) {
    let (ns, local) = split(resource);
    let (name, service) = (cap(local), service_name(ns).replace("Queries", "Commands"));
    (format!("/{}/{name}", qualify(ns, &service)), qualify(ns, &format!("{name}Request")), qualify(ns, &format!("{name}Response")))
}

pub(crate) fn file_stem(ns: &str) -> String {
    if ns.is_empty() { "default".into() } else { ns.replace('.', "_") }
}

fn service_name(ns: &str) -> String {
    cap(ns.rsplit('.').next().unwrap()) + "Queries"
}

/// The Thrift file for one namespace.
pub fn thrift(decls: &Decls, ns: &str, numbers: &Numbers) -> R<String> {
    let l = Lower::run(decls, ns, true).map_err(|e| format!("namespace {ns}: {e}"))?;
    fn ty(t: &T, own: &str) -> String {
        match t {
            T::Int => "i64".into(),
            T::Float => "double".into(),
            T::Str => "string".into(),
            T::Bool => "bool".into(),
            T::List(e) => format!("list<{}>", ty(e, own)),
            T::Id(n, _) | T::Msg(n) => match split(n) {
                (ns, local) if ns == own => local.to_string(),
                (ns, local) => format!("{}.{local}", file_stem(ns)),
            },
        }
    }
    let mut s = format!("// Generated by Ether from the `{ns}` namespace of the catalog. Do not edit.\n\nnamespace * ether{}{ns}\n\n", if ns.is_empty() { "" } else { "." });
    for import in &l.imports {
        writeln!(s, "include \"{}.thrift\"", file_stem(import)).unwrap();
    }
    for (name, base) in &l.ids {
        writeln!(s, "typedef {} {name}", ty(base, ns)).unwrap();
    }
    for m in &l.msgs {
        writeln!(s, "\nstruct {} {{", m.name).unwrap();
        for (name, t, optional) in &m.fields {
            writeln!(s, "  {}: {}{} {name},", number(numbers, ns, &m.name, name)?, if *optional { "optional " } else { "" }, ty(t, ns)).unwrap();
        }
        s += "}\n";
    }
    if !l.methods.is_empty() || !l.commands.is_empty() {
        // `kind` is one of etherd's error kinds: NotFound, Denied, Transport, Limit, Deadline, ...
        s += "\nexception EtherError {\n  1: string kind,\n  2: string message,\n}\n";
    }
    for (service, methods) in [(service_name(ns), &l.methods), (service_name(ns).replace("Queries", "Commands"), &l.commands)] {
        if methods.is_empty() {
            continue;
        }
        writeln!(s, "\nservice {service} {{").unwrap();
        for (name, request, response) in methods {
            writeln!(s, "  {response} {name}(1: {request} request) throws (1: EtherError error),").unwrap();
        }
        s += "}\n";
    }
    Ok(s)
}

/// The proto3 file for one namespace. Errors are gRPC statuses.
pub fn proto(decls: &Decls, ns: &str, numbers: &Numbers) -> R<String> {
    let l = Lower::run(decls, ns, false).map_err(|e| format!("namespace {ns}: {e}"))?;
    fn ty(t: &T, own: &str) -> String {
        match t {
            T::Int => "int64".into(),
            T::Float => "double".into(),
            T::Str => "string".into(),
            T::Bool => "bool".into(),
            T::List(e) => format!("repeated {}", ty(e, own)),
            T::Id(_, base) => ty(base, own),
            T::Msg(n) => match split(n) {
                (ns, local) if ns == own => local.to_string(),
                _ => format!(".{n}"),
            },
        }
    }
    let mut s = format!("// Generated by Ether from the `{ns}` namespace of the catalog. Do not edit.\n\nsyntax = \"proto3\";\n");
    if !ns.is_empty() {
        write!(s, "\npackage {ns};\n").unwrap();
    }
    if !l.imports.is_empty() {
        s += "\n";
    }
    for import in &l.imports {
        writeln!(s, "import \"{}.proto\";", file_stem(import)).unwrap();
    }
    for m in &l.msgs {
        writeln!(s, "\nmessage {} {{", m.name).unwrap();
        for (name, t, optional) in &m.fields {
            let id = match t {
                T::Id(n, _) => format!(" // {}", split(n).1),
                _ => String::new(),
            };
            writeln!(s, "  {}{} {name} = {};{id}", if *optional { "optional " } else { "" }, ty(t, ns), number(numbers, ns, &m.name, name)?).unwrap();
        }
        s += "}\n";
    }
    for (service, methods) in [(service_name(ns), &l.methods), (service_name(ns).replace("Queries", "Commands"), &l.commands)] {
        if methods.is_empty() {
            continue;
        }
        writeln!(s, "\nservice {service} {{").unwrap();
        for (name, request, response) in methods {
            writeln!(s, "  rpc {}({request}) returns ({response});", cap(name)).unwrap();
        }
        s += "}\n";
    }
    Ok(s)
}
