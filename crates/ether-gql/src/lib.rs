//! GraphQL over the catalog.
//!
//! `schema` writes the GraphQL schema the catalog implies; nobody edits it by hand.
//! `compile` turns one GraphQL operation into a plan: the document is rewritten as an
//! EtherQL expression and compiled like any query, so its reads are batched and policy
//! checked by the same engine. A list of 50 products with `shop { name }` is one product
//! call and one shop call.
//!
//! What the schema contains:
//! - a record type is an object type; `Option[T]` is nullable, everything else is not;
//!   `Int64` is the scalar `Long` and a `distinct` ID is `ID`, both written as strings;
//! - a field `shopId: ShopId`, where `ShopId` is the key of an entity, also gives an edge
//!   `shop`; `skuIds: Seq[SkuId]` gives `skus`;
//! - `attach Product.stock = inventory.stock` gives `stock(...)` on the entity's record,
//!   with the resource's view fields as arguments;
//! - `Query` has one field per entity (`commerce_product(id: ...)`) and one per query;
//! - `Mutation` has one field per Execute resource (`inventory_reserve(...)`), with the
//!   fields of its argument record as arguments.
//!
//! An edge, an attached field or a root field whose backend call fails is `null`, with an
//! entry in `errors` naming its path; the rest of the response is still served.
//!
// ponytail: one operation per document. No fragments, directives,
// introspection, `__typename`, input objects or variable defaults: add them when a client
// needs one. A policy denial fails the whole operation instead of nulling one field.

mod document;
mod model;

use document::{Selection, Val};
use ether_catalog::decl::{Decls, Type};
use ether_catalog::ty::Ty;
use ether_core::Value;
use ether_ql::{Query, Resources};
use model::{Field, Kind, Root};
use serde_json::{json, Value as J};
use std::collections::BTreeMap;

pub use model::schema;

type R<T> = Result<T, String>;

/// How to turn the plan's result into the GraphQL response.
#[derive(Debug)]
enum Shape {
    /// `as_string`: Long and ID are written as strings.
    Leaf { as_string: bool },
    Object(Vec<(String, Shape)>),
    List(Box<Shape>),
    Nullable(Box<Shape>),
    /// The result of `attempt`: the value, or a failure that becomes `null` and an error.
    Attempt(Box<Shape>),
}

enum Input {
    /// The result of the mutation's command, filled in by `Mutation::ran`.
    Result,
    Variable(String),
    /// A literal written in the document.
    Constant(Value),
}

/// A compiled GraphQL operation.
pub struct Operation {
    pub name: Option<String>,
    pub query: Query,
    /// Where each of the plan's parameters comes from.
    inputs: Vec<Input>,
    shape: Shape,
    /// Set for a `mutation`: the command to run before the plan.
    pub mutation: Option<Mutation>,
}

/// The write of a `mutation` operation. The server runs `resource` once with
/// `argument(&args)`, puts the result in with `ran`, and then runs the plan, which only
/// selects from that result (and may follow its edges).
pub struct Mutation {
    /// The Execute resource.
    pub resource: String,
    /// Argument field -> index of the plan parameter that carries it.
    fields: Vec<(String, usize)>,
    result: usize,
}

impl Mutation {
    pub fn argument(&self, args: &[Value]) -> Value {
        Value::Record(self.fields.iter().map(|(name, i)| (name.clone(), args[*i].clone())).collect())
    }
    pub fn ran(&self, args: &mut [Value], result: Value) {
        args[self.result] = result;
    }
}

/// JSON to a value of type `ty`. A Long or an ID may arrive as a string.
fn input(j: &J, ty: &Ty) -> R<Value> {
    fn convert(j: &J, ty: &Ty) -> Value {
        match (j, ty) {
            (_, Ty::Id(_, base)) => convert(j, base),
            (J::Null, _) => Value::none(),
            (_, Ty::Opt(t)) => convert(j, t),
            (J::Array(items), Ty::Seq(t)) => Value::Seq(items.iter().map(|i| convert(i, t)).collect()),
            (J::String(s), Ty::Int) => s.parse().map_or_else(|_| Value::Str(s.clone()), Value::Int),
            (J::Bool(b), _) => Value::Bool(*b),
            (J::Number(n), _) => n.as_i64().map_or_else(|| Value::from(n.as_f64().unwrap_or(f64::NAN)), Value::Int),
            (J::String(s), _) => Value::Str(s.clone()),
            // Input objects are not supported; `coerce` reports the mismatch.
            (J::Array(items), _) => Value::Seq(items.iter().map(|i| convert(i, ty)).collect()),
            (J::Object(_), _) => Value::Record(BTreeMap::new()),
        }
    }
    ty.coerce(convert(j, ty))
}

impl Operation {
    /// The plan's arguments for these variables (`{"name": value}`).
    pub fn args(&self, variables: &J) -> R<Vec<Value>> {
        let args = self.inputs.iter().zip(&self.query.params).map(|(source, (_, ty))| match source {
            Input::Constant(v) => Ok(v.clone()),
            Input::Result => Ok(Value::none()),
            Input::Variable(name) => input(variables.get(name).unwrap_or(&J::Null), ty).map_err(|e| format!("variable ${name}: {e}")),
        });
        args.collect()
    }

    /// The `data` of the response and its `errors`.
    pub fn encode(&self, result: &Value) -> (J, Vec<J>) {
        fn go(v: &Value, shape: &Shape, path: &mut Vec<J>, errors: &mut Vec<J>) -> J {
            match (shape, v) {
                (_, Value::Opt(None)) => J::Null,
                (Shape::Attempt(inner), Value::Record(r)) => match (r.get("error"), r.get("ok")) {
                    (Some(e), _) => {
                        let message = if let Value::Str(s) = e { s.clone() } else { format!("{e:?}") };
                        errors.push(json!({"message": message, "path": path}));
                        J::Null
                    }
                    (None, Some(ok)) => go(ok, inner, path, errors),
                    (None, None) => J::Null,
                },
                (Shape::Nullable(inner), Value::Opt(Some(v))) => go(v, inner, path, errors),
                (Shape::Nullable(inner), v) => go(v, inner, path, errors),
                (_, Value::Opt(Some(v))) => go(v, shape, path, errors),
                (Shape::List(inner), Value::Seq(items)) => {
                    let each = |(i, v)| {
                        path.push(json!(i));
                        let out = go(v, inner, path, errors);
                        path.pop();
                        out
                    };
                    J::Array(items.iter().enumerate().map(each).collect())
                }
                (Shape::Object(fields), Value::Record(r)) => {
                    let mut out = serde_json::Map::new();
                    for (alias, shape) in fields {
                        path.push(json!(alias));
                        out.insert(alias.clone(), r.get(alias).map_or(J::Null, |v| go(v, shape, path, errors)));
                        path.pop();
                    }
                    J::Object(out)
                }
                (Shape::Leaf { as_string: true }, Value::Int(n)) => J::String(n.to_string()),
                (_, Value::Int(n)) => json!(n),
                (_, Value::Float(f)) => json!(f.0),
                (_, Value::Str(s)) => J::String(s.clone()),
                (_, Value::Bool(b)) => J::Bool(*b),
                _ => J::Null,
            }
        }
        let mut errors = Vec::new();
        (go(result, &self.shape, &mut Vec::new(), &mut errors), errors)
    }
}

/// Writes the EtherQL expression for a document, and collects its parameters.
struct Gen<'a> {
    decls: &'a Decls,
    /// Declared variables: name -> whether it may be null.
    variables: BTreeMap<String, bool>,
    /// EtherQL parameter name -> (type, source), in the order they are first used.
    params: Vec<(String, Type, Input)>,
    fresh: usize,
}

fn at(s: &Selection, e: String) -> String {
    if e.starts_with("line ") { e } else { format!("line {}: field {}: {e}", s.line, s.name) }
}

impl Gen<'_> {
    fn fresh(&mut self) -> String {
        self.fresh += 1;
        format!("gq_{}", self.fresh)
    }

    /// The EtherQL name that carries an argument of type `ty`.
    fn arg(&mut self, value: &Val, ty: &Type) -> R<String> {
        let optional = matches!(ty, Type::Name(n, _) if n == "Option");
        match value {
            Val::Variable(name) => {
                let nullable = *self.variables.get(name).ok_or_else(|| format!("variable ${name} is not declared"))?;
                if nullable && !optional {
                    return Err(format!("variable ${name} is used where a value is required; declare it with `!`"));
                }
                let param = format!("gqv_{name}");
                match self.params.iter().find(|(p, ..)| *p == param) {
                    Some((_, used, _)) if used != ty => {
                        return Err(format!("variable ${name} is used as {} and as {}", etherql_type(used), etherql_type(ty)));
                    }
                    Some(_) => {}
                    None => self.params.push((param.clone(), ty.clone(), Input::Variable(name.clone()))),
                }
                Ok(param)
            }
            Val::Literal(j) => {
                let value = input(j, &Ty::from_decl(self.decls, ty)?)?;
                let param = format!("gqc_{}", self.params.len());
                self.params.push((param.clone(), ty.clone(), Input::Constant(value)));
                Ok(param)
            }
        }
    }

    /// `expr` has type `ty`; select `s`'s subfields from it.
    fn value(&mut self, expr: String, ty: &Type, s: &Selection) -> R<(String, Shape)> {
        let leaf = |as_string: bool| if s.selections.is_empty() { Ok(Shape::Leaf { as_string }) } else { Err("has no subfields to select".to_string()) };
        Ok(match model::kind(self.decls, ty) {
            Kind::Scalar { as_string, .. } => (expr, leaf(as_string)?),
            Kind::Unsupported => return Err("has a type GraphQL cannot show".into()),
            Kind::Option(inner) => match model::kind(self.decls, inner) {
                Kind::Scalar { as_string, .. } => (expr, Shape::Nullable(Box::new(leaf(as_string)?))),
                _ => {
                    let v = self.fresh();
                    let (inner, shape) = self.value(v.clone(), inner, s)?;
                    (format!("({expr} match {{ case None => None case Some({v}) => Some({inner}) }})"), Shape::Nullable(Box::new(shape)))
                }
            },
            Kind::List(inner) => match model::kind(self.decls, inner) {
                Kind::Scalar { as_string, .. } => (expr, Shape::List(Box::new(leaf(as_string)?))),
                _ => {
                    let v = self.fresh();
                    let (inner, shape) = self.value(v.clone(), inner, s)?;
                    (format!("(for {{ {v} <- {expr} }} yield {inner})"), Shape::List(Box::new(shape)))
                }
            },
            Kind::Record { owner, fields } => {
                if s.selections.is_empty() {
                    return Err("is an object; select some of its fields".into());
                }
                let v = self.fresh();
                let (record, shape) = self.object(&v, &model::fields(self.decls, owner, fields), &s.selections)?;
                (format!("(let {v} = {expr} in {record})"), shape)
            }
        })
    }

    /// A record literal with the selected fields of the record `v`.
    fn object(&mut self, v: &str, fields: &[(String, Field)], selections: &[Selection]) -> R<(String, Shape)> {
        let (mut parts, mut shapes) = (Vec::new(), Vec::<(String, Shape)>::new());
        for s in selections {
            let field = fields.iter().find(|(name, _)| *name == s.name).map(|(_, f)| f);
            let field = field.ok_or_else(|| at(s, "no such field".into()))?;
            let (expr, shape) = match field {
                Field::Plain(ty) if s.args.is_empty() => self.value(format!("{v}.{}", s.name), ty, s),
                Field::Plain(_) => Err("takes no arguments".into()),
                Field::Edge { key, entity, list: false, optional: false } => self.read(&self.decls.entities[*entity].core, format!("{v}.{key}"), &s.args, s),
                Field::Edge { key, entity, list: false, optional: true } => {
                    let k = self.fresh();
                    self.read(&self.decls.entities[*entity].core, k.clone(), &s.args, s).map(|(read, shape)| {
                        (format!("({v}.{key} match {{ case None => None case Some({k}) => Some({read}) }})"), Shape::Nullable(Box::new(shape)))
                    })
                }
                Field::Edge { key, entity, list: true, .. } => {
                    let k = self.fresh();
                    self.read(&self.decls.entities[*entity].core, k.clone(), &s.args, s).map(|(read, shape)| (format!("(for {{ {k} <- {v}.{key} }} yield {read})"), Shape::List(Box::new(shape))))
                }
                Field::Attached { key, resource } => self.read(resource, format!("{v}.{key}"), &s.args, s),
            }
            .map_err(|e| at(s, e))?;
            let alias = s.alias.clone().unwrap_or_else(|| s.name.clone());
            if shapes.iter().any(|(a, _)| *a == alias) {
                return Err(at(s, format!("`{alias}` is selected twice; give one an alias")));
            }
            parts.push(format!("{alias} = {expr}"));
            shapes.push((alias, shape));
        }
        Ok((format!("{{ {} }}", parts.join(", ")), Shape::Object(shapes)))
    }

    /// One read of `resource` at `key`, with `args` as its view. A failed call is caught
    /// here, so it only costs this field.
    fn read(&mut self, resource: &str, key: String, args: &[(String, Val)], s: &Selection) -> R<(String, Shape)> {
        let decls = self.decls;
        let decl = &decls.resources[resource];
        let view_fields = decls.record_fields(&decl.types[1]);
        let mut view = Vec::new();
        for (name, value) in args {
            let field = view_fields.iter().find(|f| f.name == *name).ok_or_else(|| format!("no argument `{name}`"))?;
            view.push(format!("{name} = {}", self.arg(value, &field.ty)?));
        }
        let view = if view.is_empty() { String::new() } else { format!(", {{ {} }}", view.join(", ")) };
        let v = self.fresh();
        let (inner, shape) = self.value(v.clone(), &decl.types[2], s)?;
        let expr = format!("attempt({resource}.fetch({key}{view}) match {{ case None => None case Some({v}) => Some({inner}) }})");
        Ok((expr, Shape::Attempt(Box::new(Shape::Nullable(Box::new(shape))))))
    }

    /// The single field of a mutation: a command, and a selection from its result.
    fn command(&mut self, s: &Selection) -> R<(String, Shape, Mutation)> {
        let decls = self.decls;
        let commands = model::commands(decls);
        let resource = *commands.get(&s.name).ok_or("no such field on Mutation")?;
        let decl = &decls.resources[resource];
        let declared = decls.record_fields(&decl.types[0]);
        if let Some((name, _)) = s.args.iter().find(|(name, _)| !declared.iter().any(|f| f.name == *name)) {
            return Err(format!("no argument `{name}`"));
        }
        let mut fields = Vec::new();
        for f in declared {
            match s.args.iter().find(|(name, _)| *name == f.name) {
                Some((_, value)) => {
                    let param = self.arg(value, &f.ty)?;
                    fields.push((f.name.clone(), self.params.iter().position(|(p, ..)| *p == param).unwrap()));
                }
                None if matches!(&f.ty, Type::Name(n, _) if n == "Option") => {}
                None => return Err(format!("needs the argument `{}`", f.name)),
            }
        }
        let (expr, shape) = self.value("gq_result".into(), &decl.types[1], s)?;
        self.params.push(("gq_result".into(), decl.types[1].clone(), Input::Result));
        Ok((expr, shape, Mutation { resource: resource.to_string(), fields, result: self.params.len() - 1 }))
    }

    fn root(&mut self, roots: &BTreeMap<String, Root>, s: &Selection) -> R<(String, Shape)> {
        let decls = self.decls;
        match roots.get(&s.name).ok_or("no such field on Query")? {
            Root::Entity(entity) => {
                let e = &decls.entities[*entity];
                let id = s.args.iter().find(|(name, _)| name == "id").ok_or("needs the argument `id`")?;
                let key = self.arg(&id.1, &e.key)?;
                let rest: Vec<_> = s.args.iter().filter(|(name, _)| name != "id").cloned().collect();
                self.read(&e.core, key, &rest, s)
            }
            Root::Query(query) => {
                let q = &decls.queries[*query];
                if let Some((name, _)) = s.args.iter().find(|(name, _)| !q.params.iter().any(|(p, _)| p == name)) {
                    return Err(format!("no argument `{name}`"));
                }
                let mut args = Vec::new();
                for (p, ty) in &q.params {
                    match s.args.iter().find(|(name, _)| name == p) {
                        Some((_, value)) => args.push(self.arg(value, ty)?),
                        None if matches!(ty, Type::Name(n, _) if n == "Option") => args.push("None".into()),
                        None => return Err(format!("needs the argument `{p}`")),
                    }
                }
                let (expr, shape) = self.value(format!("{query}({})", args.join(", ")), &q.result, s)?;
                Ok((format!("attempt({expr})"), Shape::Attempt(Box::new(shape))))
            }
        }
    }
}

/// A type as EtherQL writes it.
fn etherql_type(t: &Type) -> String {
    match t {
        Type::Name(n, args) if args.is_empty() => n.clone(),
        Type::Name(n, args) => format!("{n}[{}]", args.iter().map(etherql_type).collect::<Vec<_>>().join(", ")),
        Type::Record(fields) => format!("{{ {} }}", fields.iter().map(|f| format!("{}: {}", f.name, etherql_type(&f.ty))).collect::<Vec<_>>().join(", ")),
        Type::Distinct(base) => etherql_type(base),
    }
}

/// Check a GraphQL document against the catalog and compile its operation.
pub fn compile(decls: &Decls, resources: &Resources, source: &str) -> R<Operation> {
    let doc = document::parse(source)?;
    let roots = model::roots(decls)?;
    let mut gen = Gen { decls, variables: doc.variables.iter().cloned().collect(), params: vec![], fresh: 0 };
    let (mut parts, mut shapes) = (Vec::new(), Vec::<(String, Shape)>::new());
    let mut mutation = None;
    // ponytail: one command per mutation. GraphQL allows several, run in order; add that
    // when a client needs it and someone has decided what a failure half way means.
    if doc.mutation && doc.selections.len() != 1 {
        return Err("line 1: a mutation runs exactly one command: select one field".into());
    }
    for s in &doc.selections {
        let (expr, shape) = if doc.mutation {
            let (expr, shape, command) = gen.command(s).map_err(|e| at(s, e))?;
            mutation = Some(command);
            (expr, shape)
        } else {
            gen.root(&roots, s).map_err(|e| at(s, e))?
        };
        let alias = s.alias.clone().unwrap_or_else(|| s.name.clone());
        if shapes.iter().any(|(a, _)| *a == alias) {
            return Err(at(s, format!("`{alias}` is selected twice; give one an alias")));
        }
        parts.push(format!("{alias} = {expr}"));
        shapes.push((alias, shape));
    }
    if let Some((unused, _)) = doc.variables.iter().find(|(name, _)| !gen.params.iter().any(|(p, ..)| *p == format!("gqv_{name}"))) {
        return Err(format!("variable ${unused} is declared but never used"));
    }
    let params = gen.params.iter().map(|(name, ty, _)| Ok((name.clone(), Ty::from_decl(decls, ty)?))).collect::<R<Vec<_>>>()?;
    let source = format!("{{ {} }}", parts.join(", "));
    // The expression is generated from a checked schema, so an error here is a bug in
    // this file; show the generated code with it.
    let query = ether_ql::compile_expr(decls, resources, params, &source).map_err(|e| format!("internal error compiling the operation: {e}\n{source}"))?;
    Ok(Operation { name: doc.name, query, inputs: gen.params.into_iter().map(|(_, _, source)| source).collect(), shape: Shape::Object(shapes), mutation })
}
