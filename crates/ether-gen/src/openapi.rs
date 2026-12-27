//! OpenAPI 3.1 for the HTTP interface etherd serves.

use ether_catalog::decl::{Decls, Field, Operation, Type};
use serde_json::{json, Map, Value as J};

fn schema(t: &Type) -> J {
    match t {
        Type::Distinct(base) => schema(base),
        Type::Record(fields) => object(fields.iter().map(|f| (f.name.as_str(), &f.ty, f.default.is_some()))),
        Type::Name(n, args) => match (n.as_str(), args.as_slice()) {
            // ponytail: Int64 is a JSON number, exact only up to 2^53 in JavaScript clients.
            ("Int64", []) => json!({"type": "integer", "format": "int64"}),
            ("Float64", []) => json!({"type": "number", "format": "double"}),
            ("String", []) => json!({"type": "string"}),
            ("Bool", []) => json!({"type": "boolean"}),
            ("Unit", []) => json!({"type": "null"}),
            ("Option", [t]) => json!({"anyOf": [schema(t), {"type": "null"}]}),
            ("Seq", [t]) => json!({"type": "array", "items": schema(t)}),
            ("Result", [t]) => json!({"oneOf": [
                {"type": "object", "properties": {"ok": schema(t)}, "required": ["ok"]},
                {"type": "object", "properties": {"error": {"type": "string"}}, "required": ["error"]},
            ]}),
            _ => json!({"$ref": format!("#/components/schemas/{n}")}),
        },
    }
}

/// An object schema. A field may be left out if it is an Option or has a default.
fn object<'a>(fields: impl Iterator<Item = (&'a str, &'a Type, bool)>) -> J {
    let (mut properties, mut required) = (Map::new(), Vec::new());
    for (name, t, has_default) in fields {
        properties.insert(name.to_string(), schema(t));
        if !has_default && !matches!(t, Type::Name(n, _) if n == "Option") {
            required.push(name);
        }
    }
    json!({"type": "object", "properties": properties, "required": required})
}

fn operation(id: &str, summary: &str, request: J, data: J) -> J {
    let body = |schema: J| json!({"application/json": {"schema": schema}});
    json!({"post": {
        "operationId": id,
        "summary": summary,
        "parameters": [{"$ref": "#/components/parameters/caller"}],
        "requestBody": {"required": true, "content": body(request)},
        "responses": {
            "200": {"description": "Result", "content": body(json!({
                "type": "object",
                "properties": {"data": data, "stats": {"$ref": "#/components/schemas/ether.Stats"}},
                "required": ["data", "stats"],
            }))},
            "default": {"description": "Failure: 400 bad arguments, 401 no caller, 403 denied by policy, 404 not found, 502 backend failure, 504 deadline", "content": body(json!({"$ref": "#/components/schemas/ether.Error"}))},
        },
    }})
}

pub fn openapi(decls: &Decls) -> J {
    let mut schemas: Map<String, J> = decls.types.iter().map(|(name, t)| (name.clone(), schema(t))).collect();
    let count = json!({"type": "integer"});
    schemas.insert("ether.Stats".into(), json!({"type": "object", "properties": {"reads": count, "keys": count, "rpcs": count}}));
    schemas.insert(
        "ether.Error".into(),
        json!({"type": "object", "required": ["error"], "properties": {"error": {"type": "object", "required": ["kind", "message"], "properties": {"kind": {"type": "string"}, "message": {"type": "string"}}}}}),
    );

    let mut paths = Map::new();
    for (name, q) in &decls.queries {
        let request = object(q.params.iter().map(|(p, t)| (p.as_str(), t, false)));
        paths.insert(format!("/v1/query/{name}"), operation(name, "", request, schema(&q.result)));
    }
    for (name, r) in decls.resources.iter().filter(|(_, r)| r.op == Operation::Fetch) {
        let [key, view, value] = r.types.as_slice() else { continue };
        let keys = Field { name: "keys".into(), ty: Type::Name("Seq".into(), vec![key.clone()]), default: None };
        let mut fields = vec![(keys.name.as_str(), &keys.ty, false)];
        if !matches!(view, Type::Name(n, _) if n == "Unit") {
            // A view whose fields all have defaults may be left out.
            let optional = decls.record_fields(view).iter().all(|f| f.default.is_some());
            fields.push(("view", view, optional));
        }
        let summary = match r.settings.get("description") {
            Some(ether_core::Value::Str(s)) => s.as_str(),
            _ => "",
        };
        // One entry per key, in order; null where there is no value.
        let data = json!({"type": "array", "items": {"anyOf": [schema(value), {"type": "null"}]}});
        paths.insert(format!("/v1/fetch/{name}"), operation(&format!("fetch.{name}"), summary, object(fields.into_iter()), data));
    }
    for (name, r) in decls.resources.iter().filter(|(_, r)| r.op == Operation::Execute) {
        let [argument, result] = r.types.as_slice() else { continue };
        let summary = match r.settings.get("description") {
            Some(ether_core::Value::Str(s)) => s.as_str(),
            _ => "",
        };
        let mut op = operation(&format!("execute.{name}"), summary, schema(argument), schema(result));
        // A write: whether a client may send it again after a failure.
        op["post"]["x-idempotent"] = json!(r.settings.get("idempotent") == Some(&ether_core::Value::Bool(true)));
        op["post"]["responses"]["200"]["content"]["application/json"]["schema"]["required"] = json!(["data"]);
        paths.insert(format!("/v1/execute/{name}"), op);
    }
    json!({
        "openapi": "3.1.0",
        "info": {"title": "Ether", "version": "1", "description": "Generated from the Ether catalog. Do not edit."},
        "paths": paths,
        "components": {
            "schemas": schemas,
            "parameters": {"caller": {"name": "x-ether-caller", "in": "header", "required": true, "schema": {"type": "string"}, "description": "The calling service. Set by the mesh or gateway in front of etherd, not by the client."}},
        },
    })
}
