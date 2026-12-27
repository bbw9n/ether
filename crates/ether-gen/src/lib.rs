//! Interface descriptions generated from the catalog, so consumers get typed clients from
//! the code generators they already use.
//!
//! - `openapi`: the HTTP interface etherd serves, one path per query and per Fetch resource.
//! - `thrift` / `proto`: one file per namespace, with its types and one method per query.
//!
//! Field numbers come from `assign`, which keeps every number a field has ever had. The
//! registry stores them with each revision, so adding, removing or reordering fields in a
//! declaration never renumbers the rest.
//!
// ponytail: etherd serves the proto interface (gRPC) and HTTP. Nothing serves the Thrift one.

mod idl;
mod openapi;
pub mod wire;

pub use idl::{assign, command_rpc, proto, rpc, thrift};
pub use openapi::openapi;

use ether_catalog::decl::Decls;
use std::collections::{BTreeMap, BTreeSet};

type R<T> = Result<T, String>;

/// Message (namespace-qualified) -> field -> number.
pub type Numbers = BTreeMap<String, BTreeMap<String, u32>>;

/// `commerce.Product` -> (`commerce`, `Product`)
fn split(qualified: &str) -> (&str, &str) {
    qualified.rsplit_once('.').unwrap_or(("", qualified))
}

/// Every namespace that declares a type or a query.
pub fn namespaces(decls: &Decls) -> BTreeSet<String> {
    let commands = decls.resources.iter().filter(|(_, r)| r.op == ether_catalog::decl::Operation::Execute).map(|(n, _)| split(n).0.to_string());
    let types = decls.types.keys().map(|n| split(n).0.to_string()).chain(commands);
    types.chain(decls.queries.values().map(|q| q.namespace.clone())).collect()
}

/// All files of one kind (`openapi`, `thrift` or `proto`) for a catalog: name -> content.
pub fn generate(kind: &str, decls: &Decls, numbers: &Numbers) -> R<BTreeMap<String, String>> {
    let per_namespace = |ext: &str, one: fn(&Decls, &str, &Numbers) -> R<String>| {
        namespaces(decls).iter().map(|ns| Ok((format!("{}.{ext}", idl::file_stem(ns)), one(decls, ns, numbers)?))).collect()
    };
    match kind {
        "openapi" => Ok([("openapi.json".to_string(), serde_json::to_string_pretty(&openapi(decls)).unwrap() + "\n")].into()),
        "thrift" => per_namespace("thrift", thrift),
        "proto" => per_namespace("proto", proto),
        _ => Err(format!("unknown kind {kind}: use openapi, thrift or proto")),
    }
}
