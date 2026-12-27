//! A language server for `.ether` files: the checks etherd and the registry run, shown in
//! the editor as you type, and hover for declared names.
//!
//! The catalog is the directory of the file being edited (plus its immediate
//! subdirectories), or `--catalog DIR`. Unsaved buffers are checked as they are.
//!
// ponytail: the checker stops at the first error, so there is one diagnostic at a time.
// No completion, go-to-definition or formatting yet. Every change re-checks the whole
// catalog, which is fine until catalogs get large.

use ether_catalog::decl::Decls;
use etherd::{check, read_catalog_with, show_type};
use serde_json::{json, Value as J};
use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

fn send(out: &mut impl Write, message: J) -> io::Result<()> {
    let body = message.to_string();
    write!(out, "Content-Length: {}\r\n\r\n{body}", body.len())?;
    out.flush()
}

/// The next message, or None at end of input.
fn receive(input: &mut impl BufRead) -> io::Result<Option<J>> {
    let mut length = None;
    loop {
        let mut line = String::new();
        if input.read_line(&mut line)? == 0 {
            return Ok(None);
        }
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            if name.eq_ignore_ascii_case("content-length") {
                length = value.trim().parse::<usize>().ok();
            }
        }
    }
    let bad = |m: &str| io::Error::new(io::ErrorKind::InvalidData, m.to_string());
    // An editor never sends anything near this; the cap keeps a corrupt header from
    // asking for all the memory there is.
    let length = length.filter(|n| *n <= 64 << 20).ok_or_else(|| bad("missing or oversized Content-Length"))?;
    let mut body = vec![0; length];
    input.read_exact(&mut body)?;
    serde_json::from_slice(&body).map(Some).map_err(|e| bad(&e.to_string()))
}

fn path_of(uri: &str) -> Option<PathBuf> {
    let rest = uri.strip_prefix("file://")?;
    let (bytes, mut out, mut i) = (rest.as_bytes(), Vec::new(), 0);
    while i < bytes.len() {
        let hex = (bytes[i] == b'%').then(|| rest.get(i + 1..i + 3).and_then(|h| u8::from_str_radix(h, 16).ok())).flatten();
        out.push(hex.unwrap_or(bytes[i]));
        i += if hex.is_some() { 3 } else { 1 };
    }
    Some(PathBuf::from(String::from_utf8(out).ok()?))
}

fn uri_of(path: &Path) -> String {
    let encoded: String = path
        .to_string_lossy()
        .bytes()
        .map(|b| if b.is_ascii_alphanumeric() || b"/._-~".contains(&b) { (b as char).to_string() } else { format!("%{b:02X}") })
        .collect();
    format!("file://{encoded}")
}

/// Where a checker message points: the file and the 1-based line.
fn locate(message: &str, dir: &Path, sources: Option<&etherd::Sources>, fallback: &Path) -> (PathBuf, usize) {
    let line_in = |text: &str| {
        let rest = &text[text.find("line ")? + 5..];
        rest[..rest.find(|c: char| !c.is_ascii_digit()).unwrap_or(rest.len())].parse::<usize>().ok()
    };
    // A parse error names its file: "commerce/commerce.ether: line 3: ..."
    for ext in [".ether", ".graphql"] {
        if let Some((file, rest)) = message.split_once(&format!("{ext}: ")) {
            return (dir.join(format!("{file}{ext}")), line_in(rest).unwrap_or(1));
        }
    }
    // Later checks name the declaration: "query ads.promo: line 4: ...", "resource x: ..."
    let declared = sources.and_then(|s| {
        let name_after = |kind: &str| {
            let rest = &message[message.find(kind)? + kind.len()..];
            Some(rest[..rest.find(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.')).unwrap_or(rest.len())].trim_end_matches('.'))
        };
        let query = name_after("query ").and_then(|n| s.decls.queries.get(n)).map(|q| (q.source, q.line));
        let resource = || name_after("resource ").and_then(|n| s.decls.resources.get(n)).map(|r| (r.source, r.line));
        let (source, line) = query.or_else(resource)?;
        Some((s.files.get(source)?.clone(), line))
    });
    match declared {
        Some((file, line)) => (file, line_in(message).unwrap_or(line)),
        None => (fallback.to_path_buf(), line_in(message).unwrap_or(1)),
    }
}

struct Server {
    catalog: Option<PathBuf>,
    /// Open documents: path -> (URI as the editor wrote it, current text).
    open: BTreeMap<PathBuf, (String, String)>,
    /// The file currently showing a diagnostic.
    flagged: Option<PathBuf>,
    /// Declarations from the last text that parsed, for hover while the file is broken.
    decls: Option<Arc<Decls>>,
}

impl Server {
    fn dir(&self, file: &Path) -> PathBuf {
        self.catalog.clone().unwrap_or_else(|| file.parent().unwrap_or(Path::new(".")).to_path_buf())
    }

    fn uri(&self, path: &Path) -> String {
        self.open.get(path).map_or_else(|| uri_of(path), |(uri, _)| uri.clone())
    }

    /// Check the catalog `file` belongs to and tell the editor what is wrong, if anything.
    fn check(&mut self, file: &Path, out: &mut impl Write) -> io::Result<()> {
        let dir = self.dir(file);
        let edited = self.open.iter().map(|(path, (_, text))| (path.clone(), text.clone())).collect();
        let sources = read_catalog_with(&dir, &edited);
        let error = match &sources {
            Ok(s) => {
                self.decls = Some(s.decls.clone());
                check(s).err()
            }
            Err(e) => Some(e.clone()),
        };
        let found = error.map(|message| {
            let (path, line) = locate(&message, &dir, sources.as_ref().ok(), file);
            let width = self.open.get(&path).and_then(|(_, text)| text.lines().nth(line.saturating_sub(1))).map_or(1000, |l| l.encode_utf16().count());
            let range = json!({"start": {"line": line.saturating_sub(1), "character": 0}, "end": {"line": line.saturating_sub(1), "character": width}});
            (path, json!({"range": range, "severity": 1, "source": "ether", "message": message}))
        });
        let publish = |out: &mut _, uri: String, diagnostics: J| send(out, json!({"jsonrpc": "2.0", "method": "textDocument/publishDiagnostics", "params": {"uri": uri, "diagnostics": diagnostics}}));
        let now = found.as_ref().map(|(path, _)| path.clone());
        if let Some(old) = self.flagged.take().filter(|old| Some(old) != now.as_ref()) {
            publish(out, self.uri(&old), json!([]))?;
        }
        match found {
            Some((path, diagnostic)) => publish(out, self.uri(&path), json!([diagnostic]))?,
            None => publish(out, self.uri(file), json!([]))?,
        }
        self.flagged = now;
        Ok(())
    }

    /// What the name under the cursor is declared as.
    fn hover(&self, file: &Path, line: usize, character: usize) -> Option<String> {
        let (decls, (_, text)) = (self.decls.as_ref()?, self.open.get(file)?);
        let units: Vec<u16> = text.lines().nth(line)?.encode_utf16().collect();
        let part = |c: &u16| char::from_u32(*c as u32).is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '.');
        let start = units[..character.min(units.len())].iter().rposition(|c| !part(c)).map_or(0, |i| i + 1);
        let end = units[start..].iter().position(|c| !part(c)).map_or(units.len(), |i| start + i);
        let word = String::from_utf16(&units[start..end]).ok()?;
        // The namespace in force at the cursor: the last `namespace` statement above it.
        let namespace = text.lines().take(line + 1).filter_map(|l| l.trim().strip_prefix("namespace ")).last().unwrap_or("").trim();

        // `product.fetch` and `commerce.shop.get` hover as the resource they call.
        let mut name = word.trim_matches('.');
        loop {
            for candidate in [name.to_string(), format!("{namespace}.{name}")] {
                if let Some(t) = decls.types.get(&candidate) {
                    return Some(format!("type {candidate} = {}", show_type(t)));
                }
                if let Some(r) = decls.resources.get(&candidate) {
                    let types = r.types.iter().map(show_type).collect::<Vec<_>>().join(", ");
                    let setting = |k: &str| match r.settings.get(k) {
                        Some(ether_core::Value::Str(s)) => s.as_str(),
                        _ => "?",
                    };
                    return Some(format!("resource {candidate}: {:?}[{types}]\n{}\nowner: {} ({})", r.op, setting("description"), setting("owner"), setting("contact")));
                }
                if let Some(q) = decls.queries.get(&candidate) {
                    let params = q.params.iter().map(|(p, t)| format!("{p}: {}", show_type(t))).collect::<Vec<_>>().join(", ");
                    return Some(format!("query {candidate}({params}): {}", show_type(&q.result)));
                }
            }
            name = name.rsplit_once('.')?.0;
        }
    }
}

pub fn serve(mut input: impl BufRead, mut out: impl Write, catalog: Option<PathBuf>) -> io::Result<()> {
    let mut server = Server { catalog, open: BTreeMap::new(), flagged: None, decls: None };
    while let Some(message) = receive(&mut input)? {
        let (id, params) = (message.get("id").cloned(), &message["params"]);
        let document = params["textDocument"]["uri"].as_str().and_then(|uri| Some((uri.to_string(), path_of(uri)?)));
        let reply = |out: &mut _, result: J| send(out, json!({"jsonrpc": "2.0", "id": id, "result": result}));
        match (message["method"].as_str().unwrap_or(""), document) {
            ("initialize", _) => reply(
                &mut out,
                // textDocumentSync 1: the editor sends the whole text on every change.
                json!({"capabilities": {"textDocumentSync": {"openClose": true, "change": 1, "save": true}, "hoverProvider": true}, "serverInfo": {"name": "ether"}}),
            )?,
            ("textDocument/didOpen", Some((uri, path))) => {
                server.open.insert(path.clone(), (uri, params["textDocument"]["text"].as_str().unwrap_or("").to_string()));
                server.check(&path, &mut out)?;
            }
            ("textDocument/didChange", Some((uri, path))) => {
                if let Some(text) = params["contentChanges"].as_array().and_then(|c| c.last()).and_then(|c| c["text"].as_str()) {
                    server.open.insert(path.clone(), (uri, text.to_string()));
                    server.check(&path, &mut out)?;
                }
            }
            ("textDocument/didSave", Some((_, path))) => server.check(&path, &mut out)?,
            ("textDocument/didClose", Some((_, path))) => {
                server.open.remove(&path);
            }
            ("textDocument/hover", Some((_, path))) => {
                let position = |k: &str| params["position"][k].as_u64().unwrap_or(0) as usize;
                let text = server.hover(&path, position("line"), position("character"));
                reply(&mut out, text.map_or(J::Null, |t| json!({"contents": {"kind": "plaintext", "value": t}})))?;
            }
            ("shutdown", _) => reply(&mut out, J::Null)?,
            ("exit", _) => break,
            // Any other request gets an answer, so the editor is not left waiting.
            (method, _) if id.is_some() => send(&mut out, json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": format!("{method} is not supported")}}))?,
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(message: J) -> String {
        let body = message.to_string();
        format!("Content-Length: {}\r\n\r\n{body}", body.len())
    }

    #[test]
    fn diagnostics_and_hover() {
        // A copy of the demo catalog, so the IDL file is next to the declarations.
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("../etherd/tests/catalog");
        let dir = std::env::temp_dir().join(format!("ether lsp {}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        for name in ["commerce.ether", "ecom.proto"] {
            std::fs::copy(fixture.join(name), dir.join(name)).unwrap();
        }
        let file = dir.join("commerce.ether");
        let (uri, good) = (uri_of(&file), std::fs::read_to_string(&file).unwrap());
        assert!(uri.contains("ether%20lsp"), "{uri}");
        assert_eq!(path_of(&uri).unwrap(), file);

        let doc = |text: &str| json!({"textDocument": {"uri": uri, "text": text}, "contentChanges": [{"text": text}]});
        let notify = |method: &str, params: J| frame(json!({"jsonrpc": "2.0", "method": method, "params": params}));
        let type_error = good.replace("s = shop.get(p.shopId)\n", "s = shop.get(p.id)\n");
        let syntax_error = good.replace("type Shop    = {", "type Shop    = ");
        let idl_error = good.replace("price: Option[Float64], status", "price: Float64, status");
        assert!(type_error != good && syntax_error != good && idl_error != good);
        let hover_line = good.lines().position(|l| l.contains("s = shop.get(p.shopId)")).unwrap();
        let input = [
            frame(json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {}})),
            notify("textDocument/didOpen", doc(&good)),
            notify("textDocument/didChange", doc(&type_error)),
            notify("textDocument/didChange", doc(&syntax_error)),
            notify("textDocument/didChange", doc(&idl_error)),
            notify("textDocument/didChange", doc(&good)),
            frame(json!({"jsonrpc": "2.0", "id": 2, "method": "textDocument/hover", "params": {"textDocument": {"uri": uri}, "position": {"line": hover_line, "character": 10}}})),
            frame(json!({"jsonrpc": "2.0", "id": 3, "method": "textDocument/completion", "params": {}})),
            frame(json!({"jsonrpc": "2.0", "id": 4, "method": "shutdown"})),
            notify("exit", J::Null),
        ]
        .concat();
        let mut output = Vec::new();
        serve(input.as_bytes(), &mut output, None).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        let mut replies = Vec::new();
        let mut rest = output.as_slice();
        while let Some(message) = receive(&mut rest).unwrap() {
            replies.push(message);
        }
        assert_eq!(replies[0]["result"]["capabilities"]["hoverProvider"], true);
        let diagnostics: Vec<&J> = replies.iter().filter(|r| r["method"] == "textDocument/publishDiagnostics").map(|r| &r["params"]).collect();
        assert!(diagnostics.iter().all(|d| d["uri"] == uri.as_str()));
        let shown: Vec<(Option<u64>, &str)> = diagnostics.iter().map(|d| (d["diagnostics"][0]["range"]["start"]["line"].as_u64(), d["diagnostics"][0]["message"].as_str().unwrap_or(""))).collect();
        let line_of = |text: &str, needle: &str| text.lines().position(|l| l.contains(needle)).map(|n| n as u64);
        assert_eq!(shown[0], (None, ""), "a good file has no diagnostics");
        assert_eq!(shown[1].0, line_of(&type_error, "s = shop.get(p.id)"), "{shown:?}");
        assert!(shown[1].1.contains("commerce.shop is keyed by commerce.ShopId"), "{shown:?}");
        assert_eq!(shown[2].0, line_of(&syntax_error, "type Shop    = "), "{shown:?}");
        // An error from the IDL check has no line of its own: it points at the resource.
        assert_eq!(shown[3].0, line_of(&idl_error, "resource product:"), "{shown:?}");
        assert!(shown[3].1.contains("BatchGetProducts returns"), "{shown:?}");
        assert_eq!(shown[4], (None, ""), "fixed again");

        let hover = replies.iter().find(|r| r["id"] == 2).unwrap()["result"]["contents"]["value"].as_str().unwrap();
        assert!(hover.starts_with("resource commerce.shop: Fetch[commerce.ShopId, Unit, commerce.Shop]\nShop by ID\nowner: shop-team"), "{hover}");
        assert_eq!(replies.iter().find(|r| r["id"] == 3).unwrap()["error"]["code"], -32601);
        assert_eq!(replies.iter().find(|r| r["id"] == 4).unwrap()["result"], J::Null);
    }
}
