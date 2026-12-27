//! The part of the GraphQL query language that persisted operations use.

use serde_json::Value as J;

type R<T> = Result<T, String>;

#[derive(Clone, Debug)]
pub enum Val {
    Variable(String),
    /// Int, Float, String, Boolean, null, or a list of those.
    Literal(J),
}

#[derive(Debug)]
pub struct Selection {
    pub alias: Option<String>,
    pub name: String,
    pub args: Vec<(String, Val)>,
    pub selections: Vec<Selection>,
    pub line: usize,
}

#[derive(Debug)]
pub struct Document {
    pub name: Option<String>,
    pub mutation: bool,
    /// (name, may be null)
    pub variables: Vec<(String, bool)>,
    pub selections: Vec<Selection>,
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Name(String),
    Number(String),
    Str(String),
    P(char),
    Spread,
    Eof,
}

fn lex(src: &str) -> R<Vec<(Tok, usize)>> {
    let (chars, mut i, mut line, mut out) = (src.chars().collect::<Vec<_>>(), 0, 1, Vec::new());
    while i < chars.len() {
        let c = chars[i];
        match c {
            '\n' => line += 1,
            // Commas are optional separators in GraphQL.
            c if c.is_whitespace() || c == ',' || c == '\u{feff}' => {}
            '#' => {
                while i + 1 < chars.len() && chars[i + 1] != '\n' {
                    i += 1;
                }
            }
            '.' if chars[i..].starts_with(&['.', '.', '.']) => {
                out.push((Tok::Spread, line));
                i += 2;
            }
            '"' => {
                if chars[i..].starts_with(&['"', '"', '"']) {
                    return Err(format!("line {line}: block strings are not supported"));
                }
                let mut s = String::new();
                loop {
                    i += 1;
                    match chars.get(i) {
                        None | Some('\n') => return Err(format!("line {line}: unterminated string")),
                        Some('"') => break,
                        Some('\\') => {
                            i += 1;
                            s.push(match chars.get(i) {
                                Some('n') => '\n',
                                Some('t') => '\t',
                                Some(c @ ('"' | '\\' | '/')) => *c,
                                _ => return Err(format!("line {line}: unsupported escape in a string")),
                            });
                        }
                        Some(c) => s.push(*c),
                    }
                }
                out.push((Tok::Str(s), line));
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let start = i;
                while i + 1 < chars.len() && (chars[i + 1].is_ascii_alphanumeric() || chars[i + 1] == '_') {
                    i += 1;
                }
                out.push((Tok::Name(chars[start..=i].iter().collect()), line));
            }
            c if c.is_ascii_digit() || c == '-' => {
                let start = i;
                while i + 1 < chars.len() && (chars[i + 1].is_ascii_alphanumeric() || ".+-".contains(chars[i + 1])) {
                    i += 1;
                }
                out.push((Tok::Number(chars[start..=i].iter().collect()), line));
            }
            '{' | '}' | '(' | ')' | '[' | ']' | ':' | '!' | '$' | '=' | '@' => out.push((Tok::P(c), line)),
            c => return Err(format!("line {line}: unexpected `{c}`")),
        }
        i += 1;
    }
    out.push((Tok::Eof, line));
    Ok(out)
}

struct Parser {
    toks: Vec<(Tok, usize)>,
    i: usize,
}

impl Parser {
    fn peek(&self) -> &Tok {
        &self.toks[self.i].0
    }
    fn line(&self) -> usize {
        self.toks[self.i].1
    }
    fn err<T>(&self, m: impl std::fmt::Display) -> R<T> {
        Err(format!("line {}: {m}", self.line()))
    }
    fn eat(&mut self, c: char) -> bool {
        let hit = *self.peek() == Tok::P(c);
        self.i += hit as usize;
        hit
    }
    fn expect(&mut self, c: char) -> R<()> {
        if self.eat(c) { Ok(()) } else { self.err(format!("expected `{c}`")) }
    }
    fn name(&mut self) -> R<String> {
        match self.peek().clone() {
            Tok::Name(n) => {
                self.i += 1;
                Ok(n)
            }
            _ => self.err("expected a name"),
        }
    }

    /// A type reference; returns whether it may be null. Its name is not needed: a
    /// variable takes the type of the argument it is used for.
    fn type_ref(&mut self) -> R<bool> {
        if self.eat('[') {
            self.type_ref()?;
            self.expect(']')?;
        } else {
            self.name()?;
        }
        Ok(!self.eat('!'))
    }

    fn value(&mut self, depth: usize) -> R<Val> {
        let literal = |j| Ok(Val::Literal(j));
        match self.peek().clone() {
            Tok::P('$') => {
                self.i += 1;
                Ok(Val::Variable(self.name()?))
            }
            Tok::Str(s) => {
                self.i += 1;
                literal(J::String(s))
            }
            Tok::Number(n) => {
                self.i += 1;
                let parsed = n.parse::<i64>().map(J::from).or_else(|_| n.parse::<f64>().map(J::from));
                parsed.map(Val::Literal).or_else(|_| self.err(format!("bad number {n}")))
            }
            Tok::Name(n) => {
                self.i += 1;
                match n.as_str() {
                    "true" => literal(J::Bool(true)),
                    "false" => literal(J::Bool(false)),
                    "null" => literal(J::Null),
                    _ => self.err("enum values are not supported"),
                }
            }
            Tok::P('[') if depth < 8 => {
                self.i += 1;
                let mut items = Vec::new();
                while !self.eat(']') {
                    match self.value(depth + 1)? {
                        Val::Literal(j) => items.push(j),
                        Val::Variable(_) => return self.err("a variable inside a list is not supported; pass the whole list as a variable"),
                    }
                }
                literal(J::Array(items))
            }
            Tok::P('{') => self.err("input objects are not supported"),
            _ => self.err("expected a value"),
        }
    }

    fn selections(&mut self, depth: usize) -> R<Vec<Selection>> {
        // The engine has its own limits on work; this one only bounds the recursion here.
        if depth > 32 {
            return self.err("selections are nested too deeply");
        }
        self.expect('{')?;
        let mut out = Vec::new();
        while !self.eat('}') {
            let line = self.line();
            if *self.peek() == Tok::Spread {
                return self.err("fragments are not supported");
            }
            let first = self.name()?;
            let (alias, name) = if self.eat(':') { (Some(first), self.name()?) } else { (None, first) };
            if name.starts_with("__") {
                return self.err(format!("{name} is not supported"));
            }
            let mut args = Vec::new();
            if self.eat('(') {
                while !self.eat(')') {
                    let arg = self.name()?;
                    self.expect(':')?;
                    if args.iter().any(|(a, _)| *a == arg) {
                        return self.err(format!("argument `{arg}` is given twice"));
                    }
                    args.push((arg, self.value(0)?));
                }
            }
            if *self.peek() == Tok::P('@') {
                return self.err("directives are not supported");
            }
            let selections = if *self.peek() == Tok::P('{') { self.selections(depth + 1)? } else { Vec::new() };
            out.push(Selection { alias, name, args, selections, line });
        }
        if out.is_empty() {
            return self.err("select at least one field");
        }
        Ok(out)
    }
}

pub fn parse(src: &str) -> R<Document> {
    // Far larger than any hand-written operation.
    if src.len() > 1 << 20 {
        return Err("the document is larger than 1 MiB".into());
    }
    let mut p = Parser { toks: lex(src)?, i: 0 };
    let (mut name, mut variables, mut mutation) = (None, Vec::new(), false);
    if let Tok::Name(word) = p.peek().clone() {
        if word != "query" && word != "mutation" {
            return p.err(format!("only `query` and `mutation` operations are supported, found `{word}`"));
        }
        mutation = word == "mutation";
        p.i += 1;
        if let Tok::Name(n) = p.peek().clone() {
            p.i += 1;
            name = Some(n);
        }
        if p.eat('(') {
            while !p.eat(')') {
                p.expect('$')?;
                let variable = p.name()?;
                p.expect(':')?;
                let nullable = p.type_ref()?;
                if *p.peek() == Tok::P('=') {
                    return p.err("variable defaults are not supported");
                }
                if variables.iter().any(|(v, _)| *v == variable) {
                    return p.err(format!("variable ${variable} is declared twice"));
                }
                variables.push((variable, nullable));
            }
        }
    }
    let selections = p.selections(0)?;
    if *p.peek() != Tok::Eof {
        return p.err("one operation per document: nothing may follow it");
    }
    Ok(Document { name, mutation, variables, selections })
}
