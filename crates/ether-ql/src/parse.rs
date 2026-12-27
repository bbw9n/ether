//! EtherQL syntax: tokens to an expression tree. See section 10 of the plan.

use ether_catalog::decl::Tok;
use ether_core::Value;

pub(crate) type R<T> = std::result::Result<T, String>;

#[derive(Debug)]
pub enum Expr {
    Lit(Value),
    Name(String, usize),
    Field(Box<Expr>, String, usize),
    Record(Vec<(String, Expr)>),
    /// `f(args)`, and operators under their built-in names.
    Call(String, Vec<Expr>, usize),
    /// `receiver.name(args)`: a resource read.
    Method(Box<Expr>, String, Vec<Expr>, usize),
    Lambda(String, Box<Expr>),
    Let(String, Box<Expr>, Box<Expr>),
    If(Box<Expr>, Box<Expr>, Box<Expr>, usize),
    Match(Box<Expr>, Vec<(Pat, Expr)>, usize),
    For(Vec<Bind>, Box<Expr>, usize),
}

#[derive(Debug)]
pub enum Pat {
    /// `Some(x)`; the name is `_` when unused.
    Some(String),
    None,
    /// `Ok(x)` and `Err(message)`, on the result of `attempt`.
    Ok(String),
    Err(String),
    Bool(bool),
    Wild,
}

#[derive(Debug)]
pub enum Bind {
    /// `x <- xs`
    Gen(String, Expr),
    /// `x = e`
    Let(String, Expr),
    /// `Some(x) = e`: skips the element when `e` is `None`.
    Some(String, Expr),
}

const WORDS: &[&str] = &["let", "in", "if", "then", "else", "for", "yield", "match", "case", "true", "false", "None"];

pub fn parse(toks: &[(Tok, usize)]) -> R<Expr> {
    let mut p = Parser { t: toks, i: 0 };
    let e = p.expr()?;
    match p.peek() {
        Tok::Eof => Ok(e),
        t => p.err(format!("unexpected {t:?} after the expression")),
    }
}

struct Parser<'a> {
    t: &'a [(Tok, usize)],
    i: usize,
}

impl Parser<'_> {
    fn peek(&self) -> &Tok {
        &self.t[self.i.min(self.t.len() - 1)].0
    }
    fn at(&self, n: usize) -> &Tok {
        &self.t[(self.i + n).min(self.t.len() - 1)].0
    }
    fn line(&self) -> usize {
        self.t[self.i.min(self.t.len() - 1)].1
    }
    fn err<T>(&self, m: impl std::fmt::Display) -> R<T> {
        Err(format!("line {}: {m}", self.line()))
    }
    fn is(&self, n: usize, c: char) -> bool {
        *self.at(n) == Tok::P(c)
    }
    fn eat(&mut self, c: char) -> bool {
        let hit = self.is(0, c);
        self.i += hit as usize;
        hit
    }
    fn expect(&mut self, c: char) -> R<()> {
        if self.eat(c) {
            Ok(())
        } else {
            self.err(format!("expected '{c}', found {:?}", self.peek()))
        }
    }
    fn word(&mut self, w: &str) -> bool {
        let hit = matches!(self.peek(), Tok::Ident(s) if s == w);
        self.i += hit as usize;
        hit
    }
    fn expect_word(&mut self, w: &str) -> R<()> {
        if self.word(w) {
            Ok(())
        } else {
            self.err(format!("expected `{w}`, found {:?}", self.peek()))
        }
    }
    fn ident(&mut self) -> R<String> {
        match self.peek().clone() {
            Tok::Ident(s) if !WORDS.contains(&s.as_str()) => {
                self.i += 1;
                Ok(s)
            }
            t => self.err(format!("expected a name, found {t:?}")),
        }
    }
    /// `=>`
    fn arrow(&mut self) -> R<()> {
        self.expect('=')?;
        self.expect('>')
    }

    // expr := pipe;  pipe := matched ('|>' name ['(' args ')'])*
    fn expr(&mut self) -> R<Expr> {
        let mut e = self.matched()?;
        while self.is(0, '|') && self.is(1, '>') {
            self.i += 2;
            let line = self.line();
            let name = self.ident()?;
            let mut args = vec![e];
            if self.eat('(') {
                args.extend(self.args()?);
            }
            e = Expr::Call(name, args, line);
        }
        Ok(e)
    }

    fn matched(&mut self) -> R<Expr> {
        let mut e = self.binary(1)?;
        while self.word("match") {
            let line = self.line();
            self.expect('{')?;
            let mut arms = Vec::new();
            while !self.eat('}') {
                self.expect_word("case")?;
                let pat = if self.eat('_') || self.word("_") {
                    Pat::Wild
                } else if self.word("None") {
                    Pat::None
                } else if self.word("true") {
                    Pat::Bool(true)
                } else if self.word("false") {
                    Pat::Bool(false)
                } else if let Some(make) = [("Some", Pat::Some as fn(String) -> Pat), ("Ok", Pat::Ok), ("Err", Pat::Err)]
                    .into_iter()
                    .find_map(|(w, make)| self.word(w).then_some(make))
                {
                    self.expect('(')?;
                    let x = self.ident()?;
                    self.expect(')')?;
                    make(x)
                } else {
                    return self.err("expected a pattern: Some(x), None, Ok(x), Err(e), true, false or _");
                };
                self.arrow()?;
                arms.push((pat, self.expr()?));
                self.eat(';');
            }
            e = Expr::Match(Box::new(e), arms, line);
        }
        Ok(e)
    }

    /// The binary operator at the cursor: (built-in name, precedence, token count).
    fn operator(&self) -> Option<(&'static str, u8, usize)> {
        let (Tok::P(a), b) = (self.at(0), self.at(1)) else { return None };
        let two = |c: char| *b == Tok::P(c);
        Some(match a {
            '|' if two('|') => ("or", 1, 2),
            '&' if two('&') => ("and", 2, 2),
            '=' if two('=') => ("eq", 3, 2),
            '!' if two('=') => ("ne", 3, 2),
            '<' if two('=') => ("le", 4, 2),
            '>' if two('=') => ("ge", 4, 2),
            '<' => ("lt", 4, 1),
            '>' => ("gt", 4, 1),
            '+' => ("add", 5, 1),
            '-' => ("sub", 5, 1),
            '*' => ("mul", 6, 1),
            '/' => ("div", 6, 1),
            _ => return None,
        })
    }

    fn binary(&mut self, min: u8) -> R<Expr> {
        let mut left = self.unary()?;
        while let Some((name, prec, len)) = self.operator().filter(|(_, p, _)| *p >= min) {
            let line = self.line();
            self.i += len;
            let right = self.binary(prec + 1)?;
            left = Expr::Call(name.into(), vec![left, right], line);
        }
        Ok(left)
    }

    fn unary(&mut self) -> R<Expr> {
        let line = self.line();
        if self.eat('!') {
            return Ok(Expr::Call("not".into(), vec![self.unary()?], line));
        }
        if self.eat('-') {
            return Ok(Expr::Call("neg".into(), vec![self.unary()?], line));
        }
        let mut e = self.primary()?;
        while self.eat('.') {
            let line = self.line();
            let name = self.ident()?;
            e = if self.call_follows() {
                self.i += 1;
                Expr::Method(Box::new(e), name, self.args()?, line)
            } else {
                Expr::Field(Box::new(e), name, line)
            };
        }
        Ok(e)
    }

    /// A `(` opens a call only on the line of the name before it, so a `for` binding that
    /// ends a line is not glued to a parenthesis that starts the next one.
    fn call_follows(&self) -> bool {
        self.is(0, '(') && self.i > 0 && self.t[self.i - 1].1 == self.line()
    }

    /// Arguments up to the closing parenthesis; the opening one is already consumed.
    fn args(&mut self) -> R<Vec<Expr>> {
        let mut out = Vec::new();
        while !self.eat(')') {
            out.push(self.expr()?);
            if !self.eat(',') && !self.is(0, ')') {
                return self.err(format!("expected ',' or ')', found {:?}", self.peek()));
            }
        }
        Ok(out)
    }

    fn primary(&mut self) -> R<Expr> {
        let line = self.line();
        let word = match self.peek().clone() {
            Tok::Int(n) => return self.lit(Value::Int(n)),
            Tok::Float(f) => return self.lit(Value::from(f)),
            Tok::Str(s) => return self.lit(Value::Str(s)),
            Tok::P('(') => {
                self.i += 1;
                if self.eat(')') {
                    return Ok(Expr::Lit(Value::Unit));
                }
                // `(x) => body`
                if matches!(self.at(0), Tok::Ident(_)) && self.is(1, ')') && self.is(2, '=') && self.is(3, '>') {
                    let x = self.ident()?;
                    self.i += 3;
                    return Ok(Expr::Lambda(x, Box::new(self.expr()?)));
                }
                let e = self.expr()?;
                self.expect(')')?;
                return Ok(e);
            }
            Tok::P('{') => {
                self.i += 1;
                let mut fields: Vec<(String, Expr)> = Vec::new();
                while !self.eat('}') {
                    let name = self.ident()?;
                    if fields.iter().any(|(n, _)| *n == name) {
                        return self.err(format!("field {name} set twice"));
                    }
                    self.expect('=')?;
                    fields.push((name, self.expr()?));
                    if !self.eat(',') && !self.is(0, '}') {
                        return self.err(format!("expected ',' or '}}', found {:?}", self.peek()));
                    }
                }
                return Ok(Expr::Record(fields));
            }
            Tok::Ident(w) => w,
            t => return self.err(format!("expected an expression, found {t:?}")),
        };
        self.i += 1;
        Ok(match word.as_str() {
            "true" => Expr::Lit(Value::Bool(true)),
            "false" => Expr::Lit(Value::Bool(false)),
            "None" => Expr::Lit(Value::none()),
            "let" => {
                let x = self.ident()?;
                self.expect('=')?;
                let value = self.expr()?;
                self.expect_word("in")?;
                Expr::Let(x, Box::new(value), Box::new(self.expr()?))
            }
            "if" => {
                let cond = self.expr()?;
                self.expect_word("then")?;
                let then = self.expr()?;
                self.expect_word("else")?;
                Expr::If(Box::new(cond), Box::new(then), Box::new(self.expr()?), line)
            }
            "for" => {
                self.expect('{')?;
                let mut binds = Vec::new();
                while !self.eat('}') {
                    binds.push(self.bind()?);
                    self.eat(';');
                }
                self.expect_word("yield")?;
                Expr::For(binds, Box::new(self.expr()?), line)
            }
            w if WORDS.contains(&w) => {
                self.i -= 1;
                return self.err(format!("unexpected `{w}`"));
            }
            _ if self.is(0, '=') && self.is(1, '>') => {
                self.i += 2;
                Expr::Lambda(word, Box::new(self.expr()?))
            }
            _ if self.call_follows() => {
                self.i += 1;
                Expr::Call(word, self.args()?, line)
            }
            _ => Expr::Name(word, line),
        })
    }

    fn lit(&mut self, v: Value) -> R<Expr> {
        self.i += 1;
        Ok(Expr::Lit(v))
    }

    fn bind(&mut self) -> R<Bind> {
        if self.word("Some") {
            self.expect('(')?;
            let x = self.ident()?;
            self.expect(')')?;
            self.expect('=')?;
            return Ok(Bind::Some(x, self.expr()?));
        }
        let x = self.ident()?;
        if self.is(0, '<') && self.is(1, '-') {
            self.i += 2;
            return Ok(Bind::Gen(x, self.expr()?));
        }
        self.expect('=')?;
        Ok(Bind::Let(x, self.expr()?))
    }
}
