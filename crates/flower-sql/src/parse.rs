use super::{JoinKind, JoinSource, invalid};
use alloc::{boxed::Box, collections::BTreeSet, string::String, vec, vec::Vec};
use flower_sdk::{Result, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    Field(String),
    Index(usize),
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Expr {
    /// Single source, or the resolved left source of a named join.
    Path(Vec<Part>),
    RightPath(Vec<Part>),
    Param(String),
    Literal {
        value: Value,
        /// True if the source token denotes exactly this binary64 integer.
        exact_integer: bool,
    },
}
impl Expr {
    pub(crate) fn literal(value: Value) -> Self {
        Self::Literal {
            value,
            exact_integer: true,
        }
    }

    pub(crate) fn exact_for(&self, schema: flower_sdk::schema::Schema) -> bool {
        !matches!(
            self,
            Self::Literal {
                value: Value::Number(_),
                exact_integer: false
            }
        ) || !matches!(crate::inner(schema), flower_sdk::schema::Schema::Int { .. })
    }

    pub fn reads_value(&self) -> bool {
        matches!(self, Self::Path(p) | Self::RightPath(p) if !matches!(p.first(), Some(Part::Field(name)) if name == "_key"))
    }
}
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) enum Compare {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Predicate {
    Compare(Expr, Compare, Expr),
    IsNull(Expr, bool),
    And(Box<Predicate>, Box<Predicate>),
    Or(Box<Predicate>, Box<Predicate>),
    Not(Box<Predicate>),
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Ast {
    pub collection: String,
    pub join: Option<Box<JoinSource>>,
    pub projection: Vec<(String, Expr)>,
    pub star: bool,
    pub predicate: Option<Predicate>,
    pub order: Vec<(Expr, bool)>,
    pub limit: Expr,
    pub limit_all: bool,
}
#[derive(Clone, Debug, PartialEq)]
enum Token {
    Word(String),
    Text(String),
    Number(String),
    Symbol(char),
    Op(Compare),
}

type Lexed = (Vec<Token>, Vec<(usize, usize)>);
fn lex(sql: &str) -> Result<Lexed> {
    if sql.len() > flower_sdk::sql::MAX_SQL_BYTES {
        return Err(invalid("SQL statement exceeds 16KiB"));
    }
    let mut chars = sql.char_indices().peekable();
    let mut tokens = Vec::new();
    let mut spans = Vec::new();
    while let Some((start, c)) = chars.next() {
        if c.is_whitespace() {
            continue;
        }
        let token = match c {
            '\'' => {
                let mut text = String::new();
                loop {
                    match chars.next() {
                        Some((_, '\'')) if chars.peek().is_some_and(|(_, c)| *c == '\'') => {
                            chars.next();
                            text.push('\'');
                        }
                        Some((_, '\'')) => break,
                        Some((_, c)) => text.push(c),
                        None => {
                            return Err(at_span(
                                invalid("unterminated SQL string"),
                                start,
                                sql.len(),
                            ));
                        }
                    }
                }
                Token::Text(text)
            }
            c if c.is_ascii_alphabetic() || c == '_' => {
                let mut word = String::from(c);
                while chars
                    .peek()
                    .is_some_and(|(_, c)| c.is_ascii_alphanumeric() || *c == '_')
                {
                    word.push(chars.next().unwrap().1);
                }
                Token::Word(word)
            }
            c if c.is_ascii_digit() || c == '-' => {
                let mut number = String::from(c);
                while chars.peek().is_some_and(|(_, c)| {
                    c.is_ascii_digit() || matches!(c, '.' | 'e' | 'E' | '+' | '-')
                }) {
                    number.push(chars.next().unwrap().1);
                }
                Token::Number(number)
            }
            '=' => Token::Op(Compare::Eq),
            '<' => Token::Op(match chars.peek() {
                Some((_, '=')) => {
                    chars.next();
                    Compare::Le
                }
                Some((_, '>')) => {
                    chars.next();
                    Compare::Ne
                }
                _ => Compare::Lt,
            }),
            '>' => Token::Op(if chars.peek().is_some_and(|(_, c)| *c == '=') {
                chars.next();
                Compare::Ge
            } else {
                Compare::Gt
            }),
            '!' if chars.next().is_some_and(|(_, c)| c == '=') => Token::Op(Compare::Ne),
            ',' | '.' | ':' | '[' | ']' | '(' | ')' | '*' | ';' => Token::Symbol(c),
            _ => {
                return Err(at_span(
                    invalid("unsupported SQL token"),
                    start,
                    start + c.len_utf8(),
                ));
            }
        };
        spans.push((start, chars.peek().map_or(sql.len(), |(offset, _)| *offset)));
        tokens.push(token);
        if tokens.len() > 2048 {
            return Err(invalid("SQL has more than 2048 tokens"));
        }
    }
    Ok((tokens, spans))
}

fn at_span(mut error: flower_sdk::Failure, start: usize, end: usize) -> flower_sdk::Failure {
    error.details = Some(Value::Object(alloc::collections::BTreeMap::from([
        (String::from("start_byte"), Value::Number(start as f64)),
        (String::from("end_byte"), Value::Number(end as f64)),
    ])));
    error
}

struct Parser {
    tokens: Vec<Token>,
    at: usize,
    nodes: usize,
}
impl Parser {
    // Syntax errors use the parser cursor. Restore it to an expression's
    // opening token when its qualifier is checked after parsing the path.
    fn at_token<T>(&mut self, token: usize, result: Result<T>) -> Result<T> {
        result.inspect_err(|_| self.at = token)
    }

    fn word(&mut self, word: &str) -> bool {
        if matches!(self.tokens.get(self.at), Some(Token::Word(w)) if w.eq_ignore_ascii_case(word))
        {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn need(&mut self, word: &str) -> Result<()> {
        if self.word(word) {
            Ok(())
        } else {
            Err(invalid(alloc::format!("expected `{word}`")))
        }
    }
    fn symbol(&mut self, c: char) -> bool {
        if self.tokens.get(self.at) == Some(&Token::Symbol(c)) {
            self.at += 1;
            true
        } else {
            false
        }
    }
    fn ident(&mut self) -> Result<String> {
        match self.tokens.get(self.at).cloned() {
            Some(Token::Word(w)) => {
                self.at += 1;
                Ok(w)
            }
            _ => Err(invalid("expected an identifier")),
        }
    }
    fn alias(&mut self) -> Result<Option<String>> {
        if self.word("AS") {
            Ok(Some(self.ident()?))
        } else {
            Ok(None)
        }
    }

    fn join(
        &mut self,
        left_name: &str,
        left_alias: Option<&str>,
    ) -> Result<Option<(JoinSource, String)>> {
        let kind = if self.word("INNER") {
            JoinKind::Inner
        } else if self.word("LEFT") {
            JoinKind::Left
        } else {
            if matches!(self.tokens.get(self.at), Some(Token::Word(kind)) if
                ["JOIN", "RIGHT", "FULL", "CROSS", "NATURAL"].iter().any(|k| kind.eq_ignore_ascii_case(k)))
            {
                return Err(invalid(
                    "expected explicit INNER JOIN or LEFT JOIN between two local collections",
                ));
            }
            if left_alias.is_some() {
                return Err(invalid("source AS aliases require a named JOIN"));
            }
            return Ok(None);
        };
        self.need("JOIN")?;
        let collection = self.ident()?;
        if left_name == collection {
            return Err(invalid("JOIN requires two distinct local collections"));
        }
        let left = left_alias.unwrap_or(left_name);
        let right = self.alias()?.unwrap_or_else(|| collection.clone());
        if left == right {
            return Err(invalid("JOIN source names or aliases must be distinct"));
        }
        let names = JoinNames {
            left,
            right: &right,
        };
        self.need("ON")?;
        let a_start = self.at;
        let a = self.expr(None)?;
        let (a_right, a_field) = self.at_token(a_start, names.join_field(&a))?;
        if self.tokens.get(self.at) != Some(&Token::Op(Compare::Eq)) {
            return Err(invalid("JOIN ON requires equality"));
        }
        self.at += 1;
        let b_start = self.at;
        let b = self.expr(None)?;
        let (b_right, b_field) = self.at_token(b_start, names.join_field(&b))?;
        let foreign_key = if !a_right && b_right && b_field == "_key" {
            a_field
        } else if a_right && !b_right && a_field == "_key" {
            b_field
        } else {
            return Err(invalid(
                "JOIN ON must equate a left reference field with the right _key",
            ));
        };
        Ok(Some((
            JoinSource {
                kind,
                collection,
                foreign_key: foreign_key.into(),
            },
            right,
        )))
    }

    fn expr(&mut self, names: Option<JoinNames<'_>>) -> Result<Expr> {
        if self.symbol(':') {
            return Ok(Expr::Param(self.ident()?));
        }
        if self.word("NULL") {
            return Ok(Expr::literal(Value::Null));
        }
        if self.word("TRUE") {
            return Ok(Expr::literal(Value::Bool(true)));
        }
        if self.word("FALSE") {
            return Ok(Expr::literal(Value::Bool(false)));
        }
        match self.tokens.get(self.at) {
            Some(Token::Text(text)) => {
                self.at += 1;
                return Ok(Expr::literal(Value::String(text.clone())));
            }
            Some(Token::Number(text)) => {
                self.at += 1;
                let n: f64 = text.parse().map_err(|_| invalid("invalid number"))?;
                if !n.is_finite() {
                    return Err(invalid("SQL numbers must be finite"));
                }
                return Ok(Expr::Literal {
                    value: Value::Number(n),
                    exact_integer: flower_sdk::typed::exact_integer_token(text, n),
                });
            }
            _ => {}
        }
        let start = self.at;
        let mut path = vec![Part::Field(self.ident()?)];
        loop {
            if self.symbol('.') {
                path.push(Part::Field(self.ident()?));
            } else if self.symbol('[') {
                let Some(Token::Number(n)) = self.tokens.get(self.at) else {
                    return Err(invalid("tuple index requires an integer"));
                };
                let index = n.parse().map_err(|_| invalid("invalid tuple index"))?;
                self.at += 1;
                if !self.symbol(']') {
                    return Err(invalid("expected ]"));
                }
                path.push(Part::Index(index));
            } else {
                break;
            }
            if path.len() > 32 {
                return Err(invalid("SQL path exceeds depth 32"));
            }
        }
        let mut expr = Expr::Path(path);
        if let Some(names) = names {
            self.at_token(start, names.resolve(&mut expr))?;
        }
        Ok(expr)
    }
    fn predicate(
        &mut self,
        depth: usize,
        precedence: u8,
        names: Option<JoinNames<'_>>,
    ) -> Result<Predicate> {
        self.nodes += 1;
        if depth > 32 || self.nodes > 128 {
            return Err(invalid(
                "SQL predicate complexity exceeds 128 nodes/depth 32",
            ));
        }
        let mut left = if self.word("NOT") {
            Predicate::Not(Box::new(self.predicate(depth + 1, 3, names)?))
        } else if self.symbol('(') {
            let p = self.predicate(depth + 1, 0, names)?;
            if !self.symbol(')') {
                return Err(invalid("expected )"));
            }
            p
        } else {
            let left = self.expr(names)?;
            if self.word("IS") {
                let not = self.word("NOT");
                self.need("NULL")?;
                Predicate::IsNull(left, not)
            } else {
                let Some(Token::Op(op)) = self.tokens.get(self.at).cloned() else {
                    return Err(invalid("expected comparison or IS NULL"));
                };
                self.at += 1;
                Predicate::Compare(left, op, self.expr(names)?)
            }
        };
        loop {
            if precedence < 2 && self.word("AND") {
                left = Predicate::And(
                    Box::new(left),
                    Box::new(self.predicate(depth + 1, 2, names)?),
                );
            } else if precedence < 1 && self.word("OR") {
                left = Predicate::Or(
                    Box::new(left),
                    Box::new(self.predicate(depth + 1, 1, names)?),
                );
            } else {
                break;
            }
            self.nodes += 1;
            if self.nodes > 128 {
                return Err(invalid("SQL predicate exceeds 128 nodes"));
            }
        }
        Ok(left)
    }
}

#[derive(Clone, Copy)]
struct JoinNames<'a> {
    left: &'a str,
    right: &'a str,
}

impl JoinNames<'_> {
    fn on_right(self, source: &str) -> Result<bool> {
        if source == self.right {
            Ok(true)
        } else if source == self.left {
            Ok(false)
        } else {
            Err(invalid(alloc::format!(
                "unknown JOIN source qualifier `{source}`"
            )))
        }
    }

    fn join_field(self, expr: &Expr) -> Result<(bool, &str)> {
        if let Expr::Path(path) = expr
            && let [Part::Field(source), Part::Field(field)] = path.as_slice()
        {
            return Ok((self.on_right(source)?, field));
        }
        Err(invalid(
            "JOIN ON requires two source-qualified, top-level fields",
        ))
    }

    fn resolve(self, expr: &mut Expr) -> Result<()> {
        let Expr::Path(path) = expr else {
            return Ok(());
        };
        let [Part::Field(source), Part::Field(_), ..] = path.as_slice() else {
            return Err(invalid(
                "JOIN fields must be qualified by a source name or alias",
            ));
        };
        let on_right = self.on_right(source)?;
        path.remove(0);
        if on_right {
            *expr = Expr::RightPath(core::mem::take(path));
        }
        Ok(())
    }
}

fn statement<T>(sql: &str, body: impl FnOnce(&mut Parser) -> Result<T>) -> Result<T> {
    let (tokens, spans) = lex(sql)?;
    let mut p = Parser {
        tokens,
        at: 0,
        nodes: 0,
    };
    let result = body(&mut p).and_then(|value| {
        p.symbol(';');
        if p.at != p.tokens.len() {
            return Err(invalid("unsupported SQL clause or additional statement"));
        }
        Ok(value)
    });
    result.map_err(|error| {
        let (start, end) = spans.get(p.at).copied().unwrap_or((sql.len(), sql.len()));
        at_span(error, start, end)
    })
}

pub(crate) fn parse(sql: &str) -> Result<Ast> {
    statement(sql, |p| {
        p.need("SELECT")?;
        let star = p.symbol('*');
        let mut projection = Vec::new();
        // SELECT precedes FROM, so its qualifiers are resolved after parsing the sources.
        let mut projection_starts = [0; 64];
        let mut names = BTreeSet::new();
        if !star {
            loop {
                let start = p.at;
                let expr = p.expr(None)?;
                let name = if p.word("AS") {
                    p.ident()?
                } else {
                    match &expr {
                        Expr::Path(parts) => match parts.last() {
                            Some(Part::Field(name)) => name.clone(),
                            _ => return Err(invalid("tuple projections require AS")),
                        },
                        _ => return Err(invalid("literal and parameter projections require AS")),
                    }
                };
                if !names.insert(name.clone()) {
                    return Err(invalid("duplicate projected column"));
                }
                if projection.len() == projection_starts.len() {
                    return Err(invalid("at most 64 projected columns"));
                }
                projection_starts[projection.len()] = start;
                projection.push((name, expr));
                if !p.symbol(',') {
                    break;
                }
            }
        }
        p.need("FROM")?;
        let collection = p.ident()?;
        let left_alias = p.alias()?;
        let join = p.join(&collection, left_alias.as_deref())?;
        let sources = join.as_ref().map(|(_, right)| JoinNames {
            left: left_alias.as_deref().unwrap_or(&collection),
            right,
        });
        if let Some(names) = sources {
            if star {
                return Err(invalid("JOIN requires an explicit projection"));
            }
            for (start, (_, expr)) in projection_starts.iter().zip(&mut projection) {
                p.at_token(*start, names.resolve(expr))?;
            }
        }
        let predicate = if p.word("WHERE") {
            Some(p.predicate(0, 0, sources)?)
        } else {
            None
        };
        let mut order = Vec::new();
        if p.word("ORDER") {
            p.need("BY")?;
            loop {
                let expr = p.expr(sources)?;
                let desc = p.word("DESC");
                if !desc {
                    p.word("ASC");
                }
                order.push((expr, desc));
                if order.len() > 8 {
                    return Err(invalid("at most 8 sort expressions"));
                }
                if !p.symbol(',') {
                    break;
                }
            }
        }
        p.need("LIMIT")?;
        let limit_all = p.word("ALL");
        let limit = if limit_all {
            Expr::literal(Value::Number(10_000.0))
        } else {
            p.expr(None)?
        };
        let join = join.map(|(source, _)| Box::new(source));
        Ok(Ast {
            collection,
            join,
            projection,
            star,
            predicate,
            order,
            limit,
            limit_all,
        })
    })
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) enum WriteAction {
    Update(Vec<(String, Expr)>),
    Delete,
}

impl WriteAction {
    pub fn assignments(&self) -> &[(String, Expr)] {
        match self {
            Self::Update(assignments) => assignments,
            Self::Delete => &[],
        }
    }
}

pub(crate) struct WriteAst {
    pub collection: String,
    pub predicate: Predicate,
    pub action: WriteAction,
}

pub(crate) fn parse_write(sql: &str) -> Result<WriteAst> {
    statement(sql, |p| {
        let (collection, action) = if p.word("UPDATE") {
            let collection = p.ident()?;
            p.need("SET")?;
            (collection, WriteAction::Update(p.assignments()?))
        } else {
            p.need("DELETE")?;
            p.need("FROM")?;
            (p.ident()?, WriteAction::Delete)
        };
        p.need("WHERE")?;
        Ok(WriteAst {
            collection,
            predicate: p.predicate(0, 0, None)?,
            action,
        })
    })
}

impl Parser {
    fn assignments(&mut self) -> Result<Vec<(String, Expr)>> {
        let mut assignments = Vec::new();
        let mut names = BTreeSet::new();
        loop {
            let name = self.ident()?;
            if name == "_key" || !names.insert(name.clone()) {
                return Err(invalid(
                    "cannot assign the primary key or assign a field twice",
                ));
            }
            if self.tokens.get(self.at) != Some(&Token::Op(Compare::Eq)) {
                return Err(invalid("expected = after a top-level stored field"));
            }
            self.at += 1;
            let rhs = self.expr(None)?;
            if !matches!(rhs, Expr::Param(_) | Expr::Literal { .. }) {
                return Err(invalid("SET requires a named parameter or a literal"));
            }
            assignments.push((name, rhs));
            if assignments.len() > 64 {
                return Err(invalid("at most 64 SET assignments"));
            }
            if !self.symbol(',') {
                break;
            }
        }
        Ok(assignments)
    }
}
