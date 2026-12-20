//! Parse-only check for alert label and annotation templates.
//!
//! Prometheus runs `text/template`'s parser over every alert label and
//! annotation and never executes the result. This is that parser without the
//! tree: the same tokens, the same scoping rules, and the same error text.
//! None of the Go template crates can stand in for it. They accept undefined
//! variables or an unclosed `{{if}}`, or word their errors differently.
//!
//! TODO: move this to a shared `crates/template` when the ruler lands and
//! needs a tree to execute.

use std::collections::HashSet;

use crate::number::{is_decimal_float, is_hex_float, parse_int, underscores_ok};

/// How deeply parenthesized pipelines may nest. They are the one thing parsed
/// by recursion here. Go allows 10,000 on a goroutine stack that grows, which
/// a Rust thread's fixed stack cannot hold.
const MAX_DEPTH: u32 = 200;

/// The variables Prometheus defines in front of every template, after the `$`
/// every Go template starts with.
const VARIABLES: [&str; 5] = ["$", "$labels", "$externalLabels", "$externalURL", "$value"];

/// Whether `text` parses as a Go template, as the alert named `alert` would
/// have it parsed. The error is what Go prints.
pub(crate) fn check(alert: &str, text: &str) -> Result<(), String> {
    let mut parser = Parser {
        name: format!("__alert_{alert}"),
        text,
        pos: 0,
        in_action: false,
        parens: 0,
        lex_error: String::new(),
        latest: 0,
        pushed: Vec::new(),
        action: None,
        open: Vec::new(),
        vars: VARIABLES.to_vec(),
        scope: 0,
        range_depth: 0,
        depth: 0,
        has_content: false,
        defined: HashSet::new(),
    };
    parser.parse()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Eof,
    /// The message is in [`Parser::lex_error`].
    Error,
    Text,
    LeftDelim,
    RightDelim,
    Space,
    LeftParen,
    RightParen,
    Pipe,
    Assign,
    /// Any other punctuation.
    Char,
    /// `if`, `end` and so on, and also `.` and `nil`, as in Go's lexer.
    Keyword,
    Identifier,
    Field,
    Variable,
    Bool,
    /// Quoted with `"` or with a backquote.
    String,
    /// A number or a character constant.
    Number,
    /// Two numbers run together, as in `1+2i`.
    Complex,
}

#[derive(Debug, Clone, Copy)]
struct Token<'a> {
    kind: Kind,
    val: &'a str,
    /// Byte offset of the token.
    at: usize,
}

impl Token<'_> {
    fn is_keyword(self, word: &str) -> bool {
        self.kind == Kind::Keyword && self.val == word
    }

    fn starts_operand(self) -> bool {
        match self.kind {
            Kind::Keyword => matches!(self.val, "." | "nil"),
            Kind::LeftParen | Kind::Identifier | Kind::Field | Kind::Variable => true,
            _ => self.is_literal(),
        }
    }

    /// Whether this cannot be called, and so cannot be piped into.
    fn is_literal(self) -> bool {
        match self.kind {
            Kind::Keyword => matches!(self.val, "." | "nil"),
            kind => matches!(
                kind,
                Kind::Bool | Kind::String | Kind::Number | Kind::Complex
            ),
        }
    }
}

/// A block waiting for its `{{end}}`.
struct Open {
    /// How errors name the block: `if`, or `define clause`.
    context: &'static str,
    /// The template a `{{define}}` or `{{block}}` adds.
    name: Option<Vec<u8>>,
    /// Offset of the last token of the opening action.
    header: usize,
    in_else: bool,
    // What to go back to when the block closes.
    vars: usize,
    scope: usize,
    range_depth: u32,
}

/// Go's lexer and `parse.Tree` in one.
///
/// Go builds a tree by recursing into every block. Nothing here reads the
/// tree, so a stack of [`Open`] blocks is all that is left of it.
struct Parser<'a> {
    name: String,

    // The lexer.
    text: &'a str,
    pos: usize,
    in_action: bool,
    parens: u32,
    lex_error: String,
    /// Offset of the furthest token read, whose line an error reports.
    latest: usize,
    /// Tokens put back, the next one last.
    pushed: Vec<Token<'a>>,

    // The parser.
    /// Where the action being parsed started.
    action: Option<usize>,
    open: Vec<Open>,
    vars: Vec<&'a str>,
    /// The first of `vars` in scope. A `{{define}}` or `{{block}}` body sees
    /// nothing declared outside it.
    scope: usize,
    range_depth: u32,
    depth: u32,
    /// Whether the body being parsed holds anything but blank text.
    has_content: bool,
    /// Templates defined with a body. An empty definition never collides.
    defined: HashSet<Vec<u8>>,
}

impl<'a> Parser<'a> {
    // -- errors -------------------------------------------------------------

    fn line(&self, at: usize) -> usize {
        1 + self.text[..at].matches('\n').count()
    }

    fn fail<T>(&self, message: impl std::fmt::Display) -> Result<T, String> {
        let line = self.line(self.latest);
        Err(format!("template: {}:{line}: {message}", self.name))
    }

    /// `Tree.unexpected`.
    fn unexpected<T>(&self, token: Token<'_>, context: &str) -> Result<T, String> {
        let val = token.val;
        match token.kind {
            Kind::Error => {
                let error = &self.lex_error;
                match self.action.map(|at| self.line(at)) {
                    Some(line) if line != self.line(token.at) => {
                        let action = if error.ends_with(" action") {
                            ""
                        } else {
                            " in action"
                        };
                        self.fail(format!("{error}{action} started at {}:{line}", self.name))
                    }
                    _ => self.fail(error),
                }
            }
            Kind::Eof => self.fail(format!("unexpected EOF in {context}")),
            Kind::Keyword => self.fail(format!("unexpected <{val}> in {context}")),
            _ if val.len() > 10 => {
                let head: String = val.chars().take(10).collect();
                self.fail(format!("unexpected {head:?}... in {context}"))
            }
            _ => self.fail(format!("unexpected {val:?} in {context}")),
        }
    }

    // -- lexer --------------------------------------------------------------

    fn rest(&self) -> &'a str {
        &self.text[self.pos..]
    }

    /// The next `len` bytes as a token.
    fn take(&mut self, kind: Kind, len: usize) -> Token<'a> {
        let at = self.pos;
        self.pos += len;
        Token {
            kind,
            val: &self.text[at..self.pos],
            at,
        }
    }

    /// A lexical error ends the input.
    fn lex_fail(&mut self, message: impl Into<String>) -> Token<'a> {
        self.lex_error = message.into();
        let token = self.take(Kind::Error, 0);
        self.in_action = false;
        self.pos = self.text.len();
        token
    }

    fn lex(&mut self) -> Token<'a> {
        let token = if self.in_action {
            self.lex_action()
        } else {
            self.lex_text()
        };
        self.latest = token.at;
        token
    }

    /// Text up to the next action, or the `{{` that starts it. Comments are
    /// dropped.
    fn lex_text(&mut self) -> Token<'a> {
        loop {
            let rest = self.rest();
            let len = rest.find("{{").unwrap_or(rest.len());
            let after = rest[len..].strip_prefix("{{").unwrap_or_default();
            let trim = after.starts_with('-') && after[1..].starts_with(SPACE);
            let text = if trim {
                rest[..len].trim_end_matches(SPACE)
            } else {
                &rest[..len]
            };
            if !text.is_empty() {
                let token = self.take(Kind::Text, text.len());
                self.pos += len - text.len();
                return token;
            }
            self.pos += len;
            if len == rest.len() {
                return self.take(Kind::Eof, 0);
            }
            let marker = if trim { 2 } else { 0 };
            if !after[marker..].starts_with("/*") {
                let token = self.take(Kind::LeftDelim, 2);
                self.pos += marker;
                self.in_action = true;
                self.parens = 0;
                return token;
            }
            self.pos += 2 + marker;
            let Some(end) = self.rest().find("*/") else {
                return self.lex_fail("unclosed comment");
            };
            let Some(delim) = right_delim(&self.rest()[end + 2..]) else {
                return self.lex_fail("comment ends before closing delimiter");
            };
            self.pos += end + 2;
            self.close_action(delim);
        }
    }

    /// Step over a right delimiter `len` bytes long, and over the space after
    /// it when it is a trimming one.
    fn close_action(&mut self, len: usize) {
        self.pos += len;
        if len > 2 {
            self.pos = self.text.len() - self.rest().trim_start_matches(SPACE).len();
        }
        self.in_action = false;
    }

    fn lex_action(&mut self) -> Token<'a> {
        let rest = self.rest();
        if let Some(len) = right_delim(rest) {
            if self.parens > 0 {
                return self.lex_fail("unclosed left paren");
            }
            let at = self.pos + len - 2;
            self.close_action(len);
            return Token {
                kind: Kind::RightDelim,
                val: "}}",
                at,
            };
        }
        let Some(first) = rest.chars().next() else {
            return self.lex_fail("unclosed action");
        };
        let name_len = |from: usize| {
            from + rest[from..]
                .find(|c| !is_alphanumeric(c))
                .unwrap_or(rest.len() - from)
        };
        match first {
            c if SPACE.contains(&c) => {
                let len = rest.len() - rest.trim_start_matches(SPACE).len();
                // The last space may belong to a trimming `-}}`.
                let len = len - usize::from(right_delim(&rest[len - 1..]).is_some());
                self.take(Kind::Space, len)
            }
            '=' => self.take(Kind::Assign, 1),
            ':' if rest[1..].starts_with('=') => self.take(Kind::Assign, 2),
            ':' => self.lex_fail("expected :="),
            '|' => self.take(Kind::Pipe, 1),
            '(' => {
                self.parens += 1;
                self.take(Kind::LeftParen, 1)
            }
            ')' if self.parens == 0 => self.lex_fail("unexpected right paren"),
            ')' => {
                self.parens -= 1;
                self.take(Kind::RightParen, 1)
            }
            '"' => self.lex_quoted(Kind::String, "unterminated quoted string"),
            '\'' => self.lex_quoted(Kind::Number, "unterminated character constant"),
            '`' => match rest[1..].find('`') {
                Some(len) => self.take(Kind::String, len + 2),
                None => self.lex_fail("unterminated raw quoted string"),
            },
            '+' | '-' | '0'..='9' => self.lex_number(),
            '.' if matches!(rest.as_bytes().get(1), None | Some(b'0'..=b'9')) => self.lex_number(),
            '.' => match name_len(1) {
                1 if at_terminator(&rest[1..]) => self.take(Kind::Keyword, 1),
                len => self.lex_word(Kind::Field, len),
            },
            '$' => self.lex_word(Kind::Variable, name_len(1)),
            c if is_alphanumeric(c) => {
                let len = name_len(0);
                let kind = match &rest[..len] {
                    "true" | "false" => Kind::Bool,
                    "block" | "break" | "continue" | "define" | "else" | "end" | "if" | "nil"
                    | "range" | "template" | "with" => Kind::Keyword,
                    _ => Kind::Identifier,
                };
                self.lex_word(kind, len)
            }
            ' '..='~' => self.take(Kind::Char, 1),
            c => self.lex_fail(format!(
                "unrecognized character in action: {}",
                describe_char(c)
            )),
        }
    }

    fn lex_word(&mut self, kind: Kind, len: usize) -> Token<'a> {
        let rest = &self.rest()[len..];
        match rest.chars().next() {
            Some(c) if !at_terminator(rest) => {
                self.lex_fail(format!("bad character {}", describe_char(c)))
            }
            _ => self.take(kind, len),
        }
    }

    fn lex_quoted(&mut self, kind: Kind, unterminated: &str) -> Token<'a> {
        let rest = self.rest().as_bytes();
        let mut len = 1;
        loop {
            match rest.get(len) {
                None | Some(b'\n') => return self.lex_fail(unterminated),
                Some(b'\\') if rest.get(len + 1).is_some_and(|b| *b != b'\n') => len += 2,
                Some(b'\\') => return self.lex_fail(unterminated),
                Some(b) if *b == rest[0] => return self.take(kind, len + 1),
                Some(_) => len += 1,
            }
        }
    }

    /// Takes anything that looks like a number, `-` included. [`check_number`]
    /// decides whether it is one.
    fn lex_number(&mut self) -> Token<'a> {
        let rest = self.rest();
        let (len, ok) = scan_number(rest);
        if ok && !rest[len..].starts_with(['+', '-']) {
            return self.take(Kind::Number, len);
        }
        let (more, ok_too) = if ok {
            scan_number(&rest[len..])
        } else {
            (0, false)
        };
        let number = &rest[..len + more];
        if ok_too && number.ends_with('i') {
            return self.take(Kind::Complex, number.len());
        }
        self.lex_fail(format!("bad number syntax: {number:?}"))
    }

    fn next(&mut self) -> Token<'a> {
        self.pushed.pop().unwrap_or_else(|| self.lex())
    }

    fn next_non_space(&mut self) -> Token<'a> {
        loop {
            let token = self.next();
            if token.kind != Kind::Space {
                return token;
            }
        }
    }

    /// Put back the token just read.
    fn backup(&mut self, token: Token<'a>) {
        self.pushed.push(token);
    }

    fn expect(&mut self, kind: Kind, context: &str) -> Result<Token<'a>, String> {
        let token = self.next_non_space();
        if token.kind == kind {
            Ok(token)
        } else {
            self.unexpected(token, context)
        }
    }

    // -- blocks -------------------------------------------------------------

    fn parse(&mut self) -> Result<(), String> {
        loop {
            let token = self.next_non_space();
            match token.kind {
                Kind::Eof if self.open.is_empty() => {
                    // The variables Prometheus puts in front of the template
                    // mean the root always has a body.
                    let name = self.name.clone().into_bytes();
                    return self.define(name, true);
                }
                Kind::Eof => return self.fail("unexpected EOF"),
                Kind::Text => self.has_content |= !token.val.trim().is_empty(),
                Kind::LeftDelim => self.action(token.at)?,
                _ => return self.unexpected(token, "input"),
            }
        }
    }

    /// Everything after a `{{`.
    ///
    /// `self.action` is cleared when an action ends, but a block's opening
    /// action stays current until something inside the block replaces it.
    fn action(&mut self, start: usize) -> Result<(), String> {
        let token = self.next_non_space();
        if token.is_keyword("define") && self.open.is_empty() {
            let name = self.next_non_space();
            let name = self.template_name(name, "define clause")?;
            let header = self.expect(Kind::RightDelim, "define clause")?.at;
            self.open_template("define clause", name, header);
            return Ok(());
        }
        self.action = Some(start);
        let keyword = if token.kind == Kind::Keyword {
            token.val
        } else {
            ""
        };
        match keyword {
            "if" => return self.open_block("if"),
            "with" => return self.open_block("with"),
            "range" => {
                self.open_block("range")?;
                self.range_depth += 1;
                return Ok(());
            }
            "block" => {
                let name = self.next_non_space();
                let name = self.template_name(name, "block clause")?;
                self.pipeline("block clause", Kind::RightDelim)?;
                self.action = None;
                self.open_template("block clause", name, self.latest);
                return Ok(());
            }
            "else" => self.else_action()?,
            "end" => {
                self.expect(Kind::RightDelim, "end")?;
                self.close_block()?;
            }
            "break" | "continue" => {
                let name = format!("{{{{{keyword}}}}}");
                self.expect(Kind::RightDelim, &name)?;
                if self.range_depth == 0 {
                    return self.fail(format!("{name} outside {{{{range}}}}"));
                }
            }
            "template" => {
                let name = self.next_non_space();
                self.template_name(name, "template clause")?;
                let token = self.next_non_space();
                if token.kind != Kind::RightDelim {
                    self.backup(token);
                    self.pipeline("template clause", Kind::RightDelim)?;
                }
            }
            _ => {
                self.backup(token);
                self.pipeline("command", Kind::RightDelim)?;
            }
        }
        self.has_content = true;
        self.action = None;
        Ok(())
    }

    fn open_block(&mut self, context: &'static str) -> Result<(), String> {
        let vars = self.vars.len();
        self.pipeline(context, Kind::RightDelim)?;
        self.open.push(Open {
            context,
            name: None,
            header: self.latest,
            in_else: false,
            vars,
            scope: self.scope,
            range_depth: self.range_depth,
        });
        Ok(())
    }

    /// A `{{define}}` or `{{block}}` body is a template of its own: it sees
    /// no variable and no `{{range}}` from outside.
    fn open_template(&mut self, context: &'static str, name: Vec<u8>, header: usize) {
        self.open.push(Open {
            context,
            name: Some(name),
            header,
            in_else: false,
            vars: self.vars.len(),
            scope: self.scope,
            range_depth: self.range_depth,
        });
        self.scope = self.vars.len();
        self.range_depth = 0;
        self.has_content = false;
    }

    fn close_block(&mut self) -> Result<(), String> {
        let Some(block) = self.open.pop() else {
            return self.fail("unexpected {{end}}");
        };
        self.vars.truncate(block.vars);
        self.scope = block.scope;
        self.range_depth = block.range_depth;
        match block.name {
            Some(name) => self.define(name, self.has_content),
            None => Ok(()),
        }
    }

    fn else_action(&mut self) -> Result<(), String> {
        // `{{else if}}` and `{{else with}}` leave their keyword in place.
        let chained = self.next_non_space();
        if chained.is_keyword("if") || chained.is_keyword("with") {
            self.backup(chained);
        } else if chained.kind != Kind::RightDelim {
            return self.unexpected(chained, "else");
        }
        self.action = None;
        let Some(block) = self.open.last_mut() else {
            return self.fail("unexpected {{else}}");
        };
        if block.name.is_some() {
            let context = block.context;
            if context == "block clause" {
                // Go reports this one from the template around the block.
                self.latest = block.header;
            }
            return self.fail(format!("unexpected {{{{else}}}} in {context}"));
        }
        if block.in_else {
            return self.fail("expected end; found {{else}}");
        }
        block.in_else = true;
        self.range_depth = block.range_depth;
        // `{{else if}}` goes on as the same block, one `{{end}}` closing the
        // whole chain. Any other pairing leaves the keyword for `parse`,
        // which has no place for it.
        if chained.is_keyword(block.context) {
            block.in_else = false;
            let context = block.context;
            self.next();
            self.pipeline(context, Kind::RightDelim)?;
        }
        Ok(())
    }

    fn template_name(&self, token: Token<'_>, context: &str) -> Result<Vec<u8>, String> {
        if token.kind != Kind::String {
            return self.unexpected(token, context);
        }
        unquote(token.val).map_or_else(|| self.fail("invalid syntax"), Ok)
    }

    /// `Tree.add`: one name may have one body.
    fn define(&mut self, name: Vec<u8>, has_content: bool) -> Result<(), String> {
        if has_content && let Some(name) = self.defined.replace(name) {
            return self.fail(format!(
                "template: multiple definition of template {:?}",
                String::from_utf8_lossy(&name)
            ));
        }
        Ok(())
    }

    // -- pipelines ----------------------------------------------------------

    fn pipeline(&mut self, context: &str, end: Kind) -> Result<(), String> {
        self.declarations(context)?;
        let mut stages = 0;
        let mut bad_stage = None;
        loop {
            let token = self.next_non_space();
            if token.kind == end {
                break;
            }
            if !token.starts_operand() {
                return self.unexpected(token, context);
            }
            self.backup(token);
            self.command()?;
            stages += 1;
            if stages > 1 && token.is_literal() {
                bad_stage.get_or_insert(stages);
            }
        }
        if stages == 0 {
            return self.fail(format!("missing value for {context}"));
        }
        match bad_stage {
            Some(stage) => self.fail(format!("non executable command in pipeline stage {stage}")),
            None => Ok(()),
        }
    }

    /// `$x :=`, `$x =`, and in a `range` also `$i, $x :=`.
    fn declarations(&mut self, context: &str) -> Result<(), String> {
        for declared in 1.. {
            let variable = self.next_non_space();
            if variable.kind != Kind::Variable {
                self.backup(variable);
                break;
            }
            let after = self.next();
            let next = if after.kind == Kind::Space {
                self.next_non_space()
            } else {
                after
            };
            let comma = next.kind == Kind::Char && next.val == ",";
            if next.kind != Kind::Assign && !comma {
                // Not a declaration. The space matters to `command`.
                self.backup(next);
                if after.kind == Kind::Space {
                    self.backup(after);
                }
                self.backup(variable);
                break;
            }
            self.vars.push(variable.val);
            if !comma {
                break;
            }
            if context != "range" || declared == 2 {
                return self.fail(format!("too many declarations in {context}"));
            }
            let token = self.next_non_space();
            self.backup(token);
            if !matches!(
                token.kind,
                Kind::Variable | Kind::RightDelim | Kind::RightParen
            ) {
                return self.fail("range can only initialize variables");
            }
        }
        Ok(())
    }

    /// Operands separated by spaces, up to and including a `|`.
    fn command(&mut self) -> Result<(), String> {
        loop {
            let operand = self.next_non_space();
            if operand.starts_operand() {
                self.operand(operand)?;
            } else {
                self.backup(operand);
            }
            let token = self.next();
            match token.kind {
                Kind::Space => {}
                Kind::Pipe => return Ok(()),
                Kind::RightDelim | Kind::RightParen => {
                    self.backup(token);
                    return Ok(());
                }
                _ => return self.unexpected(token, "operand"),
            }
        }
    }

    /// One operand and the `.Field`s after it.
    fn operand(&mut self, token: Token<'_>) -> Result<(), String> {
        let val = token.val;
        match token.kind {
            Kind::Identifier if !is_function(val) => {
                return self.fail(format!("function {val:?} not defined"));
            }
            Kind::Variable if val != "$" && !self.vars[self.scope..].contains(&val) => {
                return self.fail(format!("undefined variable {val:?}"));
            }
            Kind::Number | Kind::Complex => {
                if let Err(reason) = check_number(token) {
                    return self.fail(reason);
                }
            }
            Kind::String if unquote(val).is_none() => return self.fail("invalid syntax"),
            Kind::LeftParen => {
                if self.depth == MAX_DEPTH {
                    return self.fail("max expression depth exceeded");
                }
                self.depth += 1;
                self.pipeline("parenthesized pipeline", Kind::RightParen)?;
                self.depth -= 1;
            }
            _ => {}
        }
        let mut next = self.next();
        let has_field = next.kind == Kind::Field;
        while next.kind == Kind::Field {
            next = self.next();
        }
        self.backup(next);
        if has_field && token.is_literal() {
            return self.fail(format!("unexpected . after term {val:?}"));
        }
        Ok(())
    }
}

const SPACE: [char; 4] = [' ', '\t', '\r', '\n'];

/// The length of the right delimiter `rest` starts with, its trim marker
/// included.
fn right_delim(rest: &str) -> Option<usize> {
    if rest.starts_with("}}") {
        Some(2)
    } else {
        let marker = rest.strip_prefix(SPACE)?;
        marker.starts_with("-}}").then_some(4)
    }
}

/// `lexer.atTerminator`: what may follow a word.
fn at_terminator(rest: &str) -> bool {
    rest.is_empty()
        || rest.starts_with([' ', '\t', '\r', '\n', '.', ',', '|', ':', ')', '('])
        || rest.starts_with("}}")
}

fn is_alphanumeric(c: char) -> bool {
    c == '_' || c.is_alphanumeric()
}

/// Go's `%#U`: the code point, and the character when it can be printed.
fn describe_char(c: char) -> String {
    let code = format!("U+{:04X}", u32::from(c));
    if c.is_control() || c.is_whitespace() && c != ' ' {
        code
    } else {
        format!("{code} '{c}'")
    }
}

/// `lexer.scanNumber`: how far the number goes, and whether it ends there.
fn scan_number(text: &str) -> (usize, bool) {
    let bytes = text.as_bytes();
    let mut at = 0;
    let accept = |at: &mut usize, set: &[u8]| {
        let found = bytes.get(*at).is_some_and(|b| set.contains(b));
        *at += usize::from(found);
        found
    };
    accept(&mut at, b"+-");
    let (digits, exponent): (&[u8], &[u8]) = if !accept(&mut at, b"0") {
        (b"0123456789_", b"eE")
    } else if accept(&mut at, b"xX") {
        (b"0123456789abcdefABCDEF_", b"pP")
    } else if accept(&mut at, b"oO") {
        (b"01234567_", b"")
    } else if accept(&mut at, b"bB") {
        (b"01_", b"")
    } else {
        (b"0123456789_", b"eE")
    };
    while accept(&mut at, digits) {}
    if accept(&mut at, b".") {
        while accept(&mut at, digits) {}
    }
    if accept(&mut at, exponent) {
        accept(&mut at, b"+-");
        while accept(&mut at, b"0123456789_") {}
    }
    accept(&mut at, b"i");
    match text[at..].chars().next() {
        Some(c) if is_alphanumeric(c) => (at + c.len_utf8(), false),
        _ => (at, true),
    }
}

/// `Tree.newNumber`.
fn check_number(token: Token<'_>) -> Result<(), String> {
    let text = token.val;
    let is_float = |text: &str| {
        let plain = text.replace('_', "");
        underscores_ok(text) && (is_decimal_float(&plain) || is_hex_float(&plain))
    };
    if let Some(body) = text.strip_prefix('\'') {
        return match unquote_char(body, '\'', &mut Vec::new()) {
            None => Err("invalid syntax".to_owned()),
            Some("'") => Ok(()),
            Some(_) => Err(format!("malformed character constant: {text}")),
        };
    }
    if token.kind == Kind::Complex {
        // The second number starts at the last sign that is not part of an
        // exponent.
        let body = &text[..text.len() - 1];
        let split = body
            .rmatch_indices(['+', '-'])
            .map(|(at, _)| at)
            .find(|at| *at > 0 && !body[..*at].ends_with(['e', 'E', 'p', 'P']));
        return match split {
            Some(at) if is_float(&body[..at]) && is_float(&body[at..]) => Ok(()),
            _ => Err("syntax error scanning complex number".to_owned()),
        };
    }
    if text.strip_suffix('i').is_some_and(is_float)
        || underscores_ok(text) && parse_int(&text.replace('_', "")).is_some()
    {
        return Ok(());
    }
    match is_float(text) {
        // It looks like an integer, so it is one that does not fit.
        true if !text.contains(['.', 'e', 'E', 'p', 'P']) => {
            Err(format!("integer overflow: {text:?}"))
        }
        true => Ok(()),
        false => Err(format!("illegal number syntax: {text:?}")),
    }
}

/// `strconv.Unquote`. The result is bytes: `"\xff"` is a legal Go string.
fn unquote(text: &str) -> Option<Vec<u8>> {
    let quote = text.chars().next()?;
    let mut body = text[1..].strip_suffix(quote)?;
    if quote == '`' {
        return Some(body.bytes().filter(|b| *b != b'\r').collect());
    }
    let mut out = Vec::with_capacity(body.len());
    while !body.is_empty() {
        body = unquote_char(body, quote, &mut out)?;
    }
    Some(out)
}

/// `strconv.UnquoteChar`: decode one character into `out` and return the rest.
fn unquote_char<'a>(text: &'a str, quote: char, out: &mut Vec<u8>) -> Option<&'a str> {
    let mut chars = text.chars();
    let mut push = |c: char| out.extend_from_slice(c.encode_utf8(&mut [0; 4]).as_bytes());
    let first = chars.next().filter(|c| *c != quote)?;
    if first != '\\' {
        push(first);
        return Some(chars.as_str());
    }
    let digits = chars.as_str();
    let escape = chars.next()?;
    let (radix, digits, len) = match escape {
        'x' => (16, chars.as_str(), 2),
        'u' => (16, chars.as_str(), 4),
        'U' => (16, chars.as_str(), 8),
        '0'..='7' => (8, digits, 3),
        _ => {
            push(match escape {
                'a' => '\x07',
                'b' => '\x08',
                'f' => '\x0c',
                'n' => '\n',
                'r' => '\r',
                't' => '\t',
                'v' => '\x0b',
                '\\' => '\\',
                // The other kind of quote needs no escape and may not have one.
                c if c == quote => c,
                _ => return None,
            });
            return Some(chars.as_str());
        }
    };
    let (digits, rest) = digits.split_at_checked(len)?;
    if digits.starts_with('+') {
        return None;
    }
    let value = u32::from_str_radix(digits, radix).ok()?;
    if len < 4 {
        // `\x` and octal escapes are one raw byte.
        out.push(u8::try_from(value).ok()?);
    } else {
        push(char::from_u32(value)?);
    }
    Some(rest)
}

/// The functions `text/template` has built in, and the ones Prometheus adds.
fn is_function(name: &str) -> bool {
    const FUNCTIONS: &str = " and call eq ge gt html index js le len lt ne not or print printf \
        println slice urlquery \
        args externalURL first graphLink humanize humanize1024 humanizeDuration \
        humanizePercentage humanizeTimestamp label match now parseDuration pathPrefix query \
        reReplaceAll safeHtml sortByLabel stripDomain stripPort strvalue tableLink title \
        toDuration toLower toTime toUpper urlQueryEscape value ";
    FUNCTIONS.split(' ').any(|function| function == name)
}

#[cfg(test)]
mod tests {
    use super::{MAX_DEPTH, check};

    const NAME: &str = "__alert_X";

    fn alert(body: &str) -> Result<(), String> {
        check("X", body)
    }

    fn ok(body: &str) {
        if let Err(message) = alert(body) {
            panic!("{body}: {message}");
        }
    }

    fn err(body: &str) -> String {
        alert(body).expect_err(body)
    }

    /// `template: __alert_X:1: <reason>`, which is what Go prints.
    fn at_line_1(reason: &str) -> String {
        format!("template: {NAME}:1: {reason}")
    }

    #[test]
    fn prelude_variables_and_field_access_parse() {
        ok("{{ $labels.instance }}");
        ok("{{ $.labels.service }}");
        ok("{{ humanize 1 }}");
        ok("{{ if eq 1 1 }}yes{{ end }}");
    }

    #[test]
    fn undefined_variables_match_go() {
        assert_eq!(
            err("{{ $label.instance }}"),
            at_line_1("undefined variable \"$label\"")
        );
        assert_eq!(
            err("{{$this_is_wrong}}"),
            at_line_1("undefined variable \"$this_is_wrong\"")
        );
    }

    #[test]
    fn star_is_not_an_operator() {
        assert_eq!(
            err("{{$labels.quantile * 100}}"),
            at_line_1("unexpected \"*\" in operand")
        );
    }

    #[test]
    fn pipelines_parse() {
        ok("{{ $value | humanize }}");
        ok("{{ $value | printf \"%.2f\" }}");
        ok("{{ $labels.instance | toUpper | title }}");
        ok("{{ humanize | humanize }}");
        ok("{{ printf \"%s\" ($value | humanize) }}");
        assert_eq!(
            err("{{ 1 | 2 }}"),
            at_line_1("non executable command in pipeline stage 2")
        );
        assert_eq!(
            err("{{ humanize | \"x\" }}"),
            at_line_1("non executable command in pipeline stage 2")
        );
        assert_eq!(
            err("{{ | humanize }}"),
            at_line_1("unexpected \"|\" in command")
        );
    }

    #[test]
    fn control_blocks_parse() {
        ok("{{ if eq 1 1 }}a{{ else if eq 2 2 }}b{{ else }}c{{ end }}");
        ok("{{ range $k, $v := $labels }}{{ $k }}{{ break }}{{ end }}");
        ok("{{ range $labels }}{{ continue }}{{ end }}");
        ok("{{ with $value }}x{{ else }}y{{ end }}");
        ok("{{ with $value }}{{ else with $labels }}{{ end }}");
        ok("{{ template \"nope\" }}");
        ok("{{ template \"nope\" $value }}");
        assert_eq!(err("{{ break }}"), at_line_1("{{break}} outside {{range}}"));
        assert_eq!(
            err("{{ continue }}"),
            at_line_1("{{continue}} outside {{range}}")
        );
        assert_eq!(err("{{ end }}"), at_line_1("unexpected {{end}}"));
        assert_eq!(err("{{ else }}"), at_line_1("unexpected {{else}}"));
        assert_eq!(err("{{ if eq 1 1 }}a"), at_line_1("unexpected EOF"));
        // A `{{range}}` body does not carry its loop into a nested define.
        assert_eq!(
            err("{{ range $labels }}{{ define \"d\" }}{{ break }}{{ end }}{{ end }}"),
            at_line_1("unexpected <define> in command")
        );
    }

    #[test]
    fn comments_and_trim_markers_parse() {
        ok("{{/* a comment */}}");
        ok("a {{- \" x\" -}} b");
        ok("{{- if eq 1 1 -}}x{{- end -}}");
        assert_eq!(err("{{/* unclosed"), at_line_1("unclosed comment"));
    }

    #[test]
    fn number_literals_are_validated_like_go() {
        ok("{{ 1 }}");
        ok("{{ -1 }}");
        ok("{{ +1 }}");
        ok("{{ 1.5 }}");
        ok("{{ 1e3 }}");
        ok("{{ 0b101 }}");
        ok("{{ 0x1f }}");
        ok("{{ 1i }}");
        ok("{{ 1+2i }}");
        // The lexer hands over a bare sign; Go's newNumber is what rejects it.
        assert_eq!(
            err("{{ $value - 1 }}"),
            at_line_1("illegal number syntax: \"-\"")
        );
        assert_eq!(
            err("{{ $value + 1 }}"),
            at_line_1("illegal number syntax: \"+\"")
        );
        assert_eq!(err("{{ 0x }}"), at_line_1("illegal number syntax: \"0x\""));
        assert_eq!(err("{{ 0b }}"), at_line_1("illegal number syntax: \"0b\""));
        assert_eq!(err("{{ 0o }}"), at_line_1("illegal number syntax: \"0o\""));
        assert_eq!(err("{{ 089 }}"), at_line_1("integer overflow: \"089\""));
    }

    /// A hexadecimal float needs mantissa digits and an exponent.
    #[test]
    fn hexadecimal_floats_need_a_complete_exponent() {
        ok("{{ 0x1p-2 }}");
        ok("{{ 0X1P-2 }}");
        ok("{{ 0x1.8p1 }}");
        ok("{{ 0x1p1i }}");
        assert_eq!(
            err("{{ 0xp }}"),
            at_line_1("illegal number syntax: \"0xp\"")
        );
        assert_eq!(
            err("{{ 0x1p }}"),
            at_line_1("illegal number syntax: \"0x1p\"")
        );
    }

    /// Go's `strconv` only allows `_` between two digits, or between a base
    /// prefix and a digit.
    #[test]
    fn underscores_only_separate_digits() {
        ok("{{ 1_2 }}");
        ok("{{ 1_000.5 }}");
        ok("{{ 0b1_1 }}");
        ok("{{ 0x_1f }}");
        ok("{{ 0_1 }}");
        ok("{{ 1_0e3 }}");
        ok("{{ 1_000i }}");
        assert_eq!(
            err("{{ 1__2 }}"),
            at_line_1("illegal number syntax: \"1__2\"")
        );
        assert_eq!(err("{{ 1_ }}"), at_line_1("illegal number syntax: \"1_\""));
    }

    /// `ParseFloat` fails on overflow and succeeds on underflow, so `1e309`
    /// is not a number and `1e-9999` is a plain zero.
    #[test]
    fn a_float_that_overflows_is_not_a_number() {
        ok("{{ 1e308 }}");
        ok("{{ 1e-9999 }}");
        assert_eq!(
            err("{{ 1e309 }}"),
            at_line_1("illegal number syntax: \"1e309\"")
        );
        assert_eq!(
            err("{{ -1e9999 }}"),
            at_line_1("illegal number syntax: \"-1e9999\"")
        );
        assert_eq!(
            err("{{ 1e9999i }}"),
            at_line_1("illegal number syntax: \"1e9999i\"")
        );
    }

    /// `ParseUint` takes no sign, so the same digits are an integer on their
    /// own and an overflowing float with a `+` in front.
    #[test]
    fn unsigned_literals_stop_at_the_uint64_range() {
        ok("{{ 18446744073709551615 }}");
        ok("{{ 9223372036854775808 }}");
        ok("{{ 0x8000000000000000 }}");
        ok("{{ -9223372036854775808 }}");
        ok("{{ -0x8000000000000000 }}");
        ok("{{ -0 }}");
        assert_eq!(
            err("{{ +18446744073709551615 }}"),
            at_line_1("integer overflow: \"+18446744073709551615\"")
        );
        assert_eq!(
            err("{{ -9223372036854775809 }}"),
            at_line_1("integer overflow: \"-9223372036854775809\"")
        );
        // A sign inside the digits never reaches `newNumber`: the lexer's
        // own scan stops first, as it does in Go.
        assert_eq!(err("{{ ++10 }}"), at_line_1("bad number syntax: \"++10\""));
        assert_eq!(
            err("{{ 0x+10 }}"),
            at_line_1("bad number syntax: \"0x+10\"")
        );
    }

    #[test]
    fn an_empty_character_constant_is_invalid_syntax() {
        assert_eq!(err("{{ '' }}"), at_line_1("invalid syntax"));
    }

    #[test]
    fn character_constants_are_validated_like_go() {
        ok("{{ 'a' }}");
        ok("{{ '\\n' }}");
        assert_eq!(
            err("{{ 'ab' }}"),
            at_line_1("malformed character constant: 'ab'")
        );
        assert_eq!(
            err("{{ 'a\\\"' }}"),
            at_line_1("malformed character constant: 'a\\\"'")
        );
    }

    #[test]
    fn string_escapes_follow_strconv_unquote() {
        ok("{{ \"a\\\"b\" }}");
        ok("{{ \"\\377\" }}");
        ok("{{ \"\\xff\" }}");
        ok("{{ \"\\u00e9\" }}");
        ok("{{ `raw \\n string` }}");
        // `\'` is only legal inside a character constant.
        assert_eq!(err("{{ \"a\\'b\" }}"), at_line_1("invalid syntax"));
        // An octal escape is exactly three digits and at most 255.
        assert_eq!(err("{{ \"\\0\" }}"), at_line_1("invalid syntax"));
        assert_eq!(err("{{ \"\\400\" }}"), at_line_1("invalid syntax"));
        assert_eq!(err("{{ \"\\q\" }}"), at_line_1("invalid syntax"));
    }

    /// Go parses a `{{block}}` or `{{define}}` body as a template of its
    /// own, so neither the enclosing `{{range}}` nor the variables declared
    /// around it reach inside.
    #[test]
    fn a_block_body_starts_its_own_scope_and_range_nesting() {
        assert_eq!(
            err("{{ range $labels }}{{ block \"d\" . }}{{ break }}{{ end }}{{ end }}"),
            at_line_1("{{break}} outside {{range}}")
        );
        assert_eq!(
            err("{{ range $labels }}{{ block \"d\" . }}{{ continue }}{{ end }}{{ end }}"),
            at_line_1("{{continue}} outside {{range}}")
        );
        assert_eq!(
            err("{{ block \"d\" . }}{{ $labels }}{{ end }}"),
            at_line_1("undefined variable \"$labels\"")
        );
        assert_eq!(
            err("{{ define \"d\" }}{{ $labels }}{{ end }}"),
            at_line_1("undefined variable \"$labels\"")
        );
        // A variable the body declares is gone once the body ends, and the
        // body's own `{{range}}` makes `{{break}}` legal again.
        assert_eq!(
            err("{{ block \"d\" . }}{{ $x := 1 }}{{ end }}{{ $x }}"),
            at_line_1("undefined variable \"$x\"")
        );
        ok("{{ block \"d\" . }}{{ range $ }}{{ break }}{{ end }}{{ end }}");
    }

    #[test]
    fn a_definition_may_be_repeated_only_while_one_body_is_empty() {
        ok("{{ define \"a\" }}{{ end }}{{ define \"a\" }}hi{{ end }}");
        ok("{{ define \"a\" }}hi{{ end }}{{ define \"a\" }}{{ end }}");
        // Whitespace-only text is an empty body.
        ok("{{ define \"a\" }}hi{{ end }}{{ define \"a\" }}   {{ end }}");
        assert_eq!(
            err("{{ define \"a\" }}hi{{ end }}{{ define \"a\" }}there{{ end }}"),
            at_line_1("template: multiple definition of template \"a\"")
        );
        assert_eq!(
            err("{{ block \"b\" . }}x{{ end }}{{ block \"b\" . }}y{{ end }}"),
            at_line_1("template: multiple definition of template \"b\"")
        );
    }

    #[test]
    fn the_root_template_takes_part_in_the_same_name_set() {
        // The prelude gives the root a body, so redefining the root's own
        // name collides with it.
        assert_eq!(
            err("{{ define \"__alert_X\" }}hi{{ end }}"),
            at_line_1("template: multiple definition of template \"__alert_X\"")
        );
        // An empty redefinition does not.
        ok("{{ define \"__alert_X\" }}{{ end }}");
        // Neither does one under a different alert name.
        assert!(check("Y", "{{ define \"__alert_X\" }}hi{{ end }}").is_ok());
    }

    /// Blocks nest on the heap, so only parentheses need a cap.
    #[test]
    fn deep_nesting_does_not_overflow_the_stack() {
        let blocks = |depth: usize| "{{ if 1 }}".repeat(depth) + "x" + &"{{ end }}".repeat(depth);
        let parens = |depth: usize| {
            format!(
                "{{{{ print {}1{} }}}}",
                "(".repeat(depth),
                ")".repeat(depth)
            )
        };
        let cap = usize::try_from(MAX_DEPTH).unwrap();
        // 2 MiB is what a spawned thread gets by default.
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                ok(&blocks(10_000));
                ok(&parens(cap));
                assert_eq!(
                    err(&parens(cap + 1)),
                    at_line_1("max expression depth exceeded")
                );
            })
            .unwrap()
            .join()
            .expect("deep nesting must not overflow the stack");
    }

    /// The wording Go's lexer uses, which `unexpected` passes through.
    #[test]
    fn lexical_errors_match_go() {
        assert_eq!(err("{{ $value-1 }}"), at_line_1("bad character U+002D '-'"));
        assert_eq!(
            err("{{ \u{1} }}"),
            at_line_1("unrecognized character in action: U+0001")
        );
        assert_eq!(err("{{ 1.Foo }}"), at_line_1("bad number syntax: \"1.F\""));
        assert_eq!(
            err("{{ (1).Foo }}{{ true.Foo }}"),
            at_line_1("unexpected . after term \"true\"")
        );
        // An error on a later line says where its action began.
        assert_eq!(
            err("{{ if\n\n \"a }}"),
            "template: __alert_X:3: unterminated quoted string in action started at __alert_X:1"
        );
    }
}
