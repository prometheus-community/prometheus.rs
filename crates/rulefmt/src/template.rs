//! Parse-only check for alert label and annotation templates.
//!
//! Prometheus calls `text/template` `Parse` and does not execute the
//! template. This is that parser: the same delimiters, the same keywords,
//! and the same error text (`template: name:line: ...`).

use std::collections::HashSet;

use crate::quote::go_quote;

const LEFT: &str = "{{";
const RIGHT: &str = "}}";
const MAX_STACK: i32 = 10_000;

/// Returns `Ok` when `text` parses as a Go template under `name`.
pub(crate) fn check(name: &str, text: &str) -> Result<(), String> {
    Parser::new(name, text).parse_top()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Error,
    Bool,
    Char,
    CharConstant,
    Comment,
    Complex,
    Assign,
    Declare,
    Eof,
    Field,
    Identifier,
    LeftDelim,
    LeftParen,
    Number,
    Pipe,
    RawString,
    RightDelim,
    RightParen,
    Space,
    String,
    Text,
    Variable,
    Block,
    Break,
    Continue,
    Dot,
    Define,
    Else,
    End,
    If,
    Nil,
    Range,
    Template,
    With,
}

impl Kind {
    fn is_keyword(self) -> bool {
        matches!(
            self,
            Kind::Block
                | Kind::Break
                | Kind::Continue
                | Kind::Dot
                | Kind::Define
                | Kind::Else
                | Kind::End
                | Kind::If
                | Kind::Nil
                | Kind::Range
                | Kind::Template
                | Kind::With
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Item {
    typ: Kind,
    val: String,
    line: i32,
}

impl Item {
    fn blank() -> Self {
        Self {
            typ: Kind::Eof,
            val: String::new(),
            line: 1,
        }
    }
}

fn item_string(item: &Item) -> String {
    if item.typ == Kind::Eof {
        return "EOF".to_string();
    }
    if item.typ == Kind::Error {
        return item.val.clone();
    }
    if item.typ.is_keyword() {
        return format!("<{}>", item.val);
    }
    if item.val.chars().count() > 10 {
        let head: String = item.val.chars().take(10).collect();
        return format!("{head:?}...");
    }
    format!("{:?}", item.val)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TermKind {
    Bool,
    Dot,
    Nil,
    Number,
    String,
    Other,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EndMarker {
    None,
    End,
    Else,
}

impl EndMarker {
    fn label(self) -> &'static str {
        match self {
            EndMarker::None => "",
            EndMarker::End => "{{end}}",
            EndMarker::Else => "{{else}}",
        }
    }
}

enum Mode {
    Text,
    LeftDelim,
    Comment,
    RightDelim,
    Inside,
    Space,
    Identifier,
    Number,
    Quote,
    RawQuote,
    Char,
    Field,
    Variable,
    Stop,
}

struct Lexer<'a> {
    input: &'a str,
    pos: usize,
    start: usize,
    line: i32,
    start_line: i32,
    paren_depth: i32,
    inside_action: bool,
    at_eof: bool,
    failed: bool,
    item: Item,
}

impl<'a> Lexer<'a> {
    fn new(input: &'a str) -> Self {
        Self {
            input,
            pos: 0,
            start: 0,
            line: 1,
            start_line: 1,
            paren_depth: 0,
            inside_action: false,
            at_eof: false,
            failed: false,
            item: Item::blank(),
        }
    }

    fn next_item(&mut self) -> Item {
        if self.failed {
            return Item {
                typ: Kind::Eof,
                val: String::new(),
                line: self.line,
            };
        }
        self.item = Item {
            typ: Kind::Eof,
            val: String::new(),
            line: self.start_line,
        };
        let mut mode = if self.inside_action {
            Mode::Inside
        } else {
            Mode::Text
        };
        loop {
            mode = match mode {
                Mode::Text => self.lex_text(),
                Mode::LeftDelim => self.lex_left_delim(),
                Mode::Comment => self.lex_comment(),
                Mode::RightDelim => self.lex_right_delim(),
                Mode::Inside => self.lex_inside(),
                Mode::Space => self.lex_space(),
                Mode::Identifier => self.lex_identifier(),
                Mode::Number => self.lex_number(),
                Mode::Quote => self.lex_quote(),
                Mode::RawQuote => self.lex_raw_quote(),
                Mode::Char => self.lex_char(),
                Mode::Field => self.lex_field(),
                Mode::Variable => self.lex_variable(),
                Mode::Stop => break,
            };
        }
        self.item.clone()
    }

    fn rest(&self) -> &str {
        self.input.get(self.pos..).unwrap_or("")
    }

    fn rest_from(&self, pos: usize) -> &str {
        self.input.get(pos..).unwrap_or("")
    }

    fn next_char(&mut self) -> Option<char> {
        if self.pos >= self.input.len() {
            self.at_eof = true;
            return None;
        }
        let ch = self.input[self.pos..].chars().next()?;
        self.pos += ch.len_utf8();
        if ch == '\n' {
            self.line += 1;
        }
        Some(ch)
    }

    fn backup_char(&mut self) {
        if self.at_eof || self.pos == 0 {
            return;
        }
        let ch = self.input[..self.pos].chars().next_back().unwrap();
        self.pos -= ch.len_utf8();
        if ch == '\n' {
            self.line -= 1;
        }
    }

    fn peek_char(&mut self) -> Option<char> {
        let ch = self.next_char();
        self.backup_char();
        ch
    }

    fn this_item(&mut self, typ: Kind) -> Item {
        let val = self.input[self.start..self.pos].to_string();
        let item = Item {
            typ,
            val,
            line: self.start_line,
        };
        self.start = self.pos;
        self.start_line = self.line;
        item
    }

    fn ignore(&mut self) {
        self.line += count_newlines(&self.input[self.start..self.pos]);
        self.start = self.pos;
        self.start_line = self.line;
    }

    fn errorf(&mut self, msg: String) -> Mode {
        self.item = Item {
            typ: Kind::Error,
            val: msg,
            line: self.start_line,
        };
        self.failed = true;
        Mode::Stop
    }

    fn accept(&mut self, valid: &str) -> bool {
        match self.next_char() {
            Some(r) if valid.contains(r) => true,
            _ => {
                self.backup_char();
                false
            }
        }
    }

    fn accept_run(&mut self, valid: &str) {
        while self.peek_char().is_some_and(|r| valid.contains(r)) {
            self.next_char();
        }
    }

    fn at_right_delim(&self) -> (bool, bool) {
        let rest = self.rest();
        if has_right_trim_marker(rest) && self.rest_from(self.pos + 2).starts_with(RIGHT) {
            return (true, true);
        }
        if rest.starts_with(RIGHT) {
            return (true, false);
        }
        (false, false)
    }

    fn at_terminator(&mut self) -> bool {
        match self.peek_char() {
            None => true,
            Some(r) if is_space_char(r) => true,
            Some('.' | ',' | '|' | ':' | ')' | '(') => true,
            _ => self.rest().starts_with(RIGHT),
        }
    }

    fn lex_text(&mut self) -> Mode {
        if let Some(x) = self.rest().find(LEFT) {
            if x > 0 {
                self.pos += x;
                let mut trim_length = 0;
                let delim_end = self.pos + LEFT.len();
                if has_left_trim_marker(self.rest_from(delim_end)) {
                    trim_length = right_trim_length(&self.input[self.start..self.pos]);
                }
                self.pos -= trim_length;
                self.line += count_newlines(&self.input[self.start..self.pos]);
                let item = self.this_item(Kind::Text);
                self.pos += trim_length;
                self.ignore();
                if !item.val.is_empty() {
                    self.item = item;
                    return Mode::Stop;
                }
            }
            return Mode::LeftDelim;
        }
        self.pos = self.input.len();
        if self.pos > self.start {
            self.line += count_newlines(&self.input[self.start..self.pos]);
            self.item = self.this_item(Kind::Text);
            return Mode::Stop;
        }
        self.item = self.this_item(Kind::Eof);
        Mode::Stop
    }

    fn lex_left_delim(&mut self) -> Mode {
        self.pos += LEFT.len();
        let trim_space = has_left_trim_marker(self.rest());
        let after = if trim_space { 2 } else { 0 };
        if self.rest_from(self.pos + after).starts_with("/*") {
            self.pos += after;
            self.ignore();
            return Mode::Comment;
        }
        let item = self.this_item(Kind::LeftDelim);
        self.inside_action = true;
        self.pos += after;
        self.ignore();
        self.paren_depth = 0;
        self.item = item;
        Mode::Stop
    }

    fn lex_comment(&mut self) -> Mode {
        self.pos += 2;
        let Some(x) = self.rest().find("*/") else {
            return self.errorf("unclosed comment".to_string());
        };
        self.pos += x + 2;
        let (delim, trim_space) = self.at_right_delim();
        if !delim {
            return self.errorf("comment ends before closing delimiter".to_string());
        }
        self.line += count_newlines(&self.input[self.start..self.pos]);
        let _item = self.this_item(Kind::Comment);
        if trim_space {
            self.pos += 2;
        }
        self.pos += RIGHT.len();
        if trim_space {
            self.pos += left_trim_length(self.rest());
        }
        self.ignore();
        Mode::Text
    }

    fn lex_right_delim(&mut self) -> Mode {
        let (_, trim_space) = self.at_right_delim();
        if trim_space {
            self.pos += 2;
            self.ignore();
        }
        self.pos += RIGHT.len();
        let item = self.this_item(Kind::RightDelim);
        if trim_space {
            self.pos += left_trim_length(self.rest());
            self.ignore();
        }
        self.inside_action = false;
        self.item = item;
        Mode::Stop
    }

    fn lex_inside(&mut self) -> Mode {
        let (delim, _) = self.at_right_delim();
        if delim {
            if self.paren_depth == 0 {
                return Mode::RightDelim;
            }
            return self.errorf("unclosed left paren".to_string());
        }
        let Some(r) = self.next_char() else {
            return self.errorf("unclosed action".to_string());
        };
        if is_space_char(r) {
            self.backup_char();
            return Mode::Space;
        }
        match r {
            '=' => {
                self.item = self.this_item(Kind::Assign);
                Mode::Stop
            }
            ':' => {
                if self.next_char() != Some('=') {
                    return self.errorf("expected :=".to_string());
                }
                self.item = self.this_item(Kind::Declare);
                Mode::Stop
            }
            '|' => {
                self.item = self.this_item(Kind::Pipe);
                Mode::Stop
            }
            '"' => Mode::Quote,
            '`' => Mode::RawQuote,
            '$' => Mode::Variable,
            '\'' => Mode::Char,
            '.' => {
                let at_end = self.pos >= self.input.len();
                let next_digit = self
                    .input
                    .as_bytes()
                    .get(self.pos)
                    .is_some_and(u8::is_ascii_digit);
                if !at_end && !next_digit {
                    return Mode::Field;
                }
                self.backup_char();
                Mode::Number
            }
            '+' | '-' => {
                self.backup_char();
                Mode::Number
            }
            c if c.is_ascii_digit() => {
                self.backup_char();
                Mode::Number
            }
            c if is_alpha_numeric(c) => {
                self.backup_char();
                Mode::Identifier
            }
            '(' => {
                self.paren_depth += 1;
                self.item = self.this_item(Kind::LeftParen);
                Mode::Stop
            }
            ')' => {
                self.paren_depth -= 1;
                if self.paren_depth < 0 {
                    return self.errorf("unexpected right paren".to_string());
                }
                self.item = self.this_item(Kind::RightParen);
                Mode::Stop
            }
            c if c.is_ascii() && !c.is_ascii_control() => {
                self.item = self.this_item(Kind::Char);
                Mode::Stop
            }
            c => self.errorf(format!(
                "unrecognized character in action: U+{cp:04X}",
                cp = c as u32
            )),
        }
    }

    fn lex_space(&mut self) -> Mode {
        let mut num_spaces = 0;
        loop {
            match self.peek_char() {
                Some(r) if is_space_char(r) => {
                    self.next_char();
                    num_spaces += 1;
                }
                _ => break,
            }
        }
        if self.pos > 0
            && has_right_trim_marker(self.rest_from(self.pos - 1))
            && self.rest_from(self.pos + 1).starts_with(RIGHT)
        {
            self.backup_char();
            if num_spaces == 1 {
                return Mode::RightDelim;
            }
        }
        self.item = self.this_item(Kind::Space);
        Mode::Stop
    }

    fn lex_identifier(&mut self) -> Mode {
        let word = self.scan_name();
        let word = match word {
            Ok(word) => word,
            Err(mode) => return mode,
        };
        if let Some(kind) = keyword(&word) {
            self.item = self.this_item(kind);
            return Mode::Stop;
        }
        if word == "true" || word == "false" {
            self.item = self.this_item(Kind::Bool);
            return Mode::Stop;
        }
        self.item = self.this_item(Kind::Identifier);
        Mode::Stop
    }

    fn lex_field(&mut self) -> Mode {
        self.lex_field_or_variable(Kind::Field)
    }

    fn lex_variable(&mut self) -> Mode {
        if self.at_terminator() {
            self.item = self.this_item(Kind::Variable);
            return Mode::Stop;
        }
        self.lex_field_or_variable(Kind::Variable)
    }

    fn lex_field_or_variable(&mut self, typ: Kind) -> Mode {
        if self.at_terminator() {
            let kind = if typ == Kind::Variable {
                Kind::Variable
            } else {
                Kind::Dot
            };
            self.item = self.this_item(kind);
            return Mode::Stop;
        }
        if self.scan_name().is_err() {
            return Mode::Stop;
        }
        self.item = self.this_item(typ);
        Mode::Stop
    }

    fn scan_name(&mut self) -> Result<String, Mode> {
        loop {
            match self.next_char() {
                Some(r) if is_alpha_numeric(r) => {}
                other => {
                    self.backup_char();
                    let word = self.input[self.start..self.pos].to_string();
                    if !self.at_terminator() {
                        let shown = other.unwrap_or('\u{FFFD}');
                        return Err(
                            self.errorf(format!("bad character U+{cp:04X}", cp = shown as u32))
                        );
                    }
                    return Ok(word);
                }
            }
        }
    }

    fn lex_char(&mut self) -> Mode {
        self.lex_quoted('\'', "unterminated character constant", Kind::CharConstant)
    }

    fn lex_quote(&mut self) -> Mode {
        self.lex_quoted('"', "unterminated quoted string", Kind::String)
    }

    fn lex_quoted(&mut self, end: char, err: &str, kind: Kind) -> Mode {
        loop {
            match self.next_char() {
                Some('\\') => {
                    if !matches!(self.next_char(), Some(r) if r != '\n') {
                        return self.errorf(err.to_string());
                    }
                }
                Some(r) if r == end => {
                    self.item = self.this_item(kind);
                    return Mode::Stop;
                }
                Some('\n') | None => return self.errorf(err.to_string()),
                Some(_) => {}
            }
        }
    }

    fn lex_raw_quote(&mut self) -> Mode {
        loop {
            match self.next_char() {
                None => return self.errorf("unterminated raw quoted string".to_string()),
                Some('`') => {
                    self.item = self.this_item(Kind::RawString);
                    return Mode::Stop;
                }
                Some(_) => {}
            }
        }
    }

    fn lex_number(&mut self) -> Mode {
        if !self.scan_number() {
            let bad = &self.input[self.start..self.pos];
            return self.errorf(format!("bad number syntax: {}", go_quote(bad)));
        }
        if matches!(self.peek_char(), Some('+' | '-')) {
            if !self.scan_number() || self.input.as_bytes().get(self.pos - 1) != Some(&b'i') {
                let bad = &self.input[self.start..self.pos];
                return self.errorf(format!("bad number syntax: {}", go_quote(bad)));
            }
            self.item = self.this_item(Kind::Complex);
            return Mode::Stop;
        }
        self.item = self.this_item(Kind::Number);
        Mode::Stop
    }

    fn scan_number(&mut self) -> bool {
        self.accept("+-");
        let mut digits = "0123456789_";
        if self.accept("0") {
            if self.accept("xX") {
                digits = "0123456789abcdefABCDEF_";
            } else if self.accept("oO") {
                digits = "01234567_";
            } else if self.accept("bB") {
                digits = "01_";
            }
        }
        self.accept_run(digits);
        if self.accept(".") {
            self.accept_run(digits);
        }
        if digits.len() == 11 && self.accept("eE") {
            self.accept("+-");
            self.accept_run("0123456789_");
        }
        if digits.len() == 23 && self.accept("pP") {
            self.accept("+-");
            self.accept_run("0123456789_");
        }
        self.accept("i");
        if self.peek_char().is_some_and(is_alpha_numeric) {
            self.next_char();
            return false;
        }
        true
    }
}

fn keyword(word: &str) -> Option<Kind> {
    Some(match word {
        "block" => Kind::Block,
        "break" => Kind::Break,
        "continue" => Kind::Continue,
        "define" => Kind::Define,
        "else" => Kind::Else,
        "end" => Kind::End,
        "if" => Kind::If,
        "range" => Kind::Range,
        "nil" => Kind::Nil,
        "template" => Kind::Template,
        "with" => Kind::With,
        _ => return None,
    })
}

fn is_space_char(r: char) -> bool {
    matches!(r, ' ' | '\t' | '\r' | '\n')
}

fn is_alpha_numeric(r: char) -> bool {
    r == '_' || r.is_alphabetic() || r.is_numeric()
}

fn count_newlines(s: &str) -> i32 {
    s.bytes().filter(|b| *b == b'\n').count() as i32
}

fn right_trim_length(s: &str) -> usize {
    let trimmed = s.trim_end_matches([' ', '\t', '\r', '\n']);
    s.len() - trimmed.len()
}

fn left_trim_length(s: &str) -> usize {
    let trimmed = s.trim_start_matches([' ', '\t', '\r', '\n']);
    s.len() - trimmed.len()
}

fn has_left_trim_marker(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && b[0] == b'-' && is_space_byte(b[1])
}

fn has_right_trim_marker(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() >= 2 && is_space_byte(b[0]) && b[1] == b'-'
}

fn is_space_byte(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}

fn is_operand_start(kind: Kind) -> bool {
    matches!(
        kind,
        Kind::Bool
            | Kind::CharConstant
            | Kind::Complex
            | Kind::Dot
            | Kind::Field
            | Kind::Identifier
            | Kind::Number
            | Kind::Nil
            | Kind::RawString
            | Kind::String
            | Kind::Variable
            | Kind::LeftParen
    )
}

fn is_function(name: &str) -> bool {
    FUNCTIONS.binary_search(&name).is_ok()
}

const FUNCTIONS: &[&str] = &[
    "and",
    "args",
    "call",
    "eq",
    "externalURL",
    "first",
    "ge",
    "graphLink",
    "gt",
    "html",
    "humanize",
    "humanize1024",
    "humanizeDuration",
    "humanizePercentage",
    "humanizeTimestamp",
    "index",
    "js",
    "label",
    "le",
    "len",
    "lt",
    "match",
    "ne",
    "not",
    "now",
    "or",
    "parseDuration",
    "pathPrefix",
    "print",
    "printf",
    "println",
    "query",
    "reReplaceAll",
    "safeHtml",
    "slice",
    "sortByLabel",
    "stripDomain",
    "stripPort",
    "strvalue",
    "tableLink",
    "title",
    "toDuration",
    "toLower",
    "toTime",
    "toUpper",
    "urlQueryEscape",
    "urlquery",
    "value",
];

struct Parser<'a> {
    lexer: Lexer<'a>,
    parse_name: String,
    token: [Item; 3],
    peek_count: usize,
    vars: Vec<String>,
    action_line: i32,
    range_depth: i32,
    stack_depth: i32,
    defined: HashSet<String>,
}

impl<'a> Parser<'a> {
    fn new(name: &str, text: &'a str) -> Self {
        Self {
            lexer: Lexer::new(text),
            parse_name: name.to_string(),
            token: [Item::blank(), Item::blank(), Item::blank()],
            peek_count: 0,
            vars: vec!["$".to_string()],
            action_line: 0,
            range_depth: 0,
            stack_depth: 0,
            defined: HashSet::new(),
        }
    }

    fn fail(&self, msg: &str) -> String {
        format!(
            "template: {}:{}: {msg}",
            self.parse_name, self.token[0].line
        )
    }

    fn unexpected(&self, token: &Item, context: &str) -> String {
        if token.typ == Kind::Error {
            let mut extra = String::new();
            if self.action_line != 0 && self.action_line != token.line {
                extra = format!(
                    " in action started at {}:{}",
                    self.parse_name, self.action_line
                );
                if token.val.ends_with(" action") {
                    extra = extra.replacen(" in action", "", 1);
                }
            }
            return self.fail(&format!("{}{extra}", item_string(token)));
        }
        self.fail(&format!("unexpected {} in {context}", item_string(token)))
    }

    fn next(&mut self) -> Result<Item, String> {
        if self.peek_count > 0 {
            self.peek_count -= 1;
        } else {
            self.token[0] = self.lexer.next_item();
        }
        Ok(self.token[self.peek_count].clone())
    }

    fn backup(&mut self) {
        self.peek_count += 1;
    }

    fn backup2(&mut self, t1: Item) {
        self.token[1] = t1;
        self.peek_count = 2;
    }

    fn backup3(&mut self, t2: Item, t1: Item) {
        self.token[1] = t1;
        self.token[2] = t2;
        self.peek_count = 3;
    }

    fn peek(&mut self) -> Result<Item, String> {
        if self.peek_count > 0 {
            return Ok(self.token[self.peek_count - 1].clone());
        }
        self.peek_count = 1;
        self.token[0] = self.lexer.next_item();
        Ok(self.token[0].clone())
    }

    fn next_non_space(&mut self) -> Result<Item, String> {
        loop {
            let token = self.next()?;
            if token.typ != Kind::Space {
                return Ok(token);
            }
        }
    }

    fn peek_non_space(&mut self) -> Result<Item, String> {
        let token = self.next_non_space()?;
        self.backup();
        Ok(token)
    }

    fn expect(&mut self, kind: Kind, context: &str) -> Result<Item, String> {
        let token = self.next_non_space()?;
        if token.typ != kind {
            return Err(self.unexpected(&token, context));
        }
        Ok(token)
    }

    fn expect_one_of(&mut self, a: Kind, b: Kind, context: &str) -> Result<Item, String> {
        let token = self.next_non_space()?;
        if token.typ != a && token.typ != b {
            return Err(self.unexpected(&token, context));
        }
        Ok(token)
    }

    fn parse_top(&mut self) -> Result<(), String> {
        while self.peek()?.typ != Kind::Eof {
            if self.peek()?.typ == Kind::LeftDelim {
                let delim = self.next()?;
                if self.next_non_space()?.typ == Kind::Define {
                    self.parse_definition()?;
                    continue;
                }
                self.backup2(delim);
            }
            match self.text_or_action()? {
                marker @ (EndMarker::End | EndMarker::Else) => {
                    return Err(self.fail(&format!("unexpected {}", marker.label())));
                }
                EndMarker::None => {}
            }
        }
        Ok(())
    }

    fn parse_definition(&mut self) -> Result<(), String> {
        const CONTEXT: &str = "define clause";
        let name_tok = self.expect_one_of(Kind::String, Kind::RawString, CONTEXT)?;
        let name = unquote(&name_tok.val).map_err(|()| self.fail("invalid syntax"))?;
        self.expect(Kind::RightDelim, CONTEXT)?;
        let saved_vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
        let saved_depth = self.range_depth;
        self.range_depth = 0;
        let end = self.item_list();
        self.vars = saved_vars;
        self.range_depth = saved_depth;
        let end = end?;
        if end != EndMarker::End {
            return Err(self.fail(&format!("unexpected {} in {CONTEXT}", end.label())));
        }
        if !self.defined.insert(name.clone()) {
            return Err(self.fail(&format!(
                "template: multiple definition of template {}",
                go_quote(&name)
            )));
        }
        Ok(())
    }

    fn item_list(&mut self) -> Result<EndMarker, String> {
        while self.peek_non_space()?.typ != Kind::Eof {
            match self.text_or_action()? {
                EndMarker::None => {}
                other => return Ok(other),
            }
        }
        Err(self.fail("unexpected EOF"))
    }

    fn text_or_action(&mut self) -> Result<EndMarker, String> {
        let token = self.next_non_space()?;
        match token.typ {
            Kind::Text | Kind::Comment => Ok(EndMarker::None),
            Kind::LeftDelim => {
                self.action_line = token.line;
                let result = self.action();
                self.action_line = 0;
                result
            }
            _ => Err(self.unexpected(&token, "input")),
        }
    }

    fn action(&mut self) -> Result<EndMarker, String> {
        let token = self.next_non_space()?;
        match token.typ {
            Kind::Block => {
                self.block_control()?;
                Ok(EndMarker::None)
            }
            Kind::Break => {
                self.break_control()?;
                Ok(EndMarker::None)
            }
            Kind::Continue => {
                self.continue_control()?;
                Ok(EndMarker::None)
            }
            Kind::Else => self.else_control(),
            Kind::End => {
                self.end_control()?;
                Ok(EndMarker::End)
            }
            Kind::If => {
                self.if_control()?;
                Ok(EndMarker::None)
            }
            Kind::Range => {
                self.range_control()?;
                Ok(EndMarker::None)
            }
            Kind::Template => {
                self.template_control()?;
                Ok(EndMarker::None)
            }
            Kind::With => {
                self.with_control()?;
                Ok(EndMarker::None)
            }
            _ => {
                self.backup();
                self.pipeline("command", Kind::RightDelim)?;
                Ok(EndMarker::None)
            }
        }
    }

    fn break_control(&mut self) -> Result<(), String> {
        let token = self.next_non_space()?;
        if token.typ != Kind::RightDelim {
            return Err(self.unexpected(&token, "{{break}}"));
        }
        if self.range_depth == 0 {
            return Err(self.fail("{{break}} outside {{range}}"));
        }
        Ok(())
    }

    fn continue_control(&mut self) -> Result<(), String> {
        let token = self.next_non_space()?;
        if token.typ != Kind::RightDelim {
            return Err(self.unexpected(&token, "{{continue}}"));
        }
        if self.range_depth == 0 {
            return Err(self.fail("{{continue}} outside {{range}}"));
        }
        Ok(())
    }

    fn pipeline(&mut self, context: &str, end: Kind) -> Result<(), String> {
        let mut cmds = Vec::new();
        self.declarations(context)?;
        loop {
            let token = self.next_non_space()?;
            if token.typ == end {
                return self.check_pipeline(&cmds, context);
            }
            if is_operand_start(token.typ) {
                self.backup();
                cmds.push(self.command()?);
            } else {
                return Err(self.unexpected(&token, context));
            }
        }
    }

    fn declarations(&mut self, context: &str) -> Result<(), String> {
        let mut decl_count = 0;
        loop {
            let peeked = self.peek_non_space()?;
            if peeked.typ != Kind::Variable {
                return Ok(());
            }
            let variable = self.next()?;
            let token_after = self.peek()?;
            let next = self.peek_non_space()?;
            if next.typ == Kind::Assign || next.typ == Kind::Declare {
                self.next_non_space()?;
                self.vars.push(variable.val);
                return Ok(());
            }
            if next.typ == Kind::Char && next.val == "," {
                self.next_non_space()?;
                self.vars.push(variable.val);
                decl_count += 1;
                if context == "range" && decl_count < 2 {
                    match self.peek_non_space()?.typ {
                        Kind::Variable | Kind::RightDelim | Kind::RightParen => continue,
                        _ => return Err(self.fail("range can only initialize variables")),
                    }
                }
                return Err(self.fail(&format!("too many declarations in {context}")));
            }
            if token_after.typ == Kind::Space {
                self.backup3(variable, token_after);
                return Ok(());
            }
            self.backup2(variable);
            return Ok(());
        }
    }

    fn check_pipeline(&self, cmds: &[TermKind], context: &str) -> Result<(), String> {
        if cmds.is_empty() {
            return Err(self.fail(&format!("missing value for {context}")));
        }
        for (i, kind) in cmds.iter().enumerate().skip(1) {
            if matches!(
                kind,
                TermKind::Bool
                    | TermKind::Dot
                    | TermKind::Nil
                    | TermKind::Number
                    | TermKind::String
            ) {
                return Err(self.fail(&format!(
                    "non executable command in pipeline stage {}",
                    i + 1
                )));
            }
        }
        Ok(())
    }

    fn parse_control(&mut self, context: &str) -> Result<(), String> {
        let var_len = self.vars.len();
        let result = self.parse_control_body(context);
        self.vars.truncate(var_len);
        result
    }

    fn parse_control_body(&mut self, context: &str) -> Result<(), String> {
        self.pipeline(context, Kind::RightDelim)?;
        if context == "range" {
            self.range_depth += 1;
        }
        let next = self.item_list()?;
        if context == "range" {
            self.range_depth -= 1;
        }
        match next {
            EndMarker::End => Ok(()),
            EndMarker::Else => {
                if context == "if" && self.peek()?.typ == Kind::If {
                    self.next()?;
                    self.if_control()
                } else if context == "with" && self.peek()?.typ == Kind::With {
                    self.next()?;
                    self.with_control()
                } else {
                    let end = self.item_list()?;
                    if end != EndMarker::End {
                        return Err(self.fail(&format!("expected end; found {}", end.label())));
                    }
                    Ok(())
                }
            }
            EndMarker::None => Err(self.fail("unexpected EOF")),
        }
    }

    fn if_control(&mut self) -> Result<(), String> {
        self.parse_control("if")
    }

    fn range_control(&mut self) -> Result<(), String> {
        self.parse_control("range")
    }

    fn with_control(&mut self) -> Result<(), String> {
        self.parse_control("with")
    }

    fn end_control(&mut self) -> Result<(), String> {
        self.expect(Kind::RightDelim, "end")?;
        Ok(())
    }

    fn else_control(&mut self) -> Result<EndMarker, String> {
        let peek = self.peek_non_space()?;
        if peek.typ == Kind::If || peek.typ == Kind::With {
            return Ok(EndMarker::Else);
        }
        self.expect(Kind::RightDelim, "else")?;
        Ok(EndMarker::Else)
    }

    fn block_control(&mut self) -> Result<(), String> {
        const CONTEXT: &str = "block clause";
        let token = self.next_non_space()?;
        let name = self.parse_template_name(&token, CONTEXT)?;
        self.pipeline(CONTEXT, Kind::RightDelim)?;
        let saved_vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
        let saved_depth = self.range_depth;
        self.range_depth = 0;
        let end = self.item_list();
        self.vars = saved_vars;
        self.range_depth = saved_depth;
        let end = end?;
        if end != EndMarker::End {
            return Err(self.fail(&format!("unexpected {} in {CONTEXT}", end.label())));
        }
        if !self.defined.insert(name.clone()) {
            return Err(self.fail(&format!(
                "template: multiple definition of template {}",
                go_quote(&name)
            )));
        }
        Ok(())
    }

    fn template_control(&mut self) -> Result<(), String> {
        const CONTEXT: &str = "template clause";
        let token = self.next_non_space()?;
        let _name = self.parse_template_name(&token, CONTEXT)?;
        if self.next_non_space()?.typ != Kind::RightDelim {
            self.backup();
            self.pipeline(CONTEXT, Kind::RightDelim)?;
        }
        Ok(())
    }

    fn parse_template_name(&mut self, token: &Item, context: &str) -> Result<String, String> {
        match token.typ {
            Kind::String | Kind::RawString => {
                unquote(&token.val).map_err(|()| self.fail("invalid syntax"))
            }
            _ => Err(self.unexpected(token, context)),
        }
    }

    fn command(&mut self) -> Result<TermKind, String> {
        let _ = self.peek_non_space()?;
        let mut first = None;
        loop {
            let _ = self.peek_non_space()?;
            if let Some(op) = self.operand()?
                && first.is_none()
            {
                first = Some(op);
            }
            let token = self.next()?;
            match token.typ {
                Kind::Space => continue,
                Kind::RightDelim | Kind::RightParen | Kind::Pipe => self.backup(),
                _ => return Err(self.unexpected(&token, "operand")),
            }
            break;
        }
        first.ok_or_else(|| self.fail("empty command"))
    }

    fn operand(&mut self) -> Result<Option<TermKind>, String> {
        let Some(kind) = self.term()? else {
            return Ok(None);
        };
        if self.peek()?.typ != Kind::Field {
            return Ok(Some(kind));
        }
        let rejected = matches!(
            kind,
            TermKind::Bool | TermKind::String | TermKind::Number | TermKind::Nil | TermKind::Dot
        );
        while self.peek()?.typ == Kind::Field {
            self.next()?;
            if rejected {
                return Err(self.fail("unexpected . after term"));
            }
        }
        Ok(Some(TermKind::Other))
    }

    fn term(&mut self) -> Result<Option<TermKind>, String> {
        let token = self.next_non_space()?;
        match token.typ {
            Kind::Identifier => {
                if !is_function(&token.val) {
                    return Err(
                        self.fail(&format!("function {} not defined", go_quote(&token.val)))
                    );
                }
                Ok(Some(TermKind::Other))
            }
            Kind::Dot => Ok(Some(TermKind::Dot)),
            Kind::Nil => Ok(Some(TermKind::Nil)),
            Kind::Variable => {
                self.use_var(&token.val)?;
                Ok(Some(TermKind::Other))
            }
            Kind::Field => Ok(Some(TermKind::Other)),
            Kind::Bool => Ok(Some(TermKind::Bool)),
            Kind::CharConstant | Kind::Complex | Kind::Number => Ok(Some(TermKind::Number)),
            Kind::LeftParen => {
                if self.stack_depth >= MAX_STACK {
                    return Err(self.fail("max expression depth exceeded"));
                }
                self.stack_depth += 1;
                let result = self.pipeline("parenthesized pipeline", Kind::RightParen);
                self.stack_depth -= 1;
                result?;
                Ok(Some(TermKind::Other))
            }
            Kind::String | Kind::RawString => {
                unquote(&token.val).map_err(|()| self.fail("invalid syntax"))?;
                Ok(Some(TermKind::String))
            }
            _ => {
                self.backup();
                Ok(None)
            }
        }
    }

    fn use_var(&self, name: &str) -> Result<(), String> {
        let root = name.split('.').next().unwrap_or(name);
        if self.vars.iter().any(|var| var == root) {
            Ok(())
        } else {
            Err(self.fail(&format!("undefined variable {}", go_quote(root))))
        }
    }
}

fn unquote(s: &str) -> Result<String, ()> {
    let bytes = s.as_bytes();
    if bytes.len() < 2 || bytes[bytes.len() - 1] != bytes[0] {
        return Err(());
    }
    let quote = bytes[0];
    if quote == b'`' {
        return Ok(s[1..s.len() - 1].replace('\r', ""));
    }
    if quote != b'"' && quote != b'\'' {
        return Err(());
    }
    let mut out = String::new();
    let mut chars = s[1..s.len() - 1].chars().peekable();
    while let Some(c) = chars.next() {
        if c != '\\' {
            if c == '\n' {
                return Err(());
            }
            out.push(c);
            continue;
        }
        let escaped = chars.next().ok_or(())?;
        match escaped {
            'a' => out.push('\u{7}'),
            'b' => out.push('\u{8}'),
            'f' => out.push('\u{0c}'),
            'n' => out.push('\n'),
            'r' => out.push('\r'),
            't' => out.push('\t'),
            'v' => out.push('\u{0b}'),
            '\\' | '\'' | '"' => out.push(escaped),
            'x' => out.push(hex_chars(&mut chars, 2)?),
            'u' => out.push(hex_chars(&mut chars, 4)?),
            'U' => out.push(hex_chars(&mut chars, 8)?),
            '0'..='7' => {
                let mut val = escaped.to_digit(8).ok_or(())?;
                for _ in 0..2 {
                    let Some(digit) = chars.peek().copied() else {
                        break;
                    };
                    if !digit.is_digit(8) {
                        break;
                    }
                    chars.next();
                    val = val * 8 + digit.to_digit(8).unwrap();
                }
                out.push(char::from_u32(val).ok_or(())?);
            }
            _ => return Err(()),
        }
    }
    if quote == b'\'' && out.chars().count() != 1 {
        return Err(());
    }
    Ok(out)
}

fn hex_chars(chars: &mut std::iter::Peekable<std::str::Chars<'_>>, n: usize) -> Result<char, ()> {
    let mut val = 0u32;
    for _ in 0..n {
        let digit = chars.next().ok_or(())?;
        val = val * 16 + digit.to_digit(16).ok_or(())?;
    }
    char::from_u32(val).ok_or(())
}

#[cfg(test)]
mod tests {
    use super::check;

    fn alert(body: &str) -> Result<(), String> {
        let prelude = "{{$labels := .Labels}}{{$externalLabels := .ExternalLabels}}{{$externalURL := .ExternalURL}}{{$value := .Value}}";
        check("__alert_InstanceDown", &format!("{prelude}{body}"))
    }

    #[test]
    fn functions_are_sorted_for_lookup() {
        assert!(super::FUNCTIONS.is_sorted());
    }

    #[test]
    fn prelude_variables_and_field_access_parse() {
        alert("{{ $labels.instance }}").unwrap();
        alert("{{ $.labels.service }}").unwrap();
        alert("{{ humanize 1 }}").unwrap();
        alert("{{ if eq 1 1 }}yes{{ end }}").unwrap();
    }

    #[test]
    fn undefined_variables_match_go() {
        let err = alert("{{ $label.instance }}").unwrap_err();
        assert_eq!(
            err,
            "template: __alert_InstanceDown:1: undefined variable \"$label\""
        );
        let err = alert("{{$this_is_wrong}}").unwrap_err();
        assert!(
            err.contains("undefined variable \"$this_is_wrong\""),
            "{err}"
        );
    }

    #[test]
    fn star_is_not_an_operator() {
        let err = alert("{{$labels.quantile * 100}}").unwrap_err();
        assert_eq!(
            err,
            "template: __alert_InstanceDown:1: unexpected \"*\" in operand"
        );
    }
}
