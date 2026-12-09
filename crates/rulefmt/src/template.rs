//! Parse-only check for alert label and annotation templates.
//!
//! Prometheus calls `text/template` `Parse` and does not execute the
//! template. This is that parser: the same delimiters, the same keywords,
//! and the same error text (`template: name:line: ...`).
//!
//! TODO: move this module to a shared `crates/template` and grow node types
//! when the ruler lands, rather than write it a second time. The ruler needs
//! the same lexer, the same keyword set, and the same Prometheus function
//! table, plus an AST to execute. Nothing here is specific to `rulefmt`
//! except [`check`], which throws the tree away.

use std::collections::HashMap;

const LEFT: &str = "{{";
const RIGHT: &str = "}}";

/// How deeply `{{if}}`, `{{range}}`, `{{with}}`, `{{block}}`, `{{define}}`
/// and parenthesized pipelines may nest.
///
/// Go caps parentheses at 10,000 and lets control blocks nest freely,
/// because a goroutine stack grows on demand. A Rust thread gets a fixed
/// stack — 2 MiB for a spawned thread — and one nesting level here costs
/// about 4 KiB of it in an unoptimized build, running
/// `parse_control` → `pipeline` → `command` → `operand` → `term`. Go's
/// 10,000 would abort the process long before the cap fired, and even 500
/// sits on the edge. 200 levels is roughly 820 KiB, leaves the rest of the
/// stack free, and is far past any alert template anyone writes.
const MAX_DEPTH: u32 = 200;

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
            return self.errorf(format!("bad number syntax: {bad:?}"));
        }
        if matches!(self.peek_char(), Some('+' | '-')) {
            if !self.scan_number() || self.input.as_bytes().get(self.pos - 1) != Some(&b'i') {
                let bad = &self.input[self.start..self.pos];
                return self.errorf(format!("bad number syntax: {bad:?}"));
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

/// What one `{{...}}` or run of text contributed, as `itemList` sees it.
///
/// `non_empty` is `IsEmptyTree` inverted: whitespace-only text and comments
/// are empty, every action node is not. It decides whether a second
/// `{{define}}` of the same name is a redefinition or a no-op.
#[derive(Clone, Copy)]
struct Produced {
    end: EndMarker,
    non_empty: bool,
}

struct Parser<'a> {
    lexer: Lexer<'a>,
    parse_name: String,
    token: [Item; 3],
    peek_count: usize,
    vars: Vec<String>,
    action_line: i32,
    range_depth: i32,
    depth: u32,
    /// Every template name defined so far, against whether its body had any
    /// content. Go's `treeSet`, as far as `Tree.add` reads it. Names are
    /// bytes because a Go string literal can hold `\xff`.
    defined: HashMap<Vec<u8>, bool>,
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
            depth: 0,
            defined: HashMap::new(),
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
        let mut root_non_empty = false;
        while self.peek()?.typ != Kind::Eof {
            if self.peek()?.typ == Kind::LeftDelim {
                let delim = self.next()?;
                if self.next_non_space()?.typ == Kind::Define {
                    self.parse_definition()?;
                    continue;
                }
                self.backup2(delim);
            }
            let produced = self.text_or_action()?;
            match produced.end {
                marker @ (EndMarker::End | EndMarker::Else) => {
                    return Err(self.fail(&format!("unexpected {}", marker.label())));
                }
                EndMarker::None => root_non_empty |= produced.non_empty,
            }
        }
        // `Tree.Parse` adds the root to the same set the definitions went
        // into, and only once parsing has finished. A `{{define}}` of the
        // template's own name therefore collides with the root, not the
        // other way round.
        let name = self.parse_name.clone().into_bytes();
        self.add(&name, root_non_empty)
    }

    /// Go `Tree.add`: the first non-empty body for a name wins, and a second
    /// non-empty body for the same name is an error. An empty body never
    /// displaces one that has content, and never collides with one.
    fn add(&mut self, name: &[u8], non_empty: bool) -> Result<(), String> {
        if self.defined.get(name).copied().unwrap_or(false) {
            if non_empty {
                return Err(self.fail(&format!(
                    "template: multiple definition of template {:?}",
                    String::from_utf8_lossy(name)
                )));
            }
            return Ok(());
        }
        self.defined.insert(name.to_vec(), non_empty);
        Ok(())
    }

    fn parse_definition(&mut self) -> Result<(), String> {
        const CONTEXT: &str = "define clause";
        let name_tok = self.expect_one_of(Kind::String, Kind::RawString, CONTEXT)?;
        let name = unquote(&name_tok.val).map_err(|()| self.fail("invalid syntax"))?;
        self.expect(Kind::RightDelim, CONTEXT)?;
        let produced = self.nested_item_list()?;
        if produced.end != EndMarker::End {
            return Err(self.fail(&format!("unexpected {} in {CONTEXT}", produced.end.label())));
        }
        self.add(&name, produced.non_empty)
    }

    /// The body of a `{{define}}` or `{{block}}`, which starts its own
    /// variable scope and its own `{{range}}` nesting.
    fn nested_item_list(&mut self) -> Result<Produced, String> {
        let saved_vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
        let saved_depth = self.range_depth;
        self.range_depth = 0;
        let produced = self.enter(Self::item_list);
        self.vars = saved_vars;
        self.range_depth = saved_depth;
        produced
    }

    /// Run `body` one level deeper, refusing to go past [`MAX_DEPTH`].
    fn enter<T>(&mut self, body: impl FnOnce(&mut Self) -> Result<T, String>) -> Result<T, String> {
        if self.depth >= MAX_DEPTH {
            return Err(self.fail("max expression depth exceeded"));
        }
        self.depth += 1;
        let result = body(self);
        self.depth -= 1;
        result
    }

    fn item_list(&mut self) -> Result<Produced, String> {
        let mut non_empty = false;
        while self.peek_non_space()?.typ != Kind::Eof {
            let produced = self.text_or_action()?;
            if produced.end != EndMarker::None {
                return Ok(Produced {
                    end: produced.end,
                    non_empty,
                });
            }
            non_empty |= produced.non_empty;
        }
        Err(self.fail("unexpected EOF"))
    }

    fn text_or_action(&mut self) -> Result<Produced, String> {
        let token = self.next_non_space()?;
        match token.typ {
            // `IsEmptyTree` trims text and treats a comment as nothing.
            Kind::Text => Ok(Produced {
                end: EndMarker::None,
                non_empty: !token.val.trim().is_empty(),
            }),
            Kind::Comment => Ok(Produced {
                end: EndMarker::None,
                non_empty: false,
            }),
            Kind::LeftDelim => {
                self.action_line = token.line;
                let result = self.action();
                self.action_line = 0;
                result
            }
            _ => Err(self.unexpected(&token, "input")),
        }
    }

    fn action(&mut self) -> Result<Produced, String> {
        let token = self.next_non_space()?;
        // Every node an action builds counts as content; only `{{end}}` and
        // `{{else}}` build nothing.
        let node = Produced {
            end: EndMarker::None,
            non_empty: true,
        };
        match token.typ {
            Kind::Block => {
                self.block_control()?;
                Ok(node)
            }
            Kind::Break => {
                self.break_control()?;
                Ok(node)
            }
            Kind::Continue => {
                self.continue_control()?;
                Ok(node)
            }
            Kind::Else => Ok(Produced {
                end: self.else_control()?,
                non_empty: false,
            }),
            Kind::End => {
                self.end_control()?;
                Ok(Produced {
                    end: EndMarker::End,
                    non_empty: false,
                })
            }
            Kind::If => {
                self.if_control()?;
                Ok(node)
            }
            Kind::Range => {
                self.range_control()?;
                Ok(node)
            }
            Kind::Template => {
                self.template_control()?;
                Ok(node)
            }
            Kind::With => {
                self.with_control()?;
                Ok(node)
            }
            _ => {
                self.backup();
                self.pipeline("command", Kind::RightDelim)?;
                Ok(node)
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
        let result = self.enter(|parser| parser.parse_control_body(context));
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
        match next.end {
            EndMarker::End => Ok(()),
            EndMarker::Else => {
                if context == "if" && self.peek()?.typ == Kind::If {
                    self.next()?;
                    self.if_control()
                } else if context == "with" && self.peek()?.typ == Kind::With {
                    self.next()?;
                    self.with_control()
                } else {
                    let end = self.item_list()?.end;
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
        let produced = self.nested_item_list()?;
        if produced.end != EndMarker::End {
            return Err(self.fail(&format!("unexpected {} in {CONTEXT}", produced.end.label())));
        }
        self.add(&name, produced.non_empty)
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

    fn parse_template_name(&mut self, token: &Item, context: &str) -> Result<Vec<u8>, String> {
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
                Kind::RightDelim | Kind::RightParen => self.backup(),
                // Go consumes the pipe and ends the command here. Backing it
                // up hands it back to `pipeline`, which rejects a leading
                // `|` — and so rejects every `{{ $value | humanize }}`.
                Kind::Pipe => {}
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
                    return Err(self.fail(&format!("function {:?} not defined", token.val)));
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
            // The lexer is deliberately loose: it hands over anything that
            // looks number-shaped, including a bare `-` or `0x`, and
            // `Tree.newNumber` is what rejects it.
            Kind::CharConstant | Kind::Complex | Kind::Number => {
                check_number(&token.val, token.typ).map_err(|reason| self.fail(&reason))?;
                Ok(Some(TermKind::Number))
            }
            Kind::LeftParen => {
                self.enter(|parser| parser.pipeline("parenthesized pipeline", Kind::RightParen))?;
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
            Err(self.fail(&format!("undefined variable {root:?}")))
        }
    }
}

/// Go `strconv.Unquote`.
///
/// The result is bytes, not a `String`: `"\xff"` is a legal Go string
/// literal holding one byte that is not valid UTF-8.
fn unquote(s: &str) -> Result<Vec<u8>, ()> {
    let bytes = s.as_bytes();
    if bytes.len() < 2 || bytes[bytes.len() - 1] != bytes[0] {
        return Err(());
    }
    let quote = bytes[0];
    let body = &bytes[1..bytes.len() - 1];
    if quote == b'`' {
        // A raw string keeps everything but carriage returns. The lexer
        // already stopped at the first closing backquote.
        return Ok(body.iter().copied().filter(|b| *b != b'\r').collect());
    }
    if quote != b'"' && quote != b'\'' {
        return Err(());
    }
    let mut out = Vec::with_capacity(body.len());
    let mut rest = body;
    while !rest.is_empty() {
        let (value, multibyte, tail) = unquote_char(rest, quote)?;
        rest = tail;
        if value < 0x80 || !multibyte {
            out.push(value as u8);
        } else {
            let encoded = char::from_u32(value).ok_or(())?;
            out.extend_from_slice(encoded.encode_utf8(&mut [0u8; 4]).as_bytes());
        }
        // A character constant holds exactly one character.
        if quote == b'\'' && !rest.is_empty() {
            return Err(());
        }
    }
    Ok(out)
}

/// Go `strconv.UnquoteChar`: one character, whether it has to be written
/// back out as UTF-8 rather than as a single byte, and the rest.
fn unquote_char(s: &[u8], quote: u8) -> Result<(u32, bool, &[u8]), ()> {
    let first = *s.first().ok_or(())?;
    // An unescaped copy of the surrounding quote ends the literal, so it can
    // never be one of its characters. Go rejects it before anything else,
    // which is why `{{ '' }}` is `invalid syntax` and not a malformed
    // character constant.
    if first == quote && (quote == b'\'' || quote == b'"') {
        return Err(());
    }
    if first >= 0x80 {
        // The input came from a `&str`, so this is the start of a valid
        // multi-byte sequence.
        let text = std::str::from_utf8(s).map_err(|_| ())?;
        let ch = text.chars().next().ok_or(())?;
        return Ok((ch as u32, true, &s[ch.len_utf8()..]));
    }
    if first != b'\\' {
        return Ok((u32::from(first), false, &s[1..]));
    }
    let escape = *s.get(1).ok_or(())?;
    let rest = &s[2..];
    let simple = |value: u32| Ok((value, false, rest));
    match escape {
        b'a' => simple(0x07),
        b'b' => simple(0x08),
        b'f' => simple(0x0c),
        b'n' => simple(u32::from(b'\n')),
        b'r' => simple(u32::from(b'\r')),
        b't' => simple(u32::from(b'\t')),
        b'v' => simple(0x0b),
        b'\\' => simple(u32::from(b'\\')),
        // `\'` is only legal in a character constant and `\"` only in a
        // string: Go compares the escape against the surrounding quote.
        b'\'' | b'"' => {
            if escape == quote {
                simple(u32::from(escape))
            } else {
                Err(())
            }
        }
        b'x' | b'u' | b'U' => {
            let width = match escape {
                b'x' => 2,
                b'u' => 4,
                _ => 8,
            };
            if rest.len() < width {
                return Err(());
            }
            let mut value = 0u32;
            for digit in &rest[..width] {
                value = value << 4 | u32::from(unhex(*digit).ok_or(())?);
            }
            let tail = &rest[width..];
            if escape == b'x' {
                // One raw byte, which need not be valid UTF-8 on its own.
                return Ok((value, false, tail));
            }
            if char::from_u32(value).is_none() {
                return Err(());
            }
            Ok((value, true, tail))
        }
        // Exactly three octal digits, and no more than 255.
        b'0'..=b'7' => {
            if rest.len() < 2 {
                return Err(());
            }
            let mut value = u32::from(escape - b'0');
            for digit in &rest[..2] {
                if !digit.is_ascii_digit() || *digit > b'7' {
                    return Err(());
                }
                value = value << 3 | u32::from(digit - b'0');
            }
            if value > 255 {
                return Err(());
            }
            Ok((value, false, &rest[2..]))
        }
        _ => Err(()),
    }
}

fn unhex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Go `Tree.newNumber`, which is what turns the lexer's loose number scan
/// into a parse error for `{{ $value - 1 }}`, `{{ 0x }}` and `{{ 089 }}`.
fn check_number(text: &str, kind: Kind) -> Result<(), String> {
    let illegal = || format!("illegal number syntax: {text:?}");
    match kind {
        Kind::CharConstant => {
            let bytes = text.as_bytes();
            let quote = *bytes.first().ok_or_else(|| "invalid syntax".to_string())?;
            let (_, _, tail) =
                unquote_char(&bytes[1..], quote).map_err(|()| "invalid syntax".to_string())?;
            if tail != b"'" {
                return Err(format!("malformed character constant: {text}"));
            }
            return Ok(());
        }
        // `fmt.Sscan` parses the pair upstream. Whether both halves are
        // numbers is all this needs; the wording of a rejection is the one
        // place it differs from Go.
        Kind::Complex => {
            return if parses_as_complex(text) {
                Ok(())
            } else {
                Err(illegal())
            };
        }
        _ => {}
    }

    // An imaginary constant, such as `3i`.
    if let Some(head) = text.strip_suffix('i')
        && is_go_float(head)
    {
        return Ok(());
    }
    // `ParseUint` first, so an unsigned value above `i64::MAX` is an integer
    // and not a float. It takes no sign, which is why `+18446744073709551615`
    // falls through to the overflow branch below while the same digits on
    // their own do not.
    if parse_go_uint(text).is_some() || parse_go_int(text).is_some() {
        return Ok(());
    }
    if is_go_float(text) {
        // A float that looks like an integer is an integer too big to hold.
        if !text.contains(['.', 'e', 'E', 'p', 'P']) {
            return Err(format!("integer overflow: {text:?}"));
        }
        return Ok(());
    }
    Err(illegal())
}

fn parses_as_complex(text: &str) -> bool {
    let Some(body) = text.strip_suffix('i') else {
        return false;
    };
    // The lexer only emits `Complex` after scanning a second signed number,
    // so the split is at the last sign that is not an exponent's.
    let bytes = body.as_bytes();
    let split = (1..bytes.len()).rev().find(|index| {
        matches!(bytes[*index], b'+' | b'-')
            && !matches!(bytes[index - 1], b'e' | b'E' | b'p' | b'P')
    });
    match split {
        Some(index) => is_go_float(&body[..index]) && is_go_float(&body[index..]),
        None => is_go_float(body),
    }
}

/// Go `strconv.underscoreOK`: an underscore may only sit between two digits,
/// or between a base prefix and a digit. `1_000` passes, `1__2` and `1_` do
/// not.
fn underscores_ok(text: &str) -> bool {
    // The last thing seen: `^` nothing yet, `0` a digit or a base prefix,
    // `_` an underscore, `!` anything else.
    let mut saw = b'^';
    let bytes = text.as_bytes();
    let mut at = usize::from(matches!(bytes.first(), Some(b'+' | b'-')));
    let mut hex = false;
    if bytes.len() >= at + 2
        && bytes[at] == b'0'
        && matches!(bytes[at + 1] | 0x20, b'b' | b'o' | b'x')
    {
        hex = bytes[at + 1] | 0x20 == b'x';
        at += 2;
        saw = b'0';
    }
    while at < bytes.len() {
        let byte = bytes[at];
        at += 1;
        if byte.is_ascii_digit() || (hex && matches!(byte | 0x20, b'a'..=b'f')) {
            saw = b'0';
        } else if byte == b'_' {
            if saw != b'0' {
                return false;
            }
            saw = b'_';
        } else if saw == b'_' {
            return false;
        } else {
            saw = b'!';
        }
    }
    saw != b'_'
}

/// The base a Go literal's prefix asks for, and the digits after it. Base 0
/// reads `0x`, `0o`, `0b`, and a bare leading zero as octal.
fn split_base(digits: &str) -> (u32, &str) {
    if let Some(rest) = strip_prefix_either(digits, "0x", "0X") {
        (16, rest)
    } else if let Some(rest) = strip_prefix_either(digits, "0o", "0O") {
        (8, rest)
    } else if let Some(rest) = strip_prefix_either(digits, "0b", "0B") {
        (2, rest)
    } else if digits.len() > 1 && digits.starts_with('0') {
        (8, &digits[1..])
    } else {
        (10, digits)
    }
}

fn strip_prefix_either<'a>(text: &'a str, a: &str, b: &str) -> Option<&'a str> {
    text.strip_prefix(a).or_else(|| text.strip_prefix(b))
}

/// Digits only: `u64::from_str_radix` would otherwise accept a sign, so
/// `0x+10` and `++10` have to be rejected here.
fn digits_only(body: &str, radix: u32) -> bool {
    !body.is_empty()
        && body
            .chars()
            .all(|digit| digit.is_digit(radix) && digit.is_ascii())
}

/// Go `strconv.ParseUint(text, 0, 64)`. A sign prefix is not permitted.
fn parse_go_uint(text: &str) -> Option<u64> {
    if !underscores_ok(text) {
        return None;
    }
    let plain = text.replace('_', "");
    let (radix, body) = split_base(&plain);
    if !digits_only(body, radix) {
        return None;
    }
    u64::from_str_radix(body, radix).ok()
}

/// Go `strconv.ParseInt(text, 0, 64)`.
fn parse_go_int(text: &str) -> Option<i64> {
    if !underscores_ok(text) {
        return None;
    }
    let plain = text.replace('_', "");
    let (negative, digits) = match plain.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, plain.strip_prefix('+').unwrap_or(&plain)),
    };
    let (radix, body) = split_base(digits);
    if !digits_only(body, radix) {
        return None;
    }
    let magnitude = u64::from_str_radix(body, radix).ok()?;
    if negative {
        // `i64::MIN` has no positive counterpart, so compare magnitudes.
        (magnitude <= 1 << 63).then(|| (magnitude as i64).wrapping_neg())
    } else {
        i64::try_from(magnitude).ok()
    }
}

/// Whether Go's `strconv.ParseFloat(text, 64)` would succeed.
///
/// Only the answer matters: `newNumber` keeps the value, but nothing here
/// reads it back. Overflow is a failure in Go (`1e309` is `ErrRange`), while
/// underflow is not (`1e-9999` is a plain zero), so a decimal literal has to
/// land on a finite `f64`.
fn is_go_float(text: &str) -> bool {
    if !underscores_ok(text) {
        return false;
    }
    let plain = text.replace('_', "");
    let body = plain.strip_prefix(['+', '-']).unwrap_or(&plain);
    if let Some(mantissa) = strip_prefix_either(body, "0x", "0X") {
        // Rust cannot parse a hexadecimal float, so this checks the shape
        // and stops there. One in an alert template is unheard of, and
        // accepting a valid one keeps a working template working.
        return is_hex_float(mantissa);
    }
    is_decimal_float(body) && plain.parse::<f64>().is_ok_and(f64::is_finite)
}

/// `hexdigits [ "." hexdigits ] ("p"|"P") ["+"|"-"] decdigits`, with at least
/// one mantissa digit and a mandatory exponent. `0xp` and `0x1p` are not
/// floats; `0x1.8p1` is.
fn is_hex_float(mantissa: &str) -> bool {
    let Some((mantissa, exponent)) = mantissa.split_once(['p', 'P']) else {
        return false;
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let hex_ok = |text: &str| text.bytes().all(|b| b.is_ascii_hexdigit());
    if (whole.is_empty() && fraction.is_empty()) || !hex_ok(whole) || !hex_ok(fraction) {
        return false;
    }
    let exponent = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
    !exponent.is_empty() && exponent.bytes().all(|b| b.is_ascii_digit())
}

/// `( digits [ "." [digits] ] | "." digits ) [ ("e"|"E") ["+"|"-"] digits ]`.
fn is_decimal_float(body: &str) -> bool {
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, Some(exponent)),
        None => (body, None),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let decimal_ok = |text: &str| text.bytes().all(|b| b.is_ascii_digit());
    if (whole.is_empty() && fraction.is_empty()) || !decimal_ok(whole) || !decimal_ok(fraction) {
        return false;
    }
    match exponent {
        None => true,
        Some(exponent) => {
            let digits = exponent.strip_prefix(['+', '-']).unwrap_or(exponent);
            !digits.is_empty() && decimal_ok(digits)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{MAX_DEPTH, check};

    const NAME: &str = "__alert_X";
    const PRELUDE: &str = "{{$labels := .Labels}}{{$externalLabels := .ExternalLabels}}{{$externalURL := .ExternalURL}}{{$value := .Value}}";

    /// One alert label or annotation, behind the prelude Prometheus prepends.
    fn alert(body: &str) -> Result<(), String> {
        check(NAME, &format!("{PRELUDE}{body}"))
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
    fn functions_are_sorted_for_lookup() {
        assert!(super::FUNCTIONS.is_sorted());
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
        assert!(
            check(
                "__alert_Y",
                &format!("{PRELUDE}{{{{ define \"__alert_X\" }}}}hi{{{{ end }}}}")
            )
            .is_ok()
        );
    }

    #[test]
    fn nesting_is_capped_before_the_stack_runs_out() {
        let depth = usize::try_from(MAX_DEPTH).unwrap() + 1;
        let deep = format!(
            "{}{}",
            "{{ if eq 1 1 }}".repeat(depth),
            "{{ end }}".repeat(depth)
        );
        let parens = format!(
            "{{{{ print {}1{} }}}}",
            "(".repeat(depth),
            ")".repeat(depth)
        );
        // A 2 MiB stack is what a spawned thread gets by default, and is the
        // floor this cap is chosen against.
        let handle = std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                let body = check(NAME, &deep).expect_err("deep {{if}} nesting");
                assert!(body.ends_with("max expression depth exceeded"), "{body}");
                let body = check(NAME, &parens).expect_err("deep parenthesis nesting");
                assert!(body.ends_with("max expression depth exceeded"), "{body}");
            })
            .expect("spawn");
        handle
            .join()
            .expect("deep nesting must not overflow the stack");
    }

    #[test]
    fn nesting_just_under_the_cap_still_parses() {
        let depth = usize::try_from(MAX_DEPTH).unwrap() - 1;
        let deep = format!(
            "{}x{}",
            "{{ if eq 1 1 }}".repeat(depth),
            "{{ end }}".repeat(depth)
        );
        std::thread::Builder::new()
            .stack_size(2 * 1024 * 1024)
            .spawn(move || check(NAME, &deep).expect("nesting under the cap"))
            .expect("spawn")
            .join()
            .expect("nesting under the cap must not overflow the stack");
    }
}
