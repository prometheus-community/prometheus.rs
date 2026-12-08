use crate::ErrorKind;
use std::str::FromStr;

use crate::{Error, Matcher, Result};

/// A parsed metric selector containing AND-combined label matchers.
///
/// Accepts a metric name, a brace-delimited matcher list, or both. Bare names
/// use the traditional ASCII metric/label syntax; quoted names support UTF-8.
/// A quoted name without an operator inside braces denotes a metric name.
/// Strings support single/double quotes with Go-style escapes and raw backticks.
/// Escaped bytes must form UTF-8 because this crate's labels are Rust strings.
///
/// Empty braces select all series. Duplicate conditions, including metric names,
/// remain separate AND predicates. This parser does not evaluate PromQL or
/// accept range selectors, arithmetic, functions, offset or evaluation modifiers.
#[derive(Clone, Debug)]
pub struct Selector {
    matchers: Vec<Matcher>,
}

impl Selector {
    /// Parse a selector, reporting syntax errors with byte offsets in the input.
    pub fn parse(input: &str) -> Result<Self> {
        Parser { input, position: 0 }.parse()
    }

    /// Borrow the parsed matcher predicates.
    pub fn matchers(&self) -> &[Matcher] {
        &self.matchers
    }

    /// Take ownership of the parsed predicates.
    pub fn into_matchers(self) -> Vec<Matcher> {
        self.matchers
    }
}

impl FromStr for Selector {
    type Err = Error;

    fn from_str(input: &str) -> Result<Self> {
        Self::parse(input)
    }
}

struct Parser<'a> {
    input: &'a str,
    position: usize,
}

enum Operator {
    Equal,
    NotEqual,
    Regex,
    NotRegex,
}

impl Parser<'_> {
    fn parse(mut self) -> Result<Selector> {
        self.space();
        let mut matchers = Vec::new();
        if self.peek() != Some(b'{') {
            let name = self.identifier(true)?;
            matchers.push(Matcher::equal("__name__", name));
            self.space();
            if self.peek().is_none() {
                return Ok(Selector { matchers });
            }
        }
        self.expect(b'{', "expected a matcher list")?;
        self.space();
        if self.peek() != Some(b'}') {
            loop {
                let quoted = matches!(self.peek(), Some(b'\'' | b'"' | b'`'));
                let name_offset = self.position;
                let name = if quoted {
                    self.string()?
                } else {
                    self.identifier(false)?.to_owned()
                };
                if name.is_empty() {
                    return Err(self.error_at(name_offset, "names cannot be empty"));
                }
                self.space();
                if quoted && matches!(self.peek(), Some(b',' | b'}')) {
                    matchers.push(Matcher::equal("__name__", name));
                } else {
                    let operator = self.operator()?;
                    self.space();
                    let value_offset = self.position;
                    let value = self.string()?;
                    let matcher = match operator {
                        Operator::Equal => Matcher::equal(name, value),
                        Operator::NotEqual => Matcher::not_equal(name, value),
                        Operator::Regex => Matcher::regex(name, &value)
                            .map_err(|error| self.error_at(value_offset, error.to_string()))?,
                        Operator::NotRegex => Matcher::not_regex(name, &value)
                            .map_err(|error| self.error_at(value_offset, error.to_string()))?,
                    };
                    matchers.push(matcher);
                }
                self.space();
                if self.peek() == Some(b'}') {
                    break;
                }
                self.expect(b',', "expected ',' or '}' after matcher")?;
                self.space();
                if self.peek() == Some(b'}') {
                    break;
                }
            }
        }
        self.expect(b'}', "expected closing '}'")?;
        self.space();
        if self.peek().is_some() {
            return Err(self.error("unexpected content after selector"));
        }
        Ok(Selector { matchers })
    }

    fn identifier(&mut self, metric: bool) -> Result<&str> {
        let start = self.position;
        let valid_start =
            |byte: u8| byte.is_ascii_alphabetic() || byte == b'_' || (metric && byte == b':');
        if !self.peek().is_some_and(valid_start) {
            return Err(self.error("expected an identifier or quoted name"));
        }
        self.position += 1;
        while self
            .peek()
            .is_some_and(|byte| valid_start(byte) || byte.is_ascii_digit())
        {
            self.position += 1;
        }
        Ok(&self.input[start..self.position])
    }

    fn operator(&mut self) -> Result<Operator> {
        let remainder = &self.input.as_bytes()[self.position..];
        let (kind, length) = match remainder {
            [b'=', b'~', ..] => (Operator::Regex, 2),
            [b'!', b'~', ..] => (Operator::NotRegex, 2),
            [b'!', b'=', ..] => (Operator::NotEqual, 2),
            [b'=', ..] => (Operator::Equal, 1),
            _ => return Err(self.error("expected '=', '!=', '=~' or '!~'")),
        };
        self.position += length;
        Ok(kind)
    }

    fn string(&mut self) -> Result<String> {
        let start = self.position;
        let Some(quote @ (b'\'' | b'"' | b'`')) = self.peek() else {
            return Err(self.error("expected a quoted string"));
        };
        self.position += 1;
        let mut bytes = Vec::new();
        while let Some(byte) = self.peek() {
            self.position += 1;
            if byte == quote {
                return String::from_utf8(bytes)
                    .map_err(|_| self.error_at(start, "string escapes do not form valid UTF-8"));
            }
            if quote == b'`' {
                bytes.push(byte);
                continue;
            }
            if byte == b'\n' {
                return Err(self.error_at(self.position - 1, "newline in quoted string"));
            }
            if byte != b'\\' {
                bytes.push(byte);
                continue;
            }
            let escape_offset = self.position - 1;
            let Some(escape) = self.peek() else {
                return Err(self.error_at(escape_offset, "incomplete string escape"));
            };
            self.position += 1;
            match escape {
                b'a' => bytes.push(7),
                b'b' => bytes.push(8),
                b'f' => bytes.push(12),
                b'n' => bytes.push(b'\n'),
                b'r' => bytes.push(b'\r'),
                b't' => bytes.push(b'\t'),
                b'v' => bytes.push(11),
                b'\\' => bytes.push(b'\\'),
                value if value == quote => bytes.push(value),
                b'x' => bytes.push(self.digits(2, 16)? as u8),
                b'u' | b'U' => {
                    let value = self.digits(if escape == b'u' { 4 } else { 8 }, 16)?;
                    let character = char::from_u32(value).ok_or_else(|| {
                        self.error_at(escape_offset, "invalid Unicode scalar escape")
                    })?;
                    let mut buffer = [0; 4];
                    bytes.extend_from_slice(character.encode_utf8(&mut buffer).as_bytes());
                }
                b'0'..=b'7' => {
                    let value = u32::from(escape - b'0') * 64 + self.digits(2, 8)?;
                    if value > 255 {
                        return Err(self.error_at(escape_offset, "octal escape exceeds one byte"));
                    }
                    bytes.push(value as u8);
                }
                _ => return Err(self.error_at(escape_offset, "unknown string escape")),
            }
        }
        Err(self.error_at(start, "unterminated string"))
    }

    fn digits(&mut self, count: usize, radix: u32) -> Result<u32> {
        let mut value = 0;
        for _ in 0..count {
            let digit = self
                .peek()
                .and_then(|byte| char::from(byte).to_digit(radix))
                .ok_or_else(|| self.error("invalid or incomplete numeric escape"))?;
            self.position += 1;
            value = value * radix + digit;
        }
        Ok(value)
    }

    fn space(&mut self) {
        loop {
            while self
                .peek()
                .is_some_and(|byte| matches!(byte, b' ' | b'\t' | b'\n' | b'\r'))
            {
                self.position += 1;
            }
            if self.peek() != Some(b'#') {
                break;
            }
            while self
                .peek()
                .is_some_and(|byte| !matches!(byte, b'\r' | b'\n'))
            {
                self.position += 1;
            }
        }
    }

    fn peek(&self) -> Option<u8> {
        self.input.as_bytes().get(self.position).copied()
    }

    fn expect(&mut self, byte: u8, message: &str) -> Result<()> {
        if self.peek() != Some(byte) {
            return Err(self.error(message));
        }
        self.position += 1;
        Ok(())
    }

    fn error(&self, message: impl Into<String>) -> Error {
        self.error_at(self.position, message)
    }

    fn error_at(&self, offset: usize, message: impl Into<String>) -> Error {
        ErrorKind::InvalidSelector {
            offset,
            message: message.into(),
        }
        .into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_escapes_consume_exact_width_before_literal_digits() {
        for (value, expected) in [
            (r"\x4142", "A42"),
            (r"\1010", "A0"),
            (r"\u004112", "A12"),
            (r"\U0000004112", "A12"),
            (r"\0007", "\u{0}7"),
        ] {
            for quote in ['"', '\''] {
                let expression = format!("{{x={quote}{value}{quote}}}");
                let selector = Selector::parse(&expression).unwrap();
                assert!(selector.matchers()[0].matches(expected), "{expression}");
            }
        }
    }

    #[test]
    fn operator_tokens_cannot_be_split_by_comments_or_whitespace() {
        for expression in [
            "{x! =\"a\"}",
            "{x! ~\"a\"}",
            "{x= ~\"a\"}",
            "{x!# comment\n=\"a\"}",
            "{x= # comment\n~\"a\"}",
            "{x=\"a\"\"b\"}",
            "{x='a'`b`}",
        ] {
            assert!(
                matches!(
                    (Selector::parse(expression)).as_ref().map_err(|e| e.kind()),
                    Err(ErrorKind::InvalidSelector { .. })
                ),
                "{expression:?}"
            );
        }
        let selector = Selector::parse("{x # name\n != # operator\n \"a\"}").unwrap();
        assert!(!selector.matchers()[0].matches("a"));
        assert!(selector.matchers()[0].matches("b"));
    }

    #[test]
    fn offset_and_step_remain_valid_names_without_accepting_modifiers() {
        for expression in ["offset{step=\"1s\"}", "step{offset=\"1s\"}"] {
            let selector = Selector::parse(expression).unwrap();
            assert_eq!(selector.matchers().len(), 2);
            assert!(selector.matchers()[0].matches(expression.split('{').next().unwrap()));
            assert!(selector.matchers()[1].matches("1s"));
        }
        for expression in ["offset{step=\"1s\"}[5m]", "step{offset=\"1s\"} offset 5m"] {
            assert!(matches!(
                (Selector::parse(expression)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidSelector { .. })
            ));
        }
    }

    #[test]
    fn errors_report_byte_offsets_after_multibyte_names_and_values() {
        for (input, expected) in [
            (r#"{"地域"="\q"}"#, 11),
            (r#"{"地域"="\x4g"}"#, 14),
            (r#"{"地域"="\uD800"}"#, 11),
            (r#"{"地域"="\400"}"#, 11),
            (r#"{"地域"="\xff"}"#, 10),
            (r#"{"地域"=~"["}"#, 11),
            (r#"{"地域"! "v"}"#, 9),
            (r#"{"地域"="東",,}"#, 16),
            (r#"{"地域"="東""#, 15),
            ("{\"地域\"=\"東\n\"}", 14),
            ("{\"地域\"=\"東\\", 14),
            ("{\"地域\"=\"東", 10),
        ] {
            let error = Selector::parse(input).unwrap_err();
            let ErrorKind::InvalidSelector { offset, message } = error.kind() else {
                panic!("wrong error type for {input:?}");
            };
            assert_eq!(*offset, expected, "{input:?}: {message}");
        }
    }

    #[test]
    fn escaped_scalars_and_bytes_preserve_unicode_boundaries() {
        let selector = Selector::parse(
            r#"{x="\u0000\u007f\u0080\uD7FF\uE000\U0010FFFF",y="\360\x9f\230\x80"}"#,
        )
        .unwrap();
        assert!(selector.matchers()[0].matches("\0\u{7f}\u{80}\u{d7ff}\u{e000}\u{10ffff}"));
        assert!(selector.matchers()[1].matches("😀"));
        for escape in [r"\uD800", r"\uDFFF", r"\U00110000", r"\UFFFFFFFF"] {
            let input = format!("{{x=\"{escape}\"}}");
            assert!(matches!(
                (Selector::parse(&input)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidSelector { offset: 4, .. })
            ));
        }
        for escape in [r"\x80", r"\xc0\x80", r"\xed\xa0\x80", r"\xf4\x90\x80\x80"] {
            let input = format!("{{x=\"{escape}\"}}");
            assert!(matches!(
                (Selector::parse(&input)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidSelector { offset: 3, .. })
            ));
        }
    }

    #[test]
    fn quoted_delimiters_stay_inside_names_and_values() {
        for quote in ['"', '\'', '`'] {
            let input = format!("{{{quote}a#}},=b{quote}={quote}東#}},=西{quote}}}");
            let selector = Selector::parse(&input).unwrap();
            assert_eq!(selector.matchers().len(), 1);
            assert_eq!(selector.matchers()[0].name(), "a#},=b");
            assert!(selector.matchers()[0].matches("東#},=西"));
        }
        let selector = Selector::parse("{raw=`first# comment\rsecond\nthird`}").unwrap();
        assert!(selector.matchers()[0].matches("first# comment\rsecond\nthird"));
    }

    #[test]
    fn comments_end_at_either_line_terminator() {
        for ending in ["\n", "\r\n", "\r"] {
            let input = format!(
                "# leading{ending}metric # before braces{ending}{{a=\"x\" # matcher{ending},b=\"y\",}} # trailing"
            );
            let selector = Selector::parse(&input).unwrap();
            assert_eq!(selector.matchers().len(), 3, "{ending:?}");
            assert_eq!(selector.matchers()[0].name(), "__name__");
            assert_eq!(selector.matchers()[1].name(), "a");
            assert_eq!(selector.matchers()[2].name(), "b");
        }
    }

    #[test]
    fn carriage_return_comment_cannot_discard_label_filters() {
        let selector = Selector::parse("metric # comment\r{job=\"api\"}").unwrap();
        assert_eq!(selector.matchers().len(), 2);
        assert_eq!(selector.matchers()[1].name(), "job");
        assert!(selector.matchers()[1].matches("api"));
        assert!(!selector.matchers()[1].matches("other"));
    }

    #[test]
    fn identifier_boundaries_distinguish_metrics_from_labels() {
        for name in [":", "_", ":_09", "a:B_9"] {
            let selector: Selector = name.parse().unwrap();
            assert!(selector.into_matchers()[0].matches(name));
        }
        let selector = Selector::parse(":_09{_0=\"v\", A9=\"w\"}").unwrap();
        assert_eq!(selector.matchers().len(), 3);
        for input in [
            "{a:b=\"x\"}",
            "{9a=\"x\"}",
            "{地域=\"x\"}",
            "地域",
            "a\u{a0}",
        ] {
            assert!(matches!(
                (Selector::parse(input)).as_ref().map_err(|e| e.kind()),
                Err(ErrorKind::InvalidSelector { .. })
            ));
        }
    }
}
