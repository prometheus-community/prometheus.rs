# Regex matcher differences from Go

Rust matchers parse patterns with `regex-syntax` (dot matches newline) and
compile `\A(?:pattern)\z` with the `regex` crate. Prometheus compiles
`^(?s:pattern)$` with Go's `regexp` package
([`model/labels/regexp.go:76`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/model/labels/regexp.go#L76)). This is a documented API
difference; the crate does not bind or reimplement Go `regexp`.

Matchers only test whether a whole value matches, so leftmost-first versus
leftmost-longest semantics do not matter. Differences come from syntax
acceptance and from what a construct means.

## Observed differences

Checked on 2026-11-16 with Go 1.26.11 `regexp.Compile("^(?s:" + p + ")$")`
against this crate's `Matcher::regex`. The probe is finite; other differences
may exist.

| Pattern | Value | Go | Rust | Cause |
| --- | --- | --- | --- | --- |
| `\w` | `é` | no match | match | Go `\w` is ASCII; Rust is Unicode |
| `\d` | `٣` | no match | match | Go `\d` is ASCII; Rust is Unicode |
| `\s` | `\v` | no match | match | Go `\s` is `[\t\n\f\r ]` |
| `[[a]]` | `a` | no match | match | Rust nested class; Go reads `[[a]` then `]` |
| `[[a]]` | `a]` | match | no match | same |
| `[a&&b]` | `a`, `&` | match | no match | Rust class intersection; literal in Go |
| `[a~~b]` | `~` | match | no match | Rust symmetric difference; literal in Go |
| `\b{start}a` | `a` | no match | match | Rust word-start assertion; Go `\b` then literal `{start}` |
| `\<a\>` | `a` / `<a>` | no / match | match / no | Rust word boundaries; escaped literals in Go |
| `\Qa.b\E` | `a.b` | match | error | Go literal quoting; unsupported in Rust |
| `\0` | | accepted | error | Go octal escape |
| `[\d-z]` | `-` | match | error | Go allows a class before `-` |
| `(?x)a b` | | error | accepted | Rust verbose flag |
| `(?R)a`, `(?u)a` | | error | accepted | Rust-only flags |
| `[a--b]` | | error | accepted | Rust class difference |
| `a{1001}` | | error | accepted | Go caps repetition at 1000 |
| `a++`, `a**` | `aa` | error | match | Rust allows nested repetition; Go rejects it, and neither is possessive |

Neither engine supports backreferences (`\1`, `\k<x>`), lookahead,
lookbehind or atomic groups; both reject them.

Agreed in the probe: `\Z`, `\e` and `\C` are rejected by both; `\pL`,
`\p{Greek}`, `\pN`, POSIX classes, `(?i)` simple case folding including
`K`/`ẞ`, `\x{...}`, `\b`, `(?U)`, `(?m)` and named groups behave the same.
Unicode table versions differ between Go and `regex-syntax`, so property
classes can still differ for recently assigned code points.

## Related differences

- Label values with invalid UTF-8 fail Rust index decoding, so a matcher never
  sees them. Go keeps such bytes and matches them as U+FFFD.
- Prometheus [`FastRegexMatcher`](https://github.com/prometheus/prometheus/blob/bd517f6636ce1b6263dada9dfecb3fe92c84d96f/model/labels/regexp.go#L56) shortcuts (set matching, prefix/suffix
  literals) are Go optimisations; Rust compiles the full expression. Both aim
  at the same result, but no direct oracle compares them.

Selectors parsed by the `select_selector` methods inherit these
rules. Users needing exact Go behaviour should avoid the constructs above, in
particular `\w`, `\d`, `\s` and nested or set-operation classes.
