# prometheus-rulefmt

Parse and validate Prometheus recording and alerting rule files.

`parse` decodes one YAML document and checks group names, label and annotation
names, PromQL, recording-rule metadata, and alert templates. The error text
matches `github.com/prometheus/prometheus/model/rulefmt`.

## Usage

The package name is `prometheus-rulefmt`. Another crate in this workspace
depends on it by path.

```toml
[dependencies]
prometheus-rulefmt = { path = "crates/rulefmt" }
```

`parse` fails with a `ParseError` when the file does not decode. Otherwise it
returns a `Parsed`: the `file`, the `errors` Prometheus would reject it for, and
`warnings`. Print any of them for the Prometheus message.

```rust
use prometheus_rulefmt::{ParseOptions, Parser, parse};

let parser = Parser::default();
let parsed = parse(&std::fs::read("rules.yaml")?, &ParseOptions::new(&parser))?;

for error in &parsed.errors {
    eprintln!("rules.yaml: {error}");
}
for group in &parsed.file.groups {
    println!("{} ({})", group.name, group.interval);
    for rule in &group.rules {
        println!("  {}: {}", rule.name(), rule.expr);
    }
}
```

The types hold what the file says, so a rule that sets both `record` and `alert`
keeps both. An empty string, a zero duration, and an empty map are the same as a
field left out, as in Go. `query_offset` is the exception: `0s` is not the same
as absent there. `for` is stored as `for_duration`, because `for` is a Rust
keyword.

`RuleFile::validate` runs the same checks on rules built or edited in memory.
Nothing is behind those, so every position reports `0:0`. The types are
`#[non_exhaustive]`: start from `Default::default()` and set the fields you need.
They implement `Serialize` and skip what Go tags `omitempty`. There is no
`Deserialize`, because `parse` follows `yaml.v3`'s rules and a second way in
would not.

Unknown fields are rejected unless `ParseOptions::ignore_unknown_fields` is set.
PromQL behind a feature flag needs a `Parser` built with `ParserOptions`:

```rust
let parser = Parser::new(ParserOptions::new().with_experimental_functions(true));
let options = ParseOptions::new(&parser).ignore_unknown_fields(true);
```

## Differences from the Go package

- The file model is one set of structs. There is no parallel `yaml.Node`
  tree in the public types. Positions live on the errors that need them.
  Group-level errors stay `0:0`, because that is what the Go group node
  prints.
- Names are UTF-8 only. Any non-empty name is accepted. The classic
  `[a-zA-Z_][a-zA-Z0-9_]*` scheme is not a mode of this crate. `__name__` is
  still rejected as a label, and `{` or `}` in a recording-rule name is still
  rejected. The Go harness still runs Prometheus's legacy checks.
- An expression stays the string from the file. Parsing it is a check, not
  a change to the stored rule.
- PromQL calls are type-checked here. `promql-parser` accepts a call before
  it knows the function, so this crate carries the Prometheus function
  signatures and reports the same `checkAST` messages.
- Alert templates are parsed, not executed, with the same prelude and
  function names Prometheus installs.
- A YAML syntax error is reported once. Prometheus decodes the file a second
  time to recover positions and emits that error again. The wording of that
  one error is `saphyr-parser`'s, not `yaml.v3`'s. Every other YAML message, type
  errors included, is the Go text.
- There is no `ParseFile`. Read the file and call `parse`; the path is not put in
  front of the messages.
- Label and annotation maps are ordered by name. When several names in one
  map are invalid, the messages come out alphabetically. Go map iteration
  does not.
- Help, unit, and label values are not checked for UTF-8 again. A Rust
  string is UTF-8, and bytes that are not UTF-8 fail when the file is
  decoded.
- A malformed regex label matcher is rejected, as Prometheus rejects it, but
  the reason is worded by `regex-syntax`, the parser of the `regex` crate,
  rather than by Go's `regexp`. The two agree on ordinary patterns, not on
  every pattern. Go takes `\Q...\E`, octal escapes such as `\012`, and
  duplicate named capture groups, which `regex-syntax` turns down;
  `regex-syntax` takes `(?x)` and a repeat count above 1000, which Go turns
  down.
- `up offset 5m[5m]` and `up @ 1[5m]` are accepted. Go rejects them while
  reducing the grammar rule, before the selector has taken any modifier; by
  the time this crate sees the tree, `up[5m] offset 5m` has recorded its
  offset on that same inner selector and the two are indistinguishable.
  Rejecting the pair would reject the valid one.
- Parenthesized template pipelines nest at most 200 levels deep, and `<<`
  merge keys at most 255. Go caps the first at 10,000 and leaves the second
  open, on a stack that grows. Nothing else has a depth limit of its own,
  though `saphyr-parser` stops at 255 nested flow collections.
- An anchor that merges itself runs into that same limit. Go names the anchor:
  `anchor 'x' value contains itself`.

`go-harness` runs the Prometheus `rulefmt` tests against this crate's `testdata`.
Fixture paths are resolved from the harness source to `../testdata`, the same
directory the Rust tests open with `CARGO_MANIFEST_DIR`. The harness depends on
`prometheus/prometheus` at `e69688854dbbf4a520df87ecae990704b5a7f520`. Tests that
build a `rulefmt.Error` by hand stay in the Prometheus repo, because those
fields are not exported.

`mise run test-go-harness` runs it, and so does `mise run ci`. CI runs it as
its own job, so a fixture that drifts from Go fails there.

```sh
mise run test-go-harness
# or, without mise, from the repository root:
go test -C crates/rulefmt/go-harness ./...
```

## Dependencies

All of them are pinned in the workspace `Cargo.toml`, so every crate here
shares one revision.

| Crate | Why |
| --- | --- |
| `promql-common`, `promql-parser` | PromQL parsing and `model.Duration`. From [prometheus-community/promql-rs](https://github.com/prometheus-community/promql-rs) at `4c2c530ae2502b1f0163deb45bf0040ebb6dfae3`. The `promql-parser` on crates.io is a different project. |
| `saphyr-parser` | YAML 1.2 events in pure Rust, with a source span and the raw text of every scalar. |
| `regex-syntax` | Prometheus compiles a regex label matcher when it builds the matcher, so a rule with a malformed pattern has to be rejected here too. Parsing the pattern is enough for that. Goes away if `checkAST` moves into `promql-parser`. |
| `serde` | `Serialize` on the rule types. Decoding does not go through serde. |
| `thiserror` | Error text on `#[error]` attributes. |
| `serde_json` (dev) | Exercises the `Serialize` impls without putting a YAML serializer in the tree. |

`serde_yaml` is deliberately absent: its only release is
`0.9.34+deprecated` ([RUSTSEC-2024-0320](https://rustsec.org/advisories/RUSTSEC-2024-0320)),
it pulls in `unsafe-libyaml`, and its values carry neither source positions
nor the raw text of a scalar — both of which this crate needs.
