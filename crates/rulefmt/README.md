# prometheus-rulefmt

Parse and validate Prometheus recording and alerting rule files.

`parse` reads one YAML document and checks group names, label and annotation
names, PromQL, recording-rule metadata, and alert templates. The error text
matches `github.com/prometheus/prometheus/model/rulefmt`. Validation errors
keep the decoded groups. A YAML error does not.

## Usage

The package name is `prometheus-rulefmt`. Another crate in this workspace
depends on it by path.

```toml
[dependencies]
prometheus-rulefmt = { path = "crates/rulefmt" }
```

`parse` takes the file bytes and a `ParseOptions`. It returns a `ParseResult`,
which holds `groups`, `errors`, and `warnings`.
`groups` is `Some` when the YAML decoded, including when later checks failed.
`groups` is `None` when the bytes are not UTF-8 or the YAML itself is invalid.
Print an error for the Prometheus message. `Parser` is re-exported from
`promql-parser`. `Parser::default` is stock Prometheus. `ParseOptions::new` rejects unknown fields. Names are UTF-8: any non-empty
name is accepted.

```rust
use prometheus_rulefmt::{ParseOptions, Parser, parse};

let yaml = br#"
groups:
- name: example
  interval: 30s
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: page
"#;

let parser = Parser::default();
let result = parse(yaml, &ParseOptions::new(&parser));

for error in &result.errors {
    eprintln!("{error}");
}
for warning in &result.warnings {
    eprintln!("{warning}");
}

if let Some(groups) = &result.groups {
    for group in &groups.groups {
        println!("{} ({})", group.name, group.interval);
        for rule in &group.rules {
            let name = if rule.alert.is_empty() {
                rule.record.as_str()
            } else {
                rule.alert.as_str()
            };
            println!("  {name}: {}", rule.expr);
        }
    }
}
```

That file decodes to one group. `group.interval` displays as `30s`. The rule's
`alert` is `InstanceDown`, `record` is empty, `expr` is `up == 0`, and
`for_duration` is `Some` of `5m`. `labels` and `annotations` are `BTreeMap`s
sorted by name.

`for` is stored as `for_duration`, because `for` is a Rust keyword.
`keep_firing_for` keeps its YAML name. Omitted and zero, including `0s`, are
`None`. `query_offset` is `None` when the file omits it, and `Some` when the
file sets it, including `0s`. `limit` is `Option<NonZero<i64>>`. Omitted and
`0` are `None`. `metadata` is `None` when it is absent. `metadata: {}` is
`Some` with empty `help` and `unit`, and `metric_type` is `None`. A known type
is `MetricTypeName::Known`. Any other non-empty text is
`MetricTypeName::Unrecognized` and is reported.

`RuleGroups`, `RuleGroup`, `Rule`, and `Metadata` implement serde
`Serialize`, skipping every field Go tags `omitempty`, so the output matches
`yaml.Marshal` through any YAML serializer. There is no `Deserialize`:
decoding goes through `parse`, which follows `yaml.v3`'s rules for raw scalar
text, null values, and `<<` merge keys. All four are `#[non_exhaustive]` and
implement `Default`, so build one with `Default::default()` and set the
fields you need.

`RuleGroups::validate` runs the same checks `parse` runs, for groups built or
edited in memory. There is no document behind them, so every position reports
`0:0`.

### Reading a file

`parse_file` reads the path and parses those bytes. Each error's text starts
with `{path}: `, because each one is wrapped in `RulefmtError::InFile`.
Warnings are unchanged. A missing file is one error, `{path}: {io error}`,
and `groups` is `None`. That error is an `InFile` around
`RulefmtError::Read`, which holds the `std::io::Error` itself, so a caller
can match on `io::Error::kind` rather than on its text. Every wrapping
variant reports what it wraps through `std::error::Error::source`, so the
`io::Error` is two `source` steps below the error `parse_file` returns.

```rust
use prometheus_rulefmt::{ParseOptions, Parser, parse_file};

let parser = Parser::default();
let result = parse_file("rules.yaml", &ParseOptions::new(&parser));
```

### Options

`ParseOptions` is `#[non_exhaustive]`; build it with `ParseOptions::new` and
the setters. `ignore_unknown_fields` keeps YAML keys this crate does not
know. `ParserOptions`, `FeatureFlag`, and `FEATURE_FLAGS` are re-exported
alongside `Parser`, and `ParseDurationError` alongside `Duration`, so
nothing a caller can reach through this API needs a second dependency on
`promql-parser` or `promql-common` at the same git revision.

```rust
use prometheus_rulefmt::{ParseOptions, Parser, ParserOptions, parse};

let parser = Parser::new(ParserOptions::new().with_experimental_functions(true));
let options = ParseOptions::new(&parser).ignore_unknown_fields(true);
// `yaml` is the byte string from the example above.
let result = parse(yaml, &options);
```

A rule error is `RulefmtError::Rule`. It carries the group name, the 1-based
rule index, the rule name, a `location` (`None`, one YAML position, or two),
and a `RuleFailure`. `parse_file` wraps each error in `RulefmtError::InFile`.
YAML failures are `RulefmtError::Yaml`. An empty group name, a repeated group
name, and a bad group label are their own variants. Display still prints the
Prometheus sentence. Names inside that sentence use Rust's string `Debug`
format.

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
  one error is `saphyr`'s, not `yaml.v3`'s. Every other YAML message, type
  errors included, is the Go text.
- Label and annotation maps are ordered by name. When several names in one
  map are invalid, the messages come out alphabetically. Go map iteration
  does not.
- Help, unit, and label values are not checked for UTF-8 again. A Rust
  string is UTF-8, and bytes that are not UTF-8 fail when the file is
  decoded.
- A regex label matcher that does not compile is rejected, as Prometheus
  rejects it, but the reason is the `regex` crate's wording rather than Go
  `regexp`'s. The two agree on ordinary patterns, not on every pattern. Go
  RE2 takes `\Q...\E`, octal escapes such as `\012`, duplicate named capture
  groups, and a pattern as large as `\p{L}{500}`, all of which the `regex`
  crate turns down; the `regex` crate takes `(?x)` and a repeat count above
  1000, which RE2 turns down.
- `up offset 5m[5m]` and `up @ 1[5m]` are accepted. Go rejects them while
  reducing the grammar rule, before the selector has taken any modifier; by
  the time this crate sees the tree, `up[5m] offset 5m` has recorded its
  offset on that same inner selector and the two are indistinguishable.
  Rejecting the pair would reject the valid one.
- Templates nest at most 200 levels deep. Go caps parenthesized pipelines at
  10,000 and lets control blocks nest freely, which a fixed Rust thread
  stack cannot absorb.
- A document nests at most 255 collections deep, and `*anchor` expansion may
  produce at most 100,000 nodes. Go parses on a goroutine stack that grows
  and shares one node between every alias to it; a fixed Rust thread stack
  and a tree that copies what an alias points at need both ceilings.
- A self-referential anchor, such as `groups: &g` with `rules: *g` inside
  it, is rejected. Go's node tree lets the alias point back at the anchor
  and decodes what that produces; the tree here holds a copy and cannot hold
  a cycle.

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
| `saphyr`, `saphyr-parser` | YAML 1.2 in pure Rust, with a source span and the raw text of every scalar. Both are needed: `saphyr-parser` is the event layer, and the loader needs it to turn off scalar pre-parsing. |
| `regex` | Prometheus compiles a regex label matcher when it builds the matcher, so a rule with an uncompilable pattern has to be rejected here too. Goes away if `checkAST` moves into `promql-parser`. |
| `serde` | `Serialize` on the rule types. Decoding does not go through serde. |
| `thiserror` | Error text on `#[error]` attributes. |
| `serde_json` (dev) | Exercises the `Serialize` impls without putting a YAML serializer in the tree. |

`serde_yaml` is deliberately absent: its only release is
`0.9.34+deprecated` ([RUSTSEC-2024-0320](https://rustsec.org/advisories/RUSTSEC-2024-0320)),
it pulls in `unsafe-libyaml`, and its values carry neither source positions
nor the raw text of a scalar — both of which this crate needs.
