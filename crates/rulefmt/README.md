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
`promql-parser`. `Parser::default` is stock Prometheus. `ParseOptions::new`
rejects unknown fields and checks names as UTF-8.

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
`for_duration` displays as `5m`. `labels` and `annotations` are `BTreeMap`s
sorted by name.

`for` is stored as `for_duration`, because `for` is a Rust keyword.
`keep_firing_for` keeps its YAML name. Zero, including an explicit `0s`, means
unset and displays as `0s`. `query_offset` is `None` when the file omits it, and `Some` when the
file sets it, including `0s`. `limit` of `0` means the field was omitted.
`metadata` is `None` when it is absent. `metadata: {}` is `Some` with empty
`help`, `metric_type`, and `unit`. `metric_type` is the YAML `type` string.

`RuleGroups`, `RuleGroup`, `Rule`, and `Metadata` implement serde
`Serialize` and `Deserialize`.

### Reading a file

`parse_file` reads the path and parses those bytes. Each error's text starts
with `{path}: `. Warnings are unchanged. A missing file is one error,
`{path}: {io error}`, and `groups` is `None`.

```rust
use prometheus_rulefmt::{ParseOptions, Parser, parse_file};

let parser = Parser::default();
let result = parse_file("rules.yaml", &ParseOptions::new(&parser));
```

### Options

Set the fields on `ParseOptions` to keep unknown YAML keys, or to use the
classic name scheme. `NameValidation::Legacy` accepts
`[a-zA-Z_][a-zA-Z0-9_]*` for labels and annotations, and the same characters
plus `:` for recording-rule names. `NameValidation::Utf8` accepts any
non-empty name.

```rust
use prometheus_rulefmt::{NameValidation, ParseOptions, Parser, parse};

let parser = Parser::default();
let options = ParseOptions {
    ignore_unknown_fields: true,
    name_validation: NameValidation::Legacy,
    parser: &parser,
};
// `yaml` is the byte string from the example above.
let result = parse(yaml, &options);
```

A rule error is `RulefmtError::Rule`. It carries the group name, the 1-based
rule index, the rule name, a `location` (`None`, one YAML position, or two),
and the message. `parse_file` wraps each error in `RulefmtError::InFile`.
YAML failures and group-level failures are `RulefmtError::Message`, and the
text is already complete.

## Differences from the Go package

- The file model is one set of structs. There is no parallel `yaml.Node`
  tree in the public types. Positions live on the errors that need them.
  Group-level errors stay `0:0`, because that is what the Go group node
  prints.
- `NameValidation` is `Legacy` or `Utf8`. There is no unset variant.
- An expression stays the string from the file. Parsing it is a check, not
  a change to the stored rule.
- PromQL calls are type-checked here. `promql-parser` accepts a call before
  it knows the function, so this crate carries the Prometheus function
  signatures and reports the same `checkAST` messages.
- Alert templates are parsed, not executed, with the same prelude and
  function names Prometheus installs.
- A YAML syntax error is reported once. Prometheus decodes the file a second
  time to recover positions and emits that error again.
- Label and annotation maps are ordered by name. When several names in one
  map are invalid, the messages come out alphabetically. Go map iteration
  does not.
- Help, unit, and label values are not checked for UTF-8 again. A Rust
  string is UTF-8, and bytes that are not UTF-8 fail when the file is
  decoded.

`go-harness` runs the Prometheus `rulefmt` tests against this crate's `testdata`.
Fixture paths are resolved from the harness source to `../testdata`, the same
directory the Rust tests open with `CARGO_MANIFEST_DIR`. The harness depends on
`prometheus/prometheus` at `e69688854dbbf4a520df87ecae990704b5a7f520`. Tests that
build a `rulefmt.Error` by hand stay in the Prometheus repo, because those
fields are not exported.

```sh
go test ./crates/rulefmt/go-harness
```

`promql-common` and `promql-parser` come from
[prometheus-community/promql-rs](https://github.com/prometheus-community/promql-rs)
at commit `4c2c530ae2502b1f0163deb45bf0040ebb6dfae3`. The `promql-parser` crate
on crates.io is a different project.
