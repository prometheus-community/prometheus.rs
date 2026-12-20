//! Behavior locked to `prometheus/prometheus/model/rulefmt`.
//! `../go-harness` runs those Go tests against this same `testdata` directory.

use std::error::Error;
use std::num::NonZero;
use std::path::Path;

use prometheus_rulefmt::{
    ParseDurationError, ParseError, ParseOptions, Parsed, Parser, Rule, RuleGroup, Warning, parse,
};

fn parser() -> Parser {
    Parser::default()
}

fn parse_utf8(content: &[u8]) -> Result<Parsed, ParseError> {
    let parser = parser();
    parse(content, &ParseOptions::new(&parser))
}

fn fixture(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("testdata")
        .join(name);
    std::fs::read(path).unwrap_or_else(|err| panic!("read {name}: {err}"))
}

fn messages(result: &Result<Parsed, ParseError>) -> Vec<String> {
    match result {
        Ok(parsed) => parsed.errors.iter().map(ToString::to_string).collect(),
        Err(error) => vec![error.to_string()],
    }
}

const EXPR: &str = "\
sum without(instance) (rate(errors_total[5m]))
/
sum without(instance) (rate(requests_total[5m]))
";

#[test]
fn empty_and_whitespace_succeed() {
    for content in [b"".as_slice(), b"   \n\t".as_slice()] {
        let result = parse_utf8(content);
        let groups = &result.as_ref().expect("decodes").file;
        assert!(groups.groups.is_empty());
        assert!(messages(&result).is_empty());
        assert!(result.as_ref().expect("decodes").warnings.is_empty());
    }
}

#[test]
fn invalid_utf8_fails_before_yaml() {
    let result = parse_utf8(b"\xff");
    assert!(result.is_err());
    assert_eq!(messages(&result), ["yaml: input is not valid UTF-8"]);
}

#[test]
fn test_yaml_round_trips() {
    let result = parse_utf8(&fixture("test.yaml"));
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert!(result.as_ref().expect("decodes").warnings.is_empty());
    let groups = result.expect("decodes").file.groups;
    assert_eq!(groups.len(), 2);
    let first = &groups[0].rules[0];
    assert_eq!(groups[0].name, "my-group-name");
    assert_eq!(groups[0].interval.to_string(), "30s");
    assert_eq!(first.alert, "HighErrors");
    assert_eq!(first.expr, EXPR);
    assert_eq!(first.for_duration.to_string(), "5m");
    assert_eq!(
        first.labels.get("severity").map(String::as_str),
        Some("critical")
    );
    assert_eq!(
        first.annotations.get("description").map(String::as_str),
        Some("stuff's happening with {{ $.labels.service }}")
    );
    assert_eq!(groups[0].rules[1].record, "new_metric");
}

#[test]
fn aliases_and_merge_keys_resolve() {
    let result = parse_utf8(&fixture("test_aliases.yaml"));
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    let groups = result.expect("decodes").file.groups;
    assert_eq!(groups[0].rules[0].alert, "HighAlert");
    assert_eq!(groups[0].rules[0].for_duration.to_string(), "5m");
    assert_eq!(groups[0].rules[0].expr, EXPR);
    assert_eq!(groups[0].rules[1].record, "new_metric");
    assert_eq!(groups[0].rules[1].expr, EXPR);
    assert_eq!(groups[0].rules[3].alert, "HighAlert2");
    assert_eq!(groups[0].rules[3].for_duration.to_string(), "5m");
    assert_eq!(
        groups[0].rules[3]
            .labels
            .get("severity")
            .map(String::as_str),
        Some("critical")
    );
    assert_eq!(
        groups[0].rules[3]
            .annotations
            .get("description")
            .map(String::as_str),
        Some("stuff's happening with {{ $.labels.service }}")
    );
    let second = &groups[1].rules[2];
    assert_eq!(second.alert, "HighAlert");
    assert_eq!(second.for_duration.as_nanos_i64(), 0);
    assert_eq!(groups[1].rules[3].alert, "HighAlert2");
    assert_eq!(groups[1].rules[3].for_duration.to_string(), "5m");
}

#[test]
fn bad_expr_keeps_groups_and_matches_go() {
    let result = parse_utf8(&fixture("bad_expr.bad.yaml"));
    assert!(result.is_ok());
    assert_eq!(
        messages(&result),
        [
            "5:15: group \"yolo\", rule 1, \"yolo\": could not parse expression: 1:6: parse error: expected type range vector in call to function \"rate\", got instant vector"
        ]
    );
}

#[test]
fn unknown_field_drops_groups() {
    let result = parse_utf8(&fixture("bad_field.bad.yaml"));
    assert!(result.is_err());
    assert_eq!(
        messages(&result),
        ["yaml: unmarshal errors:\n  line 8: field annotation not found in type rulefmt.Rule"]
    );
}

#[test]
fn unknown_field_is_kept_when_asked() {
    let parser = parser();
    let options = ParseOptions::new(&parser).ignore_unknown_fields(true);
    let result = parse(&fixture("bad_field.bad.yaml"), &options);
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert!(result.is_ok());
}

#[test]
fn duplicate_group_is_reported_at_zero() {
    let result = parse_utf8(&fixture("duplicate_grp.bad.yaml"));
    assert_eq!(result.as_ref().expect("decodes").file.groups.len(), 2);
    assert_eq!(
        messages(&result),
        ["0:0: groupname: \"yolo\" is repeated in the same file"]
    );
}

#[test]
fn rule_errors_match_go() {
    let cases = [
        (
            "invalid_label_name.bad.yaml",
            "group \"yolo\", rule 1, \"hola\": invalid label name: __name__",
        ),
        (
            "invalid_record_name.bad.yaml",
            "4:17: group \"yolo\", rule 1, \"strawberry{flavor=\\\"sweet\\\"}\": braces present in the recording rule name; should it be in expr?: strawberry{flavor=\"sweet\"}",
        ),
        (
            "no_rec_alert.bad.yaml",
            "0:0: 0:0: group \"yolo\", rule 1, \"\": one of 'record' or 'alert' must be set",
        ),
        (
            "noexpr.bad.yaml",
            "0:0: group \"yolo\", rule 1, \"ylo\": field 'expr' must be set in rule",
        ),
        (
            "record_and_alert.bad.yaml",
            "4:17: 5:16: group \"yolo\", rule 1, \"Hello\": only one of 'record' and 'alert' must be set",
        ),
        (
            "record_and_for.bad.yaml",
            "4:17: group \"yolo\", rule 1, \"Hello\": invalid field 'for' in recording rule",
        ),
        (
            "record_and_keep_firing_for.bad.yaml",
            "4:17: group \"yolo\", rule 1, \"Hello\": invalid field 'keep_firing_for' in recording rule",
        ),
    ];
    for (name, want) in cases {
        let result = parse_utf8(&fixture(name));
        assert!(result.is_ok(), "{name}");
        assert_eq!(messages(&result), [want], "{name}");
    }
}

#[test]
fn utf8_names_allow_a_hyphen() {
    for name in [
        "legacy_validation_annotation.bad.yaml",
        "legacy_validation_annotation.good.yaml",
        "utf-8_annotation.good.yaml",
        "utf-8_lname.good.yaml",
    ] {
        let result = parse_utf8(&fixture(name));
        assert!(
            messages(&result).is_empty(),
            "{name}: {:?}",
            messages(&result)
        );
    }
}

#[test]
fn duration_limit_and_offset_follow_go() {
    let bad = parse_utf8(
        b"groups:\n- name: example\n  interval: nope\n  rules:\n  - record: up\n    expr: up\n",
    );
    assert!(bad.is_err());
    assert!(
        messages(&bad)[0].contains("not a valid duration string: \"nope\""),
        "{:?}",
        messages(&bad)
    );

    let ok = parse_utf8(
        b"groups:\n- name: example\n  interval: 0\n  query_offset: 0s\n  limit: 10\n  rules:\n  - record: up\n    expr: up\n    for: 0s\n",
    );
    assert!(messages(&ok).is_empty(), "{:?}", messages(&ok));
    let groups = ok.expect("decodes").file;
    let group = &groups.groups[0];
    assert_eq!(group.interval.to_string(), "0s");
    assert_eq!(
        group.query_offset.map(|d| d.to_string()).as_deref(),
        Some("0s")
    );
    assert_eq!(group.limit, NonZero::new(10));
    assert_eq!(group.rules[0].for_duration.as_nanos_i64(), 0);
}

#[test]
fn empty_group_name_is_zero_zero() {
    let result = parse_utf8(b"groups:\n- name:\n  rules: []\n");
    assert!(result.is_ok());
    assert_eq!(messages(&result), ["0:0: Groupname must not be empty"]);
}

#[test]
fn templates_match_the_go_suite() {
    let pass = r#"
groups:
- name: example
  labels:
    team: myteam
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
"#;
    let result = parse_utf8(pass.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));

    let label = r#"
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "{{$this_is_wrong}}"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
"#;
    let result = parse_utf8(label.as_bytes());
    assert!(result.is_ok());
    assert_eq!(
        messages(&result),
        [
            "group \"example\", rule 1, \"InstanceDown\": label \"severity\": template: __alert_InstanceDown:1: undefined variable \"$this_is_wrong\""
        ]
    );

    let summary = r#"
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    annotations:
      summary: "Instance {{ $label.instance }} down"
"#;
    let result = parse_utf8(summary.as_bytes());
    assert_eq!(
        messages(&result),
        [
            "group \"example\", rule 1, \"InstanceDown\": annotation \"summary\": template: __alert_InstanceDown:1: undefined variable \"$label\""
        ]
    );

    let star = r#"
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    annotations:
      summary: "Instance {{ $labels.instance }} down"
      description: "{{$labels.quantile * 100}}"
"#;
    let result = parse_utf8(star.as_bytes());
    assert_eq!(
        messages(&result),
        [
            "group \"example\", rule 1, \"InstanceDown\": annotation \"description\": template: __alert_InstanceDown:1: unexpected \"*\" in operand"
        ]
    );
}

#[test]
fn two_bad_expressions_keep_distinct_positions() {
    let yaml = r#"
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up ===== 0
    for: 5m
  - alert: InstanceUp
    expr: up ===== 1
    for: 5m
"#;
    let result = parse_utf8(yaml.as_bytes());
    let messages = messages(&result);
    assert_eq!(messages.len(), 2);
    // Both `expr` values start in column 11, on their own lines.
    assert!(
        messages[0].starts_with("6:11: group \"example\", rule 1, \"InstanceDown\": "),
        "{messages:?}"
    );
    assert!(
        messages[1].starts_with("9:11: group \"example\", rule 2, \"InstanceUp\": "),
        "{messages:?}"
    );
    assert!(messages.iter().all(|m| m.contains("parse error")));
}

#[test]
fn group_labels_are_validated() {
    let yaml = "
groups:
- name: example
  labels:
    __name__: nope
    \"\": nope
    team: ok
  rules: []
";
    // Sorted by name, so the empty name comes first.
    assert_eq!(
        messages(&parse_utf8(yaml.as_bytes())),
        ["invalid label name: ", "invalid label name: __name__"]
    );
}

#[test]
fn recording_rules_reject_alerting_only_fields() {
    let yaml = "
groups:
- name: example
  rules:
  - record: job:up
    expr: up
    annotations:
      summary: nope
";
    assert_eq!(
        messages(&parse_utf8(yaml.as_bytes())),
        [
            "5:13: group \"example\", rule 1, \"job:up\": invalid field 'annotations' in recording rule"
        ]
    );
}

/// Prometheus can be run with `--name-validation-scheme=legacy`, which
/// restricts names to `[a-zA-Z_:][a-zA-Z0-9_:]*`. This crate is UTF-8 only,
/// so a name legacy mode would reject is accepted here. The Go harness still
/// covers the legacy path.
#[test]
fn names_that_legacy_validation_would_reject_are_accepted() {
    let yaml = "
groups:
- name: example
  rules:
  - record: my-metric
    expr: up
    labels:
      a-label: value
";
    let result = parse_utf8(yaml.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
}

#[test]
fn a_null_value_is_the_same_as_an_absent_field() {
    let yaml = "
groups:
- name: example
  interval:
  query_offset:
  limit:
  rules:
  - record: up
    expr: up
    for:
    keep_firing_for:
    labels:
    annotations:
    metadata:
";
    let result = parse_utf8(yaml.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    let group = &result.as_ref().expect("decodes").file.groups[0];
    assert_eq!(group.interval.to_string(), "0s");
    assert_eq!(group.query_offset, None);
    assert_eq!(group.limit, None);
    let rule = &group.rules[0];
    assert_eq!(rule.for_duration.as_nanos_i64(), 0);
    assert_eq!(rule.keep_firing_for.as_nanos_i64(), 0);
    assert!(rule.labels.is_empty());
    assert!(rule.annotations.is_empty());
    assert_eq!(rule.metadata, None);
}

#[test]
fn a_scalar_keeps_the_text_the_file_wrote() {
    let yaml = "
groups:
- name: example
  rules:
  - alert: Hi
    expr: up
    labels:
      hex: 0x10
      infinity: .inf
      nan: .nan
      yes_: yes
      number: 010
      quoted: \"0x10\"
";
    let result = parse_utf8(yaml.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    let labels = &result.as_ref().expect("decodes").file.groups[0].rules[0].labels;
    assert_eq!(labels["hex"], "0x10");
    assert_eq!(labels["infinity"], ".inf");
    assert_eq!(labels["nan"], ".nan");
    assert_eq!(labels["yes_"], "yes");
    assert_eq!(labels["number"], "010");
    assert_eq!(labels["quoted"], "0x10");

    // The same holds for `expr`, which is why `.inf` is rejected as PromQL
    // rather than quietly becoming `inf`.
    let bad = parse_utf8(b"groups:\n- name: example\n  rules:\n  - record: up\n    expr: .inf\n");
    assert!(
        messages(&bad)[0].contains("could not parse expression"),
        "{:?}",
        messages(&bad)
    );
}

#[test]
fn map_keys_and_tagged_values_decode_like_yaml_v3() {
    let yaml = "
groups:
- name: example
  rules:
  - alert: Hi
    expr: up
    labels:
      123: numeric key
      true: boolean key
      tagged: !custom value
      \"<<\": a literal merge key
";
    let result = parse_utf8(yaml.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    let labels = &result.as_ref().expect("decodes").file.groups[0].rules[0].labels;
    assert_eq!(labels["123"], "numeric key");
    assert_eq!(labels["true"], "boolean key");
    assert_eq!(labels["tagged"], "value");
    assert_eq!(labels["<<"], "a literal merge key");
}

#[test]
fn a_tag_does_not_hide_an_unknown_field() {
    let yaml = "
groups:
- name: example
  rules:
  - !custom
    alert: Hi
    expr: up
    bogus: 1
";
    assert_eq!(
        messages(&parse_utf8(yaml.as_bytes())),
        ["yaml: unmarshal errors:\n  line 8: field bogus not found in type rulefmt.Rule"]
    );
}

#[test]
fn a_merge_value_must_be_a_mapping_or_a_sequence_of_mappings() {
    const WANT: &str = "yaml: map merge requires map or sequence of maps as the value";
    for yaml in [
        "groups:\n- name: example\n  rules:\n  - <<: 1\n    alert: Hi\n    expr: up\n",
        "groups:\n- name: example\n  rules:\n  - <<:\n    alert: Hi\n    expr: up\n",
        "base: &base\n  expr: up\ngroups:\n- name: example\n  rules:\n  - <<: [[*base]]\n    alert: Hi\n",
    ] {
        let result = parse_utf8(yaml.as_bytes());
        assert!(result.is_err(), "{yaml}");
        assert_eq!(messages(&result), [WANT], "{yaml}");
    }
}

/// `d.mapping` compares keys by `Value`, so quoting one of them changes
/// nothing: it is still the same key, defined twice.
#[test]
fn a_repeated_key_is_reported_by_its_text() {
    for (yaml, want) in [
        (
            "groups:\n- name: a\n  name: b\n  rules: []\n",
            "line 3: mapping key \"name\" already defined at line 2",
        ),
        (
            "groups:\n- name: a\n  \"name\": b\n  rules: []\n",
            "line 3: mapping key \"name\" already defined at line 2",
        ),
        (
            "groups:\n- name: a\n  bogus: 1\n  bogus: 2\n  rules: []\n",
            "line 4: mapping key \"bogus\" already defined at line 3",
        ),
        (
            "groups:\n- name: a\n  rules:\n  - alert: Hi\n    expr: up\n    labels:\n      x: 1\n      \"x\": 2\n",
            "line 8: mapping key \"x\" already defined at line 7",
        ),
    ] {
        let result = parse_utf8(yaml.as_bytes());
        assert!(result.is_err(), "{yaml}");
        assert_eq!(
            messages(&result),
            [format!("yaml: unmarshal errors:\n  {want}")],
            "{yaml}"
        );
    }
}

/// `<<` is resolved while the mapping is decoded, so quoting decides
/// nothing about precedence and a field nobody reads is never looked at.
#[test]
fn merge_precedence_goes_by_key_text() {
    // Within a sequence of maps the first one to define a key wins, however
    // either of them wrote it.
    let yaml = "
a: &a
  for: 1m
b: &b
  \"for\": 2m
groups:
- name: g
  rules:
  - <<: [*b, *a]
    alert: Hi
    expr: up
";
    let parser = parser();
    let options = ParseOptions::new(&parser).ignore_unknown_fields(true);
    let result = parse(yaml.as_bytes(), &options);
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    let rule = &result.expect("decodes").file.groups[0].rules[0];
    assert_eq!(rule.for_duration.to_string(), "2m");

    // The mapping's own keys win over everything merged into it, so the
    // unparsable duration that `<<` brings in is never decoded.
    let yaml = "
a: &a
  \"for\": not-a-duration
groups:
- name: g
  rules:
  - <<: *a
    for: 5m
    alert: Hi
    expr: up
";
    let result = parse(yaml.as_bytes(), &options);
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    let rule = &result.expect("decodes").file.groups[0].rules[0];
    assert_eq!(rule.for_duration.to_string(), "5m");

    // A `!` tag is the non-specific tag, which still merges.
    let yaml = "
base: &base
  expr: up
groups:
- name: g
  rules:
  - ! <<: *base
    alert: Hi
";
    let result = parse(yaml.as_bytes(), &options);
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert_eq!(result.expect("decodes").file.groups[0].rules[0].expr, "up");
}

/// A merge inside a field the decoder skips is never resolved, so it cannot
/// fail the file either.
#[test]
fn an_ignored_field_keeps_its_merge_to_itself() {
    let yaml = "
bogus:
  <<: 123
groups:
- name: g
  rules:
  - alert: Hi
    expr: up
";
    let parser = parser();
    let result = parse(
        yaml.as_bytes(),
        &ParseOptions::new(&parser).ignore_unknown_fields(true),
    );
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));

    // The same document, with the field no longer ignored, reports only the
    // unknown field: `bogus` is still never decoded.
    let result = parse_utf8(yaml.as_bytes());
    assert_eq!(
        messages(&result),
        ["yaml: unmarshal errors:\n  line 2: field bogus not found in type rulefmt.RuleGroups"]
    );
}

/// `d.null` cannot fill a struct or a string, so `d.sequence` drops the item
/// and `d.mappingStruct` drops the pair, both without a word.
#[test]
fn nulls_are_skipped_the_way_yaml_v3_skips_them() {
    // A null item in a sequence of structs.
    let result = parse_utf8(b"groups:\n- null\n");
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert!(result.expect("decodes").file.groups.is_empty());

    let yaml = "groups:\n- name: a\n  rules:\n  - \n  - alert: Hi\n    expr: up\n";
    let result = parse_utf8(yaml.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert_eq!(result.expect("decodes").file.groups[0].rules.len(), 1);

    // A null key.
    let yaml = "groups:\n- name: a\n  ~: bar\n  rules: []\n";
    let result = parse_utf8(yaml.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));

    // A null value in a `map[string]string` is an empty string, not a
    // missing key, which is how an empty label name gets reported at all.
    let yaml = "
groups:
- name: a
  rules:
  - alert: Hi
    expr: up
    labels:
      __name__:
      ok:
";
    let result = parse_utf8(yaml.as_bytes());
    assert_eq!(
        messages(&result),
        ["group \"a\", rule 1, \"Hi\": invalid label name: __name__"]
    );
    let labels = &result.expect("decodes").file.groups[0].rules[0].labels;
    assert_eq!(labels["ok"], "");
}

/// A tag the core schema owns is resolved through, a tag it does not know
/// leaves the raw string behind, and both are printed as written.
#[test]
fn an_explicit_tag_decides_how_a_scalar_resolves() {
    for yaml in [
        "groups:\n- name: a\n  limit: !!int 10\n  rules: []\n",
        "groups:\n- name: a\n  interval: !!null \"\"\n  rules: []\n",
    ] {
        let result = parse_utf8(yaml.as_bytes());
        assert!(
            messages(&result).is_empty(),
            "{yaml}: {:?}",
            messages(&result)
        );
    }
    let limit = parse_utf8(b"groups:\n- name: a\n  limit: !!int 10\n  rules: []\n")
        .expect("decodes")
        .file
        .groups[0]
        .limit;
    assert_eq!(limit.map(NonZero::get), Some(10));

    assert_eq!(
        messages(&parse_utf8(
            b"groups:\n- name: a\n  limit: !custom foo\n  rules: []\n"
        )),
        ["yaml: unmarshal errors:\n  line 3: cannot unmarshal !custom `foo` into int"]
    );
}

/// `resolveTable` is indexed by the first character as written, and
/// `ParseUint` is tried after `ParseInt`, so an unsigned value past
/// `i64::MAX` is an `!!int` that does not fit the field.
#[test]
fn limit_resolves_numbers_the_way_yaml_v3_does() {
    for (yaml, limit) in [
        ("limit: 1_000", 1_000),
        ("limit: 0x10", 16),
        ("limit: 0o17", 15),
        ("limit: 017", 15),
        ("limit: 0b101", 5),
        ("limit: 1.9", 1),
        ("limit: -5", -5),
    ] {
        let text = format!("groups:\n- name: a\n  {yaml}\n  rules: []\n");
        let result = parse_utf8(text.as_bytes());
        assert!(
            messages(&result).is_empty(),
            "{yaml}: {:?}",
            messages(&result)
        );
        assert_eq!(
            result.expect("decodes").file.groups[0]
                .limit
                .map(NonZero::get),
            Some(limit),
            "{yaml}"
        );
    }
    // Zero is indistinguishable from absent, as `omitempty` implies.
    let result = parse_utf8(b"groups:\n- name: a\n  limit: 0\n  rules: []\n");
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert!(result.expect("decodes").file.groups[0].limit.is_none());

    for (yaml, want) in [
        (
            "limit: _1.5",
            "line 3: cannot unmarshal !!str `_1.5` into int",
        ),
        (
            "limit: 18446744073709551615",
            "line 3: cannot unmarshal !!int `1844674...` into int",
        ),
        (
            "limit: nope",
            "line 3: cannot unmarshal !!str `nope` into int",
        ),
        (
            "limit: .inf",
            "line 3: cannot unmarshal !!float `.inf` into int",
        ),
    ] {
        let text = format!("groups:\n- name: a\n  {yaml}\n  rules: []\n");
        let result = parse_utf8(text.as_bytes());
        assert_eq!(
            messages(&result),
            [format!("yaml: unmarshal errors:\n  {want}")],
            "{yaml}"
        );
    }
}

/// Go parses on a goroutine stack that grows and keeps one node per anchor,
/// so neither of these ends the process there. Here they are rejected.
#[test]
fn a_document_that_would_exhaust_the_stack_or_the_heap_is_rejected() {
    let mut deep = String::new();
    for indent in 0..1_000 {
        deep.push_str(&" ".repeat(indent));
        deep.push_str("a:\n");
    }
    let flow = format!("groups: {}{}", "[".repeat(1_000), "]".repeat(1_000));
    let mut bomb = String::from("a: &a [");
    bomb.push_str(&"0,".repeat(600));
    bomb.push_str("]\n");
    for key in 0..600 {
        bomb.push_str(&format!("k{key}:\n  ? *a\n  : 1\n"));
    }
    let cycle = "groups: &g\n- name: a\n  rules: *g\n".to_string();

    // A 2 MiB stack is what a spawned thread gets by default.
    std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(move || {
            for (name, yaml) in [
                ("deep block", &deep),
                ("deep flow", &flow),
                ("alias bomb", &bomb),
                ("self-referential anchor", &cycle),
            ] {
                let result = parse_utf8(yaml.as_bytes());
                assert!(result.is_err(), "{name}");
                assert_eq!(messages(&result).len(), 1, "{name}");
                assert!(
                    messages(&result)[0].starts_with("yaml: "),
                    "{name}: {:?}",
                    messages(&result)
                );
            }
        })
        .expect("spawn")
        .join()
        .expect("a hostile document must not end the process");
}

/// Merges and aliases are the only way for a small file to ask for a lot of
/// work, or for work that never ends.
#[test]
fn merges_that_do_not_end_are_rejected() {
    let cycle = "groups:\n- &g\n  name: a\n  <<: *g\n".to_string();
    // Every level merges the one below it twice: 2^40 mappings.
    let mut diamond = String::from("m0: &m0 {name: a}\n");
    // Each mapping merges the one before it.
    let mut chain = diamond.clone();
    for level in 1..=40 {
        let below = level - 1;
        diamond.push_str(&format!(
            "m{level}: &m{level} {{<<: [*m{below}, *m{below}]}}\n"
        ));
    }
    for level in 1..=10_000 {
        let below = level - 1;
        chain.push_str(&format!("m{level}: &m{level} {{<<: *m{below}}}\n"));
    }
    diamond.push_str("groups: [*m40]\n");
    chain.push_str("groups: [*m10000]\n");

    let parser = parser();
    let options = ParseOptions::new(&parser).ignore_unknown_fields(true);
    for (yaml, want) in [
        (cycle, "yaml: merge keys nest too deeply"),
        (chain, "yaml: merge keys nest too deeply"),
        (diamond, "yaml: document contains excessive aliasing"),
    ] {
        let result = parse(yaml.as_bytes(), &options);
        assert!(result.is_err());
        assert_eq!(messages(&result), [want]);
    }
}

/// `yaml.v3` `resolve` fails when a tag does not fit its text.
#[test]
fn a_tag_must_fit_its_text() {
    let yaml = "groups:\n- name: !!int abc\n";
    assert_eq!(
        messages(&parse_utf8(yaml.as_bytes())),
        ["yaml: cannot decode !!str `abc` as a !!int"]
    );
}

#[test]
fn a_wrong_shape_is_one_unmarshal_error_block() {
    let yaml = "
groups:
- name: example
  limit: nope
  rules:
  - alert: Hi
    expr: [1]
    labels:
      a: [1]
";
    let result = parse_utf8(yaml.as_bytes());
    assert!(result.is_err());
    assert_eq!(
        messages(&result),
        ["yaml: unmarshal errors:\n  \
             line 4: cannot unmarshal !!str `nope` into int\n  \
             line 7: cannot unmarshal !!seq into string\n  \
             line 9: cannot unmarshal !!seq into string"]
    );
}

#[test]
fn groups_can_be_validated_without_a_document() {
    let yaml = b"groups:\n- name: example\n  rules:\n  - alert: Hi\n    expr: up ===== 0\n";
    let result = parse_utf8(yaml);
    // Parsing knows where `expr` is.
    assert!(
        messages(&result)[0].starts_with("5:11: "),
        "{:?}",
        messages(&result)
    );

    // Validating the groups on their own has no document to point at, so
    // every position falls back to the zero node Go prints as `0:0`.
    let errors: Vec<String> = result
        .expect("decodes")
        .file
        .validate(&parser())
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(errors.len(), 1);
    assert!(
        errors[0].starts_with("0:0: group \"example\", rule 1, \"Hi\": "),
        "{errors:?}"
    );
}

#[test]
fn serializing_skips_what_go_tags_omitempty() {
    let groups = parse_utf8(&fixture("test.yaml")).expect("decodes").file;
    let json = serde_json::to_value(&groups).expect("serialize");

    let group = &json["groups"][0];
    assert_eq!(group["interval"], "30s");
    for skipped in ["query_offset", "limit", "labels"] {
        assert!(group.get(skipped).is_none(), "{skipped} should be skipped");
    }

    let alert = &json["groups"][0]["rules"][0];
    assert_eq!(alert["alert"], "HighErrors");
    assert_eq!(alert["for"], "5m");
    for skipped in ["record", "keep_firing_for", "metadata"] {
        assert!(alert.get(skipped).is_none(), "{skipped} should be skipped");
    }

    // Nothing set serializes to just the fields Go leaves untagged.
    assert_eq!(
        serde_json::to_value(RuleGroup::default()).expect("serialize"),
        serde_json::json!({ "name": "", "rules": [] })
    );
    assert_eq!(
        serde_json::to_value(Rule::default()).expect("serialize"),
        serde_json::json!({ "expr": "" })
    );
}

#[test]
fn a_serialized_group_parses_back_to_the_same_groups() {
    let before = parse_utf8(&fixture("test.yaml")).expect("decodes").file;
    // JSON is a subset of YAML, so the parser reads it back directly.
    let text = serde_json::to_string(&before).expect("serialize");
    let after = parse_utf8(text.as_bytes());
    assert!(messages(&after).is_empty(), "{:?}", messages(&after));
    assert_eq!(after.expect("decodes").file, before);
}

#[test]
fn recording_metadata_round_trips_and_rejects_the_go_cases() {
    for kind in [
        "counter",
        "gauge",
        "histogram",
        "gaugehistogram",
        "summary",
        "info",
        "stateset",
        "unknown",
    ] {
        let yaml = format!(
            "
groups:
- name: example
  rules:
  - record: job:http_requests:rate5m
    expr: sum by (job) (rate(http_requests_total[5m]))
    metadata:
      help: Per-job HTTP request rate over 5 minutes.
      type: {kind}
      unit: requests_per_second
"
        );
        let result = parse_utf8(yaml.as_bytes());
        assert!(
            messages(&result).is_empty(),
            "{kind}: {:?}",
            messages(&result)
        );
        let meta = result
            .expect("decodes")
            .file
            .groups
            .into_iter()
            .next()
            .expect("group")
            .rules
            .into_iter()
            .next()
            .expect("rule")
            .metadata
            .expect("metadata");
        assert_eq!(meta.help, "Per-job HTTP request rate over 5 minutes.");
        assert_eq!(meta.metric_type, kind);
        assert_eq!(meta.unit, "requests_per_second");
    }

    let invalid = "
groups:
- name: example
  rules:
  - record: job:http_requests:rate5m
    expr: rate(http_requests_total[5m])
    metadata:
      type: untyped
";
    assert_eq!(
        messages(&parse_utf8(invalid.as_bytes())),
        [
            "8:13: group \"example\", rule 1, \"job:http_requests:rate5m\": invalid metric type \"untyped\" in recording rule"
        ]
    );

    let alert = "
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    metadata:
      help: Instance is down
";
    assert_eq!(
        messages(&parse_utf8(alert.as_bytes())),
        [
            "8:7: group \"example\", rule 1, \"InstanceDown\": invalid field 'metadata' in alerting rule"
        ]
    );

    let empty = "
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    metadata: {}
";
    assert_eq!(
        messages(&parse_utf8(empty.as_bytes())),
        [
            "7:15: group \"example\", rule 1, \"InstanceDown\": invalid field 'metadata' in alerting rule"
        ]
    );
}

#[test]
fn a_second_document_warns_and_a_syntax_error_does_not() {
    let multi = "
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
---
groups:
- name: example2
  rules:
  - alert: InstanceDown2
    expr: up == 0
";
    let result = parse_utf8(multi.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert_eq!(result.as_ref().expect("decodes").file.groups.len(), 1);
    assert_eq!(
        result.as_ref().expect("decodes").warnings,
        [Warning::MultipleDocuments]
    );
    assert_eq!(
        Warning::MultipleDocuments.to_string(),
        "Multiple document yaml rules files are not supported, only the first document is processed"
    );

    let trailing = "
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
---
";
    let result = parse_utf8(trailing.as_bytes());
    assert!(messages(&result).is_empty(), "{:?}", messages(&result));
    assert_eq!(result.as_ref().expect("decodes").file.groups.len(), 1);
    assert_eq!(result.as_ref().expect("decodes").warnings.len(), 1);

    let broken = "
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    labels: [
";
    let result = parse_utf8(broken.as_bytes());
    assert!(result.is_err());
    // Prometheus decodes the file twice and prints the syntax error twice.
    // This reports it once.
    assert!(matches!(result, Err(ParseError::Syntax(_))), "{result:?}");
}

/// The duration error underneath stays reachable.
#[test]
fn a_decode_error_keeps_its_source() {
    let error = parse_utf8(b"groups:\n- interval: nope\n").expect_err("bad duration");
    let source = error.source().expect("a source");
    assert!(source.is::<ParseDurationError>(), "{source:?}");
}
