//! Behavior locked to `prometheus/prometheus/model/rulefmt`.
//! `../go-harness` runs those Go tests against this same `testdata` directory.

use std::path::{Path, PathBuf};

use prometheus_rulefmt::{
    Duration, NameValidation, ParseOptions, ParseResult, Parser, parse, parse_file,
};

fn parser() -> Parser {
    Parser::default()
}

fn parse_utf8(content: &[u8]) -> ParseResult {
    let parser = parser();
    parse(content, &ParseOptions::new(&parser))
}

fn parse_legacy(content: &[u8]) -> ParseResult {
    let parser = parser();
    let options = ParseOptions {
        ignore_unknown_fields: false,
        name_validation: NameValidation::Legacy,
        parser: &parser,
    };
    parse(content, &options)
}

fn fixture(name: &str) -> Vec<u8> {
    std::fs::read(testdata(name)).unwrap_or_else(|err| panic!("read {name}: {err}"))
}

fn testdata(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("testdata")
        .join(name)
}

fn messages(result: &ParseResult) -> Vec<String> {
    result.errors.iter().map(ToString::to_string).collect()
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
        let groups = result.groups.as_ref().expect("groups");
        assert!(groups.groups.is_empty());
        assert!(result.errors.is_empty());
        assert!(result.warnings.is_empty());
    }
}

#[test]
fn invalid_utf8_fails_before_yaml() {
    let result = parse_utf8(b"\xff");
    assert!(result.groups.is_none());
    assert_eq!(messages(&result), ["yaml: input is not valid UTF-8"]);
}

#[test]
fn test_yaml_round_trips() {
    let result = parse_utf8(&fixture("test.yaml"));
    assert!(result.errors.is_empty(), "{:?}", messages(&result));
    assert!(result.warnings.is_empty());
    let groups = result.groups.expect("groups").groups;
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
    assert!(result.errors.is_empty(), "{:?}", messages(&result));
    let groups = result.groups.expect("groups").groups;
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
    assert_eq!(second.for_duration, Duration::parse("0").unwrap());
    assert_eq!(groups[1].rules[3].alert, "HighAlert2");
    assert_eq!(groups[1].rules[3].for_duration.to_string(), "5m");
}

#[test]
fn bad_expr_keeps_groups_and_matches_go() {
    let result = parse_utf8(&fixture("bad_expr.bad.yaml"));
    assert!(result.groups.is_some());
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
    assert!(result.groups.is_none());
    assert_eq!(
        messages(&result),
        ["yaml: unmarshal errors:\n  line 8: field annotation not found in type rulefmt.Rule"]
    );
}

#[test]
fn unknown_field_is_kept_when_asked() {
    let parser = parser();
    let options = ParseOptions {
        ignore_unknown_fields: true,
        name_validation: NameValidation::Utf8,
        parser: &parser,
    };
    let result = parse(&fixture("bad_field.bad.yaml"), &options);
    assert!(result.errors.is_empty(), "{:?}", messages(&result));
    assert!(result.groups.is_some());
}

#[test]
fn duplicate_group_is_reported_at_zero() {
    let result = parse_utf8(&fixture("duplicate_grp.bad.yaml"));
    assert_eq!(result.groups.as_ref().expect("groups").groups.len(), 2);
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
        assert!(result.groups.is_some(), "{name}");
        assert_eq!(messages(&result), [want], "{name}");
    }
}

#[test]
fn legacy_names_reject_a_hyphen_and_utf8_allows_it() {
    let bad = parse_legacy(&fixture("legacy_validation_annotation.bad.yaml"));
    assert_eq!(
        messages(&bad),
        ["group \"yolo\", rule 1, \"hola\": invalid annotation name: ins-tance"]
    );
    let good = parse_legacy(&fixture("legacy_validation_annotation.good.yaml"));
    assert!(good.errors.is_empty(), "{:?}", messages(&good));
    let utf8 = parse_utf8(&fixture("utf-8_annotation.good.yaml"));
    assert!(utf8.errors.is_empty(), "{:?}", messages(&utf8));
    let label = parse_utf8(&fixture("utf-8_lname.good.yaml"));
    assert!(label.errors.is_empty(), "{:?}", messages(&label));
}

#[test]
fn duration_limit_and_offset_follow_go() {
    let bad = parse_utf8(
        b"groups:\n- name: example\n  interval: nope\n  rules:\n  - record: up\n    expr: up\n",
    );
    assert!(bad.groups.is_none());
    assert!(
        messages(&bad)[0].contains("not a valid duration string: \"nope\""),
        "{:?}",
        messages(&bad)
    );

    let ok = parse_utf8(
        b"groups:\n- name: example\n  interval: 0\n  query_offset: 0s\n  limit: 10\n  rules:\n  - record: up\n    expr: up\n    for: 0s\n",
    );
    assert!(ok.errors.is_empty(), "{:?}", messages(&ok));
    let groups = ok.groups.expect("groups");
    let group = &groups.groups[0];
    assert_eq!(group.interval.to_string(), "0s");
    assert_eq!(
        group.query_offset.map(|d| d.to_string()).as_deref(),
        Some("0s")
    );
    assert_eq!(group.limit, 10);
    assert_eq!(group.rules[0].for_duration.to_string(), "0s");
}

#[test]
fn empty_group_name_is_zero_zero() {
    let result = parse_utf8(b"groups:\n- name:\n  rules: []\n");
    assert!(result.groups.is_some());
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
    assert!(result.errors.is_empty(), "{:?}", messages(&result));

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
    assert!(result.groups.is_some());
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
    assert_eq!(messages(&result).len(), 2);
    assert!(messages(&result).iter().all(|m| m.contains("parse error")));
    assert_ne!(messages(&result)[0], messages(&result)[1]);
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
        assert!(result.errors.is_empty(), "{kind}: {:?}", messages(&result));
        let meta = result
            .groups
            .expect("groups")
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
    assert!(result.errors.is_empty(), "{:?}", messages(&result));
    assert_eq!(result.groups.as_ref().expect("groups").groups.len(), 1);
    assert_eq!(
        result.warnings,
        [
            "Multiple document yaml rules files are not supported, only the first document is processed"
        ]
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
    assert!(result.errors.is_empty(), "{:?}", messages(&result));
    assert_eq!(result.groups.as_ref().expect("groups").groups.len(), 1);
    assert_eq!(result.warnings.len(), 1);

    let broken = "
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    labels: [
";
    let result = parse_utf8(broken.as_bytes());
    assert!(result.groups.is_none());
    assert!(!result.errors.is_empty());
    assert!(result.warnings.is_empty(), "{:?}", result.warnings);
}

#[test]
fn parse_file_prefixes_the_path() {
    let path = testdata("bad_expr.bad.yaml");
    let parser = parser();
    let result = parse_file(&path, &ParseOptions::new(&parser));
    let prefix = format!("{}: ", path.display());
    assert!(
        messages(&result)[0].starts_with(&prefix),
        "{:?}",
        messages(&result)
    );
    assert!(result.groups.is_some());

    let missing = path.with_file_name("no-such-rule-file.yaml");
    let result = parse_file(&missing, &ParseOptions::new(&parser));
    assert!(result.groups.is_none());
    assert!(
        messages(&result)[0].starts_with(&format!("{}: ", missing.display())),
        "{:?}",
        messages(&result)
    );
}
