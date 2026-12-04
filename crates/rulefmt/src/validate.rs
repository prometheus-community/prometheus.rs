//! Semantic checks in the order `RuleGroups.Validate` and `Rule.Validate` walk.
//!
//! Group-level messages stay `0:0`. Upstream's group node embeds `yaml.Node`
//! and that embedded node is never filled in, so the line it prints is zero
//! even when the group mapping has a real position.

use std::collections::BTreeSet;

use promql_parser::Parser;

use crate::check::{check_expr, format_parse_error};
use crate::error::{ErrorLocation, RuleError, RulefmtError};
use crate::names::{METRIC_NAME_LABEL, NameValidation};
use crate::quote::go_quote;
use crate::template;
use crate::yaml::{Loaded, RuleSpans};
use crate::{Position, Rule, RuleGroup};

const PRELUDE: &str = "\
{{$labels := .Labels}}\
{{$externalLabels := .ExternalLabels}}\
{{$externalURL := .ExternalURL}}\
{{$value := .Value}}";

const METRIC_TYPES: &[&str] = &[
    "counter",
    "gauge",
    "histogram",
    "gaugehistogram",
    "summary",
    "info",
    "stateset",
    "unknown",
];

pub(crate) fn validate(
    loaded: &Loaded,
    scheme: NameValidation,
    parser: &Parser,
) -> Vec<RulefmtError> {
    let mut errors = Vec::new();
    let mut seen = BTreeSet::new();
    for (group, spans) in loaded.groups.groups.iter().zip(&loaded.spans) {
        if group.name.is_empty() {
            errors.push(RulefmtError::Message(
                "0:0: Groupname must not be empty".to_string(),
            ));
        }
        if !seen.insert(group.name.clone()) {
            errors.push(RulefmtError::Message(format!(
                "0:0: groupname: \"{}\" is repeated in the same file",
                group.name
            )));
        }
        for name in group.labels.keys() {
            if !scheme.label_name(name) || name == METRIC_NAME_LABEL {
                errors.push(RulefmtError::Message(format!("invalid label name: {name}")));
            }
        }
        for (index, rule) in group.rules.iter().enumerate() {
            let fallback = RuleSpans::empty();
            let spans = spans.rules.get(index).unwrap_or(&fallback);
            check_rule(
                group,
                (index + 1) as u32,
                rule,
                spans,
                scheme,
                parser,
                &mut errors,
            );
        }
    }
    errors
}

fn check_rule(
    group: &RuleGroup,
    index: u32,
    rule: &Rule,
    spans: &RuleSpans,
    scheme: NameValidation,
    parser: &Parser,
    errors: &mut Vec<RulefmtError>,
) {
    let mut out = RuleOut {
        group: &group.name,
        index,
        name: if rule.alert.is_empty() {
            &rule.record
        } else {
            &rule.alert
        },
        errors,
    };

    if !rule.record.is_empty() && !rule.alert.is_empty() {
        out.push(
            ErrorLocation::Two(spans.record, spans.alert),
            "only one of 'record' and 'alert' must be set",
        );
    }
    if rule.record.is_empty() && rule.alert.is_empty() {
        out.push(
            ErrorLocation::Two(spans.record, spans.alert),
            "one of 'record' or 'alert' must be set",
        );
    }

    if rule.expr.is_empty() {
        out.push(
            ErrorLocation::One(spans.expr),
            "field 'expr' must be set in rule",
        );
    } else if let Err(message) = parse_expr(parser, &rule.expr) {
        out.push(
            ErrorLocation::One(spans.expr),
            format!("could not parse expression: {message}"),
        );
    }

    if !rule.record.is_empty() {
        if !rule.annotations.is_empty() {
            out.push(
                ErrorLocation::One(spans.record),
                "invalid field 'annotations' in recording rule",
            );
        }
        if rule.for_duration.as_nanos_i64() != 0 {
            out.push(
                ErrorLocation::One(spans.record),
                "invalid field 'for' in recording rule",
            );
        }
        if rule.keep_firing_for.as_nanos_i64() != 0 {
            out.push(
                ErrorLocation::One(spans.record),
                "invalid field 'keep_firing_for' in recording rule",
            );
        }
        if !scheme.metric_name(&rule.record) {
            out.push(
                ErrorLocation::One(spans.record),
                format!("invalid recording rule name: {}", rule.record),
            );
        }
        if rule.record.contains('{') || rule.record.contains('}') {
            out.push(
                ErrorLocation::One(spans.record),
                format!(
                    "braces present in the recording rule name; should it be in expr?: {}",
                    rule.record
                ),
            );
        }
        if let Some(meta) = &rule.metadata
            && !meta.metric_type.is_empty()
            && !METRIC_TYPES.contains(&meta.metric_type.as_str())
        {
            out.push(
                ErrorLocation::One(error_node(spans.meta_type, spans.record)),
                format!(
                    "invalid metric type {} in recording rule",
                    go_quote(&meta.metric_type)
                ),
            );
        }
    }

    if !rule.alert.is_empty() && rule.metadata.is_some() {
        out.push(
            ErrorLocation::One(error_node(spans.metadata, spans.alert)),
            "invalid field 'metadata' in alerting rule",
        );
    }

    for name in rule.labels.keys() {
        if !scheme.label_name(name) || name == METRIC_NAME_LABEL {
            out.push(ErrorLocation::None, format!("invalid label name: {name}"));
        }
    }
    for name in rule.annotations.keys() {
        if !scheme.label_name(name) {
            out.push(
                ErrorLocation::None,
                format!("invalid annotation name: {name}"),
            );
        }
    }
    if !rule.alert.is_empty() {
        let tmpl_name = format!("__alert_{}", rule.alert);
        check_templates(&mut out, "label", &rule.labels, &tmpl_name);
        check_templates(&mut out, "annotation", &rule.annotations, &tmpl_name);
    }
}

fn parse_expr(parser: &Parser, input: &str) -> Result<(), String> {
    let expr = parser.parse_expr(input).map_err(|errs| {
        errs.into_iter().next().map_or_else(
            || "parse error".to_string(),
            |err| format_parse_error(input, &err),
        )
    })?;
    check_expr(input, &expr)
}

fn check_templates(
    out: &mut RuleOut<'_>,
    kind: &str,
    values: &std::collections::BTreeMap<String, String>,
    name: &str,
) {
    for (key, value) in values {
        let text = format!("{PRELUDE}{value}");
        if let Err(err) = template::check(name, &text) {
            out.push(
                ErrorLocation::None,
                format!("{kind} {}: {err}", go_quote(key)),
            );
        }
    }
}

fn error_node(primary: Position, fallback: Position) -> Position {
    if primary.line != 0 { primary } else { fallback }
}

struct RuleOut<'a> {
    group: &'a str,
    index: u32,
    name: &'a str,
    errors: &'a mut Vec<RulefmtError>,
}

impl RuleOut<'_> {
    fn push(&mut self, location: ErrorLocation, message: impl Into<String>) {
        self.errors.push(RulefmtError::Rule(RuleError {
            group: self.group.to_string(),
            rule: self.index,
            rule_name: self.name.to_string(),
            location,
            message: message.into(),
        }));
    }
}
