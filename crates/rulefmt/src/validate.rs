//! Semantic checks in the order `RuleGroups.Validate` and `Rule.Validate` walk.
//!
//! Group-level messages stay `0:0`. Upstream's group node embeds `yaml.Node`
//! and that embedded node is never filled in, so the line it prints is zero
//! even when the group mapping has a real position.

use std::collections::BTreeSet;

use promql_parser::Parser;

use crate::check::check_expr;
use crate::error::{RuleError, RuleFailure, TemplateKind, ValidationError};
use crate::template;
use crate::yaml::RuleSpans;
use crate::{METRIC_NAME_LABEL, Position, Rule, RuleFile, RuleGroup, is_zero};

/// `spans` may be shorter than `file.groups`, or empty: a group or rule with no
/// span behind it reports `0:0`, which is the zero `yaml.Node` Go prints.
pub(crate) fn validate(
    file: &RuleFile,
    spans: &[Vec<RuleSpans>],
    parser: &Parser,
) -> Vec<ValidationError> {
    let mut errors = Vec::new();
    let mut seen = BTreeSet::new();
    for (index, group) in file.groups.iter().enumerate() {
        let spans = spans.get(index);
        if group.name.is_empty() {
            errors.push(ValidationError::EmptyGroupName);
        }
        if !seen.insert(group.name.as_str()) {
            errors.push(ValidationError::DuplicateGroup {
                name: group.name.clone(),
            });
        }
        for name in group.labels.keys().filter(|name| !is_label_name(name)) {
            errors.push(ValidationError::InvalidGroupLabel { name: name.clone() });
        }
        for (index, rule) in group.rules.iter().enumerate() {
            let rule_spans = spans
                .and_then(|spans| spans.get(index))
                .copied()
                .unwrap_or_default();
            check_rule(group, index + 1, rule, &rule_spans, parser, &mut errors);
        }
    }
    errors
}

fn check_rule(
    group: &RuleGroup,
    index: usize,
    rule: &Rule,
    spans: &RuleSpans,
    parser: &Parser,
    errors: &mut Vec<ValidationError>,
) {
    let is_record = !rule.record.is_empty();
    let is_alert = !rule.alert.is_empty();
    let mut push = |positions: &[Position], failure| {
        errors.push(ValidationError::Rule(RuleError {
            group: group.name.clone(),
            rule: index,
            rule_name: rule.name().to_owned(),
            positions: positions.to_vec(),
            failure,
        }));
    };

    if is_record == is_alert {
        let failure = if is_record {
            RuleFailure::BothRecordAndAlert
        } else {
            RuleFailure::NeitherRecordNorAlert
        };
        push(&[spans.record, spans.alert], failure);
    }

    if rule.expr.is_empty() {
        push(&[spans.expr], RuleFailure::MissingExpr);
    } else if let Err(detail) = check_expr(parser, &rule.expr) {
        push(&[spans.expr], RuleFailure::BadExpr { detail });
    }

    if is_record {
        if !rule.annotations.is_empty() {
            push(&[spans.record], RuleFailure::AnnotationsOnRecordingRule);
        }
        if !is_zero(&rule.for_duration) {
            push(&[spans.record], RuleFailure::ForOnRecordingRule);
        }
        if !is_zero(&rule.keep_firing_for) {
            push(&[spans.record], RuleFailure::KeepFiringForOnRecordingRule);
        }
        if rule.record.contains(['{', '}']) {
            let name = rule.record.clone();
            push(&[spans.record], RuleFailure::BracesInRecordingName { name });
        }
        if let Some(metadata) = &rule.metadata
            && !is_metric_type(&metadata.metric_type)
        {
            let metric_type = metadata.metric_type.clone();
            push(
                &[spans.meta_type.or(spans.record)],
                RuleFailure::InvalidMetricType { metric_type },
            );
        }
    }

    if is_alert && rule.metadata.is_some() {
        push(
            &[spans.metadata.or(spans.alert)],
            RuleFailure::MetadataOnAlert,
        );
    }

    for name in rule.labels.keys().filter(|name| !is_label_name(name)) {
        push(&[], RuleFailure::InvalidLabel { name: name.clone() });
    }
    for name in rule.annotations.keys().filter(|name| name.is_empty()) {
        push(&[], RuleFailure::InvalidAnnotation { name: name.clone() });
    }

    if is_alert {
        for (kind, values) in [
            (TemplateKind::Label, &rule.labels),
            (TemplateKind::Annotation, &rule.annotations),
        ] {
            for (key, value) in values {
                if let Err(detail) = template::check(&rule.alert, value) {
                    let key = key.clone();
                    push(&[], RuleFailure::Template { kind, key, detail });
                }
            }
        }
    }
}

/// Any UTF-8 will do, as long as it is there and not the metric name.
fn is_label_name(name: &str) -> bool {
    !name.is_empty() && name != METRIC_NAME_LABEL
}

/// An OpenMetrics type, or nothing. `untyped` is not one of them.
fn is_metric_type(name: &str) -> bool {
    matches!(
        name,
        "" | "counter"
            | "gauge"
            | "histogram"
            | "gaugehistogram"
            | "summary"
            | "info"
            | "stateset"
            | "unknown"
    )
}
