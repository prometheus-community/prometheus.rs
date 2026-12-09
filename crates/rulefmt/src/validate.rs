//! Semantic checks in the order `RuleGroups.Validate` and `Rule.Validate` walk.
//!
//! Group-level messages stay `0:0`. Upstream's group node embeds `yaml.Node`
//! and that embedded node is never filled in, so the line it prints is zero
//! even when the group mapping has a real position.

use std::collections::BTreeSet;

use promql_parser::Parser;

use crate::check::{check_expr, format_parse_error};
use crate::error::{ErrorLocation, RuleError, RuleFailure, RulefmtError, TemplateKind};
use crate::metric::MetricTypeName;
use crate::names::METRIC_NAME_LABEL;
use crate::template;
use crate::yaml::{GroupSpans, RuleSpans};
use crate::{Position, Rule, RuleGroup, RuleGroups};

const PRELUDE: &str = "\
{{$labels := .Labels}}\
{{$externalLabels := .ExternalLabels}}\
{{$externalURL := .ExternalURL}}\
{{$value := .Value}}";

/// `spans` may be shorter than `groups`, or empty: a group or rule with no
/// span behind it reports `0:0`, which is the zero `yaml.Node` Go prints.
pub(crate) fn validate(
    groups: &RuleGroups,
    spans: &[GroupSpans],
    parser: &Parser,
) -> Vec<RulefmtError> {
    let mut errors = Vec::new();
    let mut seen = BTreeSet::new();
    for (index, group) in groups.groups.iter().enumerate() {
        let spans = spans.get(index);
        if group.name.is_empty() {
            errors.push(RulefmtError::EmptyGroupName);
        }
        if !seen.insert(group.name.as_str()) {
            errors.push(RulefmtError::DuplicateGroup {
                name: group.name.clone(),
            });
        }
        for name in group.labels.keys() {
            if name.is_empty() || name == METRIC_NAME_LABEL {
                errors.push(RulefmtError::InvalidGroupLabel { name: name.clone() });
            }
        }
        for (index, rule) in group.rules.iter().enumerate() {
            let rule_spans = spans
                .and_then(|spans| spans.rules.get(index))
                .copied()
                .unwrap_or(RuleSpans::EMPTY);
            let number = u32::try_from(index + 1).unwrap_or(u32::MAX);
            check_rule(group, number, rule, &rule_spans, parser, &mut errors);
        }
    }
    errors
}

fn check_rule(
    group: &RuleGroup,
    index: u32,
    rule: &Rule,
    spans: &RuleSpans,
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
            RuleFailure::BothRecordAndAlert,
        );
    }
    if rule.record.is_empty() && rule.alert.is_empty() {
        out.push(
            ErrorLocation::Two(spans.record, spans.alert),
            RuleFailure::NeitherRecordNorAlert,
        );
    }

    if rule.expr.is_empty() {
        out.push(ErrorLocation::One(spans.expr), RuleFailure::MissingExpr);
    } else if let Err(detail) = parse_expr(parser, &rule.expr) {
        out.push(
            ErrorLocation::One(spans.expr),
            RuleFailure::BadExpr { detail },
        );
    }

    if !rule.record.is_empty() {
        if !rule.annotations.is_empty() {
            out.push(
                ErrorLocation::One(spans.record),
                RuleFailure::AnnotationsOnRecordingRule,
            );
        }
        // Go tests `r.For != 0` on a plain `model.Duration`, so a zero
        // duration a caller put there by hand is "not set", same as the one
        // `parse` drops. [`crate::is_unset_duration`] skips the same values.
        if !crate::is_unset_duration(&rule.for_duration) {
            out.push(
                ErrorLocation::One(spans.record),
                RuleFailure::ForOnRecordingRule,
            );
        }
        if !crate::is_unset_duration(&rule.keep_firing_for) {
            out.push(
                ErrorLocation::One(spans.record),
                RuleFailure::KeepFiringForOnRecordingRule,
            );
        }
        if rule.record.contains('{') || rule.record.contains('}') {
            out.push(
                ErrorLocation::One(spans.record),
                RuleFailure::BracesInRecordingName {
                    name: rule.record.clone(),
                },
            );
        }
        // Go compares against a plain `string`, so an empty type is "unset"
        // and never reported, however it got there.
        if let Some(meta) = &rule.metadata
            && let Some(MetricTypeName::Unrecognized(metric_type)) = &meta.metric_type
            && !metric_type.is_empty()
        {
            out.push(
                ErrorLocation::One(error_node(spans.meta_type, spans.record)),
                RuleFailure::InvalidMetricType {
                    metric_type: metric_type.clone(),
                },
            );
        }
    }

    if !rule.alert.is_empty() && rule.metadata.is_some() {
        out.push(
            ErrorLocation::One(error_node(spans.metadata, spans.alert)),
            RuleFailure::MetadataOnAlert,
        );
    }

    for name in rule.labels.keys() {
        if name.is_empty() || name == METRIC_NAME_LABEL {
            out.push(
                ErrorLocation::None,
                RuleFailure::InvalidLabel { name: name.clone() },
            );
        }
    }
    for name in rule.annotations.keys() {
        if name.is_empty() {
            out.push(
                ErrorLocation::None,
                RuleFailure::InvalidAnnotation { name: name.clone() },
            );
        }
    }
    if !rule.alert.is_empty() {
        let tmpl_name = format!("__alert_{}", rule.alert);
        check_templates(&mut out, TemplateKind::Label, &rule.labels, &tmpl_name);
        check_templates(
            &mut out,
            TemplateKind::Annotation,
            &rule.annotations,
            &tmpl_name,
        );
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
    kind: TemplateKind,
    values: &std::collections::BTreeMap<String, String>,
    name: &str,
) {
    for (key, value) in values {
        // Plain text cannot fail the template parser. Skip the prelude copy.
        if !value.contains("{{") {
            continue;
        }
        let text = format!("{PRELUDE}{value}");
        if let Err(detail) = template::check(name, &text) {
            out.push(
                ErrorLocation::None,
                RuleFailure::Template {
                    kind,
                    key: key.clone(),
                    detail,
                },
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
    fn push(&mut self, location: ErrorLocation, failure: RuleFailure) {
        self.errors.push(RulefmtError::Rule(RuleError {
            group: self.group.to_string(),
            rule: self.index,
            rule_name: self.name.to_string(),
            location,
            failure,
        }));
    }
}
