//! The PromQL checks `parser.checkAST` runs as part of `ParseExpr`, plus the
//! few grammar-action checks `promql-parser` does not run yet.
//!
//! `promql-parser` accepts a call before it knows the function's arguments:
//! every call comes out typed as a vector with an empty signature. The
//! signature table and the messages below are the ones `promql/parser`
//! reports, so a rule file sees the same text it would from Go.
//!
//! TODO: move this whole module upstream into `promql-parser`, next to the
//! parser whose gaps it fills, and reduce this file to a call into it. Every
//! other consumer — `promtool`, the ruler, the HTTP API — needs the same
//! checks, and a second copy of the 91-entry function table here is how the
//! two drift apart. Moving it upstream would also drop this crate's direct
//! `regex` dependency, and would let the two checks this file cannot run
//! from the outside (see [`check_matrix`]) run where Go runs them.

use promql_parser::ParseError;
use promql_parser::ast::{
    AggregateExpr, BinaryExpr, Call, Expr, LabelMatcher, MatchOp, MatrixSelector, SubqueryExpr,
    UnaryExpr, ValueType, VectorMatchCardinality, VectorMatching, VectorSelector,
};
use promql_parser::token::ItemType;
use regex::Regex;

use crate::names::METRIC_NAME_LABEL;

pub(crate) fn format_parse_error(input: &str, err: &ParseError) -> String {
    parse_error(input, err.range.start, &err.message)
}

pub(crate) fn check_expr(input: &str, expr: &Expr) -> Result<(), String> {
    check(input, expr, false).map(|_| ())
}

fn check(input: &str, expr: &Expr, bypass_empty: bool) -> Result<ValueType, String> {
    match expr {
        Expr::Aggregate(agg) => check_aggregate(input, agg),
        Expr::Binary(bin) => check_binary(input, bin),
        Expr::Call(call) => check_call(input, call),
        Expr::MatrixSelector(matrix) => {
            check(input, &matrix.vector_selector, false)?;
            check_matrix(input, matrix)?;
            Ok(ValueType::Matrix)
        }
        Expr::NumberLiteral(_) | Expr::Duration(_) => Ok(ValueType::Scalar),
        Expr::Paren(paren) => check(input, &paren.expr, false),
        Expr::StringLiteral(_) => Ok(ValueType::String),
        Expr::Subquery(sub) => {
            let ty = check(input, &sub.expr, false)?;
            check_subquery_range(input, sub)?;
            if ty != ValueType::Vector {
                let start = sub.expr.position_range().start;
                return Err(parse_error(
                    input,
                    start,
                    &format!(
                        "subquery is only allowed on instant vector, got {} instead",
                        internal(ty)
                    ),
                ));
            }
            Ok(ValueType::Matrix)
        }
        Expr::Unary(unary) => check_unary(input, unary),
        Expr::VectorSelector(selector) => {
            check_vector_selector(input, selector, bypass_empty)?;
            Ok(ValueType::Vector)
        }
        Expr::StepInvariant(inner) => check(input, inner, false),
    }
}

fn check_aggregate(input: &str, agg: &AggregateExpr) -> Result<ValueType, String> {
    if !is_aggregator(agg.op) {
        return Err(parse_error(
            input,
            agg.pos_range.start,
            &format!(
                "aggregation operator expected in aggregation expression but got {:?}",
                agg.op.to_string()
            ),
        ));
    }
    expect(
        input,
        &agg.expr,
        ValueType::Vector,
        "aggregation expression",
    )?;
    if let Some(param) = &agg.param {
        let want = if matches!(agg.op, ItemType::CountValues) {
            ValueType::String
        } else {
            ValueType::Scalar
        };
        expect(input, param, want, "aggregation parameter")?;
    }
    Ok(ValueType::Vector)
}

fn check_binary(input: &str, bin: &BinaryExpr) -> Result<ValueType, String> {
    let lt = check(input, &bin.lhs, false)?;
    let rt = check(input, &bin.rhs, false)?;
    let op_at = operator_start(input, bin);

    if bin.return_bool && !is_comparison(bin.op) {
        return Err(parse_error(
            input,
            op_at,
            "bool modifier can only be used on comparison operators",
        ));
    }
    if is_comparison(bin.op)
        && !bin.return_bool
        && lt == ValueType::Scalar
        && rt == ValueType::Scalar
    {
        return Err(parse_error(
            input,
            op_at,
            "comparisons between scalars must use BOOL modifier",
        ));
    }

    // Go always allocates a one-to-one matching, including when the query
    // wrote no modifier. `None` here is that default.
    let mut matching = bin.vector_matching.clone().unwrap_or_default();
    if is_set(bin.op) && matching.card == VectorMatchCardinality::OneToOne {
        matching.card = VectorMatchCardinality::ManyToMany;
    }

    if matching.on {
        for label in &matching.matching_labels {
            if matching.include.iter().any(|other| other == label) {
                return Err(parse_error(
                    input,
                    op_at,
                    &format!("label {label:?} must not occur in ON and GROUP clause at once"),
                ));
            }
        }
    }

    if !is_operator(bin.op) {
        return Err(parse_error(
            input,
            bin.lhs.position_range().start,
            &format!(
                "binary expression does not support operator {:?}",
                bin.op.to_string()
            ),
        ));
    }
    if lt != ValueType::Scalar && lt != ValueType::Vector {
        return Err(parse_error(
            input,
            bin.lhs.position_range().start,
            "binary expression must contain only scalar and instant vector types",
        ));
    }
    if rt != ValueType::Scalar && rt != ValueType::Vector {
        return Err(parse_error(
            input,
            bin.rhs.position_range().start,
            "binary expression must contain only scalar and instant vector types",
        ));
    }

    let both_vectors = lt == ValueType::Vector && rt == ValueType::Vector;
    if !both_vectors {
        if !matching.matching_labels.is_empty() {
            return Err(parse_error(
                input,
                bin.lhs.position_range().start,
                "vector matching only allowed between instant vectors",
            ));
        }
        if matching.fill_values.lhs.is_some() || matching.fill_values.rhs.is_some() {
            return Err(parse_error(
                input,
                bin.lhs.position_range().start,
                "filling in missing series only allowed between instant vectors",
            ));
        }
    } else if is_set(bin.op) {
        check_set_op(input, bin, &matching)?;
    }

    if (lt == ValueType::Scalar || rt == ValueType::Scalar) && is_set(bin.op) {
        return Err(parse_error(
            input,
            bin.lhs.position_range().start,
            &format!(
                "set operator {:?} not allowed in binary scalar expression",
                bin.op.to_string()
            ),
        ));
    }

    if lt == ValueType::Scalar && rt == ValueType::Scalar {
        Ok(ValueType::Scalar)
    } else {
        Ok(ValueType::Vector)
    }
}

fn check_set_op(input: &str, bin: &BinaryExpr, matching: &VectorMatching) -> Result<(), String> {
    let at = bin.lhs.position_range().start;
    if matches!(
        matching.card,
        VectorMatchCardinality::OneToMany | VectorMatchCardinality::ManyToOne
    ) {
        return Err(parse_error(
            input,
            at,
            &format!("no grouping allowed for {:?} operation", bin.op.to_string()),
        ));
    }
    if matching.card != VectorMatchCardinality::ManyToMany {
        return Err(parse_error(
            input,
            at,
            "set operations must always be many-to-many",
        ));
    }
    if matching.fill_values.lhs.is_some() || matching.fill_values.rhs.is_some() {
        return Err(parse_error(
            input,
            at,
            "filling in missing series not allowed for set operators",
        ));
    }
    Ok(())
}

fn check_call(input: &str, call: &Call) -> Result<ValueType, String> {
    let name = call.func.name.as_str();
    let Some(sig) = signature(name) else {
        return Err(parse_error(
            input,
            call.pos_range.start,
            &format!("unknown function with name {name:?}"),
        ));
    };

    let declared = sig.args.len();
    let given = call.args.len();
    if sig.variadic == 0 {
        if declared != given {
            return Err(arity(
                input,
                call.pos_range.start,
                "",
                declared,
                name,
                given,
            ));
        }
    } else {
        let least = declared - 1;
        if least > given {
            return Err(arity(
                input,
                call.pos_range.start,
                "at least ",
                least,
                name,
                given,
            ));
        }
        if sig.variadic > 0 {
            let most = least + sig.variadic as usize;
            if most < given {
                return Err(arity(
                    input,
                    call.pos_range.start,
                    "at most ",
                    most,
                    name,
                    given,
                ));
            }
        }
    }

    if name == "info" && call.args.len() > 1 {
        check_info(input, call)?;
    }

    for (i, arg) in call.args.iter().enumerate() {
        let bypass = name == "info" && i == 1;
        let got = check(input, arg, bypass)?;
        if declared == 0 {
            continue;
        }
        let want = sig.args[i.min(declared - 1)];
        if got != want {
            return Err(parse_error(
                input,
                arg.position_range().start,
                &format!(
                    "expected type {} in call to function {name:?}, got {}",
                    documented(want),
                    documented(got)
                ),
            ));
        }
    }
    Ok(sig.ret)
}

fn check_info(input: &str, call: &Call) -> Result<(), String> {
    let arg = &call.args[1];
    let got = value_type(arg);
    if got != ValueType::Vector {
        return Err(parse_error(
            input,
            call.pos_range.start,
            &format!(
                "expected type {} in call to function {:?}, got {}",
                documented(ValueType::Vector),
                "info",
                documented(got)
            ),
        ));
    }
    match arg {
        Expr::VectorSelector(selector) if !selector.name.is_empty() => Err(parse_error(
            input,
            selector.pos_range.start,
            "expected label selectors only, got vector selector instead",
        )),
        Expr::VectorSelector(selector) if selector.label_matchers.is_empty() => Err(parse_error(
            input,
            selector.pos_range.start,
            "data label selector must contain at least one label matcher",
        )),
        Expr::VectorSelector(_) => Ok(()),
        other => Err(parse_error(
            input,
            other.position_range().start,
            "expected label selectors only",
        )),
    }
}

fn check_unary(input: &str, unary: &UnaryExpr) -> Result<ValueType, String> {
    if unary.op != ItemType::Add && unary.op != ItemType::Sub {
        return Err(parse_error(
            input,
            unary.start_pos,
            "only + and - operators allowed for unary expressions",
        ));
    }
    let got = check(input, &unary.expr, false)?;
    if got != ValueType::Scalar && got != ValueType::Vector {
        return Err(parse_error(
            input,
            unary.start_pos,
            &format!(
                "unary expression only allowed on expressions of type scalar or instant vector, got {:?}",
                documented(got)
            ),
        ));
    }
    Ok(got)
}

/// Upstream `matrix_selector` in `generated_parser.y`.
///
/// `promql-parser` builds the node without these checks, so they run here.
/// Go reports them while reducing the grammar rule, before `checkAST`, from
/// the `[` that opens the range.
///
/// The same rule also rejects `up offset 5m[5m]` and `up @ 1[5m]`. Those two
/// are not checked here: Go tests the selector before it has taken any
/// modifier, while by the time this sees the tree `up[5m] offset 5m` has
/// stored its offset on the very same inner selector. Rejecting that would
/// reject a perfectly good rule, so the gap stays until the check lives in
/// the parser.
fn check_matrix(input: &str, matrix: &MatrixSelector) -> Result<(), String> {
    let (open, duration_at) = range_brackets(input, matrix.vector_selector.position_range().end);
    check_positive_duration(
        input,
        matrix.range_secs,
        matrix.range_expr.is_some(),
        duration_at,
    )?;
    if matches!(matrix.vector_selector.as_ref(), Expr::VectorSelector(_)) {
        return Ok(());
    }
    Err(parse_error(
        input,
        open,
        "ranges only allowed for vector selectors",
    ))
}

/// Upstream `subquery_expr`: the range goes through `positive_duration_expr`
/// too. The step does as well, but a step the file left out and an explicit
/// `0s` step are the same `0.0` in the AST, so only the range is checked.
fn check_subquery_range(input: &str, sub: &SubqueryExpr) -> Result<(), String> {
    let (_, duration_at) = range_brackets(input, sub.expr.position_range().end);
    check_positive_duration(input, sub.range_secs, sub.range_expr.is_some(), duration_at)
}

/// Upstream `positive_duration_expr`. A `step()` or `range()` expression is
/// not a literal and is not checked, which is what `numLit, ok :=` does.
fn check_positive_duration(
    input: &str,
    range_secs: f64,
    is_expr: bool,
    at: u32,
) -> Result<(), String> {
    if is_expr || range_secs > 0.0 {
        return Ok(());
    }
    Err(parse_error(input, at, "duration must be greater than 0"))
}

/// The `[` after `inner_end`, and the first character after it.
///
/// Only whitespace is skipped. A PromQL comment between an expression and
/// its range is legal and would move these, but it does not appear in a rule
/// file, and the positions are only used to place an error message.
fn range_brackets(input: &str, inner_end: u32) -> (u32, u32) {
    let bytes = input.as_bytes();
    let mut at = inner_end as usize;
    while at < bytes.len() && is_space(bytes[at]) {
        at += 1;
    }
    let open = at;
    if bytes.get(at) == Some(&b'[') {
        at += 1;
    }
    while at < bytes.len() && is_space(bytes[at]) {
        at += 1;
    }
    (open as u32, at as u32)
}

fn check_vector_selector(
    input: &str,
    selector: &VectorSelector,
    bypass_empty: bool,
) -> Result<(), String> {
    // `labels.NewMatcher` compiles a regex matcher as the parser builds it,
    // so an uncompilable pattern is rejected before any check below. Go
    // reports it from the start of the label name.
    let mut regexes = Vec::with_capacity(selector.label_matchers.len());
    for matcher in &selector.label_matchers {
        let compiled = match matcher.op {
            MatchOp::RegexEqual | MatchOp::RegexNotEqual => Some(
                compile_matcher(&matcher.value)
                    .map_err(|reason| parse_error(input, matcher.pos_range.start, &reason))?,
            ),
            MatchOp::Equal | MatchOp::NotEqual => None,
        };
        regexes.push(compiled);
    }

    if !selector.name.is_empty() {
        for matcher in &selector.label_matchers {
            if matcher.name == METRIC_NAME_LABEL {
                return Err(parse_error(
                    input,
                    selector.pos_range.start,
                    &format!(
                        "metric name must not be set twice: {:?} or {:?}",
                        selector.name, matcher.value
                    ),
                ));
            }
        }
        return Ok(());
    }
    if bypass_empty || selector.bypass_empty_matcher_check {
        return Ok(());
    }
    let keeps_something = selector
        .label_matchers
        .iter()
        .zip(&regexes)
        .any(|(matcher, regex)| !matches_empty(matcher, regex.as_ref()));
    if !keeps_something {
        return Err(parse_error(
            input,
            selector.pos_range.start,
            "vector selector must contain at least one non-empty matcher",
        ));
    }
    Ok(())
}

/// `labels.NewFastRegexMatcher`.
///
/// It parses the pattern on its own first (`syntax.Parse(v, Perl|DotNL)`)
/// and anchors it only afterwards, so an unbalanced `)a(` is rejected even
/// though `^(?s:)a()$` happens to compile. The anchored form is what
/// [`matches_empty`] tests against.
///
/// The reason text is this crate's one deliberate difference from Go here.
/// Go prints Go's `regexp` diagnostic (`missing closing ]: ...`); the `regex`
/// crate words the same failures differently.
fn compile_matcher(pattern: &str) -> Result<Regex, String> {
    Regex::new(pattern).map_err(regex_message)?;
    Regex::new(&format!("^(?s:{pattern})$")).map_err(regex_message)
}

fn regex_message(err: regex::Error) -> String {
    format!("error parsing regexp: {}", regex_reason(&err))
}

/// The one-line reason out of a `regex` crate syntax error, which prints the
/// pattern, a caret, and an `error: ...` line.
fn regex_reason(err: &regex::Error) -> String {
    let text = err.to_string();
    text.lines()
        .find_map(|line| line.trim().strip_prefix("error: "))
        .map_or_else(
            || text.split_whitespace().collect::<Vec<_>>().join(" "),
            str::to_owned,
        )
}

fn matches_empty(matcher: &LabelMatcher, regex: Option<&Regex>) -> bool {
    match matcher.op {
        MatchOp::Equal => matcher.value.is_empty(),
        MatchOp::NotEqual => !matcher.value.is_empty(),
        MatchOp::RegexEqual => regex.is_some_and(|re| re.is_match("")),
        MatchOp::RegexNotEqual => !regex.is_some_and(|re| re.is_match("")),
    }
}

fn expect(input: &str, expr: &Expr, want: ValueType, context: &str) -> Result<(), String> {
    let got = check(input, expr, false)?;
    if got != want {
        return Err(parse_error(
            input,
            expr.position_range().start,
            &format!(
                "expected type {} in {context}, got {}",
                documented(want),
                documented(got)
            ),
        ));
    }
    Ok(())
}

fn operator_start(input: &str, bin: &BinaryExpr) -> u32 {
    let bytes = input.as_bytes();
    let mut start = bin.lhs.position_range().end as usize;
    while start < bytes.len() && is_space(bytes[start]) {
        start += 1;
    }
    start as u32
}

fn is_space(b: u8) -> bool {
    b == b' ' || b == b'\t' || b == b'\n' || b == b'\r'
}

fn value_type(expr: &Expr) -> ValueType {
    match expr {
        Expr::Aggregate(_) | Expr::VectorSelector(_) => ValueType::Vector,
        Expr::Binary(bin) => {
            if value_type(&bin.lhs) == ValueType::Scalar
                && value_type(&bin.rhs) == ValueType::Scalar
            {
                ValueType::Scalar
            } else {
                ValueType::Vector
            }
        }
        Expr::Call(call) => signature(&call.func.name)
            .map(|sig| sig.ret)
            .unwrap_or(ValueType::Vector),
        Expr::MatrixSelector(_) | Expr::Subquery(_) => ValueType::Matrix,
        Expr::NumberLiteral(_) | Expr::Duration(_) => ValueType::Scalar,
        Expr::Paren(paren) => value_type(&paren.expr),
        Expr::StringLiteral(_) => ValueType::String,
        Expr::Unary(unary) => value_type(&unary.expr),
        Expr::StepInvariant(inner) => value_type(inner),
    }
}

fn documented(ty: ValueType) -> &'static str {
    match ty {
        ValueType::Vector => "instant vector",
        ValueType::Matrix => "range vector",
        ValueType::Scalar => "scalar",
        ValueType::String => "string",
        ValueType::None => "none",
    }
}

fn internal(ty: ValueType) -> &'static str {
    match ty {
        ValueType::Vector => "vector",
        ValueType::Matrix => "matrix",
        ValueType::Scalar => "scalar",
        ValueType::String => "string",
        ValueType::None => "none",
    }
}

fn parse_error(input: &str, start: u32, message: &str) -> String {
    format!("{}: parse error: {message}", start_pos(input, start))
}

fn start_pos(input: &str, start: u32) -> String {
    if input.is_empty() {
        return "unknown position".to_string();
    }
    let pos = start as usize;
    if pos > input.len() {
        return "invalid position".to_string();
    }
    let mut last_break = -1isize;
    let mut line = 1i32;
    for (i, c) in input[..pos].char_indices() {
        if c == '\n' {
            last_break = i as isize;
            line += 1;
        }
    }
    let col = pos as isize - last_break;
    format!("{line}:{col}")
}

fn arity(input: &str, at: u32, qualifier: &str, want: usize, name: &str, got: usize) -> String {
    parse_error(
        input,
        at,
        &format!("expected {qualifier}{want} argument(s) in call to {name:?}, got {got}"),
    )
}

fn is_comparison(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::EqlC
            | ItemType::Neq
            | ItemType::Lte
            | ItemType::Lss
            | ItemType::Gte
            | ItemType::Gtr
    )
}

fn is_set(op: ItemType) -> bool {
    matches!(op, ItemType::Land | ItemType::Lor | ItemType::Lunless)
}

fn is_operator(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::Add
            | ItemType::Sub
            | ItemType::Mul
            | ItemType::Div
            | ItemType::Mod
            | ItemType::Pow
            | ItemType::Atan2
            | ItemType::EqlC
            | ItemType::EqlRegex
            | ItemType::NeqRegex
            | ItemType::Neq
            | ItemType::Lss
            | ItemType::Lte
            | ItemType::Gtr
            | ItemType::Gte
            | ItemType::Land
            | ItemType::Lor
            | ItemType::Lunless
            | ItemType::At
            | ItemType::TrimUpper
            | ItemType::TrimLower
    )
}

fn is_aggregator(op: ItemType) -> bool {
    matches!(
        op,
        ItemType::Avg
            | ItemType::Bottomk
            | ItemType::Count
            | ItemType::CountValues
            | ItemType::Group
            | ItemType::Max
            | ItemType::Min
            | ItemType::Quantile
            | ItemType::Stddev
            | ItemType::Stdvar
            | ItemType::Sum
            | ItemType::Topk
            | ItemType::Limitk
            | ItemType::LimitRatio
    )
}

struct Sig {
    args: &'static [ValueType],
    variadic: i32,
    ret: ValueType,
}

const SCA: &[ValueType] = &[ValueType::Scalar];
const NONE: &[ValueType] = &[];
const VEC: &[ValueType] = &[ValueType::Vector];
const MAT: &[ValueType] = &[ValueType::Matrix];
const VS: &[ValueType] = &[ValueType::Vector, ValueType::Scalar];
const SS: &[ValueType] = &[ValueType::Scalar, ValueType::Scalar];
const SV: &[ValueType] = &[ValueType::Scalar, ValueType::Vector];
const SM: &[ValueType] = &[ValueType::Scalar, ValueType::Matrix];
const MS: &[ValueType] = &[ValueType::Matrix, ValueType::Scalar];
const VV: &[ValueType] = &[ValueType::Vector, ValueType::Vector];
const VSTR: &[ValueType] = &[ValueType::Vector, ValueType::String];
const VSS: &[ValueType] = &[ValueType::Vector, ValueType::Scalar, ValueType::Scalar];
const MSS: &[ValueType] = &[ValueType::Matrix, ValueType::Scalar, ValueType::Scalar];
const SSV: &[ValueType] = &[ValueType::Scalar, ValueType::Scalar, ValueType::Vector];
const VSSS: &[ValueType] = &[
    ValueType::Vector,
    ValueType::String,
    ValueType::String,
    ValueType::String,
];
const VSSSS: &[ValueType] = &[
    ValueType::Vector,
    ValueType::String,
    ValueType::String,
    ValueType::String,
    ValueType::String,
];
const VSTR_SS: &[ValueType] = &[
    ValueType::Vector,
    ValueType::String,
    ValueType::Scalar,
    ValueType::Scalar,
];

fn signature(name: &str) -> Option<Sig> {
    let (args, variadic, ret) = match name {
        "abs" | "absent" | "acos" | "acosh" | "asin" | "asinh" | "atan" | "atanh" | "ceil"
        | "cos" | "cosh" | "deg" | "exp" | "floor" | "histogram_avg" | "histogram_count"
        | "histogram_stddev" | "histogram_stdvar" | "histogram_sum" | "ln" | "log10" | "log2"
        | "rad" | "sgn" | "sin" | "sinh" | "sort" | "sort_desc" | "sqrt" | "start_timestamp"
        | "tan" | "tanh" | "timestamp" => (VEC, 0, ValueType::Vector),
        "absent_over_time"
        | "avg_over_time"
        | "changes"
        | "count_over_time"
        | "delta"
        | "deriv"
        | "first_over_time"
        | "idelta"
        | "increase"
        | "irate"
        | "last_over_time"
        | "mad_over_time"
        | "max_over_time"
        | "min_over_time"
        | "present_over_time"
        | "rate"
        | "resets"
        | "stddev_over_time"
        | "stdvar_over_time"
        | "sum_over_time"
        | "ts_of_first_over_time"
        | "ts_of_last_over_time"
        | "ts_of_max_over_time"
        | "ts_of_min_over_time" => (MAT, 0, ValueType::Vector),
        "clamp" => (VSS, 0, ValueType::Vector),
        "clamp_max" | "clamp_min" => (VS, 0, ValueType::Vector),
        "day_of_month" | "day_of_week" | "day_of_year" | "days_in_month" | "hour" | "minute"
        | "month" | "year" => (VEC, 1, ValueType::Vector),
        "double_exponential_smoothing" => (MSS, 0, ValueType::Vector),
        "end" | "pi" | "range" | "start" | "step" | "time" => (NONE, 0, ValueType::Scalar),
        "histogram_fraction" => (SSV, 0, ValueType::Vector),
        "histogram_quantile" => (SV, 0, ValueType::Vector),
        "histogram_quantiles" => (VSTR_SS, 9, ValueType::Vector),
        "info" => (VV, 1, ValueType::Vector),
        "integral" => (MS, 1, ValueType::Vector),
        "label_join" => (VSSS, -1, ValueType::Vector),
        "label_replace" => (VSSSS, 0, ValueType::Vector),
        "max_of" | "min_of" => (SS, 0, ValueType::Scalar),
        "predict_linear" => (MS, 0, ValueType::Vector),
        "quantile_over_time" => (SM, 0, ValueType::Vector),
        "round" => (VS, 1, ValueType::Vector),
        "scalar" => (VEC, 0, ValueType::Scalar),
        "sort_by_label" | "sort_by_label_desc" => (VSTR, -1, ValueType::Vector),
        "vector" => (SCA, 0, ValueType::Vector),
        _ => return None,
    };
    Some(Sig {
        args,
        variadic,
        ret,
    })
}

#[cfg(test)]
mod tests {
    use super::check_expr;
    use promql_parser::{Parser, ParserOptions, parse_expr};

    /// Stock Prometheus: every experimental gate off.
    fn check(query: &str) -> Result<(), String> {
        let expr = parse_expr(query).unwrap_or_else(|err| panic!("{query} did not parse: {err}"));
        check_expr(query, &expr)
    }

    fn err(query: &str) -> String {
        check(query).expect_err(query)
    }

    fn ok(query: &str) {
        if let Err(message) = check(query) {
            panic!("{query}: {message}");
        }
    }

    /// `TestParserOpts`: every `--enable-feature` gate on.
    fn check_experimental(query: &str) -> Result<(), String> {
        let parser = Parser::new(ParserOptions::all());
        let expr = parser
            .parse_expr(query)
            .unwrap_or_else(|errs| panic!("{query} did not parse: {errs}"));
        check_expr(query, &expr)
    }

    #[test]
    fn rate_of_an_instant_vector_matches_go() {
        assert_eq!(
            err("rate(hi)"),
            "1:6: parse error: expected type range vector in call to function \"rate\", got instant vector"
        );
    }

    #[test]
    fn scalar_comparison_needs_bool_and_uses_the_real_call_type() {
        ok("up == 0");
        ok("time() == bool 1");
        assert_eq!(
            err("time() == 1"),
            "1:8: parse error: comparisons between scalars must use BOOL modifier"
        );
        assert_eq!(
            err("1 == 1"),
            "1:3: parse error: comparisons between scalars must use BOOL modifier"
        );
        // A vector on either side needs no `bool`.
        ok("up == 1");
        ok("scalar(up) == bool 1");
    }

    #[test]
    fn set_operators_follow_go_when_no_modifier_was_written() {
        ok("up and up");
        assert_eq!(
            err("1 and 1"),
            "1:1: parse error: set operator \"and\" not allowed in binary scalar expression"
        );
        assert_eq!(
            err("up and on(a) group_left(b) up"),
            "1:1: parse error: no grouping allowed for \"and\" operation"
        );
    }

    #[test]
    fn binary_matching_and_fill_follow_go() {
        ok("up + on(a) up");
        assert_eq!(
            err("up + on(a) group_left(a) up"),
            "1:4: parse error: label \"a\" must not occur in ON and GROUP clause at once"
        );
        assert_eq!(
            err("up + on(a) 1"),
            "1:1: parse error: vector matching only allowed between instant vectors"
        );
        assert_eq!(
            err("1 + bool 1"),
            "1:3: parse error: bool modifier can only be used on comparison operators"
        );
        assert_eq!(
            err("\"a\" + up"),
            "1:1: parse error: binary expression must contain only scalar and instant vector types"
        );
        assert_eq!(
            err("up + \"a\""),
            "1:6: parse error: binary expression must contain only scalar and instant vector types"
        );
    }

    #[test]
    fn aggregates_check_their_expression_and_parameter() {
        ok("sum by (job) (up)");
        ok("topk(5, up)");
        ok("count_values(\"version\", up)");
        assert_eq!(
            err("sum(1)"),
            "1:5: parse error: expected type instant vector in aggregation expression, got scalar"
        );
        assert_eq!(
            err("topk(up, up)"),
            "1:6: parse error: expected type scalar in aggregation parameter, got instant vector"
        );
        assert_eq!(
            err("count_values(1, up)"),
            "1:14: parse error: expected type string in aggregation parameter, got scalar"
        );
    }

    #[test]
    fn unary_operators_only_accept_scalars_and_vectors() {
        ok("-up");
        ok("-1");
        assert_eq!(
            err("-\"x\""),
            "1:1: parse error: unary expression only allowed on expressions of type scalar or instant vector, got \"string\""
        );
        assert_eq!(
            err("-up[5m]"),
            "1:1: parse error: unary expression only allowed on expressions of type scalar or instant vector, got \"range vector\""
        );
    }

    #[test]
    fn call_arity_matches_go_including_variadic_bounds() {
        ok("round(up)");
        ok("round(up, 1)");
        assert_eq!(
            err("round(up, 1, 2)"),
            "1:1: parse error: expected at most 2 argument(s) in call to \"round\", got 3"
        );
        assert_eq!(
            err("label_join(up)"),
            "1:1: parse error: expected at least 3 argument(s) in call to \"label_join\", got 1"
        );
        assert_eq!(
            err("rate(up[5m], 1)"),
            "1:1: parse error: expected 1 argument(s) in call to \"rate\", got 2"
        );
        assert_eq!(
            err("nosuchfunc(up)"),
            "1:1: parse error: unknown function with name \"nosuchfunc\""
        );
    }

    /// `info` is gated behind `--enable-feature=promql-experimental-functions`.
    #[test]
    fn info_checks_its_data_label_selector() {
        let err = |query: &str| check_experimental(query).expect_err(query);
        let ok = |query: &str| {
            if let Err(message) = check_experimental(query) {
                panic!("{query}: {message}");
            }
        };
        ok("info(up)");
        ok("info(up, {foo=\"bar\"})");
        assert_eq!(
            err("info(up, up)"),
            "1:10: parse error: expected label selectors only, got vector selector instead"
        );
        assert_eq!(
            err("info(up, {})"),
            "1:10: parse error: data label selector must contain at least one label matcher"
        );
        // The second argument bypasses the non-empty matcher rule.
        ok("info(up, {foo=~\".*\"})");
        // It does not bypass compiling the matcher.
        assert_eq!(
            err("info(up, {job=~\"[\"})"),
            "1:11: parse error: error parsing regexp: unclosed character class"
        );
    }

    #[test]
    fn subqueries_only_wrap_instant_vectors_and_need_a_positive_range() {
        ok("up[5m:1m]");
        ok("max_over_time(up[5m:1m])");
        ok("rate(up[5m])[10m:1m]");
        assert_eq!(
            err("(up[5m])[10m:1m]"),
            "1:1: parse error: subquery is only allowed on instant vector, got matrix instead"
        );
        assert_eq!(
            err("\"x\"[5m:1m]"),
            "1:1: parse error: subquery is only allowed on instant vector, got string instead"
        );
        assert_eq!(
            err("up[0s:1m]"),
            "1:4: parse error: duration must be greater than 0"
        );
        assert_eq!(
            err("rate(up[0s:1m])"),
            "1:9: parse error: duration must be greater than 0"
        );
    }

    #[test]
    fn ranges_need_a_vector_selector_and_a_positive_duration() {
        ok("rate(up[5m])");
        assert_eq!(
            err("rate(sum(up)[5m])"),
            "1:13: parse error: ranges only allowed for vector selectors"
        );
        assert_eq!(
            err("rate(x[0s])"),
            "1:8: parse error: duration must be greater than 0"
        );
        // A modifier after the range is fine, and must stay fine: the inner
        // selector is where the parser records it.
        ok("rate(up[5m] offset 1m)");
        ok("rate(up[5m] @ 1)");
    }

    #[test]
    fn an_empty_matcher_is_rejected() {
        assert_eq!(
            err("{foo=~\".*\"}"),
            "1:1: parse error: vector selector must contain at least one non-empty matcher"
        );
        ok("{foo=\"a\"}");
        ok("{foo!=\"\"}");
        ok("{foo!~\".*\"}");
        ok("{foo=~\".+\"}");
    }

    #[test]
    fn a_regex_matcher_that_does_not_compile_is_rejected() {
        // Reported from the start of the label name, named selector or not.
        assert_eq!(
            err("up{job=~\"[unclosed\"}"),
            "1:4: parse error: error parsing regexp: unclosed character class"
        );
        assert_eq!(
            err("{job=~\"[unclosed\"}"),
            "1:2: parse error: error parsing regexp: unclosed character class"
        );
        // Prometheus parses the pattern on its own, so an unbalanced pattern
        // is rejected even though anchoring it would balance the parentheses.
        assert!(err("{job=~\")a(\"}").starts_with("1:2: parse error: error parsing regexp: "));
        ok("up{job=~\"a|b\"}");
    }

    #[test]
    fn a_name_matcher_may_not_be_written_twice() {
        assert_eq!(
            err("up{__name__=\"down\"}"),
            "1:1: parse error: metric name must not be set twice: \"up\" or \"down\""
        );
    }

    #[test]
    fn experimental_gates_change_what_passes() {
        // `limitk` needs --enable-feature=promql-experimental-functions, so
        // stock Prometheus never reaches the check at all.
        assert!(parse_expr("limitk(5, up)").is_err());
        assert!(check_experimental("limitk(5, up)").is_ok());
        assert_eq!(
            check_experimental("limitk(up, up)").expect_err("limitk(up, up)"),
            "1:8: parse error: expected type scalar in aggregation parameter, got instant vector"
        );
        // `info` is gated the same way.
        assert!(parse_expr("info(up)").is_err());
        assert!(check_experimental("info(up)").is_ok());
    }

    #[test]
    fn positions_count_lines_and_columns_from_one() {
        assert_eq!(
            err("1\n==\n1"),
            "2:1: parse error: comparisons between scalars must use BOOL modifier"
        );
        assert_eq!(
            err("sum(\n  rate(up)\n)"),
            "2:8: parse error: expected type range vector in call to function \"rate\", got instant vector"
        );
    }
}
