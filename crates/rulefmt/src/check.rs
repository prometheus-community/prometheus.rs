//! The PromQL checks `parser.checkAST` runs as part of `ParseExpr`.
//!
//! `promql-parser` accepts a call before it knows the function's arguments:
//! every call comes out typed as a vector with an empty signature. The
//! signature table and the messages below are the ones `promql/parser`
//! reports, so a rule file sees the same text it would from Go.

use promql_parser::ParseError;
use promql_parser::ast::{
    AggregateExpr, BinaryExpr, Call, Expr, LabelMatcher, MatchOp, UnaryExpr, ValueType,
    VectorMatchCardinality, VectorMatching, VectorSelector,
};
use promql_parser::token::ItemType;

use crate::names::METRIC_NAME_LABEL;
use crate::quote::go_quote;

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
            Ok(ValueType::Matrix)
        }
        Expr::NumberLiteral(_) | Expr::Duration(_) => Ok(ValueType::Scalar),
        Expr::Paren(paren) => check(input, &paren.expr, false),
        Expr::StringLiteral(_) => Ok(ValueType::String),
        Expr::Subquery(sub) => {
            let ty = check(input, &sub.expr, false)?;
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
                "aggregation operator expected in aggregation expression but got {}",
                go_quote(&agg.op.to_string())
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
        && value_type(&bin.lhs) == ValueType::Scalar
        && value_type(&bin.rhs) == ValueType::Scalar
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
                    &format!(
                        "label {} must not occur in ON and GROUP clause at once",
                        go_quote(label)
                    ),
                ));
            }
        }
    }

    if !is_operator(bin.op) {
        return Err(parse_error(
            input,
            bin.lhs.position_range().start,
            &format!(
                "binary expression does not support operator {}",
                go_quote(&bin.op.to_string())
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
                "set operator {} not allowed in binary scalar expression",
                go_quote(&bin.op.to_string())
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
            &format!(
                "no grouping allowed for {} operation",
                go_quote(&bin.op.to_string())
            ),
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
            &format!("unknown function with name {}", go_quote(name)),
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
                    "expected type {} in call to function {}, got {}",
                    documented(want),
                    go_quote(name),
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
                "expected type {} in call to function {}, got {}",
                documented(ValueType::Vector),
                go_quote("info"),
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
                "unary expression only allowed on expressions of type scalar or instant vector, got {}",
                go_quote(documented(got))
            ),
        ));
    }
    Ok(got)
}

fn check_vector_selector(
    input: &str,
    selector: &VectorSelector,
    bypass_empty: bool,
) -> Result<(), String> {
    if !selector.name.is_empty() {
        for matcher in &selector.label_matchers {
            if matcher.name == METRIC_NAME_LABEL {
                return Err(parse_error(
                    input,
                    selector.pos_range.start,
                    &format!(
                        "metric name must not be set twice: {} or {}",
                        go_quote(&selector.name),
                        go_quote(&matcher.value)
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
        .any(|matcher| !matches_empty(matcher));
    if !keeps_something {
        return Err(parse_error(
            input,
            selector.pos_range.start,
            "vector selector must contain at least one non-empty matcher",
        ));
    }
    Ok(())
}

fn matches_empty(matcher: &LabelMatcher) -> bool {
    match matcher.op {
        MatchOp::Equal => matcher.value.is_empty(),
        MatchOp::NotEqual => !matcher.value.is_empty(),
        MatchOp::RegexEqual => regex_matches_empty(&matcher.value),
        MatchOp::RegexNotEqual => !regex_matches_empty(&matcher.value),
    }
}

fn regex_matches_empty(pattern: &str) -> bool {
    let anchored = format!("(?s)^(?:{pattern})$");
    regex::Regex::new(&anchored)
        .map(|re| re.is_match(""))
        .unwrap_or(false)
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
        &format!(
            "expected {qualifier}{want} argument(s) in call to {}, got {got}",
            go_quote(name)
        ),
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
    use promql_parser::parse_expr;

    fn check(query: &str) -> Result<(), String> {
        let expr = parse_expr(query).unwrap_or_else(|err| panic!("{query} did not parse: {err}"));
        check_expr(query, &expr)
    }

    #[test]
    fn rate_of_an_instant_vector_matches_go() {
        let err = check("rate(hi)").unwrap_err();
        assert_eq!(
            err,
            "1:6: parse error: expected type range vector in call to function \"rate\", got instant vector"
        );
    }

    #[test]
    fn scalar_comparison_needs_bool_and_uses_the_real_call_type() {
        assert!(
            check("up == 0").is_ok(),
            "{}",
            check("up == 0").unwrap_err()
        );
        assert!(check("time() == bool 1").is_ok());
        let err = check("time() == 1").unwrap_err();
        assert!(
            err.contains("comparisons between scalars must use BOOL modifier"),
            "{err}"
        );
        let err = check("1 == 1").unwrap_err();
        assert!(
            err.contains("comparisons between scalars must use BOOL modifier"),
            "{err}"
        );
    }

    #[test]
    fn set_operators_follow_go_when_no_modifier_was_written() {
        assert!(
            check("up and up").is_ok(),
            "{}",
            check("up and up").unwrap_err()
        );
        let err = check("1 and 1").unwrap_err();
        assert!(
            err.contains("set operator \"and\" not allowed in binary scalar expression"),
            "{err}"
        );
    }

    #[test]
    fn an_empty_matcher_is_rejected() {
        let err = check("{foo=~\".*\"}").unwrap_err();
        assert!(
            err.contains("vector selector must contain at least one non-empty matcher"),
            "{err}"
        );
        assert!(check("{foo=\"a\"}").is_ok());
    }
}
