//! Parse a PromQL expression, and run the checks of Go's `ParseExpr` that
//! `promql-parser` leaves out: `parser.checkAST` and a few grammar actions.
//!
//! `promql-parser` accepts a call before it knows the function's arguments,
//! so the function signatures are here too. The messages are the ones
//! `promql/parser` prints.
//!
//! TODO: move this module upstream into `promql-parser`. Every consumer needs
//! the same checks, and it would drop this crate's `regex-syntax` dependency and
//! close the gap noted on [`check_range`].

use promql_parser::Parser;
use promql_parser::ast::{
    BinaryExpr, Call, Expr, MatchOp, ValueType, VectorMatchCardinality, VectorMatching,
    VectorSelector,
};
use promql_parser::token::ItemType;
use regex_syntax::hir::{Hir, HirKind, Look};

use crate::METRIC_NAME_LABEL;

/// Whether Prometheus accepts `input`. The error is what Go prints, with the
/// position inside the expression in front.
pub(crate) fn check_expr(parser: &Parser, input: &str) -> Result<(), String> {
    let result = match parser.parse_expr(input) {
        Ok(expr) => check(input, &expr, false).map(|_| ()),
        Err(errors) => Err(errors.into_iter().next().map_or_else(
            || (0, "invalid expression".to_owned()),
            |error| (error.range.start, error.message),
        )),
    };
    result.map_err(|(at, message)| {
        let before = &input.as_bytes()[..input.len().min(at as usize)];
        let line = 1 + before.iter().filter(|b| **b == b'\n').count();
        let column = 1 + before.iter().rev().take_while(|b| **b != b'\n').count();
        format!("{line}:{column}: parse error: {message}")
    })
}

/// A byte offset into the expression, and what is wrong there.
type Failure = (u32, String);

fn fail<T>(at: u32, message: impl Into<String>) -> Result<T, Failure> {
    Err((at, message.into()))
}

/// One step of the walk [`check`] drives.
enum Task<'e> {
    /// Check a node. The flag lifts the non-empty matcher rule from it.
    Enter(&'e Expr, bool),
    /// Compare the type of `expr`, just checked, with what its parent needs.
    /// `function` is set for a call argument.
    Expect {
        expr: &'e Expr,
        want: ValueType,
        context: &'static str,
        function: Option<&'e str>,
    },
    /// Check a node whose children are done, and work out its type.
    Leave(&'e Expr),
    /// The same for a node that needs no more checks.
    Type(ValueType),
}

/// `parser.checkAST`, returning the type of `root`.
///
/// An expression such as `1+1+1+...` may be thousands of operators deep. Go
/// recurses on a stack that grows. The pending work is on the heap here.
fn check(input: &str, root: &Expr, bypass_empty: bool) -> Result<ValueType, Failure> {
    let mut tasks = vec![Task::Enter(root, bypass_empty)];
    // The types of the nodes whose parent is still waiting for them.
    let mut types = Vec::new();
    while let Some(task) = tasks.pop() {
        match task {
            Task::Enter(expr, bypass_empty) => enter(input, expr, bypass_empty, &mut tasks)?,
            Task::Expect {
                expr,
                want,
                context,
                function,
            } => {
                let got = pop(&mut types);
                if got != want {
                    let function = function.map_or_else(String::new, |name| format!(" {name:?}"));
                    return fail(
                        expr.position_range().start,
                        format!(
                            "expected type {} in {context}{function}, got {}",
                            documented(want),
                            documented(got)
                        ),
                    );
                }
            }
            Task::Leave(expr) => {
                let ty = leave(input, expr, &mut types)?;
                types.push(ty);
            }
            Task::Type(ty) => types.push(ty),
        }
    }
    Ok(pop(&mut types))
}

fn pop(types: &mut Vec<ValueType>) -> ValueType {
    types.pop().expect("every checked node leaves a type")
}

/// Run the checks that come before a node's children, and queue the rest.
/// The queue is last in, first out, so it is filled back to front.
fn enter<'e>(
    input: &str,
    expr: &'e Expr,
    bypass_empty: bool,
    tasks: &mut Vec<Task<'e>>,
) -> Result<(), Failure> {
    match expr {
        Expr::Aggregate(aggregate) => {
            tasks.push(Task::Type(ValueType::Vector));
            if let Some(param) = &aggregate.param {
                tasks.push(Task::Expect {
                    expr: param,
                    want: if aggregate.op == ItemType::CountValues {
                        ValueType::String
                    } else {
                        ValueType::Scalar
                    },
                    context: "aggregation parameter",
                    function: None,
                });
                tasks.push(Task::Enter(param, false));
            }
            tasks.push(Task::Expect {
                expr: &aggregate.expr,
                want: ValueType::Vector,
                context: "aggregation expression",
                function: None,
            });
            tasks.push(Task::Enter(&aggregate.expr, false));
        }
        Expr::Binary(binary) => {
            tasks.push(Task::Leave(expr));
            tasks.push(Task::Enter(&binary.rhs, false));
            tasks.push(Task::Enter(&binary.lhs, false));
        }
        Expr::Call(call) => enter_call(input, call, tasks)?,
        Expr::MatrixSelector(matrix) => {
            tasks.push(Task::Leave(expr));
            tasks.push(Task::Enter(&matrix.vector_selector, false));
        }
        Expr::Subquery(subquery) => {
            tasks.push(Task::Leave(expr));
            tasks.push(Task::Enter(&subquery.expr, false));
        }
        Expr::Unary(unary) => {
            tasks.push(Task::Leave(expr));
            tasks.push(Task::Enter(&unary.expr, false));
        }
        Expr::Paren(paren) => tasks.push(Task::Enter(&paren.expr, false)),
        Expr::StepInvariant(inner) => tasks.push(Task::Enter(inner, false)),
        Expr::VectorSelector(selector) => {
            check_selector(selector, bypass_empty)?;
            tasks.push(Task::Type(ValueType::Vector));
        }
        Expr::NumberLiteral(_) | Expr::Duration(_) => tasks.push(Task::Type(ValueType::Scalar)),
        Expr::StringLiteral(_) => tasks.push(Task::Type(ValueType::String)),
    }
    Ok(())
}

fn leave(input: &str, expr: &Expr, types: &mut Vec<ValueType>) -> Result<ValueType, Failure> {
    let ty = pop(types);
    match expr {
        Expr::Binary(binary) => check_binary(input, binary, pop(types), ty),
        Expr::Unary(unary) => match ty {
            ValueType::Scalar | ValueType::Vector => Ok(ty),
            _ => fail(
                unary.start_pos,
                format!(
                    "unary expression only allowed on expressions of type scalar or instant \
                     vector, got {:?}",
                    documented(ty)
                ),
            ),
        },
        Expr::MatrixSelector(matrix) => {
            let open = skip_space(input, matrix.vector_selector.position_range().end);
            check_range(input, open, matrix.range_secs, matrix.range_expr.is_some())?;
            match *matrix.vector_selector {
                Expr::VectorSelector(_) => Ok(ValueType::Matrix),
                _ => fail(open, "ranges only allowed for vector selectors"),
            }
        }
        Expr::Subquery(subquery) => {
            let inner = subquery.expr.position_range();
            let open = skip_space(input, inner.end);
            check_range(
                input,
                open,
                subquery.range_secs,
                subquery.range_expr.is_some(),
            )?;
            // `[5m:]` and `[5m:0s]` both have a step of zero. Only the second
            // one is wrong, and only the text tells them apart.
            let end = input.len().min(subquery.end_pos as usize);
            if let Some(colon) = input[..end].rfind(':') {
                let colon = colon as u32;
                let step = skip_space(input, colon + 1);
                if input.as_bytes().get(step as usize) != Some(&b']') {
                    check_range(
                        input,
                        colon,
                        subquery.step_secs,
                        subquery.step_expr.is_some(),
                    )?;
                }
            }
            let got = match ty {
                ValueType::Vector => return Ok(ValueType::Matrix),
                ValueType::Matrix => "matrix",
                other => documented(other),
            };
            fail(
                inner.start,
                format!("subquery is only allowed on instant vector, got {got} instead"),
            )
        }
        _ => unreachable!("only the nodes above are left"),
    }
}

/// `positive_duration_expr`: the duration after the `[` or `:` at `delimiter`
/// is above zero. One that is computed is not checked.
///
/// The grammar also rejects `up offset 5m[5m]` and `up @ 1[5m]`. That is not
/// checked, because the parser has put the offset of `up[5m] offset 5m` on
/// the same selector, and those two trees are alike.
fn check_range(input: &str, delimiter: u32, secs: f64, computed: bool) -> Result<(), Failure> {
    if computed || secs > 0.0 {
        return Ok(());
    }
    fail(
        skip_space(input, delimiter + 1),
        "duration must be greater than 0",
    )
}

/// The first offset from `at` on that is not blank. A comment there would
/// throw this off, but only moves the position in a message.
fn skip_space(input: &str, at: u32) -> u32 {
    let rest = input.as_bytes().get(at as usize..).unwrap_or_default();
    let blank = rest
        .iter()
        .take_while(|b| matches!(b, b' ' | b'\t' | b'\n' | b'\r'))
        .count();
    at + blank as u32
}

fn check_binary(
    input: &str,
    binary: &BinaryExpr,
    lhs: ValueType,
    rhs: ValueType,
) -> Result<ValueType, Failure> {
    let op = binary.op;
    let lhs_range = binary.lhs.position_range();
    let op_at = skip_space(input, lhs_range.end);
    let is_comparison = matches!(
        op,
        ItemType::EqlC
            | ItemType::Neq
            | ItemType::Lte
            | ItemType::Lss
            | ItemType::Gte
            | ItemType::Gtr
    );
    let is_set = matches!(op, ItemType::Land | ItemType::Lor | ItemType::Lunless);
    let scalars = lhs == ValueType::Scalar && rhs == ValueType::Scalar;
    let default = VectorMatching::default();
    let matching = binary.vector_matching.as_ref().unwrap_or(&default);
    let fills = matching.fill_values.lhs.is_some() || matching.fill_values.rhs.is_some();

    if binary.return_bool && !is_comparison {
        return fail(
            op_at,
            "bool modifier can only be used on comparison operators",
        );
    }
    if is_comparison && !binary.return_bool && scalars {
        return fail(op_at, "comparisons between scalars must use BOOL modifier");
    }
    if matching.on
        && let Some(label) = matching
            .matching_labels
            .iter()
            .find(|label| matching.include.contains(label))
    {
        return fail(
            op_at,
            format!("label {label:?} must not occur in ON and GROUP clause at once"),
        );
    }
    for (ty, at) in [
        (lhs, lhs_range.start),
        (rhs, binary.rhs.position_range().start),
    ] {
        if !matches!(ty, ValueType::Scalar | ValueType::Vector) {
            return fail(
                at,
                "binary expression must contain only scalar and instant vector types",
            );
        }
    }

    let problem = if lhs != ValueType::Vector || rhs != ValueType::Vector {
        if !matching.matching_labels.is_empty() {
            "vector matching only allowed between instant vectors".to_owned()
        } else if fills {
            "filling in missing series only allowed between instant vectors".to_owned()
        } else if is_set {
            format!(
                "set operator {:?} not allowed in binary scalar expression",
                op.to_string()
            )
        } else if scalars {
            return Ok(ValueType::Scalar);
        } else {
            return Ok(ValueType::Vector);
        }
    } else if !is_set {
        return Ok(ValueType::Vector);
    } else if matches!(
        matching.card,
        VectorMatchCardinality::OneToMany | VectorMatchCardinality::ManyToOne
    ) {
        format!("no grouping allowed for {:?} operation", op.to_string())
    } else if fills {
        "filling in missing series not allowed for set operators".to_owned()
    } else {
        return Ok(ValueType::Vector);
    };
    fail(lhs_range.start, problem)
}

fn enter_call<'e>(input: &str, call: &'e Call, tasks: &mut Vec<Task<'e>>) -> Result<(), Failure> {
    let name = call.func.name.as_str();
    let at = call.pos_range.start;
    let Some((params, variadic, returns)) = signature(name) else {
        return fail(at, format!("unknown function with name {name:?}"));
    };

    let given = call.args.len();
    let least = params.len() - usize::from(variadic != 0);
    let most = usize::try_from(variadic).map_or(usize::MAX, |extra| least + extra);
    if given < least || given > most {
        let (qualifier, bound) = match variadic {
            0 => ("", least),
            _ if given < least => ("at least ", least),
            _ => ("at most ", most),
        };
        return fail(
            at,
            format!("expected {qualifier}{bound} argument(s) in call to {name:?}, got {given}"),
        );
    }
    if name == "info" && given > 1 {
        check_info_selector(input, at, &call.args[1])?;
    }

    tasks.push(Task::Type(returns));
    for (i, arg) in call.args.iter().enumerate().rev() {
        tasks.push(Task::Expect {
            expr: arg,
            want: params[i.min(params.len() - 1)],
            context: "call to function",
            function: Some(name),
        });
        tasks.push(Task::Enter(arg, name == "info" && i == 1));
    }
    Ok(())
}

/// The second argument of `info`, which selects labels and not a metric.
fn check_info_selector(input: &str, call_at: u32, arg: &Expr) -> Result<(), Failure> {
    if let Expr::VectorSelector(selector) = arg {
        return if !selector.name.is_empty() {
            fail(
                selector.pos_range.start,
                "expected label selectors only, got vector selector instead",
            )
        } else if selector.label_matchers.is_empty() {
            fail(
                selector.pos_range.start,
                "data label selector must contain at least one label matcher",
            )
        } else {
            Ok(())
        };
    }
    match check(input, arg, true) {
        Ok(got) if got != ValueType::Vector => fail(
            call_at,
            format!(
                "expected type instant vector in call to function \"info\", got {}",
                documented(got)
            ),
        ),
        _ => fail(arg.position_range().start, "expected label selectors only"),
    }
}

fn check_selector(selector: &VectorSelector, bypass_empty: bool) -> Result<(), Failure> {
    // Go compiles every pattern while it parses, before any other check.
    let mut all_match_empty = true;
    for matcher in &selector.label_matchers {
        all_match_empty &= match matcher.op {
            MatchOp::Equal => matcher.value.is_empty(),
            MatchOp::NotEqual => !matcher.value.is_empty(),
            MatchOp::RegexEqual | MatchOp::RegexNotEqual => {
                // Go parses the pattern before it anchors it, so `)a(` is an
                // error. Nothing is matched here, so parsing is enough.
                let pattern = regex_syntax::parse(&matcher.value)
                    .or_else(|error| fail(matcher.pos_range.start, regex_message(&error)))?;
                matches_empty(&pattern) == (matcher.op == MatchOp::RegexEqual)
            }
        };
    }
    if !selector.name.is_empty() {
        let name = selector
            .label_matchers
            .iter()
            .find(|matcher| matcher.name == METRIC_NAME_LABEL);
        return match name {
            Some(matcher) => fail(
                selector.pos_range.start,
                format!(
                    "metric name must not be set twice: {:?} or {:?}",
                    selector.name, matcher.value
                ),
            ),
            None => Ok(()),
        };
    }
    if all_match_empty && !bypass_empty && !selector.bypass_empty_matcher_check {
        return fail(
            selector.pos_range.start,
            "vector selector must contain at least one non-empty matcher",
        );
    }
    Ok(())
}

/// Whether the pattern matches an empty string.
fn matches_empty(pattern: &Hir) -> bool {
    match pattern.kind() {
        HirKind::Empty => true,
        HirKind::Literal(_) | HirKind::Class(_) => false,
        // In an empty string every position is both a start and an end, and
        // none is the edge of a word.
        HirKind::Look(look) => !matches!(
            look,
            Look::WordAscii
                | Look::WordUnicode
                | Look::WordStartAscii
                | Look::WordEndAscii
                | Look::WordStartUnicode
                | Look::WordEndUnicode
        ),
        HirKind::Repetition(repetition) => repetition.min == 0 || matches_empty(&repetition.sub),
        HirKind::Capture(capture) => matches_empty(&capture.sub),
        HirKind::Concat(parts) => parts.iter().all(matches_empty),
        HirKind::Alternation(parts) => parts.iter().any(matches_empty),
    }
}

/// The reason a pattern does not parse, in `regex-syntax`'s words and without
/// the pattern and caret it prints around them.
fn regex_message(error: &regex_syntax::Error) -> String {
    let text = error.to_string();
    let reason = text
        .lines()
        .find_map(|line| line.trim().strip_prefix("error: "))
        .unwrap_or(&text);
    format!("error parsing regexp: {reason}")
}

/// `DocumentedType`.
fn documented(ty: ValueType) -> &'static str {
    match ty {
        ValueType::Vector => "instant vector",
        ValueType::Matrix => "range vector",
        ValueType::Scalar => "scalar",
        ValueType::String => "string",
        ValueType::None => "none",
    }
}

/// `parser.Functions`: parameter types, `Variadic`, and return type.
///
/// When variadic is not zero the last parameter may be left out, or repeated
/// up to that many times, without limit when it is negative.
fn signature(name: &str) -> Option<(&'static [ValueType], i32, ValueType)> {
    use ValueType::{Matrix, Scalar, String, Vector};
    Some(match name {
        "abs" | "absent" | "acos" | "acosh" | "asin" | "asinh" | "atan" | "atanh" | "ceil"
        | "cos" | "cosh" | "deg" | "exp" | "floor" | "histogram_avg" | "histogram_count"
        | "histogram_stddev" | "histogram_stdvar" | "histogram_sum" | "ln" | "log10" | "log2"
        | "rad" | "sgn" | "sin" | "sinh" | "sort" | "sort_desc" | "sqrt" | "start_timestamp"
        | "tan" | "tanh" | "timestamp" => (&[Vector], 0, Vector),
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
        | "ts_of_min_over_time" => (&[Matrix], 0, Vector),
        "day_of_month" | "day_of_week" | "day_of_year" | "days_in_month" | "hour" | "minute"
        | "month" | "year" => (&[Vector], 1, Vector),
        "end" | "pi" | "range" | "start" | "step" | "time" => (&[], 0, Scalar),
        "clamp" => (&[Vector, Scalar, Scalar], 0, Vector),
        "clamp_max" | "clamp_min" => (&[Vector, Scalar], 0, Vector),
        "double_exponential_smoothing" => (&[Matrix, Scalar, Scalar], 0, Vector),
        "histogram_fraction" => (&[Scalar, Scalar, Vector], 0, Vector),
        "histogram_quantile" => (&[Scalar, Vector], 0, Vector),
        "histogram_quantiles" => (&[Vector, String, Scalar, Scalar], 9, Vector),
        "info" => (&[Vector, Vector], 1, Vector),
        "integral" => (&[Matrix, Scalar], 1, Vector),
        "label_join" => (&[Vector, String, String, String], -1, Vector),
        "label_replace" => (&[Vector, String, String, String, String], 0, Vector),
        "max_of" | "min_of" => (&[Scalar, Scalar], 0, Scalar),
        "predict_linear" => (&[Matrix, Scalar], 0, Vector),
        "quantile_over_time" => (&[Scalar, Matrix], 0, Vector),
        "round" => (&[Vector, Scalar], 1, Vector),
        "scalar" => (&[Vector], 0, Scalar),
        "sort_by_label" | "sort_by_label_desc" => (&[Vector, String], -1, Vector),
        "vector" => (&[Scalar], 0, Vector),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::check_expr;
    use promql_parser::{Parser, ParserOptions};

    /// Stock Prometheus: every experimental gate off.
    fn check(query: &str) -> Result<(), String> {
        check_expr(&Parser::default(), query)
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
        check_expr(&Parser::new(ParserOptions::all()), query)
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

    /// `fill`, `fill_left` and `fill_right` need
    /// `--enable-feature=promql-binop-fill-modifiers`.
    #[test]
    fn fill_modifiers_follow_go() {
        let err = |query: &str| check_experimental(query).expect_err(query);
        let ok = |query: &str| {
            if let Err(message) = check_experimental(query) {
                panic!("{query}: {message}");
            }
        };
        ok("up + fill(0) up");
        ok("up + on(a) fill_left(0) up");
        ok("up + ignoring(a) fill_left(0) fill_right(1) up");
        assert_eq!(
            err("up + fill(0) 1"),
            "1:1: parse error: filling in missing series only allowed between instant vectors"
        );
        assert_eq!(
            err("1 + fill_right(0) up"),
            "1:1: parse error: filling in missing series only allowed between instant vectors"
        );
        assert_eq!(
            err("up and fill(0) up"),
            "1:1: parse error: filling in missing series not allowed for set operators"
        );
        assert_eq!(
            err("up unless fill_left(0) up"),
            "1:1: parse error: filling in missing series not allowed for set operators"
        );
    }

    /// Go walks the AST on a goroutine stack that grows, so an expression
    /// thousands of operators deep type-checks there. This walk keeps its
    /// pending work on the heap for the same reason.
    #[test]
    fn a_very_deep_expression_does_not_overflow_the_stack() {
        let chain = std::iter::repeat_n("1", 2_000)
            .collect::<Vec<_>>()
            .join("+");
        ok(&chain);
        let parens = format!("{}up{}", "(".repeat(2_000), ")".repeat(2_000));
        ok(&parens);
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
        // The step goes through `positive_duration_expr` too. An omitted
        // step and an explicit `0s` are both `0.0` in the AST, so the text
        // between the `:` and the `]` is what tells them apart.
        ok("up[5m:]");
        ok("rate(up[5m:] offset 1m)");
        assert_eq!(
            err("up[5m:0s]"),
            "1:7: parse error: duration must be greater than 0"
        );
        assert_eq!(
            err("up[5m: 0s] offset 1m"),
            "1:8: parse error: duration must be greater than 0"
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

    /// `{a=~pattern}` is rejected exactly when the pattern matches "".
    #[test]
    fn empty_matches_are_found_without_running_the_pattern() {
        for pattern in [
            "", "a*", "a?b*", "(a|)", "^$", "x{0,3}", "(?i)", "(a*)+", r"\\B",
        ] {
            assert!(
                check(&format!("{{a=~\"{pattern}\"}}")).is_err(),
                "{pattern}"
            );
        }
        for pattern in [
            "a", "a+", ".", "a*b", "(a|b)", "[^a]", "x{1,3}", r"\\b", "^a?b$",
        ] {
            ok(&format!("{{a=~\"{pattern}\"}}"));
        }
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
        assert!(check("limitk(5, up)").is_err());
        assert!(check_experimental("limitk(5, up)").is_ok());
        assert_eq!(
            check_experimental("limitk(up, up)").expect_err("limitk(up, up)"),
            "1:8: parse error: expected type scalar in aggregation parameter, got instant vector"
        );
        // `info` is gated the same way.
        assert!(check("info(up)").is_err());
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
