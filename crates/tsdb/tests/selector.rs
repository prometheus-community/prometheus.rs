//! Selectors parse independently from PromQL evaluation.

use prometheus_tsdb::ErrorKind;
use prometheus_tsdb::{Block, Result, Selector};

#[test]
fn metric_shorthand_operators_and_comments() -> Result<()> {
    let selector: Selector = "http:requests_total {job=\"api\", instance!='old', region=~`eu.*`, zone!~\"test.*\",} # end".parse()?;
    let matchers = selector.matchers();
    assert_eq!(matchers.len(), 5);
    assert_eq!(
        matchers
            .iter()
            .map(|matcher| matcher.name())
            .collect::<Vec<_>>(),
        ["__name__", "job", "instance", "region", "zone"]
    );
    for (matcher, yes, no) in [
        (&matchers[0], "http:requests_total", "other"),
        (&matchers[1], "api", "API"),
        (&matchers[2], "new", "old"),
        (&matchers[3], "eu-west", "us-east"),
        (&matchers[4], "prod", "test-1"),
    ] {
        assert!(matcher.matches(yes));
        assert!(!matcher.matches(no));
    }
    assert!(Selector::parse("{}")?.into_matchers().is_empty());
    assert_eq!(Selector::parse(" metric_name ")?.matchers().len(), 1);
    Ok(())
}

#[test]
fn utf8_names_quoted_metric_and_string_escape_semantics() -> Result<()> {
    let selector = Selector::parse(
        r#"{"metric.name", "地域"="東京", escaped='\a\b\f\n\r\t\v\\\'\101\x42\u03bb\U0001f600', bytes="\xe6\x9d\xb1", raw=`a\nb
c`,}"#,
    )?;
    let matchers = selector.matchers();
    assert!(matchers[0].matches("metric.name"));
    assert_eq!(matchers[1].name(), "地域");
    assert!(matchers[1].matches("東京"));
    assert!(matchers[2].matches("\u{7}\u{8}\u{c}\n\r\t\u{b}\\'ABλ😀"));
    assert!(matchers[3].matches("東"));
    assert!(matchers[4].matches("a\\nb\nc"));
    let duplicate = Selector::parse("metric{__name__=\"other\"}")?;
    assert_eq!(duplicate.matchers().len(), 2);
    Ok(())
}

#[test]
fn parser_rejects_expressions_and_malformed_literals_with_offsets() {
    for input in [
        "",
        " ",
        "# comment",
        "1metric",
        "metric.name",
        "metric + other",
        "rate(metric)",
        "metric[5m]",
        "metric offset 1m",
        "metric @ 123",
        "{a}",
        "{a:bad=\"x\"}",
        "{a==\"x\"}",
        "{a=foo}",
        "{a=\"x\" b=\"y\"}",
        "{,}",
        "{a=\"x\",,}",
        "{a=\"x\"",
        "{a=\"x}",
        "{a=\"x\"}}",
        "{a=\"line\nbreak\"}",
        r#"{a="\q"}"#,
        r#"{a="\'"}"#,
        r#"{a='\"'}"#,
        r#"{a="\x0"}"#,
        r#"{a="\u123"}"#,
        r#"{a="\U00110000"}"#,
        r#"{a="\ud800"}"#,
        r#"{a="\777"}"#,
        r#"{a="\xff"}"#,
        r#"{a="\01"}"#,
        r#"{a=~"["}"#,
        r#"{""="x"}"#,
        r#"{""}"#,
    ] {
        match (Selector::parse(input)).as_ref().map_err(|e| e.kind()) {
            Err(ErrorKind::InvalidSelector { offset, message }) => {
                assert!(*offset <= input.len(), "{input:?}: {offset}");
                assert!(!message.is_empty());
            }
            other => panic!("unexpected parse result for {input:?}: {other:?}"),
        }
    }
    let input = "{\"東京\"=\"x\"} junk";
    assert!(
        matches!((Selector::parse(input)).as_ref().map_err(|e| e.kind()), Err(ErrorKind::InvalidSelector { offset, .. }) if *offset == input.find("junk").unwrap())
    );
}

#[test]
fn parsed_selector_drives_existing_query_api() -> Result<()> {
    let block = Block::open(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/tsdb/query"
    ))?;
    let query = block.querier(0..21)?;
    let selector = Selector::parse(r#"query_metric{opt=""}"#)?;
    let series = query
        .select(selector.matchers())?
        .collect::<Result<Vec<_>>>()?;
    let ids = series
        .iter()
        .map(|series| {
            series
                .labels
                .iter()
                .find(|label| label.name == "id")
                .unwrap()
                .value
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, ["missing"]);
    Ok(())
}

#[test]
fn truncations_and_utf8_malformed_inputs_do_not_panic() {
    for input in [
        r#"metric{"地域"="東京",a=~"foo.*",b!="bar"}"#,
        "{raw=`東京\ntext`}",
    ] {
        for (end, _) in input.char_indices() {
            let _ = Selector::parse(&input[..end]);
        }
    }
    let alphabet = [
        '{', '}', '\'', '"', '`', '\\', '=', '!', '~', ',', ':', 'a', '0', '#', '\n', '東',
    ];
    let mut seed = 0x1234_5678_u64;
    for _ in 0..5000 {
        let mut input = String::new();
        for _ in 0..24 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            input.push(alphabet[(seed >> 32) as usize % alphabet.len()]);
        }
        let _ = Selector::parse(&input);
    }
}
