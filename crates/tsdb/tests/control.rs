//! Query controls remain shared across handles and release their working memory.

use prometheus_tsdb::ErrorKind;
use std::time::{Duration, Instant};

use prometheus_tsdb::{Block, CancellationToken, Error, Matcher, QueryOptions, Result, SeriesRef};

fn block() -> Result<Block> {
    Block::open(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../testdata/tsdb/query"
    ))
}

fn reference(block: &Block, id: &str) -> Result<SeriesRef> {
    for series in block.index().series() {
        let series = series?;
        if series
            .labels
            .iter()
            .any(|label| label.name == "id" && label.value == id)
        {
            return Ok(series.reference);
        }
    }
    panic!("fixture lacks {id}");
}

fn limit(error: Error, expected: &str, maximum: usize) {
    assert!(
        matches!(error.kind(), ErrorKind::LimitExceeded { resource, limit } if *resource == expected && *limit == maximum)
    );
}

#[test]
fn cancellation_before_work_and_across_threads_fuses_iterators() -> Result<()> {
    let block = block()?;
    let token = CancellationToken::new();
    let query = block.querier(0..21)?.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut selection = query.select(&[])?;
    assert!(selection.next().unwrap().is_ok());
    std::thread::spawn(move || token.cancel()).join().unwrap();
    assert!(matches!(
        selection
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(selection.next().is_none());
    assert!(selection.next().is_none());
    assert!(matches!(
        (query.select(&[])).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    assert!(matches!(
        (query.label_names(&[])).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    assert!(matches!(
        (query.select_selector("{}")).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));

    let token = CancellationToken::new();
    let query = block.querier(0..21)?.with_options(QueryOptions {
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut samples = query.samples(reference(&block, "empty")?)?;
    assert_eq!(samples.next().unwrap()?.timestamp, 0);
    token.cancel();
    assert!(token.is_cancelled());
    assert!(matches!(
        (samples.seek(10))
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(samples.next().is_none());
    assert!(samples.seek(0).is_none());
    assert!(matches!(
        (query.samples(reference(&block, "empty")?))
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::Cancelled)
    ));
    Ok(())
}

#[test]
fn past_deadline_and_zero_allowances_are_explicit_errors() -> Result<()> {
    let block = block()?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        deadline: Some(Instant::now() - Duration::from_secs(1)),
        ..Default::default()
    });
    assert!(matches!(
        (query.select(&[])).as_ref().map_err(|e| e.kind()),
        Err(ErrorKind::DeadlineExceeded)
    ));
    assert!(matches!(
        (query.samples(reference(&block, "empty")?))
            .as_ref()
            .map_err(|e| e.kind()),
        Err(ErrorKind::DeadlineExceeded)
    ));

    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_series: Some(0),
        ..Default::default()
    });
    let mut selected = query.select(&[])?;
    limit(selected.next().unwrap().unwrap_err(), "series", 0);
    assert!(selected.next().is_none());
    assert_eq!(query.label_values("id", &[])?.len(), 6);

    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_memory_bytes: Some(0),
        ..Default::default()
    });
    match query.select(&[]) {
        Err(error) => limit(error, "memory bytes", 0),
        Ok(_) => panic!("reference workspace must consume memory"),
    }
    Ok(())
}

#[test]
fn series_limits_are_shared_by_querier_clones() -> Result<()> {
    let block = block()?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_series: Some(1),
        ..Default::default()
    });
    let clone = query.clone();
    let mut first = query.select(&[Matcher::equal("id", "empty")])?;
    assert!(first.next().unwrap().is_ok());
    assert!(first.next().is_none());
    let mut second = clone.select(&[Matcher::equal("id", "missing")])?;
    limit(second.next().unwrap().unwrap_err(), "series", 1);
    assert!(second.next().is_none());
    Ok(())
}

#[test]
fn metadata_selection_does_not_charge_samples_but_handles_share_the_limit() -> Result<()> {
    let block = block()?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_samples: Some(2),
        ..Default::default()
    });
    let handles = query
        .select_selector(r#"query_metric{id=~"empty|missing"}"#)?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(handles.len(), 2);
    let mut first = handles[0].samples()?;
    let mut second = handles[1].samples()?;
    assert_eq!(first.seek(10).unwrap()?.timestamp, 10);
    assert_eq!(second.next().unwrap()?.timestamp, 0);
    limit(first.next().unwrap().unwrap_err(), "samples", 2);
    assert!(first.next().is_none());
    limit(second.next().unwrap().unwrap_err(), "samples", 2);
    assert!(second.next().is_none());

    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_samples: Some(0),
        ..Default::default()
    });
    assert_eq!(query.select(&[])?.collect::<Result<Vec<_>>>()?.len(), 5);
    assert_eq!(query.label_values("id", &[])?.len(), 6);
    let mut samples = query.samples(reference(&block, "empty")?)?;
    limit(samples.next().unwrap().unwrap_err(), "samples", 0);
    assert!(samples.next().is_none());
    Ok(())
}

#[test]
fn encoded_chunk_limit_applies_only_when_samples_are_read() -> Result<()> {
    let block = block()?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_chunk_bytes: Some(0),
        ..Default::default()
    });
    let mut samples = query.samples(reference(&block, "empty")?)?;
    limit(samples.next().unwrap().unwrap_err(), "chunk bytes", 0);
    assert!(samples.next().is_none());
    let mut selected = query.select(&[Matcher::equal("id", "empty")])?;
    let series = selected.next().unwrap()?;
    let mut samples = query.samples(series.reference)?;
    limit(samples.next().unwrap().unwrap_err(), "chunk bytes", 0);
    assert!(selected.next().is_none());
    Ok(())
}

#[test]
fn reference_workspace_is_released_after_drop_or_error() -> Result<()> {
    let block = block()?;
    // The six-series fixture requires eight reserved reference slots.
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_memory_bytes: Some(64),
        ..Default::default()
    });
    let selected = query.select(&[])?;
    match query.select(&[]) {
        Err(error) => limit(error, "memory bytes", 64),
        Ok(_) => panic!("concurrent reference sets must exceed this allowance"),
    }
    drop(selected);
    let mut selected = query.select(&[])?;
    limit(selected.next().unwrap().unwrap_err(), "memory bytes", 64);
    assert!(selected.next().is_none());
    // Keep the failed iterator alive while starting another operation.
    let _next = query.select(&[])?;
    Ok(())
}

#[test]
fn decoder_memory_is_released_on_drop_and_exhaustion() -> Result<()> {
    let block = block()?;
    let reference = reference(&block, "empty")?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_memory_bytes: Some(6000),
        ..Default::default()
    });
    let mut first = query.samples(reference)?;
    assert!(first.next().unwrap().is_ok());
    let mut second = query.samples(reference)?;
    limit(second.next().unwrap().unwrap_err(), "memory bytes", 6000);
    assert!(second.next().is_none());
    drop(first);
    let mut third = query.samples(reference)?;
    assert_eq!(third.by_ref().collect::<Result<Vec<_>>>()?.len(), 3);
    assert!(third.next().is_none());
    // Exhausted iterators remain alive but must hold no chunk workspace.
    let mut fourth = query.samples(reference)?;
    assert!(fourth.next().unwrap().is_ok());
    Ok(())
}

#[test]
fn handles_outlive_queries_and_reconfigured_queries_get_fresh_counters() -> Result<()> {
    let block = block()?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_samples: Some(1),
        ..Default::default()
    });
    let handle = query
        .select_series(&[Matcher::equal("id", "empty")])?
        .next()
        .unwrap()?;
    let query = query.with_options(QueryOptions::default());
    assert_eq!(
        query
            .samples(handle.metadata().reference)?
            .collect::<Result<Vec<_>>>()?
            .len(),
        3
    );
    drop(query);
    assert!(
        handle
            .labels()
            .iter()
            .any(|label| label.name == "id" && label.value == "empty")
    );
    let mut samples = handle.samples()?;
    assert!(samples.next().unwrap().is_ok());
    limit(samples.next().unwrap().unwrap_err(), "samples", 1);
    assert!(samples.next().is_none());
    Ok(())
}

#[test]
fn default_options_allow_all_surviving_series_and_samples() -> Result<()> {
    let block = block()?;
    let query = block.querier(0..21)?.with_options(QueryOptions::default());
    let handles = query.select_series(&[])?.collect::<Result<Vec<_>>>()?;
    assert_eq!(handles.len(), 5);
    let mut count = 0;
    for handle in handles {
        count += handle.samples()?.collect::<Result<Vec<_>>>()?.len();
    }
    assert_eq!(count, 13);
    Ok(())
}

#[cfg(feature = "mmap")]
#[test]
#[allow(unsafe_code)]
fn mapped_queries_enforce_chunk_memory_and_cancellation_controls() -> Result<()> {
    // SAFETY: Checked-in fixture files are never mutated by these tests.
    let block = unsafe {
        Block::open_mmap(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../testdata/tsdb/query"
        ))?
    };
    let reference = reference(&block, "empty")?;
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_chunk_bytes: Some(0),
        ..Default::default()
    });
    let mut samples = query.samples(reference)?;
    limit(samples.next().unwrap().unwrap_err(), "chunk bytes", 0);
    assert!(samples.next().is_none());

    let token = CancellationToken::new();
    let query = block.querier(0..21)?.with_options(QueryOptions {
        max_memory_bytes: Some(6000),
        cancellation: token.clone(),
        ..Default::default()
    });
    let mut first = query.samples(reference)?;
    assert!(first.next().unwrap().is_ok());
    let mut second = query.samples(reference)?;
    limit(second.next().unwrap().unwrap_err(), "memory bytes", 6000);
    drop(first);
    let mut third = query.samples(reference)?;
    assert_eq!(third.seek(10).unwrap()?.timestamp, 10);
    token.cancel();
    assert!(matches!(
        third
            .next()
            .as_ref()
            .map(|r| r.as_ref().map_err(|e| e.kind())),
        Some(Err(ErrorKind::Cancelled))
    ));
    assert!(third.next().is_none());
    Ok(())
}
