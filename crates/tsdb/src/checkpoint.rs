//! WAL checkpoints and segment truncation, matching Go's `wlog` package.

use crate::wal_writer::{DEFAULT_WAL_SEGMENT_SIZE, WalCompression, WalWriter};
use crate::{
    ErrorKind, Result, SampleValue, WalMetadata, WalReader, WalRecord, WalSample, WalSegmentRange,
    WalSegmentsReader,
};
use std::{collections::HashMap, fs, path::Path};

/// Go's `metadataBatchSize`: metadata entries per checkpoint record.
const METADATA_BATCH: usize = 1000;
/// Decoded sample buffers larger than this are dropped after encoding so a
/// single huge record does not pin memory for the rest of the checkpoint.
const MAX_RETAINED_SAMPLE_BYTES: usize = 1024 * 1024;

/// Write `checkpoint.<to>` from the previous checkpoint and segments `from..=to`,
/// like Go `wlog.Checkpoint`.
///
/// Series and metadata survive when `keep` holds for their reference; samples,
/// exemplars and tombstone intervals when they end at or after `mint`. The
/// first record is the minimum valid time, never lower than the previous
/// checkpoint's. Records are written to `checkpoint.<to>.tmp`, synced and
/// renamed. Unlike Go, which iterates a map, metadata records are ordered by
/// their last update: aliases of one series each keep their latest entry, and
/// the newest of them must replay last to win.
///
/// When the last checkpoint already covers `to`, as when a truncation failed
/// after writing it and is retried, nothing is written. Go rewrites it and
/// `fileutil.Replace` removes the old directory before renaming the new one,
/// so a crash in between leaves no checkpoint while the segments it covered
/// may be gone. Keeping it keeps the records the newer `keep` and `mint`
/// would drop; replay drops the samples the blocks hold.
pub(crate) fn write(
    wal: &Path,
    from: i64,
    to: i64,
    keep: impl Fn(u64) -> bool,
    mint: i64,
    store_st: bool,
    compression: WalCompression,
) -> Result<()> {
    let mut ranges = Vec::new();
    let mut from = from;
    let previous = crate::last_wal_checkpoint(wal)?;
    if let Some(previous) = &previous {
        let last = previous.index + 1;
        if from > last {
            return Err(ErrorKind::InvalidData("unexpected gap to last checkpoint").into());
        }
        if to <= previous.index {
            // An earlier attempt may have renamed it and failed to sync the
            // directory: make the name durable before the caller deletes
            // the segments it covers.
            crate::head::live::sync_dir(wal)?;
            return Ok(());
        }
        // Go ignores segments below the checkpoint.
        from = last;
        ranges.push(WalSegmentRange::all(&previous.path));
    }
    ranges.push(WalSegmentRange {
        dir: wal.to_path_buf(),
        first: Some(u64::try_from(from).map_err(|_| ErrorKind::InvalidData("negative segment"))?),
        last: Some(u64::try_from(to).map_err(|_| ErrorKind::InvalidData("negative segment"))?),
    });
    let reader = WalSegmentsReader::open_ranges(&ranges)?;
    delete_temporary(wal)?;
    let dir = wal.join(format!("checkpoint.{to:08}"));
    let temporary = wal.join(format!("checkpoint.{to:08}.tmp"));
    fs::create_dir_all(&temporary)?;
    let result = write_records(&temporary, reader, keep, mint, store_st, compression, wal);
    if let Err(error) = result {
        let _ = fs::remove_dir_all(&temporary);
        return Err(error);
    }
    crate::head::live::sync_dir(&temporary)?;
    crate::compact::crash_point("checkpoint written to its temporary directory");
    // Go's fileutil.Replace: remove a leftover target, then rename.
    if fs::symlink_metadata(&dir).is_ok() {
        fs::remove_dir_all(&dir)?;
    }
    fs::rename(&temporary, &dir)?;
    crate::head::live::sync_dir(wal)?;
    Ok(())
}

fn write_records(
    temporary: &Path,
    segments: WalSegmentsReader,
    keep: impl Fn(u64) -> bool,
    mint: i64,
    store_st: bool,
    compression: WalCompression,
    wal: &Path,
) -> Result<()> {
    let mut writer = WalWriter::create(temporary, 0, DEFAULT_WAL_SEGMENT_SIZE, compression)?;
    // Uncapped too: a legacy checkpoint can start with a large series record.
    let previous = match crate::last_wal_checkpoint(wal)? {
        Some(checkpoint) => {
            crate::wal_dir::checkpoint_min_valid_time(&checkpoint.path, usize::MAX)?
        }
        None => None,
    };
    let min_valid = previous.map_or(mint, |previous| previous.max(mint));
    writer.log(&[crate::wal_encode::min_valid_time(min_valid)])?;
    // The latest entry of each reference, with the position of that update.
    let mut latest: HashMap<u64, (usize, WalMetadata)> = HashMap::new();
    let mut updates = 0;
    let mut records = Vec::new();
    let mut buffered = 0;
    let mut sample_buf = Vec::new();
    let mut skipped = 0;
    let mut dropped = 0;
    // Uncapped like Go's wlog.Reader: these are records this Db wrote or replayed.
    let mut reader = WalReader::with_max_record_bytes(segments, usize::MAX);
    while let Some(record) = reader.next_borrowed() {
        let record = record?;
        let Some(&kind) = record.first() else {
            continue;
        };
        let spare = match kind {
            2 | 7..=13 => std::mem::take(&mut sample_buf),
            _ => Vec::new(),
        };
        // Empty and unknown records are dropped, as Go's decoder skips them.
        let cutoff = crate::wal_record::Cutoff {
            min_time: mint,
            dropped: &mut dropped,
        };
        let Ok(decoded) =
            crate::wal_record::decode_record_reusing(record, &mut skipped, cutoff, spare)
        else {
            if matches!(kind, 1..=14) {
                return Err(ErrorKind::InvalidData("undecodable WAL record").into());
            }
            continue;
        };
        let mut push_encoded = |encoded: Vec<u8>| {
            buffered += encoded.len();
            records.push(encoded);
        };
        match decoded {
            WalRecord::Series(mut series) => {
                series.retain(|s| keep(s.reference));
                if !series.is_empty() {
                    push_encoded(crate::wal_encode::series(&series));
                }
            }
            WalRecord::Samples(mut samples) => {
                for encoded in encode_samples(&samples, store_st) {
                    push_encoded(encoded);
                }
                if samples
                    .capacity()
                    .saturating_mul(std::mem::size_of::<WalSample>())
                    <= MAX_RETAINED_SAMPLE_BYTES
                {
                    samples.clear();
                    sample_buf = samples;
                }
            }
            WalRecord::Tombstones(mut stones) => {
                stones.retain(|s| keep(s.reference) && s.max_time >= mint);
                if !stones.is_empty() {
                    push_encoded(crate::wal_encode::tombstones(&stones));
                }
            }
            WalRecord::Exemplars(mut exemplars) => {
                exemplars.retain(|e| e.timestamp >= mint);
                if !exemplars.is_empty() {
                    push_encoded(crate::wal_encode::exemplars(&exemplars));
                }
            }
            WalRecord::Metadata(metadata) => {
                for entry in metadata {
                    if keep(entry.reference) {
                        latest.insert(entry.reference, (updates, entry));
                        updates += 1;
                    }
                }
            }
            // The previous checkpoint's copy was folded into the first record.
            WalRecord::MinValidTime(_) | WalRecord::MmapMarkers(_) | WalRecord::Unknown { .. } => {}
        }
        // Go's flushThreshold of 1 MiB; batching does not change the bytes.
        if buffered > 1024 * 1024 {
            writer.log(&records)?;
            records.clear();
            buffered = 0;
        }
    }
    writer.log(&records)?;
    let mut latest: Vec<_> = latest.into_values().collect();
    latest.sort_unstable_by_key(|(update, _)| *update);
    let metadata: Vec<_> = latest.into_iter().map(|(_, entry)| entry).collect();
    let records: Vec<_> = metadata
        .chunks(METADATA_BATCH)
        .map(crate::wal_encode::metadata)
        .collect();
    writer.log(&records)?;
    writer.close()
}

// Re-encode kept samples like Go: V1 histogram records split custom buckets
// into their own record, and custom-bucket records stay custom-bucket ones.
fn encode_samples(samples: &[WalSample], store_st: bool) -> Vec<Vec<u8>> {
    match samples.first().map(|sample| &sample.sample.value) {
        None => Vec::new(),
        Some(SampleValue::Float(_)) => vec![crate::wal_encode::floats(samples, store_st)],
        Some(_) => crate::wal_encode::histograms(samples, store_st),
    }
}

/// Remove `checkpoint.*.tmp` directories, like Go `DeleteTempCheckpoints`.
pub(crate) fn delete_temporary(wal: &Path) -> Result<()> {
    for entry in fs::read_dir(wal)? {
        let entry = entry?;
        let name = entry.file_name();
        let name = name.as_encoded_bytes();
        if name.starts_with(b"checkpoint.") && name.ends_with(b".tmp") {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}

/// Delete checkpoints with an index below `max`, like Go `DeleteCheckpoints`.
pub(crate) fn delete_before(wal: &Path, max: i64) -> Result<()> {
    for entry in fs::read_dir(wal)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(index) = name
            .to_str()
            .and_then(|name| name.strip_prefix("checkpoint."))
            .and_then(|index| index.parse::<i64>().ok())
        else {
            continue;
        };
        if index < max {
            fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}

/// Delete WAL/WBL segment files captured before releasing the writer lock,
/// like Go `WL.Truncate`.
pub(crate) fn remove_segments(paths: &[std::path::PathBuf]) -> Result<()> {
    for path in paths {
        fs::remove_file(path)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::WalSeries;
    use std::path::PathBuf;

    fn tempdir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("tsdb-rs-checkpoint-{}-{name}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    // Segments 0 to `count - 1`, each with one series record.
    fn wal(name: &str, count: i64) -> PathBuf {
        let dir = tempdir(name);
        for index in 0..count {
            let mut writer =
                WalWriter::create(&dir, index, DEFAULT_WAL_SEGMENT_SIZE, WalCompression::None)
                    .unwrap();
            let series = WalSeries {
                reference: index as u64 + 1,
                labels: vec![("i".to_owned(), index.to_string())],
            };
            writer.log(&[crate::wal_encode::series(&[series])]).unwrap();
            writer.close().unwrap();
        }
        dir
    }

    fn names(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    #[test]
    fn leftover_temporary_checkpoints_are_removed() -> Result<()> {
        // Go's DeleteTempCheckpoints: a crash can leave temporary checkpoints,
        // including one for the checkpoint about to be written, whose extra
        // segment would otherwise end up in the new checkpoint.
        let wal = wal("leftover", 3);
        for (dir, segment) in [
            ("checkpoint.00000001.tmp", "00000005"),
            ("checkpoint.00000007.tmp", "00000000"),
        ] {
            fs::create_dir_all(wal.join(dir))?;
            fs::write(wal.join(dir).join(segment), b"partial")?;
        }
        write(&wal, 0, 1, |_| true, 0, false, WalCompression::None)?;
        assert_eq!(
            names(&wal),
            ["00000000", "00000001", "00000002", "checkpoint.00000001"]
        );
        assert_eq!(names(&wal.join("checkpoint.00000001")), ["00000000"]);
        fs::remove_dir_all(&wal)?;
        Ok(())
    }

    #[test]
    fn a_retry_keeps_the_checkpoint_that_covers_its_segments() -> Result<()> {
        // A failed truncation left segments 0 and 1 next to their checkpoint,
        // and the retry checkpoints them again. Go removes the checkpoint
        // before renaming the new one; a rename failing after the removal
        // stands for a crash there.
        let wal = wal("retry", 3);
        write(&wal, 0, 1, |_| true, 100, false, WalCompression::None)?;
        let segment = wal.join("checkpoint.00000001").join("00000000");
        let before = fs::read(&segment)?;
        let temporary = wal.join("checkpoint.00000001.tmp");
        crate::compact::CRASH_POINT.with(|point| {
            *point.borrow_mut() = Some(Box::new(move |name: &str| {
                if name == "checkpoint written to its temporary directory" {
                    let _ = fs::remove_dir_all(&temporary);
                }
            }))
        });
        let result = write(&wal, 0, 1, |_| false, 200, false, WalCompression::None);
        crate::compact::CRASH_POINT.with(|point| *point.borrow_mut() = None);
        result?;
        assert_eq!(fs::read(&segment)?, before);
        assert_eq!(
            names(&wal),
            ["00000000", "00000001", "00000002", "checkpoint.00000001"]
        );
        fs::remove_dir_all(&wal)?;
        Ok(())
    }

    #[test]
    fn minimum_valid_time_never_decreases() -> Result<()> {
        // Go keeps the previous checkpoint's minimum valid time when it is
        // higher: the guard against a lower truncation time lives in memory,
        // and restarts reset it.
        let wal = wal("min-valid", 4);
        write(&wal, 0, 1, |_| true, 200, false, WalCompression::None)?;
        assert_eq!(crate::read_min_valid_time(&wal)?, Some(200));
        write(&wal, 2, 2, |_| true, 100, false, WalCompression::None)?;
        assert_eq!(crate::read_min_valid_time(&wal)?, Some(200));
        write(&wal, 3, 3, |_| true, 300, false, WalCompression::None)?;
        assert_eq!(crate::read_min_valid_time(&wal)?, Some(300));
        fs::remove_dir_all(&wal)?;
        Ok(())
    }

    #[test]
    fn checkpoint_cutoff_filters_samples_and_reuses_buffers_across_records() -> Result<()> {
        let wal = tempdir("cutoff-reuse");
        let mut writer =
            WalWriter::create(&wal, 0, DEFAULT_WAL_SEGMENT_SIZE, WalCompression::Snappy)?;
        let series = vec![
            WalSeries {
                reference: 1,
                labels: vec![("s".into(), "keep".into())],
            },
            WalSeries {
                reference: 2,
                labels: vec![("s".into(), "drop".into())],
            },
        ];
        let float_sample = |reference, timestamp, value| WalSample {
            reference,
            sample: crate::Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::Float(value),
            },
        };
        let hist_sample = |reference, timestamp| WalSample {
            reference,
            sample: crate::Sample {
                timestamp,
                start_timestamp: None,
                value: SampleValue::Histogram(Box::new(crate::Histogram {
                    count: 1,
                    zero_count: 1,
                    ..Default::default()
                })),
            },
        };
        writer.log(&[
            crate::wal_encode::series(&series),
            // All samples before mint: dropped by cutoff pushdown.
            crate::wal_encode::floats(&[float_sample(1, 50, 1.0), float_sample(1, 99, 2.0)], false),
            // Mixed pre-mint and at/after-mint samples.
            crate::wal_encode::floats(
                &[
                    float_sample(1, 90, 3.0),
                    float_sample(1, 100, 4.0),
                    float_sample(1, 150, 5.0),
                ],
                false,
            ),
            // Interleaved tombstone record and histogram sample record to exercise sample_buf reuse.
            crate::wal_encode::tombstones(&[
                crate::WalTombstone {
                    reference: 1,
                    min_time: 10,
                    max_time: 99,
                },
                crate::WalTombstone {
                    reference: 1,
                    min_time: 10,
                    max_time: 100,
                },
                crate::WalTombstone {
                    reference: 2,
                    min_time: 100,
                    max_time: 200,
                },
            ]),
        ])?;
        writer.log(&crate::wal_encode::histograms(
            &[hist_sample(1, 80), hist_sample(1, 120)],
            false,
        ))?;
        writer.close()?;

        write(&wal, 0, 0, |r| r == 1, 100, false, WalCompression::Snappy)?;
        let records: Vec<WalRecord> =
            WalReader::new(WalSegmentsReader::open(wal.join("checkpoint.00000000"))?)
                .map(|r| crate::decode_record(&r?))
                .collect::<Result<_>>()?;
        assert_eq!(records.len(), 5);
        assert_eq!(records[0], WalRecord::MinValidTime(100));
        assert_eq!(records[1], WalRecord::Series(vec![series[0].clone()]));
        assert_eq!(
            records[2],
            WalRecord::Samples(vec![float_sample(1, 100, 4.0), float_sample(1, 150, 5.0),])
        );
        assert_eq!(
            records[3],
            WalRecord::Tombstones(vec![crate::WalTombstone {
                reference: 1,
                min_time: 10,
                max_time: 100,
            }])
        );
        assert_eq!(records[4], WalRecord::Samples(vec![hist_sample(1, 120)]));
        fs::remove_dir_all(&wal)?;
        Ok(())
    }
}
