// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Peak memory test for a merge into a 2h file (480 samples per row).
//!
//! Counting live heap bytes needs a `GlobalAlloc` implementation, which is `unsafe` and so
//! forbidden in this workspace. This test runs the merge alone in a child process and reads the
//! peak memory the OS recorded for it, which also covers `libzstd`: the memory footprint on macOS,
//! and resident memory without file-backed pages on Linux. Neither counts the code of the
//! test binary, but Linux still counts its private data pages.

#![cfg(any(target_os = "linux", target_os = "macos"))]

use std::path::{Path, PathBuf};
use std::process::Command;

use prometheus_schema::{ChunkBatchBuilder, Sample, SchemaConfig, hot_variant_schema};
use prometheus_vortex::{
    CompressionPreset, default_session, merge_overlapping_files_to_bytes, write_vortex_file,
};

const TEST_NAME: &str = "two_hour_merge_peak_memory_is_bounded";
/// Set for the child process to the directory that holds the input files.
const CHILD_DIR_ENV: &str = "PROM_VORTEX_PEAK_MEMORY_DIR";

const NUM_SERIES: usize = 8_192;
const NUM_FILES: usize = 4;
const SAMPLES_PER_FILE: usize = 120;

/// The merge holds the decoded inputs and the merged batch, 63 MB of samples each, plus the row
/// blocks being compressed. On macOS it peaked at about 180 MB with 2,048-row blocks and 275 MB
/// with one 8,192-row block. The limit has not been checked on Linux yet.
const MAX_PEAK_BYTES: u64 = 235_000_000;

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn runtime() -> tokio::runtime::Runtime {
    // One thread compresses one block at a time, so the peak does not depend on the CPU count.
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn input_paths(dir: &Path) -> Vec<PathBuf> {
    (0..NUM_FILES)
        .map(|file| dir.join(format!("input-{file}.vortex")))
        .collect()
}

fn write_inputs(dir: &Path) {
    let session = default_session();
    let rt = runtime();
    for (file, path) in input_paths(dir).iter().enumerate() {
        let mut builder = ChunkBatchBuilder::new(SchemaConfig::default());
        for series in 0..NUM_SERIES {
            let name = format!("app_metric_{:03}_total", series / 100);
            let pod = format!("api-server-{series:05}");
            let samples = (0..SAMPLES_PER_FILE).map(|i| {
                let i = file * SAMPLES_PER_FILE + i;
                // Uneven increments, so the values do not compress to almost nothing.
                let value = series * 1_000 + i * 7 + (series ^ i.wrapping_mul(2_654_435_761)) % 97;
                Sample::new(1_760_000_000_000 + i as i64 * 15_000, value as f64)
            });
            builder
                .push_series(&name, [("job", "api"), ("pod", pod.as_str())], samples)
                .unwrap();
        }
        let built = builder.finish().unwrap();
        rt.block_on(write_vortex_file(
            &session,
            path,
            &built,
            CompressionPreset::Compact,
        ))
        .unwrap();
    }
}

fn merge_inputs(dir: &Path) {
    let schema = hot_variant_schema(&SchemaConfig::default());
    let (_, meta) = runtime()
        .block_on(merge_overlapping_files_to_bytes(
            &default_session(),
            &input_paths(dir),
            schema.as_ref(),
            None,
            CompressionPreset::Compact,
        ))
        .unwrap();
    assert_eq!(meta.row_count, NUM_SERIES as u64);
    assert_eq!(
        meta.sample_count,
        (NUM_SERIES * NUM_FILES * SAMPLES_PER_FILE) as u64
    );
}

/// Runs the merge in a child process and returns its peak memory in bytes.
fn child_peak_bytes(dir: &Path) -> u64 {
    let exe = std::env::current_exe().unwrap();
    let mut command = if cfg!(target_os = "macos") {
        let mut time = Command::new("/usr/bin/time");
        time.arg("-l").arg(exe);
        time
    } else {
        Command::new(exe)
    };
    let output = command
        .args(["--exact", TEST_NAME, "--nocapture"])
        .env(CHILD_DIR_ENV, dir)
        // glibc raises this threshold as large blocks are freed, and then keeps such blocks
        // resident. A fixed value returns them to the OS, so resident memory follows live memory.
        .env("MALLOC_MMAP_THRESHOLD_", "131072")
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(output.status.success(), "child merge failed:\n{text}");

    let field = |name: &str| -> u64 {
        text.lines()
            .find_map(|line| {
                if cfg!(target_os = "macos") {
                    // `   123456  peak memory footprint`
                    line.trim().strip_suffix(name)?.trim().parse().ok()
                } else {
                    // `VmHWM:     1234 kB`
                    let kib = line.strip_prefix(name)?.trim().strip_suffix("kB")?;
                    Some(kib.trim().parse::<u64>().ok()? * 1024)
                }
            })
            .unwrap_or_else(|| panic!("no `{name}` in the child output:\n{text}"))
    };
    if cfg!(target_os = "macos") {
        field("peak memory footprint")
    } else {
        // `VmHWM` also counts the touched pages of the binary, tens of MB in a debug build.
        field("VmHWM:") - field("RssFile:")
    }
}

#[test]
fn two_hour_merge_peak_memory_is_bounded() {
    if let Some(dir) = std::env::var_os(CHILD_DIR_ENV) {
        merge_inputs(Path::new(&dir));
        if cfg!(target_os = "linux") {
            print!("{}", std::fs::read_to_string("/proc/self/status").unwrap());
        }
        return;
    }

    let dir = TempDir(std::env::temp_dir().join(format!(
        "prometheus_vortex_peak_memory_{}",
        std::process::id()
    )));
    std::fs::create_dir_all(&dir.0).unwrap();
    write_inputs(&dir.0);

    let peak = child_peak_bytes(&dir.0);
    println!("peak memory of the merge: {peak} bytes");
    assert!(
        peak < MAX_PEAK_BYTES,
        "2h merge peaked at {peak} bytes, limit is {MAX_PEAK_BYTES}"
    );
}
