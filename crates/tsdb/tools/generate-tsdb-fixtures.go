// generate-tsdb-fixtures creates full directories and queries reopened copies with Go TSDB.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
// go run /path/to/prometheus.rs/crates/tsdb/tools/generate-tsdb-fixtures.go OUTPUT_DIRECTORY.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func floatBits(v []float64) []string {
	out := make([]string, 0, len(v))
	for _, x := range v {
		out = append(out, bits(x))
	}
	return out
}
func spans(v []histogram.Span) []map[string]any {
	out := make([]map[string]any, 0, len(v))
	for _, x := range v {
		out = append(out, map[string]any{"offset": x.Offset, "length": x.Length})
	}
	return out
}
func writeEncodingJSON(path string, value any) {
	b, err := json.MarshalIndent(value, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0o644))
}

func histogramFields(hint histogram.CounterResetHint, schema int32, threshold, sum float64, positive, negative []histogram.Span, custom []float64) map[string]any {
	return map[string]any{
		"counter_reset_hint": int(hint), "schema": schema, "zero_threshold_bits": bits(threshold), "sum_bits": bits(sum),
		"positive_spans": spans(positive), "negative_spans": spans(negative), "custom_values_bits": floatBits(custom),
	}
}

func readPoint(it chunkenc.Iterator, kind chunkenc.ValueType) map[string]any {
	p := map[string]any{"timestamp": it.AtT(), "start_timestamp": nil}
	if st := it.AtST(); st != 0 {
		p["start_timestamp"] = st
	}
	switch kind {
	case chunkenc.ValFloat:
		_, v := it.At()
		p["kind"] = "float"
		p["value_bits"] = bits(v)
	case chunkenc.ValHistogram:
		_, h := it.AtHistogram(nil)
		v := histogramFields(h.CounterResetHint, h.Schema, h.ZeroThreshold, h.Sum, h.PositiveSpans, h.NegativeSpans, h.CustomValues)
		v["count"] = h.Count
		v["zero_count"] = h.ZeroCount
		v["positive_buckets"] = append([]int64{}, h.PositiveBuckets...)
		v["negative_buckets"] = append([]int64{}, h.NegativeBuckets...)
		p["kind"] = "histogram"
		p["histogram"] = v
	case chunkenc.ValFloatHistogram:
		_, h := it.AtFloatHistogram(nil)
		v := histogramFields(h.CounterResetHint, h.Schema, h.ZeroThreshold, h.Sum, h.PositiveSpans, h.NegativeSpans, h.CustomValues)
		v["count_bits"] = bits(h.Count)
		v["zero_count_bits"] = bits(h.ZeroCount)
		v["positive_buckets_bits"] = floatBits(h.PositiveBuckets)
		v["negative_buckets_bits"] = floatBits(h.NegativeBuckets)
		p["kind"] = "float_histogram"
		p["histogram"] = v
	default:
		panic("unexpected sample kind")
	}
	return p
}

func options(modern bool) *tsdb.Options {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.SamplesPerChunk = 4
	opts.HeadChunksWriteQueueSize = 0
	opts.WALReplayConcurrency = 1
	opts.OutOfOrderTimeWindow = 100000
	opts.OutOfOrderCapMax = 2
	if modern {
		opts.FloatChunkEncoding = chunkenc.EncXOR2
		opts.EnableSTStorage = true
		opts.EnableHistogramSTEncoding = true
	}
	return opts
}
func appendBatch(db *tsdb.DB, modern bool, offset, count int) {
	app := db.AppenderV2(context.Background())
	for i := 0; i < count; i++ {
		t := int64(offset + i*10)
		st := int64(0)
		if modern {
			st = t - 50
		}
		for _, kind := range []string{"scalar", "integer", "float_histogram", "custom_integer", "custom_float"} {
			ls := labels.FromStrings("__name__", kind, "region", "東京")
			n := uint64(i + 1)
			schema := int32(2 + i/10)
			custom := []float64(nil)
			if strings.HasPrefix(kind, "custom") {
				schema = -53
				custom = []float64{-1, 0.5 + float64(i/10)}
			}
			h := &histogram.Histogram{CounterResetHint: histogram.GaugeType, Schema: schema, Count: n, Sum: float64(n) * 1.25, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(n)}, CustomValues: custom}
			var fh *histogram.FloatHistogram
			v := float64(t) / 10
			switch kind {
			case "scalar":
				h = nil
			case "float_histogram", "custom_float":
				fh = h.ToFloat(nil)
				fh.Count += 0.5
				fh.PositiveBuckets[0] += 0.5
				fh.Sum += 0.125
				h = nil
			}
			_, err := app.Append(0, ls, st, t, v, h, fh, storage.AppendV2Options{})
			must(err)
		}
	}
	must(app.Commit())
}
func database(root string, modern bool) {
	db, err := tsdb.Open(root, logger, nil, options(modern), nil)
	must(err)
	db.DisableCompactions()
	appendBatch(db, modern, 100, 4)
	must(db.CompactHead(tsdb.NewRangeHead(db.Head(), 100, 139)))
	appendBatch(db, modern, 200, 30)
	for _, t := range []int64{205, 215, 225, 235, 245} {
		appendBatch(db, modern, int(t), 1)
	}
	must(db.Delete(context.Background(), 220, 230, labels.MustNewMatcher(labels.MatchEqual, "__name__", "scalar")))
	must(db.Close())
	normalizeBlockIDs(root)
	oracle(root, modern)
}
func counterDatabase(root string) {
	db, err := tsdb.Open(root, logger, nil, options(true), nil)
	must(err)
	db.DisableCompactions()
	app := db.AppenderV2(context.Background())
	for _, scenario := range []string{"unknown", "not_reset", "reset"} {
		for _, floating := range []bool{false, true} {
			metric := "counter_integer"
			if floating {
				metric = "counter_float"
			}
			for i := 0; i < 5; i++ {
				n := uint64(10 + i)
				hint := histogram.UnknownCounterReset
				if scenario == "not_reset" {
					hint = histogram.NotCounterReset
				}
				if scenario == "reset" {
					if i == 0 || i == 3 {
						hint = histogram.CounterReset
					}
					if i >= 3 {
						n = uint64(i + 2)
					}
				}
				h := &histogram.Histogram{CounterResetHint: hint, Schema: 2, Count: n, Sum: float64(n), PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(n)}}
				var fh *histogram.FloatHistogram
				if floating {
					fh = h.ToFloat(nil)
					fh.Count += 0.5
					fh.PositiveBuckets[0] += 0.5
					h = nil
				}
				_, err := app.Append(0, labels.FromStrings("__name__", metric, "scenario", scenario), 50, int64(100+i*10), 0, h, fh, storage.AppendV2Options{})
				must(err)
			}
		}
	}
	must(app.Commit())
	must(db.Close())
	oracle(root, true)
}
func normalizeBlockIDs(root string) {
	entries, err := os.ReadDir(root)
	must(err)
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != 26 {
			continue
		}
		old := entry.Name()
		id := "00000000000000000000000001"
		data, err := os.ReadFile(filepath.Join(root, old, "meta.json"))
		must(err)
		var meta map[string]any
		must(json.Unmarshal(data, &meta))
		meta["ulid"] = id
		if compaction, ok := meta["compaction"].(map[string]any); ok {
			compaction["sources"] = []string{id}
		}
		writeEncodingJSON(filepath.Join(root, old, "meta.json"), meta)
		must(os.Rename(filepath.Join(root, old), filepath.Join(root, id)))
	}
}
func copyDir(from, to string) {
	must(filepath.WalkDir(from, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		dest := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dest, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0644)
	}))
}
func oracle(root string, modern bool) {
	temp, err := os.MkdirTemp("", "tsdb-rs-oracle-")
	must(err)
	defer os.RemoveAll(temp)
	copyDir(root, temp)
	db, err := tsdb.Open(temp, logger, nil, options(modern), nil)
	must(err)
	db.DisableCompactions()
	q, err := db.Querier(math.MinInt64, math.MaxInt64)
	must(err)
	selected := q.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*"))
	series := []map[string]any{}
	for selected.Next() {
		s := selected.At()
		ls := map[string]string{}
		s.Labels().Range(func(l labels.Label) { ls[l.Name] = l.Value })
		points := []map[string]any{}
		it := s.Iterator(nil)
		for kind := it.Next(); kind != chunkenc.ValNone; kind = it.Next() {
			points = append(points, readPoint(it, kind))
		}
		must(it.Err())
		series = append(series, map[string]any{"labels": ls, "samples": points})
	}
	must(selected.Err())
	must(q.Close())
	must(db.Close())
	writeEncodingJSON(filepath.Join(root, "expected.json"), map[string]any{"series": series})
}
func checkpoint(root string) {
	enc := record.Encoder{EnableSTStorage: true}
	ls := labels.FromStrings("__name__", "aliased", "region", "東京")
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	must(wal.Log([]byte{1, 0}))
	_, err = wal.NextSegment()
	must(err)
	must(wal.Log([]byte{2, 0}))
	_, err = wal.NextSegment()
	must(err)
	must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: 130, ST: 10, V: 13}, {Ref: 2, T: 140, ST: 20, V: 14}, {Ref: 1, T: 150, ST: 30, V: 15}}, nil)))
	must(wal.Log(enc.Tombstones([]tombstones.Stone{{Ref: 2, Intervals: tombstones.Intervals{{Mint: 125, Maxt: 135}}}}, nil)))
	must(wal.Log([]byte{255, 1, 2, 3}))
	must(wal.Close())
	old, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal", "checkpoint.00000000"), 32768, compression.None)
	must(err)
	must(old.Log([]byte{1, 0}))
	must(old.Close())
	current, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal", "checkpoint.00000001"), 32768, compression.None)
	must(err)
	must(current.Log(enc.MinValidTime(115, nil), enc.Series([]record.RefSeries{{Ref: 1, Labels: ls}, {Ref: 2, Labels: ls}}, nil), enc.Samples([]record.RefSample{{Ref: 1, T: 100, ST: 10, V: 10}, {Ref: 2, T: 110, ST: 10, V: 11}, {Ref: 1, T: 120, ST: 10, V: 12}}, nil)))
	must(current.Close())
	oracle(root, true)
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: generate-tsdb-fixtures OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	database(filepath.Join(root, "legacy"), false)
	database(filepath.Join(root, "st"), true)
	checkpoint(filepath.Join(root, "checkpoint"))
	counterDatabase(filepath.Join(root, "counter-hints"))
	semanticDatabase(filepath.Join(root, "semantic"))
}

// semanticDatabase exercises predecessor changes and scalar stale WAL records.
func semanticDatabase(root string) {
	must(os.MkdirAll(root, 0755))
	enc := record.Encoder{EnableSTStorage: true}
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(root, "wbl"), 32768, compression.None)
	must(err)
	for i := 0; i < 4; i++ {
		ref := chunks.HeadSeriesRef(i + 1)
		floating, gauge := i&1 != 0, i&2 != 0
		must(wal.Log(enc.Series([]record.RefSeries{{Ref: ref, Labels: labels.FromStrings("__name__", fmt.Sprintf("semantic_%d", i))}}, nil)))
		write := func(w *wlog.WL, t int64, n uint64) {
			hint := histogram.NotCounterReset
			if gauge {
				hint = histogram.GaugeType
			}
			h := &histogram.Histogram{CounterResetHint: hint, Schema: 0, Count: n, Sum: float64(n), PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(n)}}
			var data []byte
			if floating {
				data, _ = enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: ref, T: t, ST: 50, FH: h.ToFloat(nil)}}, nil)
			} else {
				data, _ = enc.HistogramSamples([]record.RefHistogramSample{{Ref: ref, T: t, ST: 50, H: h}}, nil)
			}
			must(w.Log(data))
		}
		write(wal, 100, 10)
		write(wal, 300, 20)
		write(wal, 310, 21)
		must(wal.Log(enc.Samples([]record.RefSample{{Ref: ref, T: 400, ST: 50, V: math.Float64frombits(0x7ff0000000000002)}, {Ref: ref, T: 410, ST: 50, V: math.Float64frombits(0x7ff0000000000002)}, {Ref: ref, T: 420, V: 42}, {Ref: ref, T: 430, V: math.Float64frombits(0x7ff0000000000002)}}, nil)))
		write(wbl, 200, 100)
	}
	must(wal.Close())
	must(wbl.Close())
	oracle(root, true)
}
