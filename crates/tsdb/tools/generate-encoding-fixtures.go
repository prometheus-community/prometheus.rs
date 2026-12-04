// generate-encoding-fixtures writes a deterministic block containing all six chunk encodings.
// Run it from the pinned Prometheus checkout documented in testdata/tsdb/ENCODINGS.md.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const pinnedCommit = "0e62286556b1cb798d0afdde11f11689b6cfcd7a"

type encodingSeries struct {
	labels labels.Labels
	chunks []chunks.Meta
}
type encodingExpected struct {
	Labels     map[string]string `json:"labels"`
	Chunks     int               `json:"chunks"`
	Encodings  []int             `json:"encodings"`
	RawSamples []map[string]any  `json:"raw_samples"`
	Samples    []map[string]any  `json:"samples"`
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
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
	check(err)
	check(os.WriteFile(path, append(b, '\n'), 0o644))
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

func intHistogram(i int, schema int32, gauge, reset, stale bool) *histogram.Histogram {
	n := int64(i + 1)
	h := &histogram.Histogram{
		Schema: schema, ZeroThreshold: 0.001, ZeroCount: uint64(n), Count: uint64(n * 13), Sum: float64(n) * 3.25,
		PositiveSpans: []histogram.Span{{Offset: -2, Length: 2}, {Offset: 2, Length: 1}}, NegativeSpans: []histogram.Span{{Offset: -1, Length: 2}},
		PositiveBuckets: []int64{n * 3, -n, n * 2}, NegativeBuckets: []int64{n, n},
	}
	if schema == histogram.CustomBucketsSchema {
		h.ZeroThreshold = 0
		h.ZeroCount = 0
		h.NegativeSpans = nil
		h.NegativeBuckets = nil
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 3}}
		h.PositiveBuckets = []int64{n, n, n}
		h.CustomValues = []float64{-1, 0.5, 2.75}
		h.Count = uint64(n * 6)
	}
	if gauge {
		h.CounterResetHint = histogram.GaugeType
	}
	if reset && i == 0 {
		h.CounterResetHint = histogram.CounterReset
	}
	if stale {
		return &histogram.Histogram{Sum: math.Float64frombits(0x7ff0000000000002), CounterResetHint: h.CounterResetHint}
	}
	check(h.Validate())
	return h
}

func floatHistogram(i int, schema int32, gauge, reset, stale bool) *histogram.FloatHistogram {
	h := intHistogram(i, schema, gauge, reset, false).ToFloat(nil)
	h.Count += 0.5
	h.PositiveBuckets[0] += 0.25
	h.PositiveBuckets[1] += 0.25
	if stale {
		return &histogram.FloatHistogram{Sum: math.Float64frombits(0x7ff0000000000002), CounterResetHint: h.CounterResetHint}
	}
	check(h.Validate())
	return h
}

func encodedChunk(encoding chunkenc.Encoding, start int64, n int, mode string, schema int32, gauge, reset, stale bool, custom ...float64) chunks.Meta {
	chunk, err := chunkenc.NewEmptyChunk(encoding)
	check(err)
	app, err := chunk.Appender()
	check(err)
	for i := 0; i < n; i++ {
		t := start + int64(i*100)
		st := int64(0)
		switch mode {
		case "initial":
			st = start - 100
		case "changed":
			if i > 0 {
				st = t - 50
			}
		case "late":
			if i >= 129 {
				st = t - 50
			}
		case "known_unknown":
			if i < 64 || i >= 129 {
				st = start - 100
			}
		}
		var next chunkenc.Chunk
		var recoded bool
		switch encoding {
		case chunkenc.EncXOR, chunkenc.EncXOR2:
			values := []uint64{math.Float64bits(1), 0x8000000000000000, 0x7ff8000000001234, 0x7ff0000000000002, 0x7ff0000000000000, 0xfff0000000000000, 1}
			app.Append(st, t, math.Float64frombits(values[i%len(values)]))
		case chunkenc.EncHistogram, chunkenc.EncHistogramST:
			h := intHistogram(i, schema, gauge, reset, stale && i == n-1)
			if len(custom) != 0 {
				h.CustomValues = custom
			}
			next, recoded, app, err = app.AppendHistogram(nil, st, t, h, false)
		case chunkenc.EncFloatHistogram, chunkenc.EncFloatHistogramST:
			h := floatHistogram(i, schema, gauge, reset, stale && i == n-1)
			if len(custom) != 0 {
				h.CustomValues = custom
			}
			next, recoded, app, err = app.AppendFloatHistogram(nil, st, t, h, false)
		}
		check(err)
		if next != nil {
			if !recoded {
				panic("unexpected chunk split")
			}
			chunk = next
		}
	}
	if chunk.NumSamples() != n {
		panic("incorrect encoded sample count")
	}
	return chunks.Meta{Chunk: chunk, MinTime: start, MaxTime: start + int64((n-1)*100)}
}

func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-encoding-fixtures.go OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	check(err)
	if strings.TrimSpace(string(head)) != pinnedCommit {
		panic("run from the documented pinned Prometheus checkout")
	}
	dir := os.Args[1]
	check(os.MkdirAll(filepath.Dir(dir), 0o755))
	check(os.Mkdir(dir, 0o755))
	mixed := encodingSeries{labels: labels.FromStrings("__name__", "mixed_encodings", "city", "Zürich", "zone", "東京")}
	for i, encoding := range []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2, chunkenc.EncHistogram, chunkenc.EncFloatHistogram, chunkenc.EncHistogramST, chunkenc.EncFloatHistogramST} {
		mixed.chunks = append(mixed.chunks, encodedChunk(encoding, int64(i*1000)-1000, 4, "changed", 2, false, i == 2, i >= 2))
	}
	mixed.chunks = append(mixed.chunks,
		encodedChunk(chunkenc.EncHistogram, 5000, 3, "absent", histogram.CustomBucketsSchema, true, false, false),
		encodedChunk(chunkenc.EncFloatHistogram, 6000, 3, "absent", histogram.CustomBucketsSchema, true, false, false),
		encodedChunk(chunkenc.EncHistogramST, 7000, 3, "initial", -4, false, true, false),
		encodedChunk(chunkenc.EncFloatHistogramST, 8000, 3, "initial", 8, true, false, false),
		encodedChunk(chunkenc.EncHistogramST, 9000, 3, "changed", histogram.CustomBucketsSchema, true, false, false, -2, 1, 4),
		encodedChunk(chunkenc.EncFloatHistogramST, 10000, 3, "changed", histogram.CustomBucketsSchema, true, false, false, -3, 1.5, 5),
	)
	input := []encodingSeries{mixed}
	for _, encoding := range []chunkenc.Encoding{chunkenc.EncXOR2, chunkenc.EncHistogramST, chunkenc.EncFloatHistogramST} {
		for _, mode := range []string{"absent", "initial", "late", "known_unknown"} {
			input = append(input, encodingSeries{
				labels: labels.FromStrings("__name__", "long_start_timestamps", "encoding", fmt.Sprint(int(encoding)), "mode", mode),
				chunks: []chunks.Meta{encodedChunk(encoding, 10000, 130, mode, 1, false, false, false)},
			})
		}
	}
	slices.SortFunc(input, func(a, b encodingSeries) int { return labels.Compare(a.labels, b.labels) })
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"), chunks.WithSegmentSize(1024))
	check(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	check(err)
	symbolSet := map[string]struct{}{}
	for _, s := range input {
		s.labels.Range(func(l labels.Label) { symbolSet[l.Name] = struct{}{}; symbolSet[l.Value] = struct{}{} })
	}
	symbols := make([]string, 0, len(symbolSet))
	for s := range symbolSet {
		symbols = append(symbols, s)
	}
	slices.Sort(symbols)
	for _, s := range symbols {
		check(iw.AddSymbol(s))
	}
	numSamples, numChunks := 0, 0
	for i, s := range input {
		// Write individually so small segment limits apply across a mixed series.
		for j := range s.chunks {
			check(cw.WriteChunks(s.chunks[j : j+1]...))
			numSamples += s.chunks[j].Chunk.NumSamples()
			numChunks++
		}
		check(iw.AddSeries(storage.SeriesRef(i), s.labels, s.chunks...))
	}
	check(iw.Close())
	check(cw.Close())
	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	check(err)
	defer ir.Close()
	cr, err := chunks.NewDirReader(filepath.Join(dir, "chunks"), nil)
	check(err)
	defer cr.Close()
	name, val := index.AllPostingsKey()
	postings, err := ir.Postings(context.Background(), name, val)
	check(err)
	stones := tombstones.NewMemTombstones()
	builder := labels.NewScratchBuilder(0)
	// Resolve actual disk series references before persisting deletions.
	for postings.Next() {
		var metas []chunks.Meta
		check(ir.Series(postings.At(), &builder, &metas))
		if builder.Labels().Get("__name__") == "mixed_encodings" {
			stones.AddInterval(postings.At(), tombstones.Interval{Mint: -900, Maxt: -900}, tombstones.Interval{Mint: 1100, Maxt: 1100}, tombstones.Interval{Mint: 3100, Maxt: 3100}, tombstones.Interval{Mint: 4100, Maxt: 4100})
		}
	}
	check(postings.Err())
	_, err = tombstones.WriteFile(slog.Default(), dir, stones)
	check(err)
	persisted, _, err := tombstones.ReadTombstones(dir)
	check(err)
	defer persisted.Close()
	postings, err = ir.Postings(context.Background(), name, val)
	check(err)
	expected := make([]encodingExpected, 0, len(input))
	for postings.Next() {
		var metas []chunks.Meta
		check(ir.Series(postings.At(), &builder, &metas))
		e := encodingExpected{Labels: map[string]string{}, Chunks: len(metas), Encodings: []int{}, RawSamples: []map[string]any{}, Samples: []map[string]any{}}
		builder.Labels().Range(func(l labels.Label) { e.Labels[l.Name] = l.Value })
		intervals, err := persisted.Get(postings.At())
		check(err)
		for _, meta := range metas {
			chunk, iterable, err := cr.ChunkOrIterable(meta)
			check(err)
			if iterable != nil {
				panic("unexpected iterable")
			}
			e.Encodings = append(e.Encodings, int(chunk.Encoding()))
			it := chunk.Iterator(nil)
			for kind := it.Next(); kind != chunkenc.ValNone; kind = it.Next() {
				p := readPoint(it, kind)
				e.RawSamples = append(e.RawSamples, p)
				deleted := false
				for _, iv := range intervals {
					deleted = deleted || (iv.Mint <= it.AtT() && it.AtT() <= iv.Maxt)
				}
				if !deleted {
					e.Samples = append(e.Samples, p)
				}
			}
			check(it.Err())
		}
		expected = append(expected, e)
	}
	check(postings.Err())
	writeEncodingJSON(filepath.Join(dir, "expected.json"), map[string]any{"series": expected})
	writeEncodingJSON(filepath.Join(dir, "meta.json"), map[string]any{
		"ulid": "00000000000000000000000002", "version": 1, "minTime": -1000, "maxTime": 22901,
		"stats":      map[string]int{"numSamples": numSamples, "numSeries": len(input), "numChunks": numChunks, "numTombstones": int(stones.Total())},
		"compaction": map[string]any{"level": 1, "sources": []string{"00000000000000000000000002"}},
	})
	fmt.Printf("Wrote %d series, %d chunks and %d samples to %s\n", len(input), numChunks, numSamples, dir)
}
