// Export head statistics, cardinality, time bounds and DB start times.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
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
			return os.MkdirAll(dest, 0o755)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0o644)
	}))
}

type stat struct {
	Name  string `json:"name"`
	Count uint64 `json:"count"`
}

type statsCase struct {
	Label         string `json:"label"`
	Limit         int    `json:"limit"`
	Metrics       []stat `json:"metrics"`
	Labels        []stat `json:"labels"`
	Memory        []stat `json:"memory"`
	Pairs         []stat `json:"pairs"`
	NumLabelPairs int    `json:"num_label_pairs"`
	// Ambiguous counts lists whose limit splits a group of equal counts.
	Ambiguous int `json:"ambiguous"`
}

type block struct {
	ULID            string `json:"ulid"`
	SymbolTableSize uint64 `json:"symbol_table_size"`
}

type config struct {
	Input      string      `json:"input"`
	ReadOnly   bool        `json:"read_only"`
	ST         bool        `json:"st"`
	Range      int64       `json:"range"`
	Target     int         `json:"target"`
	Encoding   uint8       `json:"encoding"`
	Cap        int64       `json:"cap"`
	NumSeries  uint64      `json:"num_series"`
	MinTime    int64       `json:"min_time"`
	MaxTime    int64       `json:"max_time"`
	MinOOOTime int64       `json:"min_ooo_time"`
	MaxOOOTime int64       `json:"max_ooo_time"`
	MetaULID   string      `json:"meta_ulid"`
	Stale      uint64      `json:"stale"`
	Histograms uint64      `json:"histograms"`
	Buckets    uint64      `json:"buckets"`
	Tombstones uint64      `json:"tombstones"`
	StartTime  *int64      `json:"start_time"`
	Blocks     []block     `json:"blocks"`
	Stats      []statsCase `json:"stats"`
}

var (
	statLabels = []string{"__name__", "job", "instance", "", "absent"}
	statLimits = []int{0, 1, 2, 3, 5, 10, 10000}
)

// The full limit exceeds every fixture's distinct label pairs.
const fullLimit = 100000

// canonical validates one Go result against the complete list and returns the
// deterministic choice: count descending, then name ascending.
func canonical(full, got []index.Stat, limit int) ([]stat, int) {
	all := make([]stat, 0, len(full))
	counts := map[string]uint64{}
	for _, s := range full {
		if _, ok := counts[s.Name]; ok {
			panic("duplicate full stat " + s.Name)
		}
		counts[s.Name] = s.Count
		all = append(all, stat{strings.Clone(s.Name), s.Count})
	}
	if len(all) >= fullLimit {
		panic("full limit too small")
	}
	slices.SortFunc(all, func(a, b stat) int {
		if c := cmp.Compare(b.Count, a.Count); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	want := all[:min(limit, len(all))]
	if len(got) != len(want) {
		panic(fmt.Sprintf("length %d, want %d", len(got), len(want)))
	}
	seen := map[string]bool{}
	for i, s := range got {
		if s.Count != want[i].Count {
			panic(fmt.Sprintf("count %d at %d, want %d", s.Count, i, want[i].Count))
		}
		if c, ok := counts[s.Name]; !ok || c != s.Count || seen[s.Name] {
			panic("inconsistent stat " + s.Name)
		}
		seen[s.Name] = true
	}
	ambiguous := 0
	if limit > 0 && limit < len(all) && all[limit-1].Count == all[limit].Count {
		ambiguous = 1
	}
	return slices.Clone(want), ambiguous
}

func collect(h *tsdb.Head, label string, limit int) statsCase {
	out := statsCase{Label: label, Limit: limit}
	// Alternating cache keys forces fresh map iterations in every call.
	for range 3 {
		full := h.PostingsCardinalityStats(label, fullLimit)
		s := h.Stats(label, limit)
		if s.NumSeries != h.NumSeries() || s.MinTime != h.MinTime() || s.MaxTime != h.MaxTime() {
			panic("inconsistent head stats")
		}
		got := s.IndexPostingStats
		if got.NumLabelPairs != full.NumLabelPairs {
			panic("label pair count")
		}
		var a, b, c, d int
		out.Metrics, a = canonical(full.CardinalityMetricsStats, got.CardinalityMetricsStats, limit)
		out.Labels, b = canonical(full.CardinalityLabelStats, got.CardinalityLabelStats, limit)
		out.Memory, c = canonical(full.LabelValueStats, got.LabelValueStats, limit)
		out.Pairs, d = canonical(full.LabelValuePairsStats, got.LabelValuePairsStats, limit)
		out.Ambiguous = a + b + c + d
		out.NumLabelPairs = got.NumLabelPairs
	}
	return out
}

func describe(c config, h *tsdb.Head) config {
	c.NumSeries = h.NumSeries()
	c.MinTime, c.MaxTime = h.MinTime(), h.MaxTime()
	c.MinOOOTime, c.MaxOOOTime = h.MinOOOTime(), h.MaxOOOTime()
	meta := h.Meta()
	if meta.MinTime != c.MinTime || meta.MaxTime != c.MaxTime || meta.Stats.NumSeries != c.NumSeries {
		panic("inconsistent head meta")
	}
	c.MetaULID = meta.ULID.String()
	c.Stale = h.NumStaleSeries()
	c.Histograms = h.NumNativeHistogramSeries()
	c.Buckets = h.NumNativeHistogramBuckets()
	tr, err := h.Tombstones()
	must(err)
	c.Tombstones = tr.Total()
	c.Stats = []statsCase{}
	for _, label := range statLabels {
		for _, limit := range statLimits {
			c.Stats = append(c.Stats, collect(h, label, limit))
		}
	}
	return c
}

func runDB(dir string, c config) config {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.SamplesPerChunk = c.Target
	opts.MinBlockDuration = c.Range
	opts.MaxBlockDuration = c.Range
	opts.FloatChunkEncoding = chunkenc.Encoding(c.Encoding)
	opts.EnableSTStorage = c.Encoding == 4 || c.ST
	opts.EnableHistogramSTEncoding = c.ST
	opts.OutOfOrderCapMax = c.Cap
	opts.OutOfOrderTimeWindow = 100000
	opts.EnableSharding = true
	db, err := tsdb.Open(dir, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, opts, nil)
	must(err)
	db.DisableCompactions()
	defer db.Close()
	c = describe(c, db.Head())
	start, err := db.StartTime()
	must(err)
	c.StartTime = &start
	c.Blocks = []block{}
	for _, b := range db.Blocks() {
		c.Blocks = append(c.Blocks, block{b.Meta().ULID.String(), b.GetSymbolTableSize()})
	}
	return c
}

// runReadOnly mirrors the head DBReadOnly.loadDataAsQueryable builds for a
// query whose end reaches the last block's maximum time.
func runReadOnly(dir string, c config) config {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ro, err := tsdb.OpenDBReadOnly(dir, "", logger)
	must(err)
	defer ro.Close()
	readers, err := ro.Blocks()
	must(err)
	maxBlockTime := int64(math.MinInt64)
	c.Blocks = []block{}
	for _, r := range readers {
		b := r.(*tsdb.Block)
		c.Blocks = append(c.Blocks, block{b.Meta().ULID.String(), b.GetSymbolTableSize()})
		maxBlockTime = b.Meta().MaxTime
	}
	w, err := wlog.Open(logger, filepath.Join(dir, "wal"))
	must(err)
	var wbl *wlog.WL
	if _, err := os.Stat(filepath.Join(dir, wlog.WblDirName)); !os.IsNotExist(err) {
		wbl, err = wlog.Open(logger, filepath.Join(dir, wlog.WblDirName))
		must(err)
	}
	opts := tsdb.DefaultHeadOptions()
	opts.ChunkDirRoot = dir
	h, err := tsdb.NewHead(nil, logger, w, wbl, opts, tsdb.NewHeadStats())
	must(err)
	must(h.Init(maxBlockTime))
	c = describe(c, h)
	return c
}

func series(ref uint64, kv ...string) record.RefSeries {
	return record.RefSeries{Ref: chunks.HeadSeriesRef(ref), Labels: labels.FromStrings(kv...)}
}

func writer(dir string) *wlog.WL {
	w, err := wlog.NewSize(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, dir, 32768, compression.None)
	must(err)
	return w
}

// cardinality writes many series with equal-count groups, long labels,
// Unicode and indexed empty values to exercise top-N selection and sizes.
func cardinality(root string) {
	w := writer(filepath.Join(root, "wal"))
	enc := record.Encoder{}
	defs := []record.RefSeries{}
	samples := []record.RefSample{}
	ref := uint64(0)
	add := func(kv ...string) {
		ref++
		defs = append(defs, series(ref, kv...))
		samples = append(samples, record.RefSample{Ref: chunks.HeadSeriesRef(ref), T: int64(1000 + ref), V: float64(ref)})
	}
	groups := []struct {
		name  string
		count int
	}{{"alpha", 6}, {"beta", 6}, {"gamma", 6}, {"delta", 4}, {"epsilon", 4}, {"zeta", 2}, {"eta", 2}, {"theta", 2}, {"iota", 3}}
	for _, g := range groups {
		for i := range g.count {
			add("__name__", g.name, "job", fmt.Sprintf("job%d", i%3), "instance", fmt.Sprintf("host-%03d", ref+1))
		}
	}
	for i := range 20 {
		add("__name__", fmt.Sprintf("single_%02d", 19-i), "job", fmt.Sprintf("job%d", 3+i%4))
	}
	add("__name__", "long", strings.Repeat("n", 254), strings.Repeat("v", 254))
	add("__name__", "long", strings.Repeat("n", 255), strings.Repeat("v", 255))
	add("__name__", "long", strings.Repeat("m", 256), strings.Repeat("w", 300))
	add("__name__", "long", "empty", "", "zone", "λ")
	add("__name__", "long", "empty", "", "zone", "é")
	add("__name__", "λ", "zone", "λ")
	must(w.Log(enc.Series(defs, nil)))
	must(w.Log(enc.Samples(samples, nil)))
	// Series without samples and fully deleted series are absent after replay.
	must(w.Log(enc.Series([]record.RefSeries{series(900, "__name__", "unused", "job", "job0"), series(901, "__name__", "gone", "job", "job9")}, nil)))
	must(w.Log(enc.Samples([]record.RefSample{{Ref: 901, T: 5000, V: 1}}, nil)))
	must(w.Log(enc.Tombstones([]tombstones.Stone{{Ref: 901, Intervals: tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MaxInt64}}}}, nil)))
	must(w.Close())
}

func hist(sum float64, positive, negative int) *histogram.Histogram {
	h := &histogram.Histogram{Count: uint64(positive + negative), Sum: sum, Schema: 0, ZeroThreshold: 0.001}
	if positive > 0 {
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: uint32(positive)}}
		h.PositiveBuckets = make([]int64, positive)
		h.PositiveBuckets[0] = 1
	}
	if negative > 0 {
		h.NegativeSpans = []histogram.Span{{Offset: 0, Length: uint32(negative)}}
		h.NegativeBuckets = make([]int64, negative)
		h.NegativeBuckets[0] = 1
	}
	return h
}

// states writes staleness, native-histogram, OOO and tombstone transitions.
func states(root string) {
	w := writer(filepath.Join(root, "wal"))
	enc := record.Encoder{}
	stale := math.Float64frombits(value.StaleNaN)
	names := []string{"float", "float_stale", "float_recovered", "hist", "hist_stale", "fhist", "hist_float_stale", "hist_float", "float_hist", "hist_shrink", "custom", "ooo", "stones", "stones_low", "stones_deleted", "fhist_stale"}
	defs := []record.RefSeries{}
	for i, n := range names {
		defs = append(defs, series(uint64(i+1), "__name__", n, "job", "states"))
	}
	must(w.Log(enc.Series(defs, nil)))
	f := func(ref uint64, t int64, v float64) record.RefSample {
		return record.RefSample{Ref: chunks.HeadSeriesRef(ref), T: t, V: v}
	}
	must(w.Log(enc.Samples([]record.RefSample{
		f(1, 10, 1), f(1, 20, 2),
		f(2, 10, 1), f(2, 20, stale),
		f(3, 10, stale), f(3, 20, 3),
		f(9, 10, 1),
		f(12, 100, 1), f(12, 200, 2),
		f(13, 10, 1), f(13, 300, 2),
		f(14, 10, 1), f(14, 20, 2),
		f(15, 10, 1), f(15, 20, 2),
	}, nil)))
	hs := func(ref uint64, t int64, h *histogram.Histogram) record.RefHistogramSample {
		return record.RefHistogramSample{Ref: chunks.HeadSeriesRef(ref), T: t, H: h}
	}
	staleHist := hist(stale, 2, 1)
	recs, rest := enc.HistogramSamples([]record.RefHistogramSample{
		hs(4, 10, hist(1, 3, 2)), hs(4, 20, hist(2, 3, 2)),
		hs(5, 10, hist(1, 2, 1)), hs(5, 20, staleHist),
		hs(7, 10, hist(1, 2, 2)),
		hs(8, 10, hist(1, 1, 1)),
		hs(9, 20, hist(1, 5, 0)),
		hs(10, 10, hist(1, 2, 0)), hs(10, 20, hist(2, 4, 0)), hs(10, 30, hist(3, 3, 0)),
	}, nil)
	if len(rest) != 0 {
		panic("unexpected custom histograms")
	}
	must(w.Log(recs))
	custom := &histogram.Histogram{Schema: histogram.CustomBucketsSchema, Count: 3, Sum: 4, PositiveSpans: []histogram.Span{{Offset: 0, Length: 3}}, PositiveBuckets: []int64{1, 0, 0}, CustomValues: []float64{1, 2, 3}}
	must(w.Log(enc.CustomBucketsHistogramSamples([]record.RefHistogramSample{hs(11, 10, custom)}, nil)))
	fh := func(ref uint64, t int64, h *histogram.FloatHistogram) record.RefFloatHistogramSample {
		return record.RefFloatHistogramSample{Ref: chunks.HeadSeriesRef(ref), T: t, FH: h}
	}
	frecs, _ := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{
		fh(6, 10, hist(1, 2, 2).ToFloat(nil)),
		fh(16, 10, hist(1, 1, 1).ToFloat(nil)), fh(16, 20, hist(stale, 1, 1).ToFloat(nil)),
	}, nil)
	must(w.Log(frecs))
	must(w.Log(enc.Samples([]record.RefSample{f(7, 20, stale), f(8, 20, 5)}, nil)))
	must(w.Log(enc.Tombstones([]tombstones.Stone{
		{Ref: 13, Intervals: tombstones.Intervals{{Mint: 10, Maxt: 15}}},
		{Ref: 13, Intervals: tombstones.Intervals{{Mint: 14, Maxt: 30}, {Mint: 100, Maxt: 110}}},
		{Ref: 13, Intervals: tombstones.Intervals{{Mint: 200, Maxt: 210}}},
		{Ref: 14, Intervals: tombstones.Intervals{{Mint: -50, Maxt: -40}}},
		{Ref: 15, Intervals: tombstones.Intervals{{Mint: 10, Maxt: 12}}},
		{Ref: 9999, Intervals: tombstones.Intervals{{Mint: 1, Maxt: 2}}},
	}, nil)))
	// Delete stones_deleted fully after a partial tombstone, then recreate it.
	must(w.Log(enc.Tombstones([]tombstones.Stone{{Ref: 15, Intervals: tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MaxInt64}}}}, nil)))
	must(w.Log(enc.Series([]record.RefSeries{series(50, "__name__", "stones_deleted", "job", "states")}, nil)))
	must(w.Log(enc.Samples([]record.RefSample{f(50, 400, 1)}, nil)))
	must(w.Log(enc.Tombstones([]tombstones.Stone{{Ref: 50, Intervals: tombstones.Intervals{{Mint: 390, Maxt: 395}}}}, nil)))
	must(w.Close())
	b := writer(filepath.Join(root, "wbl"))
	must(b.Log(enc.Samples([]record.RefSample{f(12, 50, 9), f(12, 60, stale), f(1, 5, 3)}, nil)))
	must(b.Close())
}

func main() {
	if runtime.Version() != "go1.26.11" {
		panic("requires go1.26.11")
	}
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	root, out := os.Args[1], os.Args[2]
	must(os.Mkdir(out, 0o755))
	cardinality(filepath.Join(out, "cardinality"))
	states(filepath.Join(out, "states"))
	resolve := func(input string) string {
		if rest, ok := strings.CutPrefix(input, "head-stats/"); ok {
			return filepath.Join(out, rest)
		}
		return filepath.Join(root, "testdata/tsdb", input)
	}
	configs := []config{}
	for _, input := range []string{"scalar-replay", "histogram-replay", "ooo-histogram"} {
		raw, err := os.ReadFile(filepath.Join(root, "testdata/tsdb", input, "expected.json"))
		must(err)
		var cs []config
		must(json.Unmarshal(raw, &cs))
		for _, c := range cs {
			configs = append(configs, config{Input: input + "/input", ST: c.ST, Range: c.Range, Target: c.Target, Encoding: c.Encoding, Cap: c.Cap})
		}
	}
	inputs := []string{"head-stats/cardinality", "head-stats/states", "tsdb/st", "tsdb/legacy", "tsdb/checkpoint", "tsdb/counter-hints", "tsdb/discovery", "tsdb/semantic", "mixed-head/input", "source-merge/input", "head-index/aliases", "head-index/empty", "head-index/deleted", "head-index/zero", "head-index/zero-alias", "head-index/zero-after-delete"}
	for _, input := range inputs {
		configs = append(configs, config{Input: input})
	}
	for _, input := range append([]string{"scalar-replay/input", "histogram-replay/input", "ooo-histogram/input"}, inputs...) {
		configs = append(configs, config{Input: input, ReadOnly: true})
	}
	f, err := os.Create(filepath.Join(out, "expected.jsonl"))
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, c := range configs {
		if c.Range == 0 {
			c.Range = 7200000
		}
		if c.Target == 0 {
			c.Target = 120
		}
		if c.Encoding == 0 {
			c.Encoding = 4
		}
		if c.Cap == 0 {
			c.Cap = 32
		}
		temp, err := os.MkdirTemp("", "head-stats-go-")
		must(err)
		copyDir(resolve(c.Input), temp)
		if c.ReadOnly {
			c = runReadOnly(temp, c)
		} else {
			c = runDB(temp, c)
		}
		must(os.RemoveAll(temp))
		must(enc.Encode(c))
	}
	fmt.Println("configurations", len(configs))
}
