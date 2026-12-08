// generate-empty-range-fixtures exports Go results for empty and reversed query ranges.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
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
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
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
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0o644)
	}))
}

func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }

func floats(values []float64) []string {
	out := []string{}
	for _, v := range values {
		out = append(out, bits(v))
	}
	return out
}

type point struct {
	Time      int64                      `json:"time"`
	Start     int64                      `json:"start"`
	Kind      string                     `json:"kind"`
	Hint      histogram.CounterResetHint `json:"hint"`
	Schema    int32                      `json:"schema"`
	Threshold string                     `json:"threshold"`
	Sum       string                     `json:"sum"`
	Count     any                        `json:"count"`
	Zero      any                        `json:"zero"`
	Positive  []histogram.Span           `json:"positive"`
	Negative  []histogram.Span           `json:"negative"`
	PB        any                        `json:"pb"`
	NB        any                        `json:"nb"`
	Custom    []string                   `json:"custom"`
	Value     string                     `json:"value,omitempty"`
}

func readPoint(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	if typ == chunkenc.ValHistogram {
		t, h := it.AtHistogram(nil)
		return point{Time: t, Start: it.AtST(), Kind: "integer", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: h.Count, Zero: h.ZeroCount, Positive: h.PositiveSpans, Negative: h.NegativeSpans, PB: h.PositiveBuckets, NB: h.NegativeBuckets, Custom: floats(h.CustomValues)}
	}
	if typ == chunkenc.ValFloatHistogram {
		t, h := it.AtFloatHistogram(nil)
		return point{Time: t, Start: it.AtST(), Kind: "float", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: bits(h.Count), Zero: bits(h.ZeroCount), Positive: h.PositiveSpans, Negative: h.NegativeSpans, PB: floats(h.PositiveBuckets), NB: floats(h.NegativeBuckets), Custom: floats(h.CustomValues)}
	}
	t, v := it.At()
	return point{Time: t, Start: it.AtST(), Kind: "scalar", Value: bits(v)}
}

type chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Count    int    `json:"count"`
	Hex      string `json:"hex"`
}

type series struct {
	Labels [][2]string `json:"labels"`
	Points []point     `json:"points,omitempty"`
	Seek   []*point    `json:"seek,omitempty"`
	Chunks []chunk     `json:"chunks,omitempty"`
	// Head index chunk metadata as inclusive [min, max] pairs.
	InOrder  [][2]int64 `json:"in_order,omitempty"`
	Combined [][2]int64 `json:"combined,omitempty"`
	// Whether the windowed head chunk reader resolves each full-index chunk.
	Readable []bool `json:"readable,omitempty"`
}

// record is one direct Go call. Start and End are Rust half-open bounds: Go
// receives mint = Start and maxt = End - 1.
type record struct {
	Kind        string              `json:"kind"`
	Source      string              `json:"source"`
	Start       int64               `json:"start"`
	End         int64               `json:"end"`
	SelectStart *int64              `json:"select_start,omitempty"`
	SelectEnd   *int64              `json:"select_end,omitempty"`
	Untrimmed   bool                `json:"untrimmed,omitempty"`
	Matcher     []string            `json:"matcher,omitempty"`
	Limit       int                 `json:"limit,omitempty"`
	Unsupported bool                `json:"unsupported,omitempty"`
	Error       bool                `json:"error,omitempty"`
	Series      []series            `json:"series,omitempty"`
	Names       []string            `json:"names,omitempty"`
	Values      map[string][]string `json:"values,omitempty"`
	SearchNames []string            `json:"search_names,omitempty"`
	SearchVals  map[string][]string `json:"search_values,omitempty"`
	Combined    map[string][]string `json:"combined,omitempty"`
	Tombstones  string              `json:"tombstones,omitempty"`
}

type stone struct {
	ref       storage.SeriesRef
	intervals tombstones.Intervals
}

// Encode tombstones in supplied order, keeping reversed and unsorted intervals.
type orderedStones []stone

func (s orderedStones) Get(ref storage.SeriesRef) (tombstones.Intervals, error) {
	for _, v := range s {
		if v.ref == ref {
			return v.intervals, nil
		}
	}
	return nil, nil
}

func (s orderedStones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	for _, v := range s {
		if err := f(v.ref, v.intervals); err != nil {
			return err
		}
	}
	return nil
}

func (s orderedStones) Total() uint64 {
	var n uint64
	for _, v := range s {
		n += uint64(len(v.intervals))
	}
	return n
}

func (orderedStones) Close() error { return nil }

// Build a copy of the tombstone-order block with noncanonical tombstones.
func tombstoneBlock(root string) (string, []byte) {
	dir, err := os.MkdirTemp("", "tsdb-empty-range-tombstones-")
	must(err)
	copyDir(filepath.Join(root, "tombstone-order", "input"), dir)
	b, err := tsdb.OpenBlock(logger, dir, nil, nil)
	must(err)
	ir, err := b.Index()
	must(err)
	p, err := ir.Postings(context.Background(), "", "")
	must(err)
	sets := []tombstones.Intervals{
		{{Mint: 0, Maxt: 0}, {Mint: 50, Maxt: 30}},
		{{Mint: 25, Maxt: 5}, {Mint: 12, Maxt: 12}, {Mint: 40, Maxt: 45}},
		{{Mint: 10, Maxt: 20}},
	}
	stones := orderedStones{}
	for i := 0; p.Next(); i++ {
		stones = append(stones, stone{p.At(), sets[i%len(sets)]})
	}
	must(p.Err())
	must(ir.Close())
	must(b.Close())
	encoded, err := tombstones.Encode(stones)
	must(err)
	raw := binary.BigEndian.AppendUint32(nil, tombstones.MagicTombstone)
	raw = append(raw, encoded...)
	raw = binary.BigEndian.AppendUint32(raw, crc32.Checksum(encoded[1:], crc32.MakeTable(crc32.Castagnoli)))
	must(os.WriteFile(filepath.Join(dir, "tombstones"), raw, 0o644))
	return dir, raw
}

type source struct {
	name    string
	querier func(mint, maxt int64) (storage.Querier, error)
	chunks  func(mint, maxt int64) (storage.ChunkQuerier, error)
	cost    storage.SampleAndChunkQueryable
	head    *tsdb.Head
	keys    []string
	// Encoded tombstones the Rust test writes into its block copy.
	tombstones []byte
	anchors    []int64
	keep       []int64
	close      func()
}

type closingQuerier struct {
	storage.Querier
	db *tsdb.DBReadOnly
}

func (q closingQuerier) Close() error { return errors.Join(q.Querier.Close(), q.db.Close()) }

func (q closingQuerier) SearchLabelNames(ctx context.Context, hints *storage.SearchHints, ms ...*labels.Matcher) storage.SearchResultSet {
	return q.Querier.(storage.Searcher).SearchLabelNames(ctx, hints, ms...)
}

func (q closingQuerier) SearchLabelValues(ctx context.Context, name string, hints *storage.SearchHints, ms ...*labels.Matcher) storage.SearchResultSet {
	return q.Querier.(storage.Searcher).SearchLabelValues(ctx, name, hints, ms...)
}

type closingChunkQuerier struct {
	storage.ChunkQuerier
	db *tsdb.DBReadOnly
}

func (q closingChunkQuerier) Close() error {
	return errors.Join(q.ChunkQuerier.Close(), q.db.Close())
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

func cloneStrings(values []string) []string {
	out := []string{}
	for _, v := range values {
		out = append(out, strings.Clone(v))
	}
	return out
}

func metaAnchors(ir tsdb.IndexReader, add func(int64)) {
	p, err := ir.Postings(context.Background(), "", "")
	must(err)
	for p.Next() {
		var b labels.ScratchBuilder
		var metas []chunks.Meta
		if err := ir.Series(p.At(), &b, &metas); err != nil {
			continue
		}
		for _, m := range metas {
			add(m.MinTime)
			add(m.MaxTime)
		}
	}
	must(p.Err())
}

func blockAnchors(b tsdb.BlockReader, add, keep func(int64)) {
	ir, err := b.Index()
	must(err)
	metaAnchors(ir, add)
	must(ir.Close())
	keep(b.Meta().MinTime)
	keep(b.Meta().MaxTime)
}

func headAnchors(h *tsdb.Head, add, keep func(int64)) {
	ir, err := h.Index()
	must(err)
	metaAnchors(ir, add)
	must(ir.Close())
	metaAnchors(tsdb.NewHeadAndOOOIndexReader(h, math.MinInt64, math.MinInt64, math.MaxInt64, 0), add)
	for _, t := range []int64{h.MinTime(), h.MaxTime(), h.MinOOOTime(), h.MaxOOOTime()} {
		keep(t)
	}
}

func openDB(dir string) *tsdb.DB {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.EnableSharding = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.OutOfOrderTimeWindow = 100000
	opts.OutOfOrderCapMax = 2
	opts.SamplesPerChunk = 4
	opts.HeadChunksWriteQueueSize = 0
	opts.FloatChunkEncoding = chunkenc.EncXOR2
	opts.EnableSTStorage = true
	opts.EnableHistogramSTEncoding = true
	db, err := tsdb.Open(dir, logger, nil, opts, nil)
	must(err)
	db.DisableCompactions()
	return db
}

// Copy a fixture into a private directory; tsdb/block nests the query block.
func database(root, name string) string {
	temp, err := os.MkdirTemp("", "tsdb-empty-range-oracle-")
	must(err)
	if name == "block" {
		bytes, err := os.ReadFile(filepath.Join(root, "query", "meta.json"))
		must(err)
		var meta struct {
			ULID string `json:"ulid"`
		}
		must(json.Unmarshal(bytes, &meta))
		copyDir(filepath.Join(root, "query"), filepath.Join(temp, meta.ULID))
	} else {
		copyDir(filepath.Join(root, "tsdb", name), temp)
	}
	return temp
}

func sources(root string) []*source {
	out := []*source{}
	collector := func(s *source) (func(int64), func(int64)) {
		add := func(t int64) { s.anchors = append(s.anchors, t) }
		keep := func(t int64) { s.keep = append(s.keep, t) }
		return add, keep
	}
	for _, name := range []string{"block/query", "block/tombstones", "store/query", "store/merge", "store/mixed"} {
		paths := []string{filepath.Join(root, "query")}
		var stones []byte
		if name == "block/tombstones" {
			var dir string
			dir, stones = tombstoneBlock(root)
			defer os.RemoveAll(dir)
			paths = []string{dir}
		}
		if name == "store/mixed" {
			paths = append(paths, filepath.Join(root, "index-versions", "v1"))
		}
		if name == "store/merge" {
			paths = nil
			for _, id := range []string{"00000000000000000000000001", "00000000000000000000000002", "00000000000000000000000003"} {
				paths = append(paths, filepath.Join(root, "store-merge", id))
			}
		}
		blocks := []*tsdb.Block{}
		for _, path := range paths {
			b, err := tsdb.OpenBlock(logger, path, nil, nil)
			must(err)
			blocks = append(blocks, b)
		}
		s := &source{name: name, tombstones: stones}
		add, keep := collector(s)
		for _, b := range blocks {
			blockAnchors(b, add, keep)
		}
		direct := strings.HasPrefix(name, "block/")
		s.querier = func(mint, maxt int64) (storage.Querier, error) {
			if direct {
				return tsdb.NewBlockQuerier(blocks[0], mint, maxt)
			}
			qs := []storage.Querier{}
			for _, b := range blocks {
				// DB.Querier's block participation rule.
				if b.OverlapsClosedInterval(mint, maxt) {
					q, err := tsdb.NewBlockQuerier(b, mint, maxt)
					must(err)
					qs = append(qs, q)
				}
			}
			return storage.NewMergeQuerier(qs, nil, storage.ChainedSeriesMerge), nil
		}
		s.chunks = func(mint, maxt int64) (storage.ChunkQuerier, error) {
			if direct {
				return tsdb.NewBlockChunkQuerier(blocks[0], mint, maxt)
			}
			qs := []storage.ChunkQuerier{}
			for _, b := range blocks {
				if b.OverlapsClosedInterval(mint, maxt) {
					q, err := tsdb.NewBlockChunkQuerier(b, mint, maxt)
					must(err)
					qs = append(qs, q)
				}
			}
			return storage.NewMergeChunkQuerier(qs, nil, storage.NewCompactingChunkSeriesMergerWithFloatEncoding(storage.ChainedSeriesMerge, func() chunkenc.Encoding { return chunkenc.EncXOR2 })), nil
		}
		s.keys = labelKeys(s)
		s.close = func() {
			for _, b := range blocks {
				must(b.Close())
			}
		}
		out = append(out, s)
	}
	for _, name := range []string{"block", "st", "discovery"} {
		temp := database(root, name)
		db := openDB(temp)
		s := &source{name: "tsdb/" + name, head: db.Head()}
		add, keep := collector(s)
		for _, b := range db.Blocks() {
			blockAnchors(b, add, keep)
		}
		headAnchors(db.Head(), add, keep)
		s.querier = db.Querier
		s.chunks = db.ChunkQuerier
		s.keys = labelKeys(s)
		cost, ok := db.CostSamplingQueryable()
		if !ok {
			panic("missing cost sampling provider")
		}
		s.cost = cost
		s.close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		out = append(out, s)
		// DBReadOnly reopens a separate copy for each call, as its querier requires.
		ro := &source{name: "read-only/" + name, keys: s.keys, anchors: s.anchors, keep: s.keep}
		roDir := database(root, name)
		open := func() *tsdb.DBReadOnly {
			r, err := tsdb.OpenDBReadOnly(roDir, "", logger)
			must(err)
			return r
		}
		ro.querier = func(mint, maxt int64) (storage.Querier, error) {
			r := open()
			q, err := r.Querier(mint, maxt)
			if err != nil {
				must(r.Close())
				return nil, err
			}
			return closingQuerier{q, r}, nil
		}
		ro.chunks = func(mint, maxt int64) (storage.ChunkQuerier, error) {
			r := open()
			q, err := r.ChunkQuerier(mint, maxt)
			if err != nil {
				must(r.Close())
				return nil, err
			}
			return closingChunkQuerier{q, r}, nil
		}
		ro.close = func() { must(os.RemoveAll(roDir)) }
		out = append(out, ro)
	}
	return out
}

// Pick deterministic anchors: every kept bound plus evenly spaced chunk bounds.
func anchors(s *source) []int64 {
	clean := func(values []int64) []int64 {
		out := []int64{}
		for _, v := range values {
			if v != math.MinInt64 && v != math.MaxInt64 {
				out = append(out, v)
			}
		}
		slices.Sort(out)
		return slices.Compact(out)
	}
	keep := clean(s.keep)
	rest := clean(s.anchors)
	out := slices.Clone(keep)
	const extra = 10
	if len(rest) <= extra {
		out = append(out, rest...)
	} else {
		for i := 0; i < extra; i++ {
			out = append(out, rest[i*(len(rest)-1)/(extra-1)])
		}
	}
	slices.Sort(out)
	return slices.Compact(out)
}

// Rust half-open pairs; start >= end is an empty or reversed Go range.
func pairs(points []int64) [][2]int64 {
	out := [][2]int64{{math.MinInt64, math.MaxInt64}, {math.MaxInt64, math.MinInt64 + 1}, {math.MinInt64 + 1, math.MinInt64 + 1}, {math.MaxInt64, math.MaxInt64}}
	for _, a := range points {
		out = append(out, [2]int64{a, a}, [2]int64{a + 1, a + 1}, [2]int64{a + 1, a}, [2]int64{a, a - 1}, [2]int64{a + 100, a - 100}, [2]int64{a, a + 1})
	}
	for i := 1; i < len(points); i++ {
		// Midpoints probe empty ranges strictly inside a chunk.
		mid := points[i-1] + (points[i]-points[i-1])/2
		out = append(out, [2]int64{points[i], points[i-1]}, [2]int64{mid, mid}, [2]int64{mid + 1, mid - 1})
	}
	if len(points) > 1 {
		out = append(out, [2]int64{points[len(points)-1] + 1, points[0]})
	}
	seen := map[[2]int64]bool{}
	unique := [][2]int64{}
	for _, p := range out {
		if !seen[p] {
			seen[p] = true
			unique = append(unique, p)
		}
	}
	return unique
}

func matchers(m []string) []*labels.Matcher {
	if m == nil {
		return []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "", "")}
	}
	return []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, m[0], m[1])}
}

func selectSeries(s *source, q [2]int64, sel *[2]int64, untrimmed bool, m []string) record {
	r := record{Kind: "select", Source: s.name, Start: q[0], End: q[1], Untrimmed: untrimmed, Matcher: m, Series: []series{}}
	var hints *storage.SelectHints
	bounds := q
	if sel != nil {
		bounds = *sel
		r.SelectStart, r.SelectEnd = &sel[0], &sel[1]
	}
	if sel != nil || untrimmed {
		hints = &storage.SelectHints{Start: bounds[0], End: bounds[1] - 1, DisableTrimming: untrimmed}
	}
	reader, err := s.querier(q[0], q[1]-1)
	if err != nil {
		return failed(r, err)
	}
	set := reader.Select(context.Background(), true, hints, matchers(m)...)
	for set.Next() {
		v := series{Labels: labelPairs(set.At().Labels()), Points: []point{}, Seek: []*point{}}
		it := set.At().Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			v.Points = append(v.Points, readPoint(it, typ))
		}
		must(it.Err())
		it = set.At().Iterator(nil)
		typ := it.Next()
		for _, target := range []int64{math.MinInt64, bounds[0], bounds[1] - 1, bounds[1], math.MaxInt64, q[0]} {
			if typ != chunkenc.ValNone && it.AtT() < target {
				typ = it.Seek(target)
			}
			if typ == chunkenc.ValNone {
				v.Seek = append(v.Seek, nil)
			} else {
				p := readPoint(it, typ)
				v.Seek = append(v.Seek, &p)
				typ = it.Next()
			}
		}
		must(it.Err())
		r.Series = append(r.Series, v)
	}
	must(set.Err())
	if len(set.Warnings()) != 0 {
		panic("unexpected warning")
	}
	must(reader.Close())
	return r
}

func selectChunks(s *source, q [2]int64, sel *[2]int64, untrimmed bool) record {
	r := record{Kind: "chunks", Source: s.name, Start: q[0], End: q[1], Untrimmed: untrimmed, Series: []series{}}
	var hints *storage.SelectHints
	bounds := q
	if sel != nil {
		bounds = *sel
		r.SelectStart, r.SelectEnd = &sel[0], &sel[1]
	}
	if sel != nil || untrimmed {
		hints = &storage.SelectHints{Start: bounds[0], End: bounds[1] - 1, DisableTrimming: untrimmed}
	}
	reader, err := s.chunks(q[0], q[1]-1)
	if err != nil {
		return failed(r, err)
	}
	set := reader.Select(context.Background(), true, hints, matchers(nil)...)
	for set.Next() {
		v := series{Labels: labelPairs(set.At().Labels()), Chunks: []chunk{}}
		it := set.At().Iterator(nil)
		for it.Next() {
			m := it.At()
			v.Chunks = append(v.Chunks, chunk{Min: m.MinTime, Max: m.MaxTime, Encoding: uint8(m.Chunk.Encoding()), Count: m.Chunk.NumSamples(), Hex: hex.EncodeToString(m.Chunk.Bytes())})
		}
		must(it.Err())
		r.Series = append(r.Series, v)
	}
	must(set.Err())
	must(reader.Close())
	return r
}

func collect(set storage.SearchResultSet) []string {
	defer func() { must(set.Close()) }()
	out := []string{}
	for set.Next() {
		if set.At().Score != 1 {
			panic("unexpected search score")
		}
		out = append(out, strings.Clone(set.At().Value))
	}
	must(set.Err())
	if len(set.Warnings()) != 0 {
		panic("unexpected search warning")
	}
	return out
}

// Only DBReadOnly is expected to fail to open, when its WAL replay fails.
func failed(r record, err error) record {
	if !strings.HasPrefix(r.Source, "read-only/") {
		panic(err)
	}
	r.Error = true
	r.Series, r.Values, r.SearchVals = nil, nil, nil
	return r
}

func labelKeys(s *source) []string {
	reader, err := s.querier(math.MinInt64, math.MaxInt64)
	must(err)
	names, _, err := reader.LabelNames(context.Background(), nil)
	must(err)
	must(reader.Close())
	return append(cloneStrings(names), "absent")
}

func discover(s *source, q [2]int64, keys []string, m []string, limit int) record {
	r := record{Kind: "labels", Source: s.name, Start: q[0], End: q[1], Matcher: m, Limit: limit, Values: map[string][]string{}, SearchVals: map[string][]string{}}
	reader, err := s.querier(q[0], q[1]-1)
	if err != nil {
		return failed(r, err)
	}
	ctx := context.Background()
	var ms []*labels.Matcher
	if m != nil {
		ms = matchers(m)
	}
	hints := &storage.LabelHints{Limit: limit, LimitSmallest: true}
	names, _, err := reader.LabelNames(ctx, hints, ms...)
	must(err)
	r.Names = cloneStrings(names)
	searcher, ok := reader.(storage.Searcher)
	if !ok {
		panic("missing Searcher")
	}
	search := &storage.SearchHints{Limit: limit}
	r.SearchNames = collect(searcher.SearchLabelNames(ctx, search, ms...))
	for _, name := range keys {
		values, _, err := reader.LabelValues(ctx, name, hints, ms...)
		must(err)
		r.Values[name] = cloneStrings(values)
		r.SearchVals[name] = collect(searcher.SearchLabelValues(ctx, name, search, ms...))
	}
	must(reader.Close())
	return r
}

func cost(s *source, q [2]int64) record {
	r := record{Kind: "cost", Source: s.name, Start: q[0], End: q[1], Series: []series{}}
	reader, err := s.cost.Querier(q[0], q[1]-1)
	chunkReader, chunkErr := s.cost.ChunkQuerier(q[0], q[1]-1)
	if errors.Is(err, storage.ErrCostSamplingUnsupported) {
		if !errors.Is(chunkErr, storage.ErrCostSamplingUnsupported) {
			panic("sample/chunk cost sampling mismatch")
		}
		r.Unsupported = true
		return r
	}
	must(err)
	must(chunkErr)
	must(chunkReader.Close())
	set := reader.Select(context.Background(), true, nil, matchers(nil)...)
	for set.Next() {
		v := series{Labels: labelPairs(set.At().Labels()), Points: []point{}}
		it := set.At().Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			v.Points = append(v.Points, readPoint(it, typ))
		}
		must(it.Err())
		r.Series = append(r.Series, v)
	}
	must(set.Err())
	must(reader.Close())
	return r
}

func headIndex(s *source, q [2]int64, keys []string) record {
	ctx := context.Background()
	r := record{Kind: "head", Source: s.name, Start: q[0], End: q[1], Values: map[string][]string{}, Combined: map[string][]string{}, Series: []series{}}
	ir, err := tsdb.NewRangeHead(s.head, q[0], q[1]-1).Index()
	must(err)
	combined := tsdb.NewHeadAndOOOIndexReader(s.head, max(q[0], s.head.MinTime()), q[0], q[1]-1, 0)
	full, err := s.head.Index()
	must(err)
	cr, err := tsdb.NewRangeHead(s.head, q[0], q[1]-1).Chunks()
	must(err)
	names, err := ir.LabelNames(ctx)
	must(err)
	r.Names = cloneStrings(names)
	for _, name := range keys {
		values, err := ir.SortedLabelValues(ctx, name, nil)
		must(err)
		r.Values[name] = cloneStrings(values)
		values, err = combined.LabelValues(ctx, name, nil)
		must(err)
		values = cloneStrings(values)
		slices.Sort(values)
		r.Combined[name] = values
	}
	p, err := ir.Postings(ctx, "", "")
	must(err)
	for p.Next() {
		var b labels.ScratchBuilder
		var metas []chunks.Meta
		must(ir.Series(p.At(), &b, &metas))
		v := series{Labels: labelPairs(b.Labels()), InOrder: [][2]int64{}, Combined: [][2]int64{}}
		for _, m := range metas {
			v.InOrder = append(v.InOrder, [2]int64{m.MinTime, m.MaxTime})
		}
		metas = nil
		must(combined.Series(p.At(), &b, &metas))
		for _, m := range metas {
			v.Combined = append(v.Combined, [2]int64{m.MinTime, m.MaxTime})
		}
		metas = nil
		must(full.Series(p.At(), &b, &metas))
		v.Readable = []bool{}
		for _, m := range metas {
			_, _, err := cr.ChunkOrIterable(m)
			if err != nil && !errors.Is(err, storage.ErrNotFound) {
				panic(err)
			}
			v.Readable = append(v.Readable, err == nil)
		}
		r.Series = append(r.Series, v)
	}
	must(p.Err())
	must(ir.Close())
	must(full.Close())
	must(cr.Close())
	return r
}

func exemplars(root string) []record {
	temp, err := os.MkdirTemp("", "tsdb-empty-range-exemplars-")
	must(err)
	defer os.RemoveAll(temp)
	copyDir(filepath.Join(root, "exemplars", "mixed"), temp)
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.EnableExemplarStorage = true
	opts.MaxExemplars = 512
	opts.OutOfOrderTimeWindow = 100
	db, err := tsdb.Open(temp, logger, nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	q, err := db.ExemplarQuerier(context.Background())
	must(err)
	all, err := q.Select(math.MinInt64, math.MaxInt64, matchers(nil))
	must(err)
	times := []int64{}
	for _, r := range all {
		for _, e := range r.Exemplars {
			times = append(times, e.Ts)
		}
	}
	slices.Sort(times)
	times = slices.Compact(times)
	points := []int64{}
	for i := 0; i < 8 && len(times) > 0; i++ {
		points = append(points, times[i*(len(times)-1)/7])
	}
	out := []record{}
	for _, b := range pairs(slices.Compact(points)) {
		results, err := q.Select(b[0], b[1]-1, matchers(nil))
		must(err)
		r := record{Kind: "exemplar", Source: "exemplars/mixed", Start: b[0], End: b[1], Series: []series{}}
		for _, result := range results {
			v := series{Labels: labelPairs(result.SeriesLabels), Points: []point{}}
			for _, e := range result.Exemplars {
				v.Points = append(v.Points, point{Time: e.Ts, Kind: "exemplar", Value: bits(e.Value)})
			}
			r.Series = append(r.Series, v)
		}
		out = append(out, r)
	}
	return out
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-empty-range-fixtures.go RUST_REPOSITORY OUTPUT_JSONL")
	}
	if runtime.Version() != "go1.26.11" {
		panic("requires go1.26.11")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	file, err := os.Create(os.Args[2])
	must(err)
	write := func(r record) {
		data, err := json.Marshal(r)
		must(err)
		_, err = file.Write(append(data, '\n'))
		must(err)
	}
	full := [2]int64{math.MinInt64, math.MaxInt64}
	for _, s := range sources(root) {
		if s.tombstones != nil {
			write(record{Kind: "setup", Source: s.name, Tombstones: hex.EncodeToString(s.tombstones)})
		}
		keys := s.keys
		restricts := [][]string{nil}
		if len(keys) > 1 {
			restricts = append(restricts, []string{keys[0], ".+"})
		}
		for _, p := range pairs(anchors(s)) {
			for _, m := range restricts {
				write(selectSeries(s, p, nil, false, m))
				write(selectSeries(s, p, nil, true, m))
			}
			sel := p
			write(selectSeries(s, full, &sel, false, nil))
			write(selectSeries(s, full, &sel, true, nil))
			write(selectSeries(s, p, &full, false, nil))
			write(selectChunks(s, p, nil, false))
			write(selectChunks(s, p, nil, true))
			write(selectChunks(s, full, &sel, false))
			write(selectChunks(s, full, &sel, true))
			for _, m := range restricts {
				for _, limit := range []int{0, 2} {
					write(discover(s, p, keys, m, limit))
				}
			}
			if s.cost != nil {
				write(cost(s, p))
			}
			if s.head != nil {
				write(headIndex(s, p, keys))
			}
		}
		s.close()
	}
	for _, r := range exemplars(root) {
		write(r)
	}
	must(file.Close())
}
