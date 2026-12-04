// Export real Go caller-composed merges of block, store, head and DB queriers.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
//
// Each case writes three overlapping blocks and a WAL head, optionally with
// out-of-order WBL samples overlapping the blocks, then composes queriers with
// storage.NewMergeQuerier and ChainedSeriesMerge (samples and labels) and with
// storage.NewMergeChunkQuerier and NewCompactingChunkSeriesMerger (chunks), in
// several member orders and nestings. The head member emulates the head part
// of DB.Querier with exported constructors; the generator panics unless the
// flat head-then-blocks composition equals the real DB querier.
package main

import (
	"context"
	"encoding/hex"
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
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/annotations"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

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
	Value     string                     `json:"bits,omitempty"`
}

func read(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	p := point{Time: it.AtT(), Start: it.AtST()}
	switch typ {
	case chunkenc.ValFloat:
		p.Kind = "scalar"
		_, v := it.At()
		p.Value = bits(v)
	case chunkenc.ValHistogram:
		_, h := it.AtHistogram(nil)
		p.Kind, p.Hint, p.Schema = "integer", h.CounterResetHint, h.Schema
		p.Threshold, p.Sum, p.Count, p.Zero = bits(h.ZeroThreshold), bits(h.Sum), h.Count, h.ZeroCount
		p.Positive, p.Negative, p.PB, p.NB = h.PositiveSpans, h.NegativeSpans, h.PositiveBuckets, h.NegativeBuckets
		p.Custom = floats(h.CustomValues)
	default:
		_, h := it.AtFloatHistogram(nil)
		p.Kind, p.Hint, p.Schema = "float", h.CounterResetHint, h.Schema
		p.Threshold, p.Sum, p.Count, p.Zero = bits(h.ZeroThreshold), bits(h.Sum), bits(h.Count), bits(h.ZeroCount)
		p.Positive, p.Negative, p.PB, p.NB = h.PositiveSpans, h.NegativeSpans, floats(h.PositiveBuckets), floats(h.NegativeBuckets)
		p.Custom = floats(h.CustomValues)
	}
	return p
}

func scalarAt(t int64, src int) float64 { return float64(src*1000) + float64(t) + 0.25 }

// Counters reset at the given time, producing reset chunks and hints.
func histogramAt(t int64, src int, reset int64) *histogram.Histogram {
	count := uint64(10 + t)
	if t >= reset {
		count = uint64(1 + t - reset)
	}
	return &histogram.Histogram{Count: count + uint64(src), Sum: float64(src*1000) + float64(t) + 0.5, Schema: 1, ZeroThreshold: 0.001,
		ZeroCount: uint64(src), PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
}

type blockSpec struct {
	ULID  string
	Src   int
	Times []int64
	Per   int
}

const blockReset, headReset = 50, 150
const blockMax = 100

// Equal timestamps across sources hold different values, so duplicate choices
// reveal the merge shape.
var blocks = []blockSpec{
	{"01JA0000000000000000000001", 1, []int64{0, 10, 20, 30, 40, 50, 60, 70, 80, 90}, 4},
	{"01JA0000000000000000000002", 2, []int64{5, 25, 30, 45, 60, 65, 85}, 3},
	{"01JA0000000000000000000003", 3, []int64{0, 30, 35, 60, 95}, 2},
}
var sourceNames = []string{"a", "b", "c"}
var headTimes = []int64{100, 110, 120, 130, 140, 150, 160, 170, 180, 190}

// Out-of-order WBL samples overlap block timestamps 5, 30, 60 and 95.
var oooTimes = []int64{5, 30, 55, 60, 62, 95}

var names = []string{"f", "g", "h"}

type builder struct {
	metas []chunks.Meta
	chunk chunkenc.Chunk
	app   chunkenc.Appender
	n     int
}

func (b *builder) cut(c chunkenc.Chunk, t int64) {
	app, err := c.Appender()
	must(err)
	b.metas = append(b.metas, chunks.Meta{Chunk: c, MinTime: t, MaxTime: t})
	b.chunk, b.app, b.n = c, app, 0
}

func (b *builder) add(kind string, t int64, s blockSpec, per int) {
	if b.chunk == nil || b.n == per {
		switch kind {
		case "f", "only":
			b.cut(chunkenc.NewXORChunk(), t)
		case "h":
			b.cut(chunkenc.NewHistogramChunk(), t)
		default:
			b.cut(chunkenc.NewFloatHistogramChunk(), t)
		}
	}
	var next chunkenc.Chunk
	recoded := false
	switch kind {
	case "f", "only":
		b.app.Append(0, t, scalarAt(t, s.Src))
	case "h":
		c, r, app, err := b.app.AppendHistogram(nil, 0, t, histogramAt(t, s.Src, blockReset), false)
		must(err)
		b.app, next, recoded = app, c, r
	default:
		c, r, app, err := b.app.AppendFloatHistogram(nil, 0, t, histogramAt(t, s.Src, blockReset).ToFloat(nil), false)
		must(err)
		b.app, next, recoded = app, c, r
	}
	if recoded {
		panic("unexpected recoding")
	}
	if next != nil {
		b.metas = append(b.metas, chunks.Meta{Chunk: next, MinTime: t})
		b.chunk, b.n = next, 0
	}
	b.metas[len(b.metas)-1].MaxTime = t
	b.n++
}

func seriesLabels(name string, src string) labels.Labels {
	if name == "only" {
		return labels.FromStrings("__name__", name, "src", src)
	}
	return labels.FromStrings("__name__", name)
}

func writeBlock(root string, s blockSpec, src string, ivs tombstones.Intervals) {
	dir := filepath.Join(root, s.ULID)
	must(os.MkdirAll(dir, 0755))
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	all := append(slices.Clone(names), "only")
	symbols := append([]string{"__name__", "src", src}, all...)
	slices.Sort(symbols)
	for _, sym := range slices.Compact(symbols) {
		must(iw.AddSymbol(sym))
	}
	numChunks := 0
	for i, name := range all {
		b := builder{}
		for _, t := range s.Times {
			b.add(name, t, s, s.Per)
		}
		must(cw.WriteChunks(b.metas...))
		must(iw.AddSeries(storage.SeriesRef(i+1), seriesLabels(name, src), b.metas...))
		numChunks += len(b.metas)
	}
	must(iw.Close())
	must(cw.Close())
	meta := fmt.Sprintf(`{"version":1,"ulid":"%s","minTime":0,"maxTime":%d,"stats":{"numSeries":4,"numChunks":%d,"numSamples":%d},"compaction":{"level":1,"sources":["%s"]}}`,
		s.ULID, blockMax, numChunks, 4*len(s.Times), s.ULID)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte(meta), 0644))
	stones := tombstones.NewMemTombstones()
	if len(ivs) > 0 {
		b, err := tsdb.OpenBlock(logger, dir, nil, nil)
		must(err)
		ir, err := b.Index()
		must(err)
		for _, name := range names {
			p, err := ir.Postings(context.Background(), "__name__", name)
			must(err)
			if !p.Next() {
				panic("missing series")
			}
			for _, iv := range ivs {
				stones.AddInterval(p.At(), iv)
			}
		}
		must(ir.Close())
		must(b.Close())
	}
	_, err = tombstones.WriteFile(logger, dir, sortedStones{stones})
	must(err)
}

// MemTombstones iterates a map; sorted references keep the file deterministic.
type sortedStones struct {
	*tombstones.MemTombstones
}

func (s sortedStones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	refs := []storage.SeriesRef{}
	must(s.MemTombstones.Iter(func(ref storage.SeriesRef, _ tombstones.Intervals) error {
		refs = append(refs, ref)
		return nil
	}))
	slices.Sort(refs)
	for _, ref := range refs {
		ivs, err := s.Get(ref)
		if err != nil {
			return err
		}
		if err := f(ref, ivs); err != nil {
			return err
		}
	}
	return nil
}

func writeHead(root string, ivs tombstones.Intervals, ooo bool) {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	refs := []record.RefSeries{}
	for i, name := range names {
		refs = append(refs, record.RefSeries{Ref: chunks.HeadSeriesRef(i + 1), Labels: seriesLabels(name, "head")})
	}
	refs = append(refs, record.RefSeries{Ref: 4, Labels: seriesLabels("only", "head")})
	must(wal.Log(enc.Series(refs, nil)))
	for _, t := range headTimes {
		must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: t, V: scalarAt(t, 9)}, {Ref: 4, T: t, V: scalarAt(t, 8)}}, nil)))
		b, _ := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 2, T: t, FH: histogramAt(t, 9, headReset).ToFloat(nil)}}, nil)
		must(wal.Log(b))
		b, _ = enc.HistogramSamples([]record.RefHistogramSample{{Ref: 3, T: t, H: histogramAt(t, 9, headReset)}}, nil)
		must(wal.Log(b))
	}
	if len(ivs) > 0 {
		stones := []tombstones.Stone{}
		for i := range names {
			stones = append(stones, tombstones.Stone{Ref: storage.SeriesRef(i + 1), Intervals: ivs})
		}
		must(wal.Log(enc.Tombstones(stones, nil)))
	}
	must(wal.Close())
	if !ooo {
		return
	}
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(root, "wbl"), 32768, compression.None)
	must(err)
	for _, t := range oooTimes {
		must(wbl.Log(enc.Samples([]record.RefSample{{Ref: 1, T: t, V: scalarAt(t, 7)}}, nil)))
		b, _ := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 2, T: t, FH: histogramAt(t, 7, headReset).ToFloat(nil)}}, nil)
		must(wbl.Log(b))
		b, _ = enc.HistogramSamples([]record.RefHistogramSample{{Ref: 3, T: t, H: histogramAt(t, 7, headReset)}}, nil)
		must(wbl.Log(b))
	}
	must(wbl.Close())
}

type file struct {
	Path string `json:"path"`
	Hex  string `json:"hex"`
	Size int    `json:"size"`
}

func files(root string) []file {
	out := []file{}
	must(filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		n := len(b)
		for n > 0 && b[n-1] == 0 {
			n--
		}
		out = append(out, file{Path: filepath.ToSlash(rel), Hex: hex.EncodeToString(b[:n]), Size: len(b)})
		return nil
	}))
	return out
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
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0644)
	}))
}

type combined struct {
	*tsdb.Head
	index  tsdb.IndexReader
	chunks tsdb.ChunkReader
}

func (c combined) Index() (tsdb.IndexReader, error)  { return c.index, nil }
func (c combined) Chunks() (tsdb.ChunkReader, error) { return c.chunks, nil }

// headPart mirrors HeadAndOOOQuerier: combined selection, RangeHead labels.
type headPart struct {
	sel, labels storage.Querier
}

func (h headPart) Select(ctx context.Context, sort bool, hints *storage.SelectHints, ms ...*labels.Matcher) storage.SeriesSet {
	return h.sel.Select(ctx, sort, hints, ms...)
}
func (h headPart) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, ms ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return h.labels.LabelValues(ctx, name, hints, ms...)
}
func (h headPart) LabelNames(ctx context.Context, hints *storage.LabelHints, ms ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	return h.labels.LabelNames(ctx, hints, ms...)
}
func (h headPart) SearchLabelNames(ctx context.Context, hints *storage.SearchHints, ms ...*labels.Matcher) storage.SearchResultSet {
	return h.labels.(storage.Searcher).SearchLabelNames(ctx, hints, ms...)
}
func (h headPart) SearchLabelValues(ctx context.Context, name string, hints *storage.SearchHints, ms ...*labels.Matcher) storage.SearchResultSet {
	return h.labels.(storage.Searcher).SearchLabelValues(ctx, name, hints, ms...)
}
func (h headPart) Close() error { must(h.sel.Close()); return h.labels.Close() }

func headOverlaps(head *tsdb.Head, mint, maxt int64) (bool, bool) {
	ooo := mint <= head.MaxOOOTime() && head.MinOOOTime() <= maxt
	return maxt >= head.MinTime() || ooo, ooo
}

// headQuerier emulates the head part of DB.Querier with exported constructors.
func headQuerier(head *tsdb.Head, mint, maxt int64) storage.Querier {
	participates, ooo := headOverlaps(head, mint, maxt)
	if !participates {
		return storage.NoopQuerier()
	}
	q, err := tsdb.NewBlockQuerier(tsdb.NewRangeHead(head, mint, maxt), mint, maxt)
	must(err)
	if !ooo {
		return q
	}
	ir := tsdb.NewHeadAndOOOIndexReader(head, max(head.MinTime(), mint), mint, maxt, 0)
	cr := tsdb.NewHeadAndOOOChunkReader(head, mint, maxt, nil, nil, 0)
	sel, err := tsdb.NewBlockQuerier(combined{head, ir, cr}, mint, maxt)
	must(err)
	return headPart{sel, q}
}

func headChunkQuerier(head *tsdb.Head, mint, maxt int64) storage.ChunkQuerier {
	participates, ooo := headOverlaps(head, mint, maxt)
	if !participates {
		return storage.NoopChunkedQuerier()
	}
	if !ooo {
		q, err := tsdb.NewBlockChunkQuerier(tsdb.NewRangeHead(head, mint, maxt), mint, maxt)
		must(err)
		return q
	}
	ir := tsdb.NewHeadAndOOOIndexReader(head, max(head.MinTime(), mint), mint, maxt, 0)
	cr := tsdb.NewHeadAndOOOChunkReader(head, mint, maxt, nil, nil, 0)
	q, err := tsdb.NewBlockChunkQuerier(combined{head, ir, cr}, mint, maxt)
	must(err)
	return q
}

// Composition trees: H head, A/B/C blocks, S a merge of the DB's overlapping
// blocks, O those blocks inlined, D the real DB querier, arrays nested merges.
var trees = []string{
	`["H","O"]`,
	`["D"]`,
	`["C","B","A","H"]`,
	`["H","S"]`,
	`["S","H"]`,
	`[["B","H"],"A","C"]`,
	`[[["H","C"],"B"],"A"]`,
	`[["A"]]`,
	`["D","A"]`,
	`["H"]`,
	`["A","H"]`,
	`["S","D"]`,
}

type env struct {
	db         *tsdb.DB
	mint, maxt int64
	opened     []func() error
}

func (e *env) overlapping() []*tsdb.Block {
	out := []*tsdb.Block{}
	for _, b := range e.db.Blocks() {
		if b.OverlapsClosedInterval(e.mint, e.maxt) {
			out = append(out, b)
		}
	}
	return out
}

func (e *env) block(name string) *tsdb.Block {
	for _, b := range e.db.Blocks() {
		if b.Meta().ULID.String() == blocks[strings.Index("ABC", name)].ULID {
			return b
		}
	}
	panic("missing block " + name)
}

func (e *env) queriers(node any) []storage.Querier {
	switch n := node.(type) {
	case string:
		switch n {
		case "H":
			return []storage.Querier{headQuerier(e.db.Head(), e.mint, e.maxt)}
		case "D":
			q, err := e.db.Querier(e.mint, e.maxt)
			must(err)
			return []storage.Querier{q}
		case "S", "O":
			qs := []storage.Querier{}
			for _, b := range e.overlapping() {
				q, err := tsdb.NewBlockQuerier(b, e.mint, e.maxt)
				must(err)
				qs = append(qs, q)
			}
			if n == "S" {
				return []storage.Querier{storage.NewMergeQuerier(qs, nil, storage.ChainedSeriesMerge)}
			}
			return qs
		default:
			q, err := tsdb.NewBlockQuerier(e.block(n), e.mint, e.maxt)
			must(err)
			return []storage.Querier{q}
		}
	default:
		qs := []storage.Querier{}
		for _, child := range n.([]any) {
			qs = append(qs, e.queriers(child)...)
		}
		return []storage.Querier{storage.NewMergeQuerier(qs, nil, storage.ChainedSeriesMerge)}
	}
}

func compactor() storage.VerticalChunkSeriesMergeFunc {
	return storage.NewCompactingChunkSeriesMerger(storage.ChainedSeriesMerge)
}

func (e *env) chunkQueriers(node any) []storage.ChunkQuerier {
	switch n := node.(type) {
	case string:
		switch n {
		case "H":
			return []storage.ChunkQuerier{headChunkQuerier(e.db.Head(), e.mint, e.maxt)}
		case "D":
			q, err := e.db.ChunkQuerier(e.mint, e.maxt)
			must(err)
			return []storage.ChunkQuerier{q}
		case "S", "O":
			qs := []storage.ChunkQuerier{}
			for _, b := range e.overlapping() {
				q, err := tsdb.NewBlockChunkQuerier(b, e.mint, e.maxt)
				must(err)
				qs = append(qs, q)
			}
			if n == "S" {
				return []storage.ChunkQuerier{storage.NewMergeChunkQuerier(qs, nil, compactor())}
			}
			return qs
		default:
			q, err := tsdb.NewBlockChunkQuerier(e.block(n), e.mint, e.maxt)
			must(err)
			return []storage.ChunkQuerier{q}
		}
	default:
		qs := []storage.ChunkQuerier{}
		for _, child := range n.([]any) {
			qs = append(qs, e.chunkQueriers(child)...)
		}
		return []storage.ChunkQuerier{storage.NewMergeChunkQuerier(qs, nil, compactor())}
	}
}

func parseTree(tree string) any {
	var node any
	must(json.Unmarshal([]byte(tree), &node))
	return node
}

type filter string

func (f filter) Accept(value string) (bool, float64) {
	if f == "weighted" {
		sum := 0
		for _, b := range []byte(value) {
			sum = (sum + int(b)) % 17
		}
		return len(value)%3 != 2, float64(sum) / 16
	}
	return true, 1
}

type chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type series struct {
	Labels [][2]string `json:"labels"`
	Points []int       `json:"points"`
	Ops    [][]*int    `json:"ops"`
	Error  string      `json:"error,omitempty"`
}
type chunkSeries struct {
	Labels [][2]string `json:"labels"`
	Chunks []int       `json:"chunks"`
	Error  string      `json:"error,omitempty"`
}
type query struct {
	Tree   int           `json:"tree"`
	Range  [2]int64      `json:"range"`
	Mode   int           `json:"mode"`
	Error  string        `json:"error,omitempty"`
	Series []series      `json:"series"`
	Chunks []chunkSeries `json:"chunks,omitempty"`
}
type labelQuery struct {
	Tree     int      `json:"tree"`
	Range    [2]int64 `json:"range"`
	Name     *string  `json:"name"`
	Matchers int      `json:"matchers"`
	Limit    int      `json:"limit"`
	Values   []string `json:"values"`
	Error    string   `json:"error,omitempty"`
}
type result struct {
	Value string  `json:"value"`
	Score float64 `json:"score"`
}
type searchQuery struct {
	Tree    int      `json:"tree"`
	Range   [2]int64 `json:"range"`
	Name    *string  `json:"name"`
	Filter  string   `json:"filter"`
	Order   int      `json:"order"`
	Limit   int      `json:"limit"`
	Results []result `json:"results"`
	Error   string   `json:"error,omitempty"`
}
type source struct {
	Name      string     `json:"name"`
	Intervals [][2]int64 `json:"intervals"`
}
type caseResult struct {
	ID         string        `json:"id"`
	OOO        bool          `json:"ooo"`
	ChunkRange int64         `json:"chunk_range"`
	Sources    []source      `json:"sources"`
	Files      []file        `json:"files"`
	Trees      []string      `json:"trees"`
	Ops        [][]string    `json:"ops"`
	Points     []point       `json:"points"`
	Pool       []chunk       `json:"pool"`
	Queries    []query       `json:"queries"`
	Labels     []labelQuery  `json:"labels"`
	Searches   []searchQuery `json:"searches"`
}

var windows = [][2]int64{{math.MinInt64, math.MaxInt64}, {15, 35}, {25, 45}, {0, 100}, {25, 75}, {45, 61}, {55, 130}, {95, 175}, {150, 200}, {200, 300}}

// Each seek is a consuming seek: Next followed by Seek on the merged iterator.
var opSequences = [][]string{
	{"n", "n", "s38", "n", "n", "s38", "s10", "n"},
	{"s15", "n", "s45", "n", "s45", "s62", "n", "n", "s99", "n"},
	{"n", "s20", "s20", "n", "s61", "n", "s200", "n", "s0"},
	{"n", "n", "n", "s35", "n", "s59", "s60", "n", "s81", "n"},
	{"s-5", "n", "n", "s30", "n", "s70", "n", "s85", "n", "n"},
	{"n", "s5", "n", "s29", "s31", "n", "n", "s66", "n", "s95"},
	{"n", "n", "n", "n", "n", "s52", "n", "n", "n", "s120", "n", "n"},
	{"n", "n", "s105", "n", "s125", "n", "s131", "s149", "n", "s185", "n", "n"},
	{"n", "s55", "n", "n", "s101", "n", "s160", "s100", "n", "s191", "n"},
	{"n", "n", "n", "n", "s41", "n", "s56", "n"},
	{"n", "s26", "n", "s51", "n", "s11", "n"},
}

var labelMatchers = [][]*labels.Matcher{
	{},
	{labels.MustNewMatcher(labels.MatchEqual, "__name__", "only")},
}

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

type collector struct {
	r       *caseResult
	points  map[string]int
	chunks  map[chunk]int
	tempDir string
}

func (c *collector) clean(err error) string {
	return strings.ReplaceAll(err.Error(), c.tempDir, "<dir>")
}

func (c *collector) point(it chunkenc.Iterator, typ chunkenc.ValueType) *int {
	p := read(it, typ)
	raw, err := json.Marshal(p)
	must(err)
	if id, ok := c.points[string(raw)]; ok {
		return &id
	}
	id := len(c.r.Points)
	c.r.Points = append(c.r.Points, p)
	c.points[string(raw)] = id
	return &id
}

// Modes: 0 trimmed, 1 untrimmed, 2 limit 1, 3 limit 2, 4 series-only,
// 5 shard 1 of 2, 6 selection override [20,160).
func selectHints(w [2]int64, mode int) *storage.SelectHints {
	h := &storage.SelectHints{Start: w[0], End: w[1] - 1}
	switch mode {
	case 1:
		h.DisableTrimming = true
	case 2:
		h.Limit = 1
	case 3:
		h.Limit = 2
	case 4:
		h.Func = "series"
	case 5:
		h.ShardCount, h.ShardIndex = 2, 1
	case 6:
		h.Start, h.End = 20, 159
	}
	return h
}

var selectAll = labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")

func (c *collector) samples(q *query, qr storage.Querier) {
	set := qr.Select(context.Background(), true, selectHints(q.Range, q.Mode), selectAll)
	for set.Next() {
		s := set.At()
		out := series{Labels: labelPairs(s.Labels()), Points: []int{}, Ops: [][]*int{}}
		it := s.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			out.Points = append(out.Points, *c.point(it, typ))
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
		if q.Mode <= 1 {
			for _, sequence := range opSequences {
				it = s.Iterator(nil)
				results := []*int{}
				for _, op := range sequence {
					typ := it.Next()
					if op != "n" && typ != chunkenc.ValNone {
						target, err := strconv.ParseInt(op[1:], 10, 64)
						must(err)
						typ = it.Seek(target)
					}
					if typ == chunkenc.ValNone {
						results = append(results, nil)
					} else {
						results = append(results, c.point(it, typ))
					}
					if err := it.Err(); err != nil && out.Error == "" {
						out.Error = c.clean(err)
					}
				}
				out.Ops = append(out.Ops, results)
			}
		}
		q.Series = append(q.Series, out)
	}
	if err := set.Err(); err != nil {
		q.Error = c.clean(err)
	}
}

func (c *collector) chunkSamples(q *query, qr storage.ChunkQuerier) {
	q.Chunks = []chunkSeries{}
	set := qr.Select(context.Background(), true, selectHints(q.Range, q.Mode), selectAll)
	for set.Next() {
		s := set.At()
		out := chunkSeries{Labels: labelPairs(s.Labels()), Chunks: []int{}}
		it := s.Iterator(nil)
		for it.Next() {
			m := it.At()
			ch := chunk{Min: m.MinTime, Max: m.MaxTime, Encoding: uint8(m.Chunk.Encoding()), Hex: hex.EncodeToString(m.Chunk.Bytes())}
			id, ok := c.chunks[ch]
			if !ok {
				id = len(c.r.Pool)
				c.chunks[ch] = id
				c.r.Pool = append(c.r.Pool, ch)
			}
			out.Chunks = append(out.Chunks, id)
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
		q.Chunks = append(q.Chunks, out)
	}
	if err := set.Err(); err != nil && q.Error == "" {
		q.Error = c.clean(err)
	}
}

func (c *collector) labelQuery(qr storage.Querier, r *labelQuery) {
	h := &storage.LabelHints{Limit: r.Limit, LimitSmallest: r.Limit > 0}
	var values []string
	var err error
	if r.Name == nil {
		values, _, err = qr.LabelNames(context.Background(), h, labelMatchers[r.Matchers]...)
	} else {
		values, _, err = qr.LabelValues(context.Background(), *r.Name, h, labelMatchers[r.Matchers]...)
	}
	if err != nil {
		r.Error = c.clean(err)
	}
	r.Values = []string{}
	for _, v := range values {
		r.Values = append(r.Values, strings.Clone(v))
	}
}

func (c *collector) searchQuery(qr storage.Querier, r *searchQuery) {
	h := &storage.SearchHints{Limit: r.Limit, OrderBy: storage.Ordering(r.Order)}
	if r.Filter != "all" {
		h.Filter = filter(r.Filter)
	}
	s, ok := qr.(storage.Searcher)
	if !ok {
		panic("merged querier is not a Searcher")
	}
	var set storage.SearchResultSet
	if r.Name == nil {
		set = s.SearchLabelNames(context.Background(), h)
	} else {
		set = s.SearchLabelValues(context.Background(), *r.Name, h)
	}
	r.Results = []result{}
	for set.Next() {
		r.Results = append(r.Results, result{Value: strings.Clone(set.At().Value), Score: set.At().Score})
	}
	if err := set.Err(); err != nil {
		r.Error = c.clean(err)
	}
	must(set.Close())
}

func (c *collector) run(input string) {
	temp, err := os.MkdirTemp("", "merge-querier-go-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.MinBlockDuration = c.r.ChunkRange
	opts.MaxBlockDuration = c.r.ChunkRange
	opts.FloatChunkEncoding = chunkenc.EncXOR
	opts.OutOfOrderTimeWindow = 100000
	opts.EnableSharding = true
	db, err := tsdb.Open(temp, logger, nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	if len(db.Blocks()) != 3 {
		panic("expected three blocks")
	}
	head := db.Head()
	if c.r.OOO != (head.MinOOOTime() <= head.MaxOOOTime()) {
		panic("unexpected out-of-order head bounds")
	}
	srcName, metric := "src", "__name__"
	for ti, tree := range trees {
		node := parseTree(tree)
		for _, w := range windows {
			e := &env{db: db, mint: w[0], maxt: w[1] - 1}
			for mode := 0; mode < 7; mode++ {
				q := query{Tree: ti, Range: w, Mode: mode, Series: []series{}}
				qr := storage.NewMergeQuerier(e.queriers(node), nil, storage.ChainedSeriesMerge)
				c.samples(&q, qr)
				must(qr.Close())
				if mode <= 1 || mode == 5 {
					cq := storage.NewMergeChunkQuerier(e.chunkQueriers(node), nil, compactor())
					c.chunkSamples(&q, cq)
					must(cq.Close())
				}
				c.r.Queries = append(c.r.Queries, q)
			}
			qr := storage.NewMergeQuerier(e.queriers(node), nil, storage.ChainedSeriesMerge)
			for _, name := range []*string{nil, &metric, &srcName} {
				for matchers := range labelMatchers {
					for _, limit := range []int{0, 1, 2} {
						r := labelQuery{Tree: ti, Range: w, Name: name, Matchers: matchers, Limit: limit}
						c.labelQuery(qr, &r)
						c.r.Labels = append(c.r.Labels, r)
					}
				}
			}
			for _, name := range []*string{nil, &metric, &srcName} {
				for _, f := range []string{"all", "weighted"} {
					for order := 0; order < 3; order++ {
						for _, limit := range []int{0, 2} {
							r := searchQuery{Tree: ti, Range: w, Name: name, Filter: f, Order: order, Limit: limit}
							c.searchQuery(qr, &r)
							c.r.Searches = append(c.r.Searches, r)
						}
					}
				}
			}
			must(qr.Close())
		}
	}
	// The flat head-then-blocks emulation must equal the real DB querier.
	perTree := len(c.r.Queries) / len(trees)
	for i := 0; i < perTree; i++ {
		a, b := c.r.Queries[i], c.r.Queries[perTree+i]
		a.Tree, b.Tree = 0, 0
		ja, err := json.Marshal(a)
		must(err)
		jb, err := json.Marshal(b)
		must(err)
		if string(ja) != string(jb) {
			panic(fmt.Sprintf("head emulation differs from DB.Querier in %s query %d", c.r.ID, i))
		}
	}
	perTree = len(c.r.Labels) / len(trees)
	for i := 0; i < perTree; i++ {
		a, b := c.r.Labels[i], c.r.Labels[perTree+i]
		if !slices.Equal(a.Values, b.Values) || a.Error != b.Error {
			panic("head emulation labels differ from DB.Querier in " + c.r.ID)
		}
	}
	perTree = len(c.r.Searches) / len(trees)
	for i := 0; i < perTree; i++ {
		a, b := c.r.Searches[i], c.r.Searches[perTree+i]
		if !slices.Equal(a.Results, b.Results) || a.Error != b.Error {
			panic("head emulation search differs from DB.Querier in " + c.r.ID)
		}
	}
}

var full = tombstones.Interval{Mint: math.MinInt64, Maxt: math.MaxInt64}

type variant struct {
	stones [3]tombstones.Intervals
	head   tombstones.Intervals
}

// Valid, reversed and extreme intervals. Reversed intervals leave positioned
// sources before a gap, where Go's Seek alone differs from Next then Seek.
var variants = []variant{
	{},
	{[3]tombstones.Intervals{{{Mint: 50, Maxt: 30}}, {{Mint: 20, Maxt: 20}}, nil}, tombstones.Intervals{{Mint: 150, Maxt: 130}}},
	{[3]tombstones.Intervals{{{Mint: 40, Maxt: 0}}, nil, {{Mint: 95, Maxt: 5}, {Mint: 20, Maxt: 20}}}, tombstones.Intervals{{Mint: 195, Maxt: 100}}},
	{[3]tombstones.Intervals{nil, {{Mint: 30, Maxt: 50}, {Mint: 62, Maxt: 58}}, nil}, tombstones.Intervals{{Mint: 150, Maxt: 100}, {Mint: 105, Maxt: 125}}},
	{[3]tombstones.Intervals{{{Mint: 0, Maxt: 0}}, nil, {full}}, nil},
	{[3]tombstones.Intervals{{{Mint: 60, Maxt: 40}}, {{Mint: 70, Maxt: 10}}, nil}, tombstones.Intervals{{Mint: math.MaxInt64, Maxt: math.MinInt64}, {Mint: 160, Maxt: 170}}},
}

func pairs(ivs tombstones.Intervals) [][2]int64 {
	out := [][2]int64{}
	for _, iv := range ivs {
		out = append(out, [2]int64{iv.Mint, iv.Maxt})
	}
	return out
}

func main() {
	if len(os.Args) != 2 || runtime.Version() != "go1.26.11" {
		panic("usage: generator NEW_OUTPUT_DIRECTORY; requires Go 1.26.11")
	}
	revision, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(revision)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	f, err := os.OpenFile(filepath.Join(root, "cases.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	work := filepath.Join(root, "work")
	must(os.Mkdir(work, 0755))
	n := 0
	// The head chunk range changes physical head chunks and deletion cursors.
	for _, chunkRange := range []int64{30, 7200000} {
		for _, ooo := range []bool{false, true} {
			for vi, v := range variants {
				input := filepath.Join(work, fmt.Sprint(n))
				must(os.Mkdir(input, 0755))
				r := caseResult{ID: fmt.Sprintf("range=%d/ooo=%v/%d", chunkRange, ooo, vi), OOO: ooo, ChunkRange: chunkRange, Sources: []source{}, Trees: trees, Ops: opSequences,
					Points: []point{}, Pool: []chunk{}, Queries: []query{}, Labels: []labelQuery{}, Searches: []searchQuery{}}
				for i, b := range blocks {
					writeBlock(input, b, sourceNames[i], v.stones[i])
					r.Sources = append(r.Sources, source{Name: b.ULID, Intervals: pairs(v.stones[i])})
				}
				writeHead(input, v.head, ooo)
				r.Sources = append(r.Sources, source{Name: "head", Intervals: pairs(v.head)})
				r.Files = files(input)
				c := collector{r: &r, points: map[string]int{}, chunks: map[chunk]int{}}
				c.run(input)
				must(enc.Encode(r))
				must(os.RemoveAll(input))
				n++
			}
		}
	}
	must(os.Remove(work))
	must(f.Sync())
	fmt.Fprintln(os.Stderr, "complete", n, "cases")
}
