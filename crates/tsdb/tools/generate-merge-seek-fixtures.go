// Export actual Go chain-merge iteration over several sources with malformed tombstones.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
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
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func floats(values []float64) []string {
	out := []string{}
	for _, v := range values {
		out = append(out, bits(v))
	}
	return out
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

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
	if typ == chunkenc.ValFloat {
		p.Kind = "scalar"
		_, v := it.At()
		p.Value = bits(v)
	} else if typ == chunkenc.ValHistogram {
		_, h := it.AtHistogram(nil)
		p.Kind = "integer"
		p.Hint = h.CounterResetHint
		p.Schema = h.Schema
		p.Threshold = bits(h.ZeroThreshold)
		p.Sum = bits(h.Sum)
		p.Count = h.Count
		p.Zero = h.ZeroCount
		p.Positive = h.PositiveSpans
		p.Negative = h.NegativeSpans
		p.PB = h.PositiveBuckets
		p.NB = h.NegativeBuckets
		p.Custom = floats(h.CustomValues)
	} else {
		_, h := it.AtFloatHistogram(nil)
		p.Kind = "float"
		p.Hint = h.CounterResetHint
		p.Schema = h.Schema
		p.Threshold = bits(h.ZeroThreshold)
		p.Sum = bits(h.Sum)
		p.Count = bits(h.Count)
		p.Zero = bits(h.ZeroCount)
		p.Positive = h.PositiveSpans
		p.Negative = h.NegativeSpans
		p.PB = floats(h.PositiveBuckets)
		p.NB = floats(h.NegativeBuckets)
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

// Block sources share the series f (scalar), g (float histogram) and h (integer histogram).
type blockSpec struct {
	ULID  string  `json:"ulid"`
	Src   int     `json:"src"`
	Times []int64 `json:"times"`
	Per   int     `json:"samples_per_chunk"`
}

const blockReset, headReset = 50, 150
const blockMax = 100

var (
	blockA = blockSpec{"01JA0000000000000000000001", 1, []int64{0, 10, 20, 30, 40, 50, 60, 70, 80, 90}, 4}
	blockB = blockSpec{"01JA0000000000000000000002", 2, []int64{5, 25, 30, 45, 60, 65, 85}, 3}
	blockC = blockSpec{"01JA0000000000000000000003", 3, []int64{0, 30, 35, 60, 95}, 2}
	// The pair layout has no duplicate timestamps, so block A stays positioned.
	pairA = blockSpec{"01JA0000000000000000000001", 1, []int64{0, 10, 20, 30, 40, 50}, 3}
	pairB = blockSpec{"01JA0000000000000000000002", 2, []int64{25}, 1}
)
var headTimes = []int64{100, 110, 120, 130, 140, 150, 160, 170, 180, 190}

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
		case "f":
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
	case "f":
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
		// A counter reset starts a new chunk with a reset header.
		b.metas = append(b.metas, chunks.Meta{Chunk: next, MinTime: t})
		b.chunk, b.n = next, 0
	}
	b.metas[len(b.metas)-1].MaxTime = t
	b.n++
}

func writeBlock(root string, s blockSpec, ivs tombstones.Intervals) {
	dir := filepath.Join(root, s.ULID)
	must(os.MkdirAll(dir, 0755))
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	for _, sym := range append([]string{"__name__"}, names...) {
		must(iw.AddSymbol(sym))
	}
	numChunks := 0
	for i, name := range names {
		b := builder{}
		for _, t := range s.Times {
			b.add(name, t, s, s.Per)
		}
		must(cw.WriteChunks(b.metas...))
		must(iw.AddSeries(storage.SeriesRef(i+1), labels.FromStrings("__name__", name), b.metas...))
		numChunks += len(b.metas)
	}
	must(iw.Close())
	must(cw.Close())
	meta := fmt.Sprintf(`{"version":1,"ulid":"%s","minTime":0,"maxTime":%d,"stats":{"numSeries":3,"numChunks":%d,"numSamples":%d},"compaction":{"level":1,"sources":["%s"]}}`,
		s.ULID, blockMax, numChunks, 3*len(s.Times), s.ULID)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte(meta), 0644))
	stones := tombstones.NewMemTombstones()
	if len(ivs) > 0 {
		// Tombstones need the actual series references from the block index.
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

func writeHead(root string, ivs tombstones.Intervals) {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	refs := []record.RefSeries{}
	for i, name := range names {
		refs = append(refs, record.RefSeries{Ref: chunks.HeadSeriesRef(i + 1), Labels: labels.FromStrings("__name__", name)})
	}
	must(wal.Log(enc.Series(refs, nil)))
	for _, t := range headTimes {
		must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: t, V: scalarAt(t, 9)}}, nil)))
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
}

type file struct {
	Path string `json:"path"`
	Hex  string `json:"hex"`
	Size int    `json:"size"`
}

// Record files with trailing zero bytes omitted.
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

type sampleSeries struct {
	Labels [][2]string `json:"labels"`
	Points []int       `json:"points"`
	Ops    [][]*int    `json:"ops"`
	Error  string      `json:"error,omitempty"`
}
type query struct {
	Start     int64          `json:"start"`
	End       int64          `json:"end"`
	Untrimmed bool           `json:"untrimmed"`
	Error     string         `json:"error,omitempty"`
	Series    []sampleSeries `json:"series"`
}
type policyResult struct {
	Policy  string  `json:"policy"`
	Error   string  `json:"error,omitempty"`
	Queries []query `json:"queries"`
}
type source struct {
	Name      string     `json:"name"`
	Intervals [][2]int64 `json:"intervals"`
}
type result struct {
	ID       string         `json:"id"`
	Layout   string         `json:"layout"`
	Head     bool           `json:"head"`
	Sources  []source       `json:"sources"`
	Files    []file         `json:"files"`
	Ops      [][]string     `json:"ops"`
	Points   []point        `json:"points"`
	Policies []policyResult `json:"policies"`
}

var windows = [][2]int64{{math.MinInt64, math.MaxInt64}, {15, 35}, {25, 45}, {0, 100}, {25, 75}, {45, 61}, {55, 130}, {95, 175}}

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

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

type collector struct {
	r       *result
	points  map[string]int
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

func (c *collector) samples(q *query, qr storage.Querier) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+"))
	for set.Next() {
		s := set.At()
		out := sampleSeries{Labels: labelPairs(s.Labels()), Points: []int{}, Ops: [][]*int{}}
		it := s.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			out.Points = append(out.Points, *c.point(it, typ))
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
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
		q.Series = append(q.Series, out)
	}
	if err := set.Err(); err != nil {
		q.Error = c.clean(err)
	}
}

func (c *collector) guard(p *policyResult, f func()) {
	defer func() {
		if v := recover(); v != nil {
			p.Error = strings.ReplaceAll(fmt.Sprint("panic: ", v), c.tempDir, "<dir>")
			p.Queries = []query{}
		}
	}()
	f()
}

func (c *collector) defaultDB(input string) policyResult {
	p := policyResult{Policy: "db", Queries: []query{}}
	temp, err := os.MkdirTemp("", "merge-seek-go-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		opts := tsdb.DefaultOptions()
		opts.NoLockfile = true
		opts.WALSegmentSize = 32768
		opts.WALReplayConcurrency = 1
		opts.HeadChunksWriteQueueSize = 0
		opts.MinBlockDuration = 30
		opts.MaxBlockDuration = 30
		opts.FloatChunkEncoding = chunkenc.EncXOR
		db, err := tsdb.Open(temp, logger, nil, opts, nil)
		if err != nil {
			p.Error = c.clean(err)
			return
		}
		defer db.Close()
		db.DisableCompactions()
		for _, w := range windows {
			for _, untrimmed := range []bool{false, true} {
				q := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}}
				qr, err := db.Querier(q.Start, q.End-1)
				if err != nil {
					q.Error = c.clean(err)
				} else {
					c.samples(&q, qr)
					must(qr.Close())
				}
				p.Queries = append(p.Queries, q)
			}
		}
	})
	return p
}

// A second Querier on the same DBReadOnly is avoided; every query reopens it.
func (c *collector) readOnly(input string) policyResult {
	p := policyResult{Policy: "read-only", Queries: []query{}}
	temp, err := os.MkdirTemp("", "merge-seek-go-ro-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		for _, w := range windows {
			for _, untrimmed := range []bool{false, true} {
				q := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}}
				db, err := tsdb.OpenDBReadOnly(temp, "", logger)
				if err != nil {
					p.Error = c.clean(err)
					return
				}
				qr, err := db.Querier(q.Start, q.End-1)
				if err != nil {
					q.Error = c.clean(err)
				} else {
					c.samples(&q, qr)
					must(qr.Close())
				}
				must(db.Close())
				p.Queries = append(p.Queries, q)
			}
		}
	})
	return p
}

var full = tombstones.Interval{Mint: math.MinInt64, Maxt: math.MaxInt64}

// Valid, reversed and extreme block intervals over the 0..100 grid. Go's
// deletion Next drops a reversed [a,b] once a sample exceeds b, while Seek keeps
// a sample in (b,a) without checking later intervals, so reversed intervals end
// at sample times to leave positioned sources before such a gap.
var pool = tombstones.Intervals{
	{Mint: 20, Maxt: 20}, {Mint: 30, Maxt: 50}, {Mint: 50, Maxt: 30}, {Mint: 40, Maxt: 0}, full,
	{Mint: math.MaxInt64, Maxt: math.MinInt64}, {Mint: 95, Maxt: 5}, {Mint: 62, Maxt: 58}, {Mint: -10, Maxt: -5},
	{Mint: 0, Maxt: 0}, {Mint: 60, Maxt: 40}, {Mint: 45, Maxt: 55}, {Mint: 50, Maxt: 25}, {Mint: 70, Maxt: 10},
}

// The empty sequence, every single interval and every ordered pair.
func sequences() []tombstones.Intervals {
	out := []tombstones.Intervals{{}}
	for _, a := range pool {
		out = append(out, tombstones.Intervals{a})
	}
	for _, a := range pool {
		for _, b := range pool {
			out = append(out, tombstones.Intervals{a, b})
		}
	}
	return out
}

// Head intervals avoid the full range: a WAL full-range stone deletes the series
// asynchronously. [125,0] ends before the head minimum, so Go replay drops it.
func headSequences() []tombstones.Intervals {
	out := []tombstones.Intervals{{}}
	singles := tombstones.Intervals{
		{Mint: 120, Maxt: 120}, {Mint: 130, Maxt: 150}, {Mint: 150, Maxt: 130}, {Mint: 170, Maxt: 105},
		{Mint: math.MaxInt64, Maxt: math.MinInt64}, {Mint: 125, Maxt: 0}, {Mint: 195, Maxt: 95},
	}
	for _, a := range singles {
		out = append(out, tombstones.Intervals{a})
	}
	return append(out,
		tombstones.Intervals{{Mint: 150, Maxt: 130}, {Mint: 120, Maxt: 120}},
		tombstones.Intervals{{Mint: 170, Maxt: 105}, {Mint: 150, Maxt: 130}},
		tombstones.Intervals{{Mint: 120, Maxt: 120}, {Mint: 170, Maxt: 105}},
		// The head source stays positioned at 100 or 130 before a reversed gap.
		tombstones.Intervals{{Mint: 195, Maxt: 100}},
		tombstones.Intervals{{Mint: 150, Maxt: 100}, {Mint: 105, Maxt: 125}},
		tombstones.Intervals{{Mint: 150, Maxt: 130}, {Mint: 135, Maxt: 145}},
		tombstones.Intervals{{Mint: 195, Maxt: 100}, {Mint: 160, Maxt: 170}},
	)
}

type spec struct {
	id     string
	layout string
	blocks []blockSpec
	stones []tombstones.Intervals
	head   bool
	hivs   tombstones.Intervals
}

func specs() []spec {
	seqs := sequences()
	single := func(i int) tombstones.Intervals {
		if i < 0 {
			return nil
		}
		return tombstones.Intervals{pool[i]}
	}
	pair := []blockSpec{pairA, pairB}
	two := []blockSpec{blockA, blockB}
	three := []blockSpec{blockA, blockB, blockC}
	out := []spec{}
	for i, s := range seqs {
		out = append(out, spec{id: fmt.Sprintf("pair/a/%d", i), layout: "pair", blocks: pair, stones: []tombstones.Intervals{s, nil}})
	}
	for i, s := range seqs {
		out = append(out, spec{id: fmt.Sprintf("two/a/%d", i), layout: "two", blocks: two, stones: []tombstones.Intervals{s, nil}})
	}
	for i, s := range seqs[1:] {
		out = append(out, spec{id: fmt.Sprintf("two/b/%d", i+1), layout: "two", blocks: two, stones: []tombstones.Intervals{nil, s}})
	}
	for i := range pool {
		for j := range pool {
			out = append(out, spec{id: fmt.Sprintf("two/ab/%d-%d", i, j), layout: "two", blocks: two, stones: []tombstones.Intervals{single(i), single(j)}})
		}
	}
	for i, s := range seqs {
		out = append(out, spec{id: fmt.Sprintf("three/abc/%d", i), layout: "three", blocks: three,
			stones: []tombstones.Intervals{s, {{Mint: 50, Maxt: 30}}, {{Mint: 95, Maxt: 5}, {Mint: 20, Maxt: 20}}}})
	}
	for i := range pool {
		for j := range pool {
			out = append(out, spec{id: fmt.Sprintf("three/bc/%d-%d", i, j), layout: "three", blocks: three,
				stones: []tombstones.Intervals{{{Mint: 40, Maxt: 0}}, single(i), single(j)}})
		}
	}
	for i := -1; i < len(pool); i++ {
		for j, h := range headSequences() {
			out = append(out, spec{id: fmt.Sprintf("head/%d-%d", i+1, j), layout: "head", blocks: two, stones: []tombstones.Intervals{single(i), nil}, head: true, hivs: h})
		}
	}
	for i := range pool {
		out = append(out, spec{id: fmt.Sprintf("head/b/%d", i), layout: "head", blocks: two,
			stones: []tombstones.Intervals{{{Mint: 50, Maxt: 30}}, single(i)}, head: true, hivs: tombstones.Intervals{{Mint: 150, Maxt: 130}}})
	}
	return out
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
	for _, s := range specs() {
		input := filepath.Join(work, fmt.Sprint(n))
		must(os.Mkdir(input, 0755))
		r := result{ID: s.id, Layout: s.layout, Head: s.head, Sources: []source{}, Ops: opSequences, Points: []point{}}
		for i, b := range s.blocks {
			writeBlock(input, b, s.stones[i])
			r.Sources = append(r.Sources, source{Name: b.ULID, Intervals: pairs(s.stones[i])})
		}
		if s.head {
			writeHead(input, s.hivs)
			r.Sources = append(r.Sources, source{Name: "head", Intervals: pairs(s.hivs)})
		} else {
			// DBReadOnly requires a WAL directory; Rust recreates it.
			must(os.Mkdir(filepath.Join(input, "wal"), 0755))
		}
		r.Files = files(input)
		c := collector{r: &r, points: map[string]int{}}
		r.Policies = []policyResult{c.readOnly(input), c.defaultDB(input)}
		must(enc.Encode(r))
		must(os.RemoveAll(input))
		n++
	}
	must(os.Remove(work))
	must(f.Sync())
	fmt.Fprintln(os.Stderr, "complete", n, "cases")
}
