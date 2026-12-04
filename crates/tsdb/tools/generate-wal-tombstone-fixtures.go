// Export actual Go head replay of WAL tombstones, including reversed intervals.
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

// Input layout description. Every layout has persisted head chunks and a WBL.
type layout struct {
	Name       string `json:"name"`
	ST         bool   `json:"st_records"`
	Checkpoint *int64 `json:"checkpoint_mint"`
	Block      bool   `json:"block"`
	WBLStones  bool   `json:"wbl_tombstones"`
	Recreate   bool   `json:"recreate"`
}

func layouts() []layout {
	m25, m30 := int64(25), int64(30)
	return []layout{
		{Name: "wal"},
		{Name: "checkpoint-25", ST: true, Checkpoint: &m25},
		{Name: "checkpoint-30", ST: true, Checkpoint: &m30},
		{Name: "block-30", ST: true, Block: true},
		{Name: "wbl-tombstones", ST: true, WBLStones: true},
		{Name: "recreate", ST: true, Recreate: true},
	}
}

var inOrder = []int64{0, 10, 20, 30, 40, 50}

func startAt(t int64, src int) int64 {
	if t%20 == 0 {
		return 0
	}
	return t - int64(src%5) - 1
}
func scalarAt(t int64, src int) float64 { return float64(src*1000) + float64(t) + 0.25 }
func histogramAt(t int64, src int) *histogram.Histogram {
	count := uint64(10 + t)
	if t >= 30 {
		// A counter reset at 30 produces a reset hint.
		count = uint64(1 + t - 30)
	}
	if t < 0 {
		count = 5
	}
	return &histogram.Histogram{Count: count, Sum: float64(src*1000) + float64(t) + 0.5, Schema: 1, ZeroThreshold: 0.001,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
}

type writer struct {
	enc record.Encoder
}

func (w writer) sample(log *wlog.WL, ref chunks.HeadSeriesRef, kind string, t int64, src int) {
	st := startAt(t, src)
	switch kind {
	case "scalar":
		must(log.Log(w.enc.Samples([]record.RefSample{{Ref: ref, T: t, ST: st, V: scalarAt(t, src)}}, nil)))
	case "integer":
		b, custom := w.enc.HistogramSamples([]record.RefHistogramSample{{Ref: ref, T: t, ST: st, H: histogramAt(t, src)}}, nil)
		if len(custom) > 0 {
			panic("unexpected custom buckets")
		}
		must(log.Log(b))
	case "float":
		b, custom := w.enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: ref, T: t, ST: st, FH: histogramAt(t, src).ToFloat(nil)}}, nil)
		if len(custom) > 0 {
			panic("unexpected custom buckets")
		}
		must(log.Log(b))
	}
}

const blockULID = "01JA0000000000000000000001"

func writeBlock(dir string) {
	must(os.MkdirAll(dir, 0755))
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	must(iw.AddSymbol("__name__"))
	must(iw.AddSymbol("blk"))
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	must(err)
	for _, t := range []int64{0, 10, 20} {
		app.Append(0, t, scalarAt(t, 90))
	}
	metas := []chunks.Meta{{Chunk: c, MinTime: 0, MaxTime: 20}}
	must(cw.WriteChunks(metas...))
	must(iw.AddSeries(1, labels.FromStrings("__name__", "blk"), metas...))
	must(iw.Close())
	must(cw.Close())
	meta := fmt.Sprintf(`{"version":1,"ulid":"%s","minTime":0,"maxTime":30,"stats":{"numSeries":1,"numChunks":1,"numSamples":3},"compaction":{"level":1,"sources":["%s"]}}`, blockULID, blockULID)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte(meta), 0644))
	_, err = tombstones.WriteFile(logger, dir, tombstones.NewMemTombstones())
	must(err)
}

var full = tombstones.Interval{Mint: math.MinInt64, Maxt: math.MaxInt64}

// Split a sequence across two records. Go decodes one interval per stone, so
// every full-range interval deletes its series. Later records would race with
// the asynchronous deletion, so a first half containing one keeps everything.
func split(ivs tombstones.Intervals) (tombstones.Intervals, tombstones.Intervals) {
	k := (len(ivs) + 1) / 2
	if slices.Contains(ivs[:k], full) {
		k = len(ivs)
	}
	return ivs[:k], ivs[k:]
}

func writeInput(root string, l layout, ivs tombstones.Intervals) {
	must(os.Mkdir(root, 0755))
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(root, "wbl"), 32768, compression.None)
	must(err)
	mapper, err := chunks.NewChunkDiskMapper(nil, filepath.Join(root, "chunks_head"), chunkenc.NewPool(), chunks.DefaultWriteBufferSize, 0)
	must(err)
	w := writer{enc: record.Encoder{EnableSTStorage: l.ST}}
	type spec struct {
		ref   chunks.HeadSeriesRef
		name  string
		kind  string
		times []int64
	}
	// Go allocates a fresh ID for the zero ref; its samples stay unknown.
	specs := []spec{
		{1, "f", "scalar", inOrder}, {2, "h", "integer", inOrder}, {3, "g", "float", inOrder},
		{4, "p", "scalar", inOrder}, {5, "ph", "integer", inOrder}, {6, "o", "scalar", inOrder},
		{7, "oh", "integer", inOrder}, {8, "e", "", nil}, {9, "old", "scalar", []int64{0, 10, 20}},
		{0, "z", "scalar", inOrder},
	}
	refs := []record.RefSeries{}
	for _, s := range specs {
		refs = append(refs, record.RefSeries{Ref: s.ref, Labels: labels.FromStrings("__name__", s.name)})
	}
	must(wal.Log(w.enc.Series(refs, nil)))
	// Persisted in-order head chunks overlap the first WAL samples.
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	must(err)
	for _, t := range []int64{0, 10, 20} {
		app.Append(0, t, scalarAt(t, 50))
	}
	mapper.WriteChunk(4, 0, 20, c, false, must)
	hc := chunkenc.NewHistogramChunk()
	happ, err := hc.Appender()
	must(err)
	for _, t := range []int64{0, 10, 20} {
		next, _, a, err := happ.AppendHistogram(nil, 0, t, histogramAt(t, 51), false)
		must(err)
		if next != nil {
			panic("persisted histogram split")
		}
		happ = a
	}
	mapper.WriteChunk(5, 0, 20, hc, false, must)
	fRef, hRef := storage.SeriesRef(1), storage.SeriesRef(2)
	if l.Recreate {
		// Delete f directly and h through an alias, then recreate both.
		for i, s := range specs[:2] {
			for _, t := range s.times {
				w.sample(wal, s.ref, s.kind, t, i+1)
			}
		}
		must(wal.Log(w.enc.Series([]record.RefSeries{{Ref: 21, Labels: labels.FromStrings("__name__", "h")}}, nil)))
		must(wal.Log(w.enc.Tombstones([]tombstones.Stone{{Ref: 1, Intervals: tombstones.Intervals{full}}, {Ref: 21, Intervals: tombstones.Intervals{full}}}, nil)))
		must(wal.Log(w.enc.Series([]record.RefSeries{{Ref: 30, Labels: labels.FromStrings("__name__", "f")}, {Ref: 31, Labels: labels.FromStrings("__name__", "h")}}, nil)))
		fRef, hRef = 30, 31
	}
	stones := func(first storage.SeriesRef, ivs tombstones.Intervals) []tombstones.Stone {
		out := []tombstones.Stone{}
		for _, ref := range []storage.SeriesRef{first, hRef, 3, 4, 5, 6, 7, 0, 8, 9, 10, 40, 99} {
			out = append(out, tombstones.Stone{Ref: ref, Intervals: slices.Clone(ivs)})
		}
		return out
	}
	a, b := split(ivs)
	if len(a) > 0 {
		must(wal.Log(w.enc.Tombstones(stones(fRef, a), nil)))
	}
	// Ref 20 duplicates f before its samples; a duplicate record resets head samples.
	must(wal.Log(w.enc.Series([]record.RefSeries{{Ref: 20, Labels: labels.FromStrings("__name__", "f")}}, nil)))
	aliasTime := int64(55)
	if l.Recreate {
		for _, t := range []int64{60, 70, 80} {
			w.sample(wal, 30, "scalar", t, 30)
			w.sample(wal, 31, "integer", t, 31)
		}
		aliasTime = 85
	}
	for i, s := range specs {
		if l.Recreate && i < 2 {
			continue
		}
		for _, t := range s.times {
			w.sample(wal, s.ref, s.kind, t, i+1)
		}
	}
	w.sample(wal, 20, "scalar", aliasTime, 20)
	if l.Checkpoint != nil {
		_, err := wal.NextSegment()
		must(err)
	}
	// The late series is unknown to the first tombstone record.
	must(wal.Log(w.enc.Series([]record.RefSeries{{Ref: 40, Labels: labels.FromStrings("__name__", "late")}}, nil)))
	for _, t := range inOrder {
		w.sample(wal, 40, "scalar", t, 40)
	}
	if len(b) > 0 {
		must(wal.Log(w.enc.Tombstones(stones(20, b), nil)))
	}
	for i, t := range []int64{35, 5, 25, -5, 15, 45, 15} {
		w.sample(wbl, 6, "scalar", t, 60+i)
		w.sample(wbl, 7, "integer", t, 70+i)
	}
	if l.WBLStones {
		// Go ignores tombstone records in the WBL.
		must(wbl.Log(w.enc.Tombstones([]tombstones.Stone{{Ref: 1, Intervals: tombstones.Intervals{full}}, {Ref: 6, Intervals: tombstones.Intervals{{Mint: 0, Maxt: 100}}}, {Ref: 7, Intervals: tombstones.Intervals{{Mint: 40, Maxt: 0}}}}, nil)))
	}
	if l.Checkpoint != nil {
		_, err := wlog.Checkpoint(logger, wal, 0, 0, func(chunks.HeadSeriesRef) bool { return true }, *l.Checkpoint, true)
		must(err)
		must(wal.Truncate(1))
	}
	must(mapper.Close())
	must(wal.Close())
	must(wbl.Close())
	if l.Block {
		writeBlock(filepath.Join(root, blockULID))
	}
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

type encoded struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type headSeries struct {
	Ref       uint64      `json:"ref"`
	Labels    [][2]string `json:"labels"`
	Intervals [][2]int64  `json:"intervals,omitempty"`
}
type sampleSeries struct {
	Labels [][2]string `json:"labels"`
	Points []int       `json:"points"`
	Seek   [][]*int    `json:"seek"`
	Error  string      `json:"error,omitempty"`
}
type chunkSeries struct {
	Labels [][2]string `json:"labels"`
	Chunks []int       `json:"chunks"`
	Error  string      `json:"error,omitempty"`
}
type query struct {
	Start      int64          `json:"start"`
	End        int64          `json:"end"`
	Untrimmed  bool           `json:"untrimmed"`
	Error      string         `json:"error,omitempty"`
	Series     []sampleSeries `json:"series"`
	ChunkError string         `json:"chunk_error,omitempty"`
	Chunks     []chunkSeries  `json:"chunk_series"`
}
type policyResult struct {
	Policy     string       `json:"policy"`
	Error      string       `json:"error,omitempty"`
	Series     []headSeries `json:"head_series,omitempty"`
	Tombstones []headSeries `json:"tombstones,omitempty"`
	HeadMin    *int64       `json:"head_min_time,omitempty"`
	NextRef    *uint64      `json:"next_series_ref,omitempty"`
	Queries    []query      `json:"queries"`
}
type result struct {
	ID        string         `json:"id"`
	Layout    layout         `json:"layout"`
	Intervals [][2]int64     `json:"intervals"`
	Files     []file         `json:"files"`
	Targets   [][]int64      `json:"targets"`
	Points    []point        `json:"points"`
	Chunks    []encoded      `json:"chunks"`
	Policies  []policyResult `json:"policies"`
}

var windows = [][2]int64{{math.MinInt64, math.MaxInt64}, {1, 50}, {15, 35}, {0, 21}, {29, 86}}
var targets = [][]int64{{-1, -1, 11, 0, 35, 90}, {11, 35, 5, 49, 90, -1}, {40, 0, 10, 61, 0, 85}}

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

type collector struct {
	r       *result
	points  map[string]int
	chunks  map[encoded]int
	tempDir string
}

func (c *collector) clean(err error) string {
	return strings.ReplaceAll(err.Error(), c.tempDir, "<dir>")
}
func (c *collector) point(it chunkenc.Iterator, typ chunkenc.ValueType) int {
	p := read(it, typ)
	raw, err := json.Marshal(p)
	must(err)
	if id, ok := c.points[string(raw)]; ok {
		return id
	}
	id := len(c.r.Points)
	c.r.Points = append(c.r.Points, p)
	c.points[string(raw)] = id
	return id
}
func (c *collector) chunk(e encoded) int {
	if id, ok := c.chunks[e]; ok {
		return id
	}
	id := len(c.r.Chunks)
	c.r.Chunks = append(c.r.Chunks, e)
	c.chunks[e] = id
	return id
}

func matcher() *labels.Matcher { return labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+") }

func (c *collector) samples(q *query, qr storage.Querier) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, matcher())
	for set.Next() {
		s := set.At()
		out := sampleSeries{Labels: labelPairs(s.Labels()), Points: []int{}, Seek: [][]*int{}}
		it := s.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			out.Points = append(out.Points, c.point(it, typ))
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
		for _, sequence := range targets {
			it = s.Iterator(nil)
			seeks := []*int{}
			for _, target := range sequence {
				typ := it.Next()
				if typ != chunkenc.ValNone {
					typ = it.Seek(target)
				}
				if typ == chunkenc.ValNone {
					seeks = append(seeks, nil)
				} else {
					id := c.point(it, typ)
					seeks = append(seeks, &id)
				}
				if err := it.Err(); err != nil && out.Error == "" {
					out.Error = c.clean(err)
				}
			}
			out.Seek = append(out.Seek, seeks)
		}
		q.Series = append(q.Series, out)
	}
	if err := set.Err(); err != nil {
		q.Error = c.clean(err)
	}
}
func (c *collector) chunkSet(q *query, qr storage.ChunkQuerier) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, matcher())
	for set.Next() {
		s := set.At()
		out := chunkSeries{Labels: labelPairs(s.Labels()), Chunks: []int{}}
		it := s.Iterator(nil)
		for it.Next() {
			m := it.At()
			out.Chunks = append(out.Chunks, c.chunk(encoded{m.MinTime, m.MaxTime, uint8(m.Chunk.Encoding()), hex.EncodeToString(m.Chunk.Bytes())}))
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
		q.Chunks = append(q.Chunks, out)
	}
	if err := set.Err(); err != nil {
		q.ChunkError = c.clean(err)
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

func (c *collector) defaultDB(input string, modern bool) policyResult {
	name := "db-classic"
	if modern {
		name = "db-modern"
	}
	p := policyResult{Policy: name, Queries: []query{}}
	temp, err := os.MkdirTemp("", "wal-tombstones-go-")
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
		opts.OutOfOrderTimeWindow = 100000
		opts.OutOfOrderCapMax = 2
		if modern {
			opts.FloatChunkEncoding = chunkenc.EncXOR2
			opts.EnableSTStorage = true
			opts.EnableHistogramSTEncoding = true
		} else {
			opts.FloatChunkEncoding = chunkenc.EncXOR
		}
		db, err := tsdb.Open(temp, logger, nil, opts, nil)
		if err != nil {
			p.Error = c.clean(err)
			return
		}
		defer db.Close()
		db.DisableCompactions()
		head := db.Head()
		mint := head.MinTime()
		p.HeadMin = &mint
		ir, err := head.Index()
		must(err)
		k, v := index.AllPostingsKey()
		postings, err := ir.Postings(context.Background(), k, v)
		must(err)
		var builder labels.ScratchBuilder
		p.Series = []headSeries{}
		for postings.Next() {
			var metas []chunks.Meta
			must(ir.Series(postings.At(), &builder, &metas))
			p.Series = append(p.Series, headSeries{Ref: uint64(postings.At()), Labels: labelPairs(builder.Labels())})
		}
		must(postings.Err())
		tr, err := head.Tombstones()
		must(err)
		p.Tombstones = []headSeries{}
		must(tr.Iter(func(ref storage.SeriesRef, ivs tombstones.Intervals) error {
			got, err := tr.Get(ref)
			must(err)
			if !slices.Equal(got, ivs) {
				panic("Get/Iter disagree")
			}
			hs := headSeries{Ref: uint64(ref), Labels: nil, Intervals: [][2]int64{}}
			var metas []chunks.Meta
			if err := ir.Series(ref, &builder, &metas); err == nil {
				hs.Labels = labelPairs(builder.Labels())
			}
			for _, iv := range ivs {
				hs.Intervals = append(hs.Intervals, [2]int64{iv.Mint, iv.Maxt})
			}
			p.Tombstones = append(p.Tombstones, hs)
			return nil
		}))
		slices.SortFunc(p.Tombstones, func(a, b headSeries) int {
			if a.Ref < b.Ref {
				return -1
			}
			if a.Ref > b.Ref {
				return 1
			}
			return 0
		})
		must(ir.Close())
		for _, w := range windows {
			for _, untrimmed := range []bool{false, true} {
				q := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}, Chunks: []chunkSeries{}}
				qr, err := db.Querier(q.Start, q.End-1)
				if err != nil {
					q.Error = c.clean(err)
				} else {
					c.samples(&q, qr)
					must(qr.Close())
				}
				cq, err := db.ChunkQuerier(q.Start, q.End-1)
				if err != nil {
					q.ChunkError = c.clean(err)
				} else {
					c.chunkSet(&q, cq)
					must(cq.Close())
				}
				p.Queries = append(p.Queries, q)
			}
		}
		// The next allocated ref shows tombstone advancement of lastSeriesID.
		app := db.Appender(context.Background())
		ref, err := app.Append(0, labels.FromStrings("__name__", "zz_new"), 1000, 1)
		must(err)
		must(app.Commit())
		next := uint64(ref)
		p.NextRef = &next
	})
	return p
}

func (c *collector) readOnly(input string) policyResult {
	p := policyResult{Policy: "read-only", Queries: []query{}}
	temp, err := os.MkdirTemp("", "wal-tombstones-go-ro-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		for _, w := range windows {
			for _, untrimmed := range []bool{false, true} {
				q := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}, Chunks: []chunkSeries{}}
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
				db, err = tsdb.OpenDBReadOnly(temp, "", logger)
				must(err)
				cq, err := db.ChunkQuerier(q.Start, q.End-1)
				if err != nil {
					q.ChunkError = c.clean(err)
				} else {
					c.chunkSet(&q, cq)
					must(cq.Close())
				}
				must(db.Close())
				p.Queries = append(p.Queries, q)
			}
		}
	})
	return p
}

func sequences() []tombstones.Intervals {
	pool := tombstones.Intervals{
		{Mint: 0, Maxt: 0}, {Mint: 10, Maxt: 10}, {Mint: 0, Maxt: 10}, {Mint: 10, Maxt: 0},
		{Mint: 20, Maxt: 0}, {Mint: 0, Maxt: -1}, {Mint: 50, Maxt: 30}, {Mint: math.MaxInt64, Maxt: math.MinInt64},
		full, {Mint: 24, Maxt: 26}, {Mint: 29, Maxt: 31}, {Mint: 30, Maxt: 30},
		{Mint: -10, Maxt: -5}, {Mint: 45, Maxt: 5},
	}
	out := []tombstones.Intervals{{}}
	for _, a := range pool {
		out = append(out, tombstones.Intervals{a})
	}
	for _, a := range pool {
		for _, b := range pool {
			out = append(out, tombstones.Intervals{a, b})
		}
	}
	out = append(out,
		tombstones.Intervals{full, {Mint: 0, Maxt: 10}, {Mint: 20, Maxt: 0}},
		tombstones.Intervals{{Mint: 0, Maxt: 10}, {Mint: 45, Maxt: 5}, full},
		tombstones.Intervals{{Mint: 45, Maxt: 5}, full, {Mint: 30, Maxt: 30}},
		tombstones.Intervals{{Mint: 40, Maxt: -1}, {Mint: 5, Maxt: 10}, {Mint: 30, Maxt: 20}, {Mint: 0, Maxt: 0}},
		tombstones.Intervals{{Mint: 5, Maxt: 10}, {Mint: 40, Maxt: -1}, {Mint: 29, Maxt: 31}, {Mint: 60, Maxt: 24}},
	)
	seed := uint64(55667788)
	values := []int64{math.MinInt64, -11, -1, 0, 1, 9, 10, 11, 19, 20, 21, 24, 25, 26, 29, 30, 31, 49, 50, 51, 55, 79, 80, 81, math.MaxInt64}
	next := func() uint64 {
		seed ^= seed << 13
		seed ^= seed >> 7
		seed ^= seed << 17
		return seed
	}
	for i := 0; i < 48; i++ {
		n := 3 + int(next()%8)
		ivs := tombstones.Intervals{}
		for j := 0; j < n; j++ {
			ivs = append(ivs, tombstones.Interval{Mint: values[next()%uint64(len(values))], Maxt: values[next()%uint64(len(values))]})
		}
		out = append(out, ivs)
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
	for _, l := range layouts() {
		for si, ivs := range sequences() {
			input := filepath.Join(work, fmt.Sprintf("%s-%d", l.Name, si))
			writeInput(input, l, ivs)
			r := result{ID: fmt.Sprintf("%s/%d", l.Name, si), Layout: l, Intervals: [][2]int64{}, Files: files(input), Targets: targets, Points: []point{}, Chunks: []encoded{}}
			for _, iv := range ivs {
				r.Intervals = append(r.Intervals, [2]int64{iv.Mint, iv.Maxt})
			}
			c := collector{r: &r, points: map[string]int{}, chunks: map[encoded]int{}}
			r.Policies = []policyResult{c.defaultDB(input, true), c.defaultDB(input, false), c.readOnly(input)}
			must(enc.Encode(r))
			must(os.RemoveAll(input))
			n++
		}
	}
	must(os.Remove(work))
	must(f.Sync())
	fmt.Fprintln(os.Stderr, "complete", n, "cases")
}
