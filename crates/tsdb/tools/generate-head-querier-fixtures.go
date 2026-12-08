// Export real Go head-only sample, label and search queries.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
//
// Inputs contain no blocks, so DB.Querier is exactly the DB's head querier:
// a RangeHead block querier, wrapped by HeadAndOOOQuerier when the range
// overlaps out-of-order data. Every query also runs against an emulation built
// from exported constructors, which tools/generate-merge-querier-fixtures.go
// reuses; the generator panics if the two ever differ.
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
	"strconv"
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
		dst := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, data, 0644)
	}))
}

// Synthetic WAL heads with scalar and histogram series and head tombstones.
func histogramAt(t int64) *histogram.Histogram {
	count := uint64(10 + t)
	if t >= 150 {
		count = uint64(1 + t - 150)
	}
	return &histogram.Histogram{Count: count, Sum: float64(t) + 0.5, Schema: 1, ZeroThreshold: 0.001,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
}

func writeHead(root string, ivs tombstones.Intervals) {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	series := []labels.Labels{
		labels.FromStrings("__name__", "f", "job", "a"),
		labels.FromStrings("__name__", "g", "job", "a"),
		labels.FromStrings("__name__", "h", "job", "b", "zone", ""),
		labels.FromStrings("__name__", "only", "src", "head"),
	}
	refs := []record.RefSeries{}
	for i, ls := range series {
		refs = append(refs, record.RefSeries{Ref: chunks.HeadSeriesRef(i + 1), Labels: ls})
	}
	must(wal.Log(enc.Series(refs, nil)))
	for t := int64(100); t < 200; t += 10 {
		must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: t, V: float64(t) + 0.25}, {Ref: 4, T: t + 5, V: -float64(t)}}, nil)))
		b, _ := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 2, T: t, FH: histogramAt(t).ToFloat(nil)}}, nil)
		must(wal.Log(b))
		b, _ = enc.HistogramSamples([]record.RefHistogramSample{{Ref: 3, T: t, H: histogramAt(t)}}, nil)
		must(wal.Log(b))
	}
	if len(ivs) > 0 {
		stones := []tombstones.Stone{}
		for i := range series[:3] {
			stones = append(stones, tombstones.Stone{Ref: storage.SeriesRef(i + 1), Intervals: ivs})
		}
		must(wal.Log(enc.Tombstones(stones, nil)))
	}
	must(wal.Close())
}

// Valid, reversed and extreme head intervals; full ranges race in replay.
var synthetic = []tombstones.Intervals{
	{},
	{{Mint: 120, Maxt: 120}, {Mint: 150, Maxt: 170}},
	{{Mint: 150, Maxt: 130}},
	{{Mint: 195, Maxt: 100}},
	{{Mint: 150, Maxt: 100}, {Mint: 105, Maxt: 125}},
	{{Mint: math.MaxInt64, Maxt: math.MinInt64}, {Mint: 135, Maxt: 145}},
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

// headQuerier emulates the head part of DB.Querier with exported constructors.
func headQuerier(head *tsdb.Head, mint, maxt int64) storage.Querier {
	overlapsOOO := mint <= head.MaxOOOTime() && head.MinOOOTime() <= maxt
	if maxt < head.MinTime() && !overlapsOOO {
		return storage.NoopQuerier()
	}
	q, err := tsdb.NewBlockQuerier(tsdb.NewRangeHead(head, mint, maxt), mint, maxt)
	must(err)
	if !overlapsOOO {
		return q
	}
	ino := max(head.MinTime(), mint)
	ir := tsdb.NewHeadAndOOOIndexReader(head, ino, mint, maxt, 0)
	cr := tsdb.NewHeadAndOOOChunkReader(head, mint, maxt, nil, nil, 0)
	sel, err := tsdb.NewBlockQuerier(combined{head, ir, cr}, mint, maxt)
	must(err)
	return headPart{sel, q}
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

type series struct {
	Labels [][2]string `json:"labels"`
	Points []int       `json:"points"`
	Ops    [][]*int    `json:"ops"`
	Error  string      `json:"error,omitempty"`
}
type query struct {
	Range  [2]int64 `json:"range"`
	Mode   int      `json:"mode"`
	Error  string   `json:"error,omitempty"`
	Series []series `json:"series"`
}
type labelQuery struct {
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
	Range   [2]int64 `json:"range"`
	Name    *string  `json:"name"`
	Filter  string   `json:"filter"`
	Order   int      `json:"order"`
	Limit   int      `json:"limit"`
	Results []result `json:"results"`
	Error   string   `json:"error,omitempty"`
}
type config struct {
	Input     string        `json:"input"`
	ST        bool          `json:"st"`
	Range     int64         `json:"range"`
	Target    int           `json:"target"`
	Encoding  uint8         `json:"encoding"`
	Cap       int64         `json:"cap"`
	Files     []file        `json:"files,omitempty"`
	Head      [4]int64      `json:"head"`
	Ops       [][]string    `json:"ops"`
	Points    []point       `json:"points"`
	Queries   []query       `json:"queries"`
	Labels    []labelQuery  `json:"labels"`
	Searches  []searchQuery `json:"searches"`
	tempDir   string
	pointByID map[string]int
}

var windows = [][2]int64{{math.MinInt64, math.MaxInt64}, {-100, 300}, {0, 1}, {50, 51}, {95, 135}, {150, 201}, {250, 400}, {999999, 1000000}}

// Each seek is a consuming seek: Next followed by Seek.
var opSequences = [][]string{
	{"n", "n", "s38", "n", "s38", "s10", "n"},
	{"s-1000", "n", "s100", "n", "s131", "n", "s149", "n"},
	{"n", "s0", "s25", "n", "s150", "n", "s175", "s200", "n"},
	{"n", "n", "n", "s105", "n", "s125", "n", "s1000", "n"},
	{"s60", "n", "s120", "s121", "n", "s190", "n"},
}

var matcherSets = [][]*labels.Matcher{
	{},
	{labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")},
	{labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*hist.*")},
	{labels.MustNewMatcher(labels.MatchEqual, "absent", "")},
	{labels.MustNewMatcher(labels.MatchNotEqual, "__name__", "")},
}

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

func (c *config) clean(err error) string {
	return strings.ReplaceAll(err.Error(), c.tempDir, "<dir>")
}

func (c *config) point(it chunkenc.Iterator, typ chunkenc.ValueType) *int {
	raw, err := json.Marshal(read(it, typ))
	must(err)
	if id, ok := c.pointByID[string(raw)]; ok {
		return &id
	}
	id := len(c.Points)
	c.Points = append(c.Points, read(it, typ))
	c.pointByID[string(raw)] = id
	return &id
}

// Modes: 0 window, 1 [25,176) override, 2 untrimmed, 3 regex with series-only
// and limit 1, 4 and 5 shards 0 and 2 of 3, 6 limit 2 with a non-empty name.
func hints(window [2]int64, mode int) (*storage.SelectHints, []*labels.Matcher) {
	h := &storage.SelectHints{Start: window[0], End: window[1] - 1}
	ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "", "")}
	switch mode {
	case 1:
		h.Start, h.End = 25, 175
	case 2:
		h.DisableTrimming = true
	case 3:
		ms = []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", "scalar.*|.*hist.*|f|g")}
		h.Func, h.Limit = "series", 1
	case 4, 5:
		h.ShardCount, h.ShardIndex = 3, uint64((mode-4)*2)
	case 6:
		ms = []*labels.Matcher{labels.MustNewMatcher(labels.MatchNotEqual, "__name__", "")}
		h.Limit = 2
	}
	return h, ms
}

func (c *config) selectQuery(qr storage.Querier, window [2]int64, mode int) query {
	q := query{Range: window, Mode: mode, Series: []series{}}
	h, ms := hints(window, mode)
	set := qr.Select(context.Background(), true, h, ms...)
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
		if mode <= 2 {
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
	return q
}

func (c *config) labelQuery(qr storage.Querier, window [2]int64, name *string, matchers, limit int) labelQuery {
	r := labelQuery{Range: window, Name: name, Matchers: matchers, Limit: limit, Values: []string{}}
	h := &storage.LabelHints{Limit: limit, LimitSmallest: limit > 0}
	var values []string
	var err error
	if name == nil {
		values, _, err = qr.LabelNames(context.Background(), h, matcherSets[matchers]...)
	} else {
		values, _, err = qr.LabelValues(context.Background(), *name, h, matcherSets[matchers]...)
	}
	if err != nil {
		r.Error = c.clean(err)
	}
	for _, v := range values {
		r.Values = append(r.Values, strings.Clone(v))
	}
	return r
}

func (c *config) searchQuery(qr storage.Querier, window [2]int64, name *string, f string, order, limit int) searchQuery {
	r := searchQuery{Range: window, Name: name, Filter: f, Order: order, Limit: limit, Results: []result{}}
	h := &storage.SearchHints{Limit: limit, OrderBy: storage.Ordering(order)}
	if f != "all" {
		h.Filter = filter(f)
	}
	s, ok := qr.(storage.Searcher)
	if !ok {
		panic("head querier is not a Searcher")
	}
	var set storage.SearchResultSet
	if name == nil {
		set = s.SearchLabelNames(context.Background(), h)
	} else {
		set = s.SearchLabelValues(context.Background(), *name, h)
	}
	for set.Next() {
		r.Results = append(r.Results, result{Value: strings.Clone(set.At().Value), Score: set.At().Score})
	}
	if err := set.Err(); err != nil {
		r.Error = c.clean(err)
	}
	must(set.Close())
	return r
}

// Run every query on a querier, returning its JSON and appending to c.
func (c *config) run(open func(mint, maxt int64) storage.Querier, valueNames []string, record bool) string {
	saved := *c
	c.Queries, c.Labels, c.Searches = []query{}, []labelQuery{}, []searchQuery{}
	for _, w := range windows {
		for mode := 0; mode < 7; mode++ {
			qr := open(w[0], w[1]-1)
			c.Queries = append(c.Queries, c.selectQuery(qr, w, mode))
			must(qr.Close())
		}
		qr := open(w[0], w[1]-1)
		for _, matchers := range []int{0, 1, 2, 3, 4} {
			for _, limit := range []int{0, 2} {
				c.Labels = append(c.Labels, c.labelQuery(qr, w, nil, matchers, limit))
			}
		}
		for i := range valueNames {
			for _, matchers := range []int{0, 1, 3} {
				for _, limit := range []int{0, 2} {
					c.Labels = append(c.Labels, c.labelQuery(qr, w, &valueNames[i], matchers, limit))
				}
			}
		}
		name := "__name__"
		for _, target := range []*string{nil, &name} {
			for _, f := range []string{"all", "weighted"} {
				for order := 0; order < 3; order++ {
					for _, limit := range []int{0, 2} {
						c.Searches = append(c.Searches, c.searchQuery(qr, w, target, f, order, limit))
					}
				}
			}
		}
		must(qr.Close())
	}
	raw, err := json.Marshal([]any{c.Queries, c.Labels, c.Searches})
	must(err)
	if !record {
		*c = saved
	}
	return string(raw)
}

func process(root string, c config) config {
	temp, err := os.MkdirTemp("", "head-querier-go-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	c.pointByID = map[string]int{}
	c.Points = []point{}
	c.Ops = opSequences
	if c.Files != nil {
		for _, f := range c.Files {
			b, err := hex.DecodeString(f.Hex)
			must(err)
			b = append(b, make([]byte, f.Size-len(b))...)
			path := filepath.Join(temp, filepath.FromSlash(f.Path))
			must(os.MkdirAll(filepath.Dir(path), 0755))
			must(os.WriteFile(path, b, 0644))
		}
	} else {
		copyDir(filepath.Join(root, "testdata/tsdb", c.Input), temp)
	}
	if entries, err := os.ReadDir(temp); err == nil {
		for _, e := range entries {
			if len(e.Name()) == 26 {
				panic("input contains a block: " + c.Input)
			}
		}
	}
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
	db, err := tsdb.Open(temp, logger, nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	if len(db.Blocks()) != 0 {
		panic("unexpected block")
	}
	head := db.Head()
	c.Head = [4]int64{head.MinTime(), head.MaxTime(), head.MinOOOTime(), head.MaxOOOTime()}
	full, err := db.Querier(math.MinInt64, math.MaxInt64)
	must(err)
	names, _, err := full.LabelNames(context.Background(), nil)
	must(err)
	must(full.Close())
	valueNames := []string{"", "absent"}
	for _, n := range names {
		valueNames = append(valueNames, strings.Clone(n))
	}
	real := c.run(func(mint, maxt int64) storage.Querier {
		q, err := db.Querier(mint, maxt)
		must(err)
		return q
	}, valueNames, true)
	emulated := c.run(func(mint, maxt int64) storage.Querier { return headQuerier(head, mint, maxt) }, valueNames, false)
	if real != emulated {
		panic("head querier emulation differs from DB.Querier for " + c.Input)
	}
	return c
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL")
	}
	if runtime.Version() != "go1.26.11" {
		panic("requires go1.26.11")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	root := os.Args[1]
	configs := []config{}
	for _, input := range []string{"scalar-replay", "histogram-replay", "ooo-histogram"} {
		raw, err := os.ReadFile(filepath.Join(root, "testdata/tsdb", input, "expected.json"))
		must(err)
		var cs []struct {
			ST       bool  `json:"st"`
			Range    int64 `json:"range"`
			Target   int   `json:"target"`
			Encoding uint8 `json:"encoding"`
			Cap      int64 `json:"cap"`
		}
		must(json.Unmarshal(raw, &cs))
		for _, s := range cs {
			configs = append(configs, config{Input: input + "/input", ST: s.ST, Range: s.Range, Target: s.Target, Encoding: s.Encoding, Cap: s.Cap})
		}
	}
	for _, input := range []string{"tsdb/checkpoint", "tsdb/counter-hints", "tsdb/discovery", "tsdb/semantic", "untrimmed/head"} {
		configs = append(configs, config{Input: input})
	}
	for _, input := range []string{"aliases", "empty", "deleted", "zero", "zero-alias", "zero-after-delete"} {
		configs = append(configs, config{Input: "head-index/" + input, Range: 50})
	}
	for _, st := range []bool{false, true} {
		for _, cap := range []int64{1, 32} {
			configs = append(configs, config{Input: "mixed-head/input", ST: st, Cap: cap, Range: 100})
		}
	}
	for i, ivs := range synthetic {
		dir, err := os.MkdirTemp("", "head-querier-input-")
		must(err)
		writeHead(dir, ivs)
		configs = append(configs, config{Input: fmt.Sprintf("synthetic/%d", i), Files: files(dir), Range: 30})
		must(os.RemoveAll(dir))
	}
	f, err := os.Create(os.Args[2])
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
		must(enc.Encode(process(root, c)))
	}
	fmt.Fprintln(os.Stderr, "configurations", len(configs))
}
