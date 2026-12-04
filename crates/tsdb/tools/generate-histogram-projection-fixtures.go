// generate-histogram-projection-fixtures exports Go reserved-schema projections.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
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
	"sort"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/record"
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

func integerPoint(h *histogram.Histogram, t, st int64) point {
	return point{Time: t, Start: st, Kind: "integer", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: h.Count, Zero: h.ZeroCount, Positive: h.PositiveSpans, Negative: h.NegativeSpans, PB: h.PositiveBuckets, NB: h.NegativeBuckets, Custom: floats(h.CustomValues)}
}
func floatPoint(h *histogram.FloatHistogram, t, st int64) point {
	return point{Time: t, Start: st, Kind: "float", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: bits(h.Count), Zero: bits(h.ZeroCount), Positive: h.PositiveSpans, Negative: h.NegativeSpans, PB: floats(h.PositiveBuckets), NB: floats(h.NegativeBuckets), Custom: floats(h.CustomValues)}
}

var floatOutput bool

func read(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	if typ == chunkenc.ValHistogram && !floatOutput {
		t, h := it.AtHistogram(nil)
		return integerPoint(h, t, it.AtST())
	}
	t, h := it.AtFloatHistogram(nil)
	return floatPoint(h, t, it.AtST())
}

type encoded struct {
	References []uint64 `json:"references,omitempty"`
	Name       string   `json:"name"`
	Encoding   byte     `json:"encoding"`
	Hex        string   `json:"hex"`
	Points     []point  `json:"points"`
	Error      bool     `json:"error"`
}
type query struct {
	Source    string   `json:"source"`
	Name      string   `json:"name"`
	Start     int64    `json:"start"`
	End       int64    `json:"end"`
	Untrimmed bool     `json:"untrimmed"`
	Present   bool     `json:"present"`
	Points    []point  `json:"points"`
	Targets   []int64  `json:"targets"`
	Seek      []*point `json:"seek"`
}
type result struct {
	Chunks  []encoded `json:"chunks"`
	Records []encoded `json:"records"`
	Queries []query   `json:"queries"`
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
func model(schema int32, layout string, n int) *histogram.Histogram {
	h := &histogram.Histogram{Schema: schema, CounterResetHint: histogram.GaugeType, Count: uint64(100 + n), ZeroCount: uint64(n), ZeroThreshold: 0.001, Sum: float64(n) * 2.5,
		PositiveSpans: []histogram.Span{{Offset: -7, Length: 18}, {Offset: 19, Length: 2}}, NegativeSpans: []histogram.Span{{Offset: -2, Length: 6}}}
	switch layout {
	case "empty":
		h.PositiveSpans = nil
		h.NegativeSpans = nil
	case "zero_spans":
		h.PositiveSpans = []histogram.Span{{Offset: -8, Length: 0}, {Offset: 1, Length: 3}, {Offset: 0, Length: 0}, {Offset: 3, Length: 2}, {Offset: 0, Length: 0}}
	case "wrap":
		h.PositiveSpans = []histogram.Span{{Offset: math.MaxInt32 - 2, Length: 6}}
		h.NegativeSpans = []histogram.Span{{Offset: math.MinInt32, Length: 4}}
	case "gaps":
		h.PositiveSpans = []histogram.Span{{Offset: -1031, Length: 8}, {Offset: 4096, Length: 2}, {Offset: 1000000, Length: 3}}
	}
	if schema == -53 {
		h.CustomValues = []float64{-1, 0, 1, 2, 4}
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 6}}
		h.NegativeSpans = nil
	}
	for _, span := range h.PositiveSpans {
		for range span.Length {
			h.PositiveBuckets = append(h.PositiveBuckets, int64(len(h.PositiveBuckets)%5+n))
		}
	}
	for _, span := range h.NegativeSpans {
		for range span.Length {
			h.NegativeBuckets = append(h.NegativeBuckets, int64(len(h.NegativeBuckets)%3+n))
		}
	}
	if layout == "extremes" {
		for i := range h.PositiveBuckets {
			h.PositiveBuckets[i] = []int64{math.MaxInt64, 1, math.MinInt64, -1}[i%4]
		}
	}
	if layout == "stale" && n == 3 {
		h.Sum = math.Float64frombits(0x7ff0000000000002)
	}
	return h
}
func floating(h *histogram.Histogram, layout string, n int) *histogram.FloatHistogram {
	fh := h.ToFloat(nil)
	if layout == "extremes" {
		for i := range fh.PositiveBuckets {
			fh.PositiveBuckets[i] = []float64{math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64, math.MaxFloat64, -math.MaxFloat64, math.Copysign(0, -1)}[(i+n)%5]
		}
	}
	return fh
}
func records(ref chunks.HeadSeriesRef, enc chunkenc.Encoding, schema int32, layout string) []byte {
	e := record.Encoder{EnableSTStorage: enc == 5 || enc == 6}
	if enc == 2 || enc == 5 {
		values := []record.RefHistogramSample{}
		for n := range 4 {
			values = append(values, record.RefHistogramSample{Ref: ref, T: int64(n*13 - 20), ST: int64(n*7 - 100), H: model(schema, layout, n)})
		}
		b, custom := e.HistogramSamples(values, nil)
		if len(custom) > 0 {
			return e.CustomBucketsHistogramSamples(custom, nil)
		}
		return b
	}
	values := []record.RefFloatHistogramSample{}
	for n := range 4 {
		values = append(values, record.RefFloatHistogramSample{Ref: ref, T: int64(n*13 - 20), ST: int64(n*7 - 100), FH: floating(model(schema, layout, n), layout, n)})
	}
	b, custom := e.FloatHistogramSamples(values, nil)
	if len(custom) > 0 {
		return e.CustomBucketsFloatHistogramSamples(custom, nil)
	}
	return b
}
func recordCase(name string, b []byte, d *record.Decoder, integer bool) encoded {
	c := encoded{Name: name, Hex: hex.EncodeToString(b), Points: []point{}}
	if integer {
		values, err := d.HistogramSamples(b, nil)
		c.Error = err != nil
		for _, v := range values {
			c.Points = append(c.Points, integerPoint(v.H, v.T, v.ST))
			c.References = append(c.References, uint64(v.Ref))
		}
	} else {
		values, err := d.FloatHistogramSamples(b, nil)
		c.Error = err != nil
		for _, v := range values {
			c.Points = append(c.Points, floatPoint(v.FH, v.T, v.ST))
			c.References = append(c.References, uint64(v.Ref))
		}
	}
	return c
}
func main() {
	if len(os.Args) != 2 && len(os.Args) != 3 {
		panic("usage: go run generate-histogram-projection-fixtures.go OUTPUT_DIRECTORY [float]")
	}
	if len(os.Args) == 3 {
		if os.Args[2] != "float" {
			panic("unknown projection")
		}
		floatOutput = true
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	block := filepath.Join(root, "block")
	must(os.Mkdir(block, 0755))
	iw, err := index.NewWriter(context.Background(), filepath.Join(block, "index"))
	must(err)
	cw, err := chunks.NewWriter(filepath.Join(block, "chunks"))
	must(err)
	inputs := map[string]*wlog.WL{}
	for _, source := range []string{"persisted", "wal", "ooo"} {
		w, err := wlog.NewSize(logger, nil, filepath.Join(root, source, "wal"), 32768, compression.None)
		must(err)
		inputs[source] = w
	}
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(root, "ooo/wbl"), 32768, compression.None)
	must(err)
	mapper, err := chunks.NewChunkDiskMapper(nil, filepath.Join(root, "persisted/chunks_head"), chunkenc.NewPool(), chunks.DefaultWriteBufferSize, 0)
	must(err)
	r := result{Chunks: []encoded{}, Records: []encoded{}, Queries: []query{}}
	d := record.NewDecoder(nil, logger)
	e := record.Encoder{}
	names := []string{}
	metas := []chunks.Meta{}
	for _, schema := range []int32{-53, -9, -4, 8, 9, 10, 16, 31, 39, 40, 52} {
		for _, layout := range []string{"ordinary", "empty", "zero_spans", "wrap", "gaps", "extremes", "stale"} {
			for _, encoding := range []chunkenc.Encoding{2, 3, 5, 6} {
				name := fmt.Sprintf("schema_%03d_%s_%d", schema, layout, encoding)
				names = append(names, name)
				ref := chunks.HeadSeriesRef(len(names))
				defs := e.Series([]record.RefSeries{{Ref: ref, Labels: labels.FromStrings("__name__", name)}}, nil)
				for _, w := range inputs {
					must(w.Log(defs))
				}
				ch, err := chunkenc.NewEmptyChunk(encoding)
				must(err)
				app, err := ch.Appender()
				must(err)
				for n := range 4 {
					h := model(schema, layout, n)
					var next chunkenc.Chunk
					var recoded bool
					if encoding == 2 || encoding == 5 {
						next, recoded, app, err = app.AppendHistogram(nil, int64(n*7-100), int64(n*13-20), h, false)
					} else {
						next, recoded, app, err = app.AppendFloatHistogram(nil, int64(n*7-100), int64(n*13-20), floating(h, layout, n), false)
					}
					must(err)
					if next != nil {
						if !recoded {
							panic("unexpected chunk cut")
						}
						ch = next
					}
				}
				c := encoded{Name: name, Encoding: byte(encoding), Hex: hex.EncodeToString(ch.Bytes()), Points: []point{}}
				it := ch.Iterator(nil)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					c.Points = append(c.Points, read(it, typ))
				}
				must(it.Err())
				r.Chunks = append(r.Chunks, c)
				metas = append(metas, chunks.Meta{Chunk: ch, MinTime: -20, MaxTime: 19})
				mapper.WriteChunk(ref, -20, 19, ch, false, must)
				b := records(ref, encoding, schema, layout)
				r.Records = append(r.Records, recordCase(name, b, &d, encoding == 2 || encoding == 5))
				must(inputs["wal"].Log(b))
				must(wbl.Log(b))
			}
		}
	}
	for _, modern := range []bool{false, true} {
		for _, integer := range []bool{false, true} {
			for _, schema := range []int32{9, 52} {
				for _, problem := range []string{"missing", "extra", "negative_gap"} {
					h := model(schema, "ordinary", 0)
					switch problem {
					case "missing":
						h.PositiveBuckets = h.PositiveBuckets[:len(h.PositiveBuckets)-1]
					case "extra":
						h.NegativeBuckets = append(h.NegativeBuckets, 0)
					case "negative_gap":
						h.PositiveSpans[1].Offset = -1
					}
					encoder := record.Encoder{EnableSTStorage: modern}
					var b []byte
					if integer {
						b, _ = encoder.HistogramSamples([]record.RefHistogramSample{{Ref: 1, T: 1, H: h}}, nil)
					} else {
						fh := &histogram.FloatHistogram{Schema: schema, PositiveSpans: h.PositiveSpans, NegativeSpans: h.NegativeSpans, PositiveBuckets: make([]float64, len(h.PositiveBuckets)), NegativeBuckets: make([]float64, len(h.NegativeBuckets))}
						b, _ = encoder.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 1, T: 1, FH: fh}}, nil)
					}
					c := recordCase(fmt.Sprintf("invalid_%t_%t_%d_%s", modern, integer, schema, problem), b, &d, integer)
					if !c.Error {
						panic("malformed reserved schema unexpectedly accepted")
					}
					r.Records = append(r.Records, c)
				}
			}
		}
	}
	// Unknown schemas must not disrupt V2 reference or start-timestamp deltas.
	for _, modern := range []bool{false, true} {
		for _, integer := range []bool{false, true} {
			encoder := record.Encoder{EnableSTStorage: modern}
			hs := []record.RefHistogramSample{}
			fs := []record.RefFloatHistogramSample{}
			for i, schema := range []int32{53, 9, -10, 52, math.MaxInt32, 8} {
				h := model(schema, "ordinary", i)
				hs = append(hs, record.RefHistogramSample{Ref: chunks.HeadSeriesRef(100 + i), T: int64(i * 10), ST: int64(i*3 + 1), H: h})
				fs = append(fs, record.RefFloatHistogramSample{Ref: chunks.HeadSeriesRef(100 + i), T: int64(i * 10), ST: int64(i*3 + 1), FH: h.ToFloat(nil)})
			}
			var b []byte
			if integer {
				b, _ = encoder.HistogramSamples(hs, nil)
			} else {
				b, _ = encoder.FloatHistogramSamples(fs, nil)
			}
			r.Records = append(r.Records, recordCase(fmt.Sprintf("unknown_%t_%t", modern, integer), b, &d, integer))
		}
	}
	extraNames := []string{}
	for _, integer := range []bool{false, true} {
		name := fmt.Sprintf("changing_%t", integer)
		extraNames = append(extraNames, name)
		ref := chunks.HeadSeriesRef(len(names) + len(extraNames))
		defs := e.Series([]record.RefSeries{{Ref: ref, Labels: labels.FromStrings("__name__", name)}}, nil)
		for _, w := range inputs {
			must(w.Log(defs))
		}
		encoder := record.Encoder{EnableSTStorage: true}
		hs := []record.RefHistogramSample{}
		fs := []record.RefFloatHistogramSample{}
		for n, schema := range []int32{9, 10, 52, 8} {
			h := model(schema, "ordinary", n)
			h.CounterResetHint = histogram.UnknownCounterReset
			h.Count = []uint64{100, 200, 150, 300}[n]
			t := int64(n*13 - 20)
			st := int64(n*7 - 100)
			hs = append(hs, record.RefHistogramSample{Ref: ref, T: t, ST: st, H: h})
			fs = append(fs, record.RefFloatHistogramSample{Ref: ref, T: t, ST: st, FH: h.ToFloat(nil)})
		}
		var b []byte
		if integer {
			b, _ = encoder.HistogramSamples(hs, nil)
		} else {
			b, _ = encoder.FloatHistogramSamples(fs, nil)
		}
		r.Records = append(r.Records, recordCase(name, b, &d, integer))
		must(inputs["wal"].Log(b))
		must(wbl.Log(b))
	}
	must(mapper.Close())
	must(wbl.Close())
	for _, w := range inputs {
		must(w.Close())
	}
	symbols := append([]string{"__name__"}, names...)
	sort.Strings(symbols)
	for _, symbol := range symbols {
		must(iw.AddSymbol(symbol))
	}
	order := make([]int, len(names))
	for i := range order {
		order[i] = i
	}
	sort.Slice(order, func(i, j int) bool { return names[order[i]] < names[order[j]] })
	for rank, i := range order {
		must(cw.WriteChunks(metas[i : i+1]...))
		must(iw.AddSeries(storage.SeriesRef(rank), labels.FromStrings("__name__", names[i]), metas[i]))
	}
	must(iw.Close())
	must(cw.Close())
	meta, err := json.Marshal(map[string]any{"ulid": "00000000000000000000000001", "version": 1, "minTime": -20, "maxTime": 20, "stats": map[string]int{"numSeries": len(names), "numChunks": len(names), "numSamples": len(names) * 4}})
	must(err)
	must(os.WriteFile(filepath.Join(block, "meta.json"), meta, 0644))
	names = append(names, extraNames...)
	sources := []string{"block", "persisted", "wal", "ooo"}
	if floatOutput {
		sources = append(sources, "store")
	}
	for _, source := range sources {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		if source == "block" || source == "store" {
			b, err := tsdb.OpenBlock(logger, block, nil, nil)
			must(err)
			open = func(a, z int64) (storage.Querier, error) {
				first, err := tsdb.NewBlockQuerier(b, a, z)
				if err != nil {
					return nil, err
				}
				if source == "block" {
					return first, nil
				}
				second, err := tsdb.NewBlockQuerier(b, a, z)
				if err != nil {
					must(first.Close())
					return nil, err
				}
				return storage.NewMergeQuerier([]storage.Querier{first, second}, nil, storage.ChainedSeriesMerge), nil
			}
			close = func() { must(b.Close()) }
		} else {
			temp, err := os.MkdirTemp("", "histogram-projection-go-")
			must(err)
			copyDir(filepath.Join(root, source), temp)
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
			opts.FloatChunkEncoding = chunkenc.EncXOR2
			opts.EnableSTStorage = true
			opts.EnableHistogramSTEncoding = true
			opts.WALReplayConcurrency = 1
			opts.HeadChunksWriteQueueSize = 0
			opts.WALSegmentSize = 32768
			opts.OutOfOrderTimeWindow = 100000
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			open = db.Querier
			close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		}
		for _, name := range names {
			for _, bounds := range [][2]int64{{-20, 20}, {-19, -18}, {0, 1}, {19, 20}} {
				for _, untrimmed := range []bool{false, true} {
					q := query{Source: source, Name: name, Start: bounds[0], End: bounds[1], Untrimmed: untrimmed, Points: []point{}, Targets: []int64{math.MinInt64, 0, 0, -20, 19, math.MaxInt64}, Seek: []*point{}}
					reader, err := open(q.Start, q.End-1)
					must(err)
					set := reader.Select(context.Background(), true, &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: untrimmed}, labels.MustNewMatcher(labels.MatchEqual, "__name__", name))
					for set.Next() {
						q.Present = true
						it := set.At().Iterator(nil)
						for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
							q.Points = append(q.Points, read(it, typ))
						}
						must(it.Err())
						it = set.At().Iterator(nil)
						for _, target := range q.Targets {
							typ := it.Next()
							if typ != chunkenc.ValNone {
								typ = it.Seek(target)
							}
							if typ == chunkenc.ValNone {
								q.Seek = append(q.Seek, nil)
							} else {
								p := read(it, typ)
								q.Seek = append(q.Seek, &p)
							}
							must(it.Err())
						}
					}
					must(set.Err())
					must(reader.Close())
					r.Queries = append(r.Queries, q)
				}
			}
		}
		close()
	}
	points := []point{}
	positions := map[string]int{}
	intern := func(p point) int {
		b, err := json.Marshal(p)
		must(err)
		key := string(b)
		if i, ok := positions[key]; ok {
			return i
		}
		i := len(points)
		points = append(points, p)
		positions[key] = i
		return i
	}
	queries := []map[string]any{}
	for _, q := range r.Queries {
		ps := []int{}
		for _, p := range q.Points {
			ps = append(ps, intern(p))
		}
		seek := []*int{}
		for _, p := range q.Seek {
			if p == nil {
				seek = append(seek, nil)
			} else {
				i := intern(*p)
				seek = append(seek, &i)
			}
		}
		queries = append(queries, map[string]any{"source": q.Source, "name": q.Name, "start": q.Start, "end": q.End, "untrimmed": q.Untrimmed, "present": q.Present, "points": ps, "targets": q.Targets, "seek": seek})
	}
	data, err := json.Marshal(map[string]any{"chunks": r.Chunks, "records": r.Records, "points": points, "queries": queries})
	must(err)
	must(os.WriteFile(filepath.Join(root, "expected.json"), append(data, '\n'), 0644))
}
