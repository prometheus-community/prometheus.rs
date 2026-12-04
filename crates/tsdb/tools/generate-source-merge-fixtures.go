// Export direct Go block/block and block/head sample merge queries.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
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

type seriesResult struct {
	Name   string `json:"name"`
	Points []int  `json:"points"`
	Seek   []*int `json:"seek"`
}
type query struct {
	Selection *[2]int64      `json:"selection"`
	Projected bool           `json:"projected"`
	Matcher   string         `json:"matcher"`
	Start     int64          `json:"start"`
	End       int64          `json:"end"`
	Untrimmed bool           `json:"untrimmed"`
	Targets   []int64        `json:"targets"`
	Series    []seriesResult `json:"series"`
}
type result struct {
	Layer   string  `json:"layer"`
	ST      bool    `json:"st"`
	Cap     int64   `json:"cap"`
	Points  []point `json:"points"`
	Queries []query `json:"queries"`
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

func kindAt(kind string, t int64) string {
	if kind != "mixed" {
		return kind
	}
	return []string{"scalar", "integer", "float"}[(t+1000)/10%3]
}
func histogramAt(t int64, source int, gauge bool) *histogram.Histogram {
	count := uint64(1000 + t)
	hint := histogram.UnknownCounterReset
	if gauge {
		count = uint64((t + 1000) % 7)
		hint = histogram.GaugeType
	}
	return &histogram.Histogram{CounterResetHint: hint, Count: count, Sum: float64(source*100000) + float64(t), Schema: 1,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
}
func startAt(t int64, source int) int64 {
	if t%50 == 0 {
		return 0
	}
	return t - int64(source)
}
func fixture(path string, logger *slog.Logger) []string {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(path, "wal"), 32768, compression.None)
	must(err)
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(path, "wbl"), 32768, compression.None)
	must(err)
	mapper, err := chunks.NewChunkDiskMapper(nil, filepath.Join(path, "chunks_head"), chunkenc.NewPool(), chunks.DefaultWriteBufferSize, 0)
	must(err)
	enc := record.Encoder{EnableSTStorage: true}
	must(wal.Log(enc.Series([]record.RefSeries{{Ref: 1, Labels: labels.FromStrings("__name__", "anchor")}}, nil)))
	must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: -200, V: 0}, {Ref: 1, T: 1000, V: 0}}, nil)))
	names := []string{}
	for _, kind := range []string{"scalar", "integer", "float", "gauge_integer", "gauge_float", "mixed"} {
		for _, deletion := range []string{"none", "partial", "whole"} {
			name := kind + "_" + deletion
			names = append(names, name)
			ref := chunks.HeadSeriesRef(len(names) + 1)
			must(wal.Log(enc.Series([]record.RefSeries{{Ref: ref, Labels: labels.FromStrings("__name__", name)}}, nil)))
			gauge := strings.HasPrefix(kind, "gauge_")
			native := strings.TrimPrefix(kind, "gauge_")
			disk := func(times []int64, source int, ooo bool) {
				k := native
				if k == "mixed" {
					k = []string{"scalar", "integer", "float"}[source%3]
				}
				var c chunkenc.Chunk
				switch k {
				case "scalar":
					c = chunkenc.NewXOR2Chunk()
				case "integer":
					c = chunkenc.NewHistogramSTChunk()
				default:
					c = chunkenc.NewFloatHistogramSTChunk()
				}
				app, err := c.Appender()
				must(err)
				for _, t := range times {
					h := histogramAt(t, source, gauge)
					st := startAt(t, source)
					if k == "scalar" {
						app.Append(st, t, h.Sum)
					} else {
						var next chunkenc.Chunk
						if k == "integer" {
							next, _, app, err = app.AppendHistogram(nil, st, t, h, false)
						} else {
							next, _, app, err = app.AppendFloatHistogram(nil, st, t, h.ToFloat(nil), false)
						}
						must(err)
						if next != nil {
							panic("fixture disk chunk split")
						}
					}
				}
				mapper.WriteChunk(ref, times[0], times[len(times)-1], c, ooo, must)
			}
			disk([]int64{0, 10, 20, 30}, 1, false)
			disk([]int64{-50, 0, 25, 75}, 2, true)
			disk([]int64{15, 30, 65, 100}, 3, true)
			appendRecord := func(log *wlog.WL, t int64, source int) {
				k := kindAt(native, t)
				st := startAt(t, source)
				h := histogramAt(t, source, gauge)
				if k == "scalar" {
					must(log.Log(enc.Samples([]record.RefSample{{Ref: ref, T: t, ST: st, V: h.Sum}}, nil)))
					return
				}
				if k == "integer" {
					b, custom := enc.HistogramSamples([]record.RefHistogramSample{{Ref: ref, T: t, ST: st, H: h}}, nil)
					must(log.Log(b))
					if len(custom) > 0 {
						panic("unexpected custom")
					}
				} else {
					b, custom := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: ref, T: t, ST: st, FH: h.ToFloat(nil)}}, nil)
					must(log.Log(b))
					if len(custom) > 0 {
						panic("unexpected custom")
					}
				}
			}
			for t := int64(40); t <= 230; t += 10 {
				appendRecord(wal, t, 4)
			}
			for i, t := range []int64{200, 50, 180, 80, 100, 0, 80, 210, 40, -30, 220, 10, 90, 30, 20, 200, 60, 70, 190, 110, 120, 240} {
				appendRecord(wbl, t, 5+i)
			}
			if deletion != "none" {
				intervals := tombstones.Intervals{{Mint: 10, Maxt: 30}, {Mint: 80, Maxt: 110}}
				if deletion == "whole" {
					intervals = tombstones.Intervals{{Mint: -100, Maxt: 250}}
				}
				must(wal.Log(enc.Tombstones([]tombstones.Stone{{Ref: storage.SeriesRef(ref), Intervals: intervals}}, nil)))
			}
		}
	}
	must(mapper.Close())
	must(wal.Close())
	must(wbl.Close())
	return names
}

type stone struct {
	Ref       storage.SeriesRef    `json:"reference"`
	Intervals tombstones.Intervals `json:"intervals"`
}
type orderedStones []stone

func (s orderedStones) Get(ref storage.SeriesRef) (tombstones.Intervals, error) {
	for _, v := range s {
		if v.Ref == ref {
			return v.Intervals, nil
		}
	}
	return nil, nil
}
func (s orderedStones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	for _, v := range s {
		if err := f(v.Ref, v.Intervals); err != nil {
			return err
		}
	}
	return nil
}
func (s orderedStones) Total() uint64 {
	var n uint64
	for _, v := range s {
		n += uint64(len(v.Intervals))
	}
	return n
}
func (orderedStones) Close() error { return nil }

func blocks(root string, names []string, logger *slog.Logger) {
	sort.Strings(names)
	// ULID order deliberately differs from minimum-time order.
	for id, times := range [][]int64{
		{-60, 0, 20, 40, 80, 100, 200},
		{-90, -30, 0, 30, 80, 150, 240},
		{-70, 0, 10, 25, 50, 100, 220},
		{-80, -30, 0, 15, 40, 80, 230},
	} {
		name := fmt.Sprintf("%026d", id+1)
		dir := filepath.Join(root, name)
		must(os.Mkdir(dir, 0755))
		iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
		must(err)
		cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
		must(err)
		must(iw.AddSymbol("__name__"))
		for _, n := range names {
			must(iw.AddSymbol(n))
		}
		tomb := orderedStones{}
		var total, series, chunksCount int
		for n, name := range names {
			// Unequal series membership exercises the series-set heap's history.
			if n%5 == id {
				continue
			}
			kind := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, "_none"), "_partial"), "_whole")
			gauge := strings.HasPrefix(kind, "gauge_")
			kind = strings.TrimPrefix(kind, "gauge_")
			var metas []chunks.Meta
			for part := 0; part < 2; part++ {
				ts := times[:4]
				if part == 1 {
					ts = times[4:]
				}
				k := kind
				if k == "mixed" {
					k = []string{"scalar", "integer", "float"}[(id+part)%3]
				}
				encoding := chunkenc.EncXOR
				if k == "integer" {
					encoding = chunkenc.EncHistogram
				}
				if k == "float" {
					encoding = chunkenc.EncFloatHistogram
				}
				if (id+part)%2 == 1 {
					encoding += 3
				}
				c, err := chunkenc.NewEmptyChunk(encoding)
				must(err)
				app, err := c.Appender()
				must(err)
				for _, t := range ts {
					h := histogramAt(t, 40+id, gauge)
					st := startAt(t, 40+id)
					if k == "scalar" {
						app.Append(st, t, h.Sum)
					} else {
						var next chunkenc.Chunk
						if k == "integer" {
							next, _, app, err = app.AppendHistogram(nil, st, t, h, false)
						} else {
							next, _, app, err = app.AppendFloatHistogram(nil, st, t, h.ToFloat(nil), false)
						}
						must(err)
						if next != nil {
							panic("unexpected split")
						}
					}
				}
				metas = append(metas, chunks.Meta{Chunk: c, MinTime: ts[0], MaxTime: ts[len(ts)-1]})
			}
			must(cw.WriteChunks(metas...))
			must(iw.AddSeries(storage.SeriesRef(n), labels.FromStrings("__name__", name), metas...))
			total += len(times)
			series++
			chunksCount += len(metas)
		}
		must(iw.Close())
		must(cw.Close())
		ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
		must(err)
		for _, name := range names {
			post, err := ir.Postings(context.Background(), "__name__", name)
			must(err)
			for post.Next() {
				if strings.HasSuffix(name, "partial") {
					tomb = append(tomb, stone{post.At(), tombstones.Intervals{{Mint: 15, Maxt: 30}}})
				}
				if strings.HasSuffix(name, "whole") && id%2 == 0 {
					tomb = append(tomb, stone{post.At(), tombstones.Intervals{{Mint: -100, Maxt: 300}}})
				}
			}
			must(post.Err())
		}
		must(ir.Close())
		_, err = tombstones.WriteFile(logger, dir, tomb)
		must(err)
		meta, err := json.MarshalIndent(map[string]any{"ulid": name, "version": 1, "minTime": times[0], "maxTime": times[len(times)-1] + 1, "stats": map[string]int{"numSeries": series, "numSamples": total, "numChunks": chunksCount}, "compaction": map[string]any{"level": 1, "sources": []string{name}, "hints": []string{"from-out-of-order"}}}, "", "  ")
		must(err)
		must(os.WriteFile(filepath.Join(dir, "meta.json"), append(meta, '\n'), 0644))
	}
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: generator OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	out := os.Args[1]
	must(os.Mkdir(out, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	names := fixture(filepath.Join(out, "input"), logger)
	blocks(filepath.Join(out, "input"), names, logger)
	results := []result{}
	for _, layer := range []string{"store", "tsdb"} {
		for _, st := range []bool{false, true} {
			for _, cap := range []int64{1, 32} {
				temp, err := os.MkdirTemp("", "source-merge-go-")
				must(err)
				copyDir(filepath.Join(out, "input"), temp)
				opts := tsdb.DefaultOptions()
				opts.NoLockfile = true
				opts.WALSegmentSize = 32768
				opts.WALReplayConcurrency = 1
				opts.HeadChunksWriteQueueSize = 0
				opts.EnableSTStorage = true
				opts.EnableHistogramSTEncoding = st
				opts.FloatChunkEncoding = chunkenc.EncXOR2
				opts.OutOfOrderTimeWindow = 100000
				opts.OutOfOrderCapMax = cap
				opts.MinBlockDuration = 7200000
				opts.MaxBlockDuration = 7200000
				db, err := tsdb.Open(temp, logger, nil, opts, nil)
				must(err)
				db.DisableCompactions()
				r := result{Layer: layer, ST: st, Cap: cap, Points: []point{}, Queries: []query{}}
				positions := map[string]int{}
				intern := func(it chunkenc.Iterator, typ chunkenc.ValueType, projected bool) int {
					if projected && typ == chunkenc.ValHistogram {
						typ = chunkenc.ValFloatHistogram
					}
					p := read(it, typ)
					b, err := json.Marshal(p)
					must(err)
					if i, ok := positions[string(b)]; ok {
						return i
					}
					i := len(r.Points)
					positions[string(b)] = i
					r.Points = append(r.Points, p)
					return i
				}
				for _, matcher := range []string{".*", "scalar_none", ".*_none", ".*partial", "(integer|mixed).*", "gauge_.*"} {
					for _, bounds := range [][2]int64{{-100, 300}, {-85, -65}, {-30, 80}, {0, 1}, {30, 31}, {75, 125}, {200, 250}, {241, 300}} {
						for _, untrimmed := range []bool{false, true} {
							for _, selection := range []*[2]int64{nil, {-100, 300}, {50, 180}} {
								for _, projected := range []bool{false, true} {
									q := query{Matcher: matcher, Start: bounds[0], End: bounds[1], Selection: selection, Projected: projected, Untrimmed: untrimmed, Targets: []int64{math.MinInt64, 25, 25, -100, 75, 150, 220, math.MaxInt64}, Series: []seriesResult{}}
									var reader storage.Querier
									if layer == "tsdb" {
										reader, err = db.Querier(q.Start, q.End-1)
										must(err)
									} else {
										qs := []storage.Querier{}
										for _, b := range db.Blocks() {
											if b.Meta().MinTime < q.End && b.Meta().MaxTime > q.Start {
												x, err := tsdb.NewBlockQuerier(b, q.Start, q.End-1)
												must(err)
												qs = append(qs, x)
											}
										}
										reader = storage.NewMergeQuerier(qs, nil, storage.ChainedSeriesMerge)
									}
									hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: untrimmed}
									if selection != nil {
										hints.Start = selection[0]
										hints.End = selection[1] - 1
									}
									set := reader.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchRegexp, "__name__", matcher))
									for set.Next() {
										sr := seriesResult{Name: set.At().Labels().Get("__name__"), Points: []int{}, Seek: []*int{}}
										it := set.At().Iterator(nil)
										for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
											sr.Points = append(sr.Points, intern(it, typ, projected))
										}
										must(it.Err())
										it = set.At().Iterator(nil)
										for _, target := range q.Targets {
											typ := it.Next()
											if typ != chunkenc.ValNone {
												typ = it.Seek(target)
											}
											if typ == chunkenc.ValNone {
												sr.Seek = append(sr.Seek, nil)
											} else {
												i := intern(it, typ, projected)
												sr.Seek = append(sr.Seek, &i)
											}
											must(it.Err())
										}
										q.Series = append(q.Series, sr)
									}
									must(set.Err())
									must(reader.Close())
									r.Queries = append(r.Queries, q)
								}
							}
						}
					}
				}
				must(db.Close())
				must(os.RemoveAll(temp))
				results = append(results, r)
			}
		}
	}
	b, err := json.Marshal(results)
	must(err)
	must(os.WriteFile(filepath.Join(out, "expected.json"), append(b, '\n'), 0644))
}
