// generate-histogram-replay-fixtures exports direct Go replay chunk and sample results.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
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
}

func read(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	p := point{Time: it.AtT(), Start: it.AtST()}
	if typ == chunkenc.ValHistogram {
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

type chunk struct {
	Min   int64 `json:"min"`
	Max   int64 `json:"max"`
	Bytes int   `json:"bytes"`
	Count int   `json:"count"`
}
type pointRef struct {
	Index int                        `json:"index"`
	Hint  histogram.CounterResetHint `json:"hint"`
}
type query struct {
	Start     int64       `json:"start"`
	End       int64       `json:"end"`
	Untrimmed bool        `json:"untrimmed"`
	Present   bool        `json:"present"`
	Points    []pointRef  `json:"points"`
	Targets   []int64     `json:"targets"`
	Seek      []*pointRef `json:"seek"`
}
type series struct {
	Name    string  `json:"name"`
	Points  []point `json:"points"`
	Chunks  []chunk `json:"chunks"`
	Queries []query `json:"queries"`
}
type result struct {
	ST     bool     `json:"st"`
	Range  int64    `json:"range"`
	Series []series `json:"series"`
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
func integer(name string, i int) *histogram.Histogram {
	h := &histogram.Histogram{Schema: 1, Count: uint64(10 + i*10), ZeroCount: uint64(i), Sum: float64(i) * 3.5, PositiveSpans: []histogram.Span{{Offset: -2, Length: 3}}, PositiveBuckets: []int64{int64(i + 1), 0, 0}, NegativeSpans: []histogram.Span{{Offset: 0, Length: 1}}, NegativeBuckets: []int64{int64(i + 1)}}
	switch name {
	case "gauge", "gauge_stale":
		h.CounterResetHint = histogram.GaugeType
		h.Count = uint64(i % 11)
		h.PositiveBuckets[0] = int64(i % 7)
		if i%3 == 0 {
			h.PositiveSpans = []histogram.Span{{Offset: -4, Length: 1}, {Offset: 5, Length: 2}}
		}
	case "expansion":
		if i%3 == 0 {
			h.PositiveSpans = []histogram.Span{{Offset: -3, Length: 5}}
			h.PositiveBuckets = []int64{0, int64(i + 1), 0, 0, -int64(i + 1)}
		}
	case "reset":
		if i%13 == 0 {
			h.CounterResetHint = histogram.CounterReset
		}
		if i%17 == 0 {
			h.Count = 1
		}
		if i%19 == 0 {
			h.PositiveBuckets[0] = 0
		}
	case "schema":
		h.Schema = int32((i / 20) % 3)
		if i%41 == 0 {
			h.ZeroThreshold = 0.001
		}
	case "stale":
		if i%21 == 0 || i%21 == 1 {
			h.Sum = math.Float64frombits(0x7ff0000000000002)
		}
	case "large", "large_reset":
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 300}}
		h.PositiveBuckets = make([]int64, 300)
		for j := range h.PositiveBuckets {
			h.PositiveBuckets[j] = int64(i + j)
		}
	case "custom":
		h.Schema = -53
		h.CustomValues = []float64{-1, 0.001, 0.01, 0.3, 100000}
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 3}}
		h.NegativeSpans = nil
		h.NegativeBuckets = nil
	}
	if name == "equivalent" {
		h.ZeroThreshold = math.Copysign(0, -1)
		if i%2 == 1 {
			h.PositiveSpans = []histogram.Span{{Offset: -2, Length: 1}, {Offset: 0, Length: 0}, {Offset: 0, Length: 2}}
		}
	}
	if name == "bits" {
		h.CounterResetHint = histogram.GaugeType
		h.Sum = math.Float64frombits(uint64(i+1) * 6364136223846793005)
	}

	if name == "large_reset" && i%13 == 3 {
		h.CounterResetHint = histogram.CounterReset
	}
	if name == "gauge_stale" && i%21 < 2 {
		h.Sum = math.Float64frombits(0x7ff0000000000002)
	}
	return h
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-histogram-replay-fixtures.go OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	out := os.Args[1]
	must(os.MkdirAll(out, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	names := []string{"regular", "gauge", "expansion", "reset", "schema", "stale", "large", "custom", "large_reset", "gauge_stale", "deleted", "equivalent", "bits"}
	wal, err := wlog.NewSize(logger, nil, filepath.Join(out, "input/wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{EnableSTStorage: true}
	allNames := []string{}
	for _, floating := range []bool{false, true} {
		for _, name := range names {
			fullName := fmt.Sprintf("%s_%t", name, floating)
			allNames = append(allNames, fullName)
			ref := chunks.HeadSeriesRef(len(allNames))
			must(wal.Log(enc.Series([]record.RefSeries{{Ref: ref, Labels: labels.FromStrings("__name__", fullName)}}, nil)))
			for i := range 180 {
				h := integer(name, i)
				t := int64(-1000 + i*13)
				st := t - int64((i%7)*100)
				if i%5 == 0 {
					st = 0
				}
				if floating {
					fh := h.ToFloat(nil)
					fh.Sum += 0.25
					if math.Float64bits(h.Sum) == 0x7ff0000000000002 {
						fh.Sum = h.Sum
					}
					data, custom := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: ref, T: t, ST: st, FH: fh}}, nil)
					must(wal.Log(data))
					if len(custom) > 0 {
						must(wal.Log(enc.CustomBucketsFloatHistogramSamples(custom, nil)))
					}
				} else {
					data, custom := enc.HistogramSamples([]record.RefHistogramSample{{Ref: ref, T: t, ST: st, H: h}}, nil)
					must(wal.Log(data))
					if len(custom) > 0 {
						must(wal.Log(enc.CustomBucketsHistogramSamples(custom, nil)))
					}
				}
			}
			if name == "deleted" {
				must(wal.Log(enc.Tombstones([]tombstones.Stone{{Ref: storage.SeriesRef(ref), Intervals: tombstones.Intervals{{Mint: -935, Maxt: -350}, {Mint: 950, Maxt: 1327}}}}, nil)))
			}
		}
	}
	must(wal.Close())
	results := []result{}
	for _, st := range []bool{false, true} {
		for _, width := range []int64{500, 7200000} {
			temp, err := os.MkdirTemp("", "histogram-replay-go-")
			must(err)
			copyDir(filepath.Join(out, "input"), temp)
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
			opts.WALSegmentSize = 32768
			opts.WALReplayConcurrency = 1
			opts.HeadChunksWriteQueueSize = 0

			opts.EnableSTStorage = st
			opts.EnableHistogramSTEncoding = st
			opts.FloatChunkEncoding = chunkenc.EncXOR2
			opts.MinBlockDuration = width
			opts.MaxBlockDuration = width
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			ir, err := db.Head().Index()
			must(err)
			cr, err := db.Head().Chunks()
			must(err)
			r := result{ST: st, Range: width, Series: []series{}}
			for _, name := range allNames {
				s := series{Name: name, Chunks: []chunk{}, Queries: []query{}}
				p, err := ir.Postings(context.Background(), "__name__", name)
				must(err)
				for p.Next() {
					var builder labels.ScratchBuilder
					var metas []chunks.Meta
					must(ir.Series(p.At(), &builder, &metas))
					for _, m := range metas {
						c, iterable, err := cr.ChunkOrIterable(m)
						must(err)
						if iterable != nil {
							panic("unexpected iterable")
						}
						ch := chunk{Min: math.MaxInt64, Max: math.MinInt64, Bytes: len(c.Bytes())}
						it := c.Iterator(nil)
						for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
							ch.Min = min(ch.Min, it.AtT())
							ch.Max = max(ch.Max, it.AtT())
							ch.Count++
							s.Points = append(s.Points, read(it, typ))
						}
						must(it.Err())
						s.Chunks = append(s.Chunks, ch)
					}
				}
				must(p.Err())
				positions := map[int64]int{}
				for i, p := range s.Points {
					positions[p.Time] = i
				}
				for _, bounds := range [][2]int64{{-1000, 1328}, {-999, -998}, {0, 1}, {300, 301}, {1327, 1328}, {1328, 1329}} {
					for _, untrimmed := range []bool{false, true} {
						q := query{Start: bounds[0], End: bounds[1], Untrimmed: untrimmed, Points: []pointRef{}, Targets: []int64{math.MinInt64, 300, 300, -1000, 1327, math.MaxInt64}, Seek: []*pointRef{}}
						reader, err := db.Querier(q.Start, q.End-1)
						must(err)
						set := reader.Select(context.Background(), true, &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: untrimmed}, labels.MustNewMatcher(labels.MatchEqual, "__name__", name))
						for set.Next() {
							q.Present = true
							it := set.At().Iterator(nil)
							for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
								got := read(it, typ)
								index, ok := positions[got.Time]
								if !ok {
									panic("unknown query timestamp")
								}
								expected := s.Points[index]
								expected.Hint = got.Hint
								if !reflect.DeepEqual(got, expected) {
									panic("query fields differ from chunk")
								}
								q.Points = append(q.Points, pointRef{Index: index, Hint: got.Hint})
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
									got := read(it, typ)
									index, ok := positions[got.Time]
									if !ok {
										panic("unknown seek timestamp")
									}
									expected := s.Points[index]
									expected.Hint = got.Hint
									if !reflect.DeepEqual(got, expected) {
										panic("seek fields differ from chunk")
									}
									q.Seek = append(q.Seek, &pointRef{Index: index, Hint: got.Hint})
								}
								must(it.Err())
							}
						}
						must(set.Err())
						must(reader.Close())
						s.Queries = append(s.Queries, q)
					}
				}
				r.Series = append(r.Series, s)
			}
			must(ir.Close())
			must(cr.Close())
			must(db.Close())
			must(os.RemoveAll(temp))
			results = append(results, r)
		}
	}
	b, err := json.Marshal(results)
	must(err)
	must(os.WriteFile(filepath.Join(out, "expected.json"), append(b, '\n'), 0644))
}
