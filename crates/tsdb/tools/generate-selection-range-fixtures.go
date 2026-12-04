// generate-selection-range-fixtures exports per-selection bounds under fixed Go source windows.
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
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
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
			return os.MkdirAll(dest, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0644)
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

func integerPoint(h *histogram.Histogram, t, st int64) point {
	return point{Time: t, Start: st, Kind: "integer", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: h.Count, Zero: h.ZeroCount, Positive: h.PositiveSpans, Negative: h.NegativeSpans, PB: h.PositiveBuckets, NB: h.NegativeBuckets, Custom: floats(h.CustomValues)}
}
func floatPoint(h *histogram.FloatHistogram, t, st int64) point {
	return point{Time: t, Start: st, Kind: "float", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: bits(h.Count), Zero: bits(h.ZeroCount), Positive: h.PositiveSpans, Negative: h.NegativeSpans, PB: floats(h.PositiveBuckets), NB: floats(h.NegativeBuckets), Custom: floats(h.CustomValues)}
}

func readPoint(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	if typ == chunkenc.ValHistogram {
		t, h := it.AtHistogram(nil)
		return integerPoint(h, t, it.AtST())
	}
	if typ == chunkenc.ValFloatHistogram {
		t, h := it.AtFloatHistogram(nil)
		return floatPoint(h, t, it.AtST())
	}
	t, v := it.At()
	return point{Time: t, Start: it.AtST(), Kind: "scalar", Value: bits(v)}
}

type predicate struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}
type series struct {
	Points []point           `json:"points"`
	Seek   []*point          `json:"seek"`
	Labels map[string]string `json:"labels"`
	Times  []int64           `json:"times"`
}
type candidate struct {
	Labels map[string]string `json:"labels"`
	Point  point             `json:"point"`
}

type query struct {
	Candidates  []candidate `json:"candidates,omitempty"`
	SelectStart int64       `json:"select_start"`
	SelectEnd   int64       `json:"select_end"`
	Function    string      `json:"function"`
	Untrimmed   bool        `json:"untrimmed"`
	Source      string      `json:"source"`
	Start       int64       `json:"start"`
	End         int64       `json:"end"`
	Limit       int         `json:"limit"`
	ShardIndex  uint64      `json:"shard_index"`
	ShardCount  uint64      `json:"shard_count"`
	Matchers    []predicate `json:"matchers"`
	Series      []series    `json:"series"`
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-selection-range-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	results := []query{}
	for _, source := range []string{"block/query", "block/v1", "block/v3", "store/merge", "store/query", "store/duplicate", "store/mixed", "tsdb/block", "tsdb/discovery", "tsdb/st", "tsdb/checkpoint"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		var candidates func([2]int64, *storage.SelectHints, []*labels.Matcher) []candidate
		if strings.HasPrefix(source, "tsdb/") {
			temp, err := os.MkdirTemp("", "tsdb-select-limit-oracle-")
			must(err)
			if source == "tsdb/block" {
				bytes, err := os.ReadFile(filepath.Join(root, "query", "meta.json"))
				must(err)
				var meta struct {
					ULID string `json:"ulid"`
				}
				must(json.Unmarshal(bytes, &meta))
				copyDir(filepath.Join(root, "query"), filepath.Join(temp, meta.ULID))
			} else {
				copyDir(filepath.Join(root, source), temp)
			}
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
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			open = db.Querier
			close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		} else {
			paths := []string{filepath.Join(root, "query")}
			if source == "block/v1" || source == "block/v3" {
				paths = []string{filepath.Join(root, "index-versions", strings.TrimPrefix(source, "block/"))}
			}
			if source == "store/duplicate" {
				paths = append(paths, paths[0])
			}
			if source == "store/mixed" {
				paths = append(paths, filepath.Join(root, "index-versions", "v1"))
			}
			if source == "store/merge" {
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

			if source == "store/merge" {
				candidates = func(bounds [2]int64, hints *storage.SelectHints, ms []*labels.Matcher) []candidate {
					out := []candidate{}
					for _, b := range blocks {
						if bounds[1] <= b.Meta().MinTime || bounds[0] >= b.Meta().MaxTime {
							continue
						}
						q, err := tsdb.NewBlockQuerier(b, bounds[0], bounds[1]-1)
						must(err)
						set := q.Select(context.Background(), true, hints, ms...)
						for set.Next() {
							ls := map[string]string{}
							set.At().Labels().Range(func(l labels.Label) { ls[strings.Clone(l.Name)] = strings.Clone(l.Value) })
							it := set.At().Iterator(nil)
							for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
								p := readPoint(it, typ)
								out = append(out, candidate{Labels: ls, Point: p})
								// A chained iterator may invalidate a counter hint after changing sources.
								if p.Hint != histogram.GaugeType {
									p.Hint = histogram.UnknownCounterReset
									out = append(out, candidate{Labels: ls, Point: p})
								}
							}
							must(it.Err())
						}
						must(set.Err())
						must(q.Close())
					}
					return out
				}
			}
			open = func(start, end int64) (storage.Querier, error) {
				readers := []storage.Querier{}
				for _, b := range blocks {
					if strings.HasPrefix(source, "store/") && (end < b.Meta().MinTime || start >= b.Meta().MaxTime) {
						continue
					}
					q, err := tsdb.NewBlockQuerier(b, start, end)
					if err != nil {
						return nil, err
					}
					readers = append(readers, q)
				}
				if len(readers) == 0 {
					return storage.NoopQuerier(), nil
				}
				if len(readers) == 1 {
					return readers[0], nil
				}
				return storage.NewMergeQuerier(readers, nil, storage.ChainedSeriesMerge), nil
			}
			close = func() {
				for _, b := range blocks {
					must(b.Close())
				}
			}
		}
		for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 21}, {100, 101}, {300, 501}, {10000, 10001}, {-100, -50}} {
			for _, selection := range [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 21}, {100, 101}, {300, 501}, {10000, 10001}, {-100, -50}} {
				for _, predicates := range [][]predicate{{}, {{"=", "opt", ""}}} {
					matchers := []*labels.Matcher{}
					for _, p := range predicates {
						kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp}[p.Kind]
						matchers = append(matchers, labels.MustNewMatcher(kind, p.Name, p.Value))
					}
					if len(matchers) == 0 {
						matchers = append(matchers, labels.MustNewMatcher(labels.MatchEqual, "", ""))
					}
					for _, shard := range [][2]uint64{{0, 0}, {1, 2}} {
						for _, limit := range []int{0, 1} {
							for _, function := range []string{"", "series"} {
								for _, untrimmed := range []bool{false, true} {
									reader, err := open(bounds[0], bounds[1]-1)
									must(err)
									hints := &storage.SelectHints{Func: function, DisableTrimming: untrimmed, Start: selection[0], End: selection[1] - 1, Limit: limit, ShardIndex: shard[0], ShardCount: shard[1]}
									r := query{SelectStart: selection[0], SelectEnd: selection[1], Function: function, Untrimmed: untrimmed, Source: source, Start: bounds[0], End: bounds[1], Limit: limit, ShardIndex: shard[0], ShardCount: shard[1], Matchers: predicates, Series: []series{}}
									set := reader.Select(context.Background(), true, hints, matchers...)
									for set.Next() {
										s := set.At()
										v := series{Points: []point{}, Seek: []*point{}, Labels: map[string]string{}, Times: []int64{}}
										s.Labels().Range(func(l labels.Label) { v.Labels[strings.Clone(l.Name)] = strings.Clone(l.Value) })
										it := s.Iterator(nil)
										for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
											v.Times = append(v.Times, it.AtT())
											v.Points = append(v.Points, readPoint(it, typ))
										}
										must(it.Err())
										if function == "series" {
											if len(v.Times) != 0 || it.Seek(bounds[0]) != chunkenc.ValNone || it.Next() != chunkenc.ValNone {
												panic("nonempty series-only iterator")
											}
											must(it.Err())
										}
										it = s.Iterator(nil)
										typ := it.Next()
										for _, target := range []int64{math.MinInt64, selection[0], selection[1] - 1, selection[1], math.MaxInt64, bounds[0]} {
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
									if candidates != nil {
										r.Candidates = candidates(bounds, hints, matchers)
									}
									results = append(results, r)
								}
							}
						}
					}
				}
			}
		}
		close()
	}
	file, err := os.Create(os.Args[2])
	must(err)
	_, err = file.WriteString("[\n")
	must(err)
	for i, result := range results {
		data, err := json.Marshal(result)
		must(err)
		if i > 0 {
			_, err = file.WriteString(",\n")
			must(err)
		}
		_, err = file.Write(data)
		must(err)
	}
	_, err = file.WriteString("\n]\n")
	must(err)
	must(file.Close())
}
