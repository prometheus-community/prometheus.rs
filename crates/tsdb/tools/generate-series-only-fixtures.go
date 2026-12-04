// generate-series-only-fixtures exports Go metadata-only selection and inert hints.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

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

type predicate struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}
type series struct {
	Labels map[string]string `json:"labels"`
	Times  []int64           `json:"times"`
}
type query struct {
	Function   string      `json:"function"`
	Untrimmed  bool        `json:"untrimmed"`
	Source     string      `json:"source"`
	Start      int64       `json:"start"`
	End        int64       `json:"end"`
	Limit      int         `json:"limit"`
	ShardIndex uint64      `json:"shard_index"`
	ShardCount uint64      `json:"shard_count"`
	Matchers   []predicate `json:"matchers"`
	Series     []series    `json:"series"`
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-series-only-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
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
		for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {10, 11}, {100, 101}, {300, 501}, {10000, 10001}, {-100, -50}} {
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
						for _, function := range []string{"", "series", "rate"} {
							for _, untrimmed := range []bool{false, true} {
								reader, err := open(bounds[0], bounds[1]-1)
								must(err)
								hints := &storage.SelectHints{Func: function, DisableTrimming: untrimmed, Start: bounds[0], End: bounds[1] - 1, Limit: limit, ShardIndex: shard[0], ShardCount: shard[1]}
								if function == "rate" {
									// These optimizer hints do not change TSDB sample results.
									hints.Step = 17
									hints.Range = 5000
									hints.Grouping = []string{"job"}
									hints.By = true
									hints.ProjectionLabels = []string{"job"}
									hints.ProjectionInclude = true
								}
								r := query{Function: function, Untrimmed: untrimmed, Source: source, Start: bounds[0], End: bounds[1], Limit: limit, ShardIndex: shard[0], ShardCount: shard[1], Matchers: predicates, Series: []series{}}
								set := reader.Select(context.Background(), true, hints, matchers...)
								for set.Next() {
									s := set.At()
									v := series{Labels: map[string]string{}, Times: []int64{}}
									s.Labels().Range(func(l labels.Label) { v.Labels[strings.Clone(l.Name)] = strings.Clone(l.Value) })
									it := s.Iterator(nil)
									for it.Next() != chunkenc.ValNone {
										v.Times = append(v.Times, it.AtT())
									}
									must(it.Err())
									if function == "series" {
										if len(v.Times) != 0 || it.Seek(bounds[0]) != chunkenc.ValNone || it.Next() != chunkenc.ValNone {
											panic("nonempty series-only iterator")
										}
										must(it.Err())
									}
									r.Series = append(r.Series, v)
								}
								must(set.Err())
								if len(set.Warnings()) != 0 {
									panic("unexpected warning")
								}
								must(reader.Close())
								results = append(results, r)
							}
						}
					}
				}
			}
		}
		close()
	}
	data, err := json.MarshalIndent(results, "", "  ")
	must(err)
	must(os.WriteFile(os.Args[2], append(data, '\n'), 0644))
}
