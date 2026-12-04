// generate-search-fixtures exports direct Go scored metadata searches.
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

type filter string

func (f filter) Accept(value string) (bool, float64) {
	switch f {
	case "reject":
		return false, 0
	case "prefix":
		return strings.HasPrefix(value, "s") || value == "", 0.5
	case "weighted":
		sum := 0
		for _, b := range []byte(value) {
			sum = (sum + int(b)) % 17
		}
		return len(value)%3 != 2, float64(sum) / 16
	default:
		return true, 1
	}
}

type predicate struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}
type result struct {
	Value string  `json:"value"`
	Score float64 `json:"score"`
}
type query struct {
	Source   string              `json:"source"`
	Start    int64               `json:"start"`
	End      int64               `json:"end"`
	Limit    int                 `json:"limit"`
	Order    int                 `json:"order"`
	Filter   string              `json:"filter"`
	Matchers []predicate         `json:"matchers"`
	Names    []result            `json:"names"`
	Values   map[string][]result `json:"values"`
}

func collect(set storage.SearchResultSet) []result {
	defer func() { must(set.Close()) }()
	out := []result{}
	for set.Next() {
		r := set.At()
		out = append(out, result{strings.Clone(r.Value), r.Score})
	}
	must(set.Err())
	if len(set.Warnings()) != 0 {
		panic("unexpected search warning")
	}
	return out
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-search-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	results := []query{}
	for _, source := range []string{"block/query", "block/v1", "block/v3", "store/merge", "tsdb/discovery", "tsdb/st", "tsdb/semantic"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		if strings.HasPrefix(source, "tsdb/") {
			temp, err := os.MkdirTemp("", "tsdb-search-oracle-")
			must(err)
			copyDir(filepath.Join(root, source), temp)
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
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
					if source == "store/merge" && (end < b.Meta().MinTime || start >= b.Meta().MaxTime) {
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
		for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {100, 101}, {200, 201}, {10000, 10001}} {
			for _, predicates := range [][]predicate{{}, {{"=", "opt", ""}}, {{"!=", "opt", ""}}, {{"=~", "__name__", ".*"}}} {
				matchers := []*labels.Matcher{}
				for _, p := range predicates {
					kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp}[p.Kind]
					matchers = append(matchers, labels.MustNewMatcher(kind, p.Name, p.Value))
				}
				for _, f := range []string{"all", "reject", "prefix", "weighted"} {
					for order := 0; order < 3; order++ {
						for _, limit := range []int{0, 1, 3} {
							reader, err := open(bounds[0], bounds[1]-1)
							must(err)
							searcher, ok := reader.(storage.Searcher)
							if !ok {
								panic("missing Searcher")
							}
							hints := &storage.SearchHints{Limit: limit, OrderBy: storage.Ordering(order)}
							if f != "all" {
								hints.Filter = filter(f)
							}
							r := query{Source: source, Start: bounds[0], End: bounds[1], Limit: limit, Order: order, Filter: f, Matchers: predicates, Values: map[string][]result{}}
							r.Names = collect(searcher.SearchLabelNames(context.Background(), hints, matchers...))
							for _, name := range []string{"__name__", "id", "opt", "region", "absent"} {
								r.Values[name] = collect(searcher.SearchLabelValues(context.Background(), name, hints, matchers...))
							}
							must(reader.Close())
							results = append(results, r)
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
