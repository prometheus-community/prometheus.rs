// generate-label-hints-fixtures exports direct Go label limits in both selection modes.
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
	"runtime"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/annotations"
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
type values struct {
	Exact  bool     `json:"exact"`
	Count  int      `json:"count"`
	Values []string `json:"values"`
}
type query struct {
	Source   string            `json:"source"`
	Start    int64             `json:"start"`
	End      int64             `json:"end"`
	Limit    int               `json:"limit"`
	Smallest bool              `json:"smallest"`
	Matchers []predicate       `json:"matchers"`
	Names    []string          `json:"names"`
	Values   map[string]values `json:"values"`
}
type indexQuerier struct {
	storage.Querier
	index    tsdb.IndexReader
	combined bool
}

func (q indexQuerier) Close() error { return q.index.Close() }
func (q indexQuerier) LabelNames(ctx context.Context, hints *storage.LabelHints, ms ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	v, err := q.index.LabelNames(ctx, ms...)
	if hints.Limit > 0 && len(v) > hints.Limit {
		v = v[:hints.Limit]
	}
	return v, nil, err
}
func (q indexQuerier) LabelValues(ctx context.Context, name string, hints *storage.LabelHints, ms ...*labels.Matcher) ([]string, annotations.Annotations, error) {
	var v []string
	var err error
	if q.combined {
		v, err = q.index.LabelValues(ctx, name, hints, ms...)
	} else {
		v, err = q.index.SortedLabelValues(ctx, name, hints, ms...)
	}
	slices.Sort(v)
	return v, nil, err
}
func own(v []string) []string {
	out := make([]string, len(v))
	for i, s := range v {
		out[i] = strings.Clone(s)
	}
	return out
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-label-hints-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	if runtime.Version() != "go1.26.10" {
		panic("unexpected Go toolchain")
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	results := []query{}
	for _, source := range []string{"block/query", "block/v1", "block/v3", "store/merge", "tsdb/discovery", "tsdb/st", "tsdb/semantic", "head/discovery", "combined/discovery", "head/st", "combined/st"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		if strings.HasPrefix(source, "tsdb/") || strings.HasPrefix(source, "head/") || strings.HasPrefix(source, "combined/") {
			temp, err := os.MkdirTemp("", "tsdb-search-oracle-")
			must(err)
			copyDir(filepath.Join(root, "tsdb", strings.Split(source, "/")[1]), temp)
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
			if !strings.HasPrefix(source, "tsdb/") {
				open = func(start, end int64) (storage.Querier, error) {
					if strings.HasPrefix(source, "combined/") {
						return indexQuerier{index: tsdb.NewHeadAndOOOIndexReader(db.Head(), math.MaxInt64, start, end, 0), combined: true}, nil
					}
					index, err := tsdb.NewRangeHead(db.Head(), start, end).Index()
					return indexQuerier{index: index}, err
				}
			}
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

		for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 1}, {99, 100}, {100, 101}, {199, 200}, {200, 201}, {300, 301}, {400, 401}, {500, 501}, {10000, 10001}} {
			for _, predicates := range [][]predicate{
				{}, {{"=", "opt", ""}}, {{"!=", "opt", ""}}, {{"=~", "__name__", ".*"}},
				{{"=~", "opt", ".+"}}, {{"!~", "opt", ".+"}}, {{"=", "absent", "x"}},
				{{"=~", "__name__", ".*"}, {"!=", "opt", ""}},
				{{"=~", "__name__", ".*"}, {"=", "opt", ""}},
				{{"=~", "__name__", ".*"}, {"!~", "opt", ".+"}},
				{{"=~", "id", ".*"}}, {{"=~", "id", "deleted|empty|value"}},
				{{"!=", "id", "missing"}, {"=~", "opt", ".*"}},
			} {
				ms := []*labels.Matcher{}
				for _, p := range predicates {
					kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}[p.Kind]
					ms = append(ms, labels.MustNewMatcher(kind, p.Name, p.Value))
				}
				for _, smallest := range []bool{true, false} {
					for _, limit := range []int{0, 1, 2, 3, 100} {
						reader, err := open(bounds[0], bounds[1]-1)
						must(err)
						hints := &storage.LabelHints{Limit: limit, LimitSmallest: smallest}
						r := query{Source: source, Start: bounds[0], End: bounds[1], Limit: limit, Smallest: smallest, Matchers: predicates, Values: map[string]values{}}
						ns, ws, err := reader.LabelNames(context.Background(), hints, ms...)
						must(err)
						if len(ws) != 0 {
							panic("unexpected warning")
						}
						r.Names = own(ns)
						for _, name := range []string{"__name__", "id", "opt", "region", "a", "b", "absent"} {
							got, ws, err := reader.LabelValues(context.Background(), name, hints, ms...)
							must(err)
							if len(ws) != 0 {
								panic("unexpected warning")
							}
							got = own(got)
							full, _, err := reader.LabelValues(context.Background(), name, &storage.LabelHints{LimitSmallest: true}, ms...)
							must(err)
							full = own(full)
							count := len(full)
							if limit > 0 && limit < count {
								count = limit
							}
							if len(got) != count || !slices.IsSorted(got) {
								panic("invalid Go bounded output")
							}
							for i, v := range got {
								if !slices.Contains(full, v) || (i > 0 && got[i-1] == v) {
									panic("invalid Go subset")
								}
							}
							other := false
							for _, m := range ms {
								other = other || m.Name != name
							}
							exact := smallest || limit == 0 || count == len(full) || other || (strings.HasPrefix(source, "block/") && source != "block/v1") || source == "store/merge"
							// V1 maps and head value insertion order permit any bounded subset.
							if exact {
								r.Values[name] = values{true, count, got}
							} else {
								r.Values[name] = values{false, count, full}
							}
						}
						must(reader.Close())
						results = append(results, r)
					}
				}
			}
		}
		close()
	}
	data, err := json.Marshal(results)
	must(err)
	must(os.WriteFile(os.Args[2], append(data, '\n'), 0644))
}
