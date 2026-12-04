// generate-discovery-fixtures exports official Go label discovery results.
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

type predicate struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}
type query struct {
	Source   string              `json:"source"`
	Start    int64               `json:"start"`
	End      int64               `json:"end"`
	Limit    int                 `json:"limit"`
	Matchers []predicate         `json:"matchers"`
	Names    []string            `json:"names"`
	Values   map[string][]string `json:"values"`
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
			return os.MkdirAll(dest, 0o755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0o644)
	}))
}

func headFixture(path string, logger *slog.Logger) {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(path, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	must(wal.Log(enc.Series([]record.RefSeries{
		{Ref: 1, Labels: labels.FromStrings("__name__", "metric", "id", "deleted", "opt", "gone")},
		{Ref: 2, Labels: labels.FromStrings("__name__", "metric", "id", "empty", "opt", "")},
		{Ref: 3, Labels: labels.FromStrings("__name__", "metric", "id", "missing")},
		{Ref: 4, Labels: labels.FromStrings("__name__", "unused", "id", "no_samples", "unused", "yes")},
		{Ref: 5, Labels: labels.FromStrings("__name__", "ooo_only", "id", "ooo")},
	}, nil)))
	must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: 200, V: 1}, {Ref: 2, T: 400, V: 2}, {Ref: 3, T: 300, V: 3}}, nil)))
	must(wal.Log(enc.Tombstones([]tombstones.Stone{{Ref: 1, Intervals: tombstones.Intervals{{Mint: 200, Maxt: 200}}}}, nil)))
	must(wal.Close())
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(path, "wbl"), 32768, compression.None)
	must(err)
	must(wbl.Log(enc.Samples([]record.RefSample{{Ref: 1, T: 100, V: 4}, {Ref: 1, T: 500, V: 5}, {Ref: 5, T: 250, V: 6}}, nil)))
	must(wbl.Close())
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-discovery-fixtures.go RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	output := os.Args[2]
	must(os.Mkdir(output, 0o755))
	headFixture(filepath.Join(output, "discovery-head"), logger)
	results := []query{}
	for _, source := range []string{"block/query", "store/query", "tsdb/st", "tsdb/legacy", "tsdb/semantic", "tsdb/checkpoint", "tsdb/discovery"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		if strings.HasPrefix(source, "tsdb/") {
			temp, err := os.MkdirTemp("", "tsdb-label-oracle-")
			must(err)
			fixture := filepath.Join(root, source)
			if source == "tsdb/discovery" {
				fixture = filepath.Join(output, "discovery-head")
			}
			copyDir(fixture, temp)
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
			opts.WALSegmentSize = 32768
			opts.SamplesPerChunk = 4
			opts.HeadChunksWriteQueueSize = 0
			opts.WALReplayConcurrency = 1
			opts.OutOfOrderTimeWindow = 100000
			opts.OutOfOrderCapMax = 2
			if source != "tsdb/legacy" {
				opts.FloatChunkEncoding = chunkenc.EncXOR2
				opts.EnableSTStorage = true
				opts.EnableHistogramSTEncoding = true
			}
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			open = db.Querier
			close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		} else {
			block, err := tsdb.OpenBlock(logger, filepath.Join(root, "query"), nil, nil)
			must(err)
			open = func(start, end int64) (storage.Querier, error) {
				if source == "store/query" && (end < block.Meta().MinTime || start >= block.Meta().MaxTime) {
					return storage.NoopQuerier(), nil
				}
				return tsdb.NewBlockQuerier(block, start, end)
			}
			close = func() { must(block.Close()) }
		}
		predicates := [][]predicate{
			{}, {{"=", "id", "deleted"}}, {{"=", "opt", ""}}, {{"!=", "opt", ""}},
			{{"=~", "opt", "gone|prod|東京"}}, {{"!~", "opt", "gone|prod|東京"}},
			{{"=", "id", "value"}}, {{"=", "__name__", "custom_float"}},
			{{"=~", "__name__", ".*"}, {"!=", "opt", "gone"}},
			{{"=", "absent", "no"}}, {{"=~", "__name__", "mixed.*"}},
			{{"=~", "opt", ""}}, {{"!~", "opt", ""}},
			{{"=~", "opt", ".+"}}, {{"!~", "opt", ".+"}},
			{{"=~", "opt", ".*"}}, {{"!~", "opt", ".*"}},
			{{"=", "opt", ""}, {"!=", "opt", ""}},
			{{"=~", "opt", ".+"}, {"!=", "opt", "gone"}},
			{{"=", "id", "empty"}, {"=", "opt", ""}},
		}
		for _, interval := range [][2]int64{{math.MinInt64, math.MaxInt64}, {-100, 0}, {0, 1}, {10, 11}, {11, 20}, {20, 21}, {21, 22}, {99, 100}, {100, 101}, {139, 140}, {140, 141}, {199, 200}, {200, 201}, {300, 301}, {400, 431}, {499, 500}, {500, 501}, {10000, 10001}} {
			for _, predicates := range predicates {
				matchers := []*labels.Matcher{}
				for _, p := range predicates {
					kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}[p.Kind]
					matchers = append(matchers, labels.MustNewMatcher(kind, p.Name, p.Value))
				}
				for _, limit := range []int{0, 1, 3} {
					q, err := open(interval[0], interval[1]-1)
					must(err)
					hints := &storage.LabelHints{Limit: limit, LimitSmallest: true}
					r := query{Source: source, Start: interval[0], End: interval[1], Limit: limit, Matchers: predicates, Values: map[string][]string{}}
					names, _, err := q.LabelNames(context.Background(), hints, matchers...)
					must(err)
					r.Names = []string{}
					for _, name := range names {
						r.Names = append(r.Names, strings.Clone(name))
					}
					for _, name := range []string{"__name__", "id", "opt", "deleted_only", "region", "absent"} {
						values, _, err := q.LabelValues(context.Background(), name, hints, matchers...)
						must(err)
						r.Values[name] = []string{}
						for _, value := range values {
							r.Values[name] = append(r.Values[name], strings.Clone(value))
						}
					}
					must(q.Close())
					results = append(results, r)
				}
			}
		}
		close()
	}
	data, err := json.MarshalIndent(results, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(output, "discovery.json"), append(data, '\n'), 0o644))
}
