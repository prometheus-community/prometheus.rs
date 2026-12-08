// Export combined head LabelValues and its inherited discovery methods.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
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
	"runtime"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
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

type discovery struct {
	Matchers [][3]string         `json:"matchers"`
	Limit    int                 `json:"limit"`
	Names    []string            `json:"names"`
	Values   map[string][]string `json:"values"`
	Sorted   map[string][]string `json:"sorted"`
}
type window struct {
	Range     [2]int64    `json:"range"`
	Discovery []discovery `json:"discovery"`
}
type config struct {
	Input    string   `json:"input"`
	ST       bool     `json:"st"`
	Range    int64    `json:"range"`
	Target   int      `json:"target"`
	Encoding uint8    `json:"encoding"`
	Cap      int64    `json:"cap"`
	Bounds   [4]int64 `json:"bounds"`
	Windows  []window `json:"windows"`
}

func owned(s []string) []string {
	out := make([]string, len(s))
	for i, v := range s {
		out[i] = strings.Clone(v)
	}
	slices.Sort(out)
	return out
}
func custom(root, mode string) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	must(w.Log(enc.Series([]record.RefSeries{
		{Ref: 1, Labels: labels.FromStrings("__name__", "in_order", "origin", "wal", "zone", "east")},
		{Ref: 2, Labels: labels.FromStrings("__name__", "out_of_order", "origin", "wbl", "empty", "", "zone", "west", "unicode", "λ")},
	}, nil)))
	if mode != "ooo-only" {
		must(w.Log(enc.Samples([]record.RefSample{{Ref: 1, T: 100, V: 1}, {Ref: 1, T: 200, V: 2}}, nil)))
	}
	must(w.Close())
	b, err := wlog.NewSize(logger, nil, filepath.Join(root, "wbl"), 32768, compression.None)
	must(err)
	if mode != "in-order-only" {
		must(b.Log(enc.Samples([]record.RefSample{{Ref: 2, T: -200, V: 3}, {Ref: 2, T: -100, V: 4}}, nil)))
	}
	must(b.Close())
}
func run(root, customRoot string, c config) config {
	temp, err := os.MkdirTemp("", "head-discovery-go-")
	must(err)
	defer os.RemoveAll(temp)
	source := filepath.Join(root, "testdata/tsdb", c.Input)
	if strings.HasPrefix(c.Input, "head-discovery/") {
		source = filepath.Join(customRoot, strings.TrimPrefix(c.Input, "head-discovery/"))
	}
	copyDir(source, temp)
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
	db, err := tsdb.Open(temp, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	c.Bounds = [4]int64{db.Head().MinTime(), db.Head().MaxTime(), db.Head().MinOOOTime(), db.Head().MaxOOOTime()}
	ctx := context.Background()
	base, err := db.Head().Index()
	must(err)
	defer base.Close()
	keys, err := base.LabelNames(ctx)
	must(err)
	// Include labels absent from the base reader's in-order time gate.
	keys = append(keys, "__name__", "origin", "zone", "empty", "unicode", "absent", "")
	slices.Sort(keys)
	keys = slices.Compact(keys)
	ranges := [][2]int64{{math.MinInt64, math.MaxInt64}, {-201, -200}, {-200, -199}, {-100, -99}, {-99, 0}, {0, 1}, {99, 100}, {100, 101}, {200, 201}, {201, 202}, {999999, 1000000}}
	for _, t := range c.Bounds {
		if t != math.MinInt64 && t != math.MaxInt64 {
			ranges = append(ranges, [2]int64{t - 1, t}, [2]int64{t, t + 1})
		}
	}
	slices.SortFunc(ranges, func(a, b [2]int64) int {
		if a[0] < b[0] {
			return -1
		}
		if a[0] > b[0] {
			return 1
		}
		if a[1] < b[1] {
			return -1
		}
		if a[1] > b[1] {
			return 1
		}
		return 0
	})
	ranges = slices.Compact(ranges)
	for _, bounds := range ranges {
		r := tsdb.NewHeadAndOOOIndexReader(db.Head(), math.MaxInt64, bounds[0], bounds[1]-1, 0)
		w := window{Range: bounds}
		for _, ms := range [][][3]string{
			{}, {{"eq", "empty", ""}}, {{"ne", "empty", ""}}, {{"re", "empty", ".+"}}, {{"nre", "empty", ".+"}},
			{{"eq", "absent", ""}}, {{"ne", "absent", ""}}, {{"re", "__name__", ".*"}}, {{"nre", "__name__", "a|z"}},
			{{"eq", "empty", ""}, {"re", "__name__", ".+"}}, {{"eq", "zone", "east"}}, {{"ne", "zone", "west"}},
			{{"re", "zone", ""}}, {{"nre", "zone", ""}}, {{"re", "zone", ".*"}, {"ne", "zone", ""}},
			{{"eq", "empty", ""}, {"ne", "empty", ""}}, {{"eq", "origin", "wbl"}}, {{"re", "unicode", "λ|"}},
		} {
			matchers := []*labels.Matcher{}
			for _, m := range ms {
				kind := map[string]labels.MatchType{"eq": labels.MatchEqual, "ne": labels.MatchNotEqual, "re": labels.MatchRegexp, "nre": labels.MatchNotRegexp}[m[0]]
				matcher, err := labels.NewMatcher(kind, m[1], m[2])
				must(err)
				matchers = append(matchers, matcher)
			}
			for _, limit := range []int{0, 1, 2} {
				d := discovery{Matchers: append([][3]string{}, ms...), Limit: limit, Values: map[string][]string{}, Sorted: map[string][]string{}}
				hints := &storage.LabelHints{Limit: limit, LimitSmallest: true}
				ns, err := r.LabelNames(ctx, matchers...)
				must(err)
				d.Names = owned(ns)
				for _, name := range keys {
					vs, err := r.LabelValues(ctx, name, hints, matchers...)
					must(err)
					d.Values[name] = owned(vs)
					vs, err = r.SortedLabelValues(ctx, name, hints, matchers...)
					must(err)
					d.Sorted[name] = owned(vs)
				}
				w.Discovery = append(w.Discovery, d)
			}
		}
		must(r.Close())
		c.Windows = append(c.Windows, w)
	}
	return c
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	if runtime.Version() != "go1.26.10" {
		panic("requires go1.26.10")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	root, out := os.Args[1], os.Args[2]
	must(os.Mkdir(out, 0755))
	configs := []config{}
	for _, input := range []string{"scalar-replay", "histogram-replay", "ooo-histogram"} {
		raw, err := os.ReadFile(filepath.Join(root, "testdata/tsdb", input, "expected.json"))
		must(err)
		var cs []config
		must(json.Unmarshal(raw, &cs))
		for _, c := range cs {
			c.Input = input + "/input"
			configs = append(configs, c)
		}
	}
	for _, input := range []string{"tsdb/st", "tsdb/legacy", "tsdb/checkpoint", "tsdb/counter-hints", "tsdb/discovery", "tsdb/semantic", "source-merge/input"} {
		configs = append(configs, config{Input: input})
	}
	for _, input := range []string{"aliases", "empty", "deleted", "zero", "zero-alias", "zero-after-delete"} {
		for _, r := range []int64{50, 7200000} {
			configs = append(configs, config{Input: "head-index/" + input, Range: r})
		}
	}
	for _, st := range []bool{false, true} {
		for _, cap := range []int64{1, 3, 32} {
			for _, r := range []int64{100, 7200000} {
				configs = append(configs, config{Input: "mixed-head/input", ST: st, Cap: cap, Range: r})
			}
		}
	}
	for _, mode := range []string{"gap", "ooo-only", "in-order-only"} {
		custom(filepath.Join(out, mode), mode)
		configs = append(configs, config{Input: "head-discovery/" + mode})
	}
	f, err := os.Create(filepath.Join(out, "expected.jsonl"))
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
		must(enc.Encode(run(root, out, c)))
	}
	fmt.Println("configurations", len(configs))
}
