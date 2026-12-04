// Export head IndexReader identities, postings, symbols and chunk metadata.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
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

type chunk struct {
	Ref uint64 `json:"ref"`
	Min int64  `json:"min"`
	Max int64  `json:"max"`
}
type series struct {
	Ref    uint64      `json:"ref"`
	Labels [][2]string `json:"labels"`
	Chunks []chunk     `json:"chunks"`
}
type posting struct {
	Op     string                `json:"op"`
	Name   string                `json:"name"`
	Values []string              `json:"values"`
	Filter string                `json:"filter"`
	Input  []storage.SeriesRef   `json:"input"`
	Refs   []storage.SeriesRef   `json:"refs"`
	Seek   []*storage.SeriesRef  `json:"seek"`
	Names  []string              `json:"names"`
	Shards [][]storage.SeriesRef `json:"shards"`
}
type discovery struct {
	Matchers [][3]string         `json:"matchers"`
	Names    []string            `json:"names"`
	Values   map[string][]string `json:"values"`
	Smallest map[string][]string `json:"smallest"`
}
type window struct {
	Discovery []discovery         `json:"discovery"`
	Range     *[2]int64           `json:"range"`
	Names     []string            `json:"names"`
	Values    map[string][]string `json:"values"`
	Series    []series            `json:"series"`
}
type config struct {
	Input    string              `json:"input"`
	ST       bool                `json:"st"`
	Range    int64               `json:"range"`
	Target   int                 `json:"target"`
	Encoding uint8               `json:"encoding"`
	Cap      int64               `json:"cap"`
	Symbols  []string            `json:"symbols"`
	Targets  []storage.SeriesRef `json:"targets"`
	Postings []posting           `json:"postings"`
	Windows  []window            `json:"windows"`
	Missing  []uint64            `json:"missing"`
}

func expand(p index.Postings) []storage.SeriesRef {
	r := []storage.SeriesRef{}
	for p.Next() {
		r = append(r, p.At())
	}
	must(p.Err())
	return r
}
func stringsOwned(s []string) []string {
	out := make([]string, len(s))
	for i, v := range s {
		out[i] = strings.Clone(v)
	}
	return out
}
func custom(root, mode string) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	w, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	if mode != "aliases" {
		switch mode {
		case "empty":
		case "deleted":
			must(w.Log(enc.Series([]record.RefSeries{{Ref: 9, Labels: labels.FromStrings("__name__", "gone")}}, nil)))
			must(w.Log(enc.Samples([]record.RefSample{{Ref: 9, T: 100, V: 1}}, nil)))
			must(w.Log(enc.Tombstones([]tombstones.Stone{{Ref: 9, Intervals: tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MaxInt64}}}}, nil)))
		case "zero":
			must(w.Log(enc.Series([]record.RefSeries{{Ref: 0, Labels: labels.FromStrings("__name__", "zero")}}, nil)))
			must(w.Log(enc.Samples([]record.RefSample{{Ref: 0, T: 99, V: 9}, {Ref: 1, T: 100, V: 1}}, nil)))
		case "zero-alias":
			ls := labels.FromStrings("__name__", "alias")
			must(w.Log(enc.Series([]record.RefSeries{{Ref: 7, Labels: ls}}, nil)))
			must(w.Log(enc.Samples([]record.RefSample{{Ref: 7, T: 99, V: 9}}, nil)))
			must(w.Log(enc.Series([]record.RefSeries{{Ref: 0, Labels: ls}}, nil)))
			must(w.Log(enc.Samples([]record.RefSample{{Ref: 0, T: 100, V: 1}}, nil)))
		case "zero-after-delete":
			must(w.Log(enc.Tombstones([]tombstones.Stone{{Ref: 100, Intervals: tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MaxInt64}}}}, nil)))
			must(w.Log(enc.Series([]record.RefSeries{{Ref: 0, Labels: labels.FromStrings("__name__", "after")}}, nil)))
			must(w.Log(enc.Samples([]record.RefSample{{Ref: 101, T: 100, V: 1}}, nil)))
		default:
			panic(mode)
		}
		must(w.Close())
		return
	}
	defs := []record.RefSeries{{Ref: 90, Labels: labels.FromStrings("__name__", "z", "empty", "", "zone", "east")}, {Ref: 7, Labels: labels.FromStrings("__name__", "a", "zone", "west")}, {Ref: 15, Labels: labels.FromStrings("__name__", "recreated")}, {Ref: 44, Labels: labels.FromStrings("__name__", "unused")}, {Ref: 1 << 39, Labels: labels.FromStrings("__name__", "wide", "unicode", "λ")}, {Ref: 20, Labels: labels.FromStrings("__name__", "ooo")}}
	must(w.Log(enc.Series(defs, nil)))
	must(w.Log(enc.Samples([]record.RefSample{{Ref: 90, T: 0, V: 1}, {Ref: 7, T: 0, V: 2}, {Ref: 7, T: 100, V: 3}, {Ref: 15, T: 0, V: 4}, {Ref: 1 << 39, T: 100, V: 5}}, nil)))
	must(w.Log(enc.Series([]record.RefSeries{{Ref: 3, Labels: defs[0].Labels}}, nil)))
	must(w.Log(enc.Samples([]record.RefSample{{Ref: 3, T: 110, V: 6}, {Ref: 90, T: 120, V: 7}}, nil)))
	must(w.Log(enc.Tombstones([]tombstones.Stone{{Ref: 15, Intervals: tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MaxInt64}}}}, nil)))
	must(w.Log(enc.Series([]record.RefSeries{{Ref: 5, Labels: defs[2].Labels}}, nil)))
	must(w.Log(enc.Samples([]record.RefSample{{Ref: 5, T: 130, V: 8}}, nil)))
	must(w.Close())
	b, err := wlog.NewSize(logger, nil, filepath.Join(root, "wbl"), 32768, compression.None)
	must(err)
	must(b.Log(enc.Samples([]record.RefSample{{Ref: 20, T: 50, V: 9}}, nil)))
	must(b.Close())
}
func run(root string, c config) config {
	temp, err := os.MkdirTemp("", "head-index-go-")
	must(err)
	defer os.RemoveAll(temp)
	copyDir(filepath.Join(root, "testdata/tsdb", c.Input), temp)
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
	db, err := tsdb.Open(temp, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, opts, nil)
	must(err)
	db.DisableCompactions()
	defer db.Close()
	ctx := context.Background()
	ir, err := db.Head().Index()
	must(err)
	defer ir.Close()
	c.Symbols = []string{}
	sym := ir.Symbols()
	for sym.Next() {
		c.Symbols = append(c.Symbols, strings.Clone(sym.At()))
	}
	must(sym.Err())
	p, err := ir.Postings(ctx, "", "")
	must(err)
	all := expand(p)
	c.Targets = []storage.SeriesRef{0, 1, 100, 0, 1 << 39, math.MaxUint64}
	if len(all) > 0 {
		c.Targets = []storage.SeriesRef{0, all[0], all[len(all)/2], all[0], all[len(all)-1], math.MaxUint64}
	}
	c.Postings = []posting{}
	add := func(q posting, makeP func() index.Postings) {
		q.Refs = expand(makeP())
		names, err := ir.LabelNamesFor(ctx, makeP())
		must(err)
		q.Names = stringsOwned(names)
		q.Seek = []*storage.SeriesRef{}
		if q.Op != "sorted" {
			p := makeP()
			for _, target := range c.Targets {
				ok := p.Next()
				if ok {
					ok = p.Seek(target)
				}
				if ok {
					ref := p.At()
					q.Seek = append(q.Seek, &ref)
				} else {
					q.Seek = append(q.Seek, nil)
				}
			}
			must(p.Err())
		}
		q.Shards = [][]storage.SeriesRef{}
		for i := uint64(0); i < 3; i++ {
			q.Shards = append(q.Shards, expand(ir.ShardedPostings(makeP(), i, 3)))
		}
		c.Postings = append(c.Postings, q)
	}
	makeP := func(name string, values []string) index.Postings {
		p, err := ir.Postings(ctx, name, values...)
		must(err)
		return p
	}
	add(posting{Op: "all"}, func() index.Postings { return makeP("", []string{""}) })
	names := map[string][]string{}
	for _, ref := range all {
		var b labels.ScratchBuilder
		must(ir.Series(ref, &b, nil))
		b.Labels().Range(func(l labels.Label) { names[l.Name] = append(names[l.Name], strings.Clone(l.Value)) })
	}
	keys := []string{}
	for name := range names {
		keys = append(keys, name)
	}
	slices.Sort(keys)
	keys = append(keys, "absent", "")
	for _, name := range keys {
		values := names[name]
		slices.Sort(values)
		values = slices.Compact(values)
		for _, value := range append(slices.Clone(values), "absent", "") {
			v := []string{value}
			add(posting{Op: "values", Name: name, Values: v}, func() index.Postings { return makeP(name, v) })
		}
		multi := append(slices.Clone(values), "absent")
		multi = append(multi, values...)
		slices.Reverse(multi)
		add(posting{Op: "values", Name: name, Values: multi}, func() index.Postings { return makeP(name, multi) })
		add(posting{Op: "all_values", Name: name}, func() index.Postings { return ir.PostingsForAllLabelValues(ctx, name) })
		for _, filter := range []string{"all", "empty", "a"} {
			fn := func(v string) bool {
				return filter == "all" || filter == "empty" && v == "" || filter == "a" && strings.Contains(v, "a")
			}
			add(posting{Op: "filter", Name: name, Filter: filter}, func() index.Postings { return ir.PostingsForLabelMatching(ctx, name, fn) })
		}
	}
	input := slices.Clone(all)
	slices.Reverse(input)
	input = append(input, all...)
	input = append(input, storage.SeriesRef(math.MaxUint64))
	add(posting{Op: "sorted", Input: input}, func() index.Postings { return ir.SortedPostings(index.NewListPostings(input)) })
	c.Missing = []uint64{}
	for _, ref := range []uint64{0, 3, 15, 44, math.MaxUint64} {
		var b labels.ScratchBuilder
		if ir.Series(storage.SeriesRef(ref), &b, nil) != nil {
			c.Missing = append(c.Missing, ref)
		}
	}
	c.Windows = []window{}
	for _, bounds := range []*[2]int64{nil, {-200, 0}, {0, 1}, {1, 101}, {100, 201}, {999999, 1000000}} {
		r := ir
		if bounds != nil {
			r, err = tsdb.NewRangeHead(db.Head(), bounds[0], bounds[1]-1).Index()
			must(err)
		}
		w := window{Range: bounds, Values: map[string][]string{}, Series: []series{}}
		ns, err := r.LabelNames(ctx)
		must(err)
		w.Names = stringsOwned(ns)
		for _, name := range keys {
			vs, err := r.SortedLabelValues(ctx, name, nil)
			must(err)
			w.Values[name] = stringsOwned(vs)
		}
		for _, ms := range [][][3]string{
			{}, {{"eq", "empty", ""}}, {{"ne", "empty", ""}},
			{{"re", "empty", ".+"}}, {{"nre", "empty", ".+"}},
			{{"eq", "absent", ""}}, {{"ne", "absent", ""}},
			{{"re", "__name__", ".*"}}, {{"nre", "__name__", "a|z"}},
			{{"eq", "empty", ""}, {"re", "__name__", ".+"}},
			{{"eq", "zone", "east"}}, {{"ne", "zone", "west"}},
			{{"re", "zone", ""}}, {{"nre", "zone", ""}},
			{{"re", "zone", ".*"}, {"ne", "zone", ""}},
			{{"eq", "empty", ""}, {"ne", "empty", ""}},
		} {
			matchers := []*labels.Matcher{}
			for _, m := range ms {
				kind := map[string]labels.MatchType{"eq": labels.MatchEqual, "ne": labels.MatchNotEqual, "re": labels.MatchRegexp, "nre": labels.MatchNotRegexp}[m[0]]
				matcher, err := labels.NewMatcher(kind, m[1], m[2])
				must(err)
				matchers = append(matchers, matcher)
			}
			d := discovery{Matchers: append([][3]string{}, ms...), Values: map[string][]string{}, Smallest: map[string][]string{}}
			ns, err := r.LabelNames(ctx, matchers...)
			must(err)
			d.Names = stringsOwned(ns)
			for _, name := range keys {
				vs, err := r.SortedLabelValues(ctx, name, nil, matchers...)
				must(err)
				d.Values[name] = stringsOwned(vs)
				vs, err = r.SortedLabelValues(ctx, name, &storage.LabelHints{Limit: 1, LimitSmallest: true}, matchers...)
				must(err)
				d.Smallest[name] = stringsOwned(vs)
			}
			w.Discovery = append(w.Discovery, d)
		}
		for _, ref := range all {
			var b labels.ScratchBuilder
			var cs []chunks.Meta
			must(r.Series(ref, &b, &cs))
			s := series{Ref: uint64(ref), Labels: [][2]string{}, Chunks: []chunk{}}
			b.Labels().Range(func(l labels.Label) { s.Labels = append(s.Labels, [2]string{l.Name, l.Value}) })
			for _, m := range cs {
				s.Chunks = append(s.Chunks, chunk{uint64(m.Ref), m.MinTime, m.MaxTime})
			}
			w.Series = append(w.Series, s)
		}
		if bounds != nil {
			must(r.Close())
		}
		c.Windows = append(c.Windows, w)
	}
	return c
}
func main() {
	if runtime.Version() != "go1.26.10" {
		panic("requires go1.26.10")
	}
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	root, out := os.Args[1], os.Args[2]
	must(os.Mkdir(out, 0755))
	for _, input := range []string{"aliases", "empty", "deleted", "zero", "zero-alias", "zero-after-delete"} {
		custom(filepath.Join(out, input), input)
	}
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
	for _, input := range []string{"tsdb/st", "tsdb/legacy", "tsdb/checkpoint", "tsdb/counter-hints", "tsdb/discovery", "tsdb/semantic", "mixed-head/input", "source-merge/input"} {
		configs = append(configs, config{Input: input})
	}
	f, err := os.Create(filepath.Join(out, "expected.jsonl"))
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, input := range []string{"aliases", "empty", "deleted", "zero", "zero-alias", "zero-after-delete"} {
		for _, r := range []int64{50, 7200000} {
			c := config{Input: input, Range: r}
			configs = append(configs, c)
		}
	}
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
		if !strings.Contains(c.Input, "/") {
			tempRoot, err := os.MkdirTemp("", "head-index-root-")
			must(err)
			copyDir(filepath.Join(out, c.Input), filepath.Join(tempRoot, "testdata/tsdb", c.Input))
			must(enc.Encode(run(tempRoot, c)))
			must(os.RemoveAll(tempRoot))
		} else {
			must(enc.Encode(run(root, c)))
		}
	}
	fmt.Println("configurations", len(configs))
}
