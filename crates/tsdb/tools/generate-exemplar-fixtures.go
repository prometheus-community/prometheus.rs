// generate-exemplar-fixtures exports direct Go exemplar queries after WAL replay.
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

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"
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
func pairs(l labels.Labels) [][2]string {
	result := make([][2]string, 0)
	l.Range(func(l labels.Label) { result = append(result, [2]string{l.Name, l.Value}) })
	return result
}

type point struct {
	Labels [][2]string `json:"labels"`
	Time   int64       `json:"time"`
	Bits   string      `json:"bits"`
	HasTs  bool        `json:"has_ts"`
}
type result struct {
	Labels    [][2]string `json:"labels"`
	Exemplars []point     `json:"exemplars"`
}
type query struct {
	Start   int64    `json:"start"`
	End     int64    `json:"end"`
	Group   int      `json:"group"`
	Results []result `json:"results"`
}
type testCase struct {
	Source      string   `json:"source"`
	Capacity    int64    `json:"capacity"`
	Window      int64    `json:"window"`
	Series      uint64   `json:"series"`
	LabelValues []string `json:"label_values"`
	Queries     []query  `json:"queries"`
}
type matcher struct {
	Kind  int    `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}

func entries() []record.RefExemplar {
	out := []record.RefExemplar{}
	add := func(ref uint64, t int64, v float64, l labels.Labels) {
		out = append(out, record.RefExemplar{Ref: chunks.HeadSeriesRef(ref), T: t, V: v, Labels: l})
	}
	trace := func(v string) labels.Labels { return labels.FromStrings("trace", v) }
	// Duplicate equality ignores timestamps after replay, including signed zero.
	add(1, 100, 1, trace("same"))
	add(101, 500, 1, trace("same"))
	add(1, 110, 2, trace("different"))
	add(2, 100, 0, trace("zero"))
	add(2, 110, math.Copysign(0, -1), trace("zero"))
	add(2, 120, math.Float64frombits(0x7ff8000000001234), trace("nan"))
	add(2, 120, math.Float64frombits(0x7ff8000000001234), trace("nan"))
	add(2, 130, math.Inf(1), labels.EmptyLabels())
	add(2, 140, math.Inf(-1), trace("infinity"))
	// Ties use label Hash(), which is build-dependent; this oracle uses stringlabels.
	for _, v := range []string{"a", "b", "c", "a", "z", "x", "y", strings.Repeat("🙂", 123)} {
		add(3, 100, 1, trace(v))
	}
	add(3, 100, 0, trace("decreasing"))
	add(3, 100, 2, trace("increasing"))
	// Insertion order, eviction of the insertion predecessor, and OOO duplicates.
	for i, t := range []int64{100, 120, 110, 105, 115, 110, 99, 21, 20, 121, 122, 119} {
		add(4, t, float64(i), trace(fmt.Sprint(i)))
	}
	// Rune limits, empty and duplicate names, and wire label order.
	add(5, 100, 1, labels.FromStrings("x", strings.Repeat("🙂", 127)))
	add(5, 101, 2, labels.FromStrings("x", strings.Repeat("🙂", 128)))
	add(5, 102, 3, labels.FromStrings("", "bad"))
	b := labels.NewScratchBuilder(0)
	b.Add("x", "a")
	b.Add("x", "b")
	add(5, 103, 4, b.Labels())
	b.Reset()
	b.Add("z", "first")
	b.Add("a", "second")
	add(5, 104, 5, b.Labels())
	add(6, -100, 1, trace("negative"))
	add(6, -101, 2, trace("negative-ooo"))
	add(6, -1, 2, trace("negative"))
	add(6, 0, 3, trace("zero"))
	add(7, 10, 1, trace("old-only"))
	add(8, 500, 1, trace("new-only"))
	add(9, 10, 1, trace("duplicate-keeps-series"))
	add(9, 500, 1, trace("duplicate-keeps-series"))
	add(999, 999, 1, trace("unknown-reference"))
	// Deterministic interleaving across series makes capacity/window differences observable.
	state := uint64(0xabcdef)
	for i := 0; i < 240; i++ {
		state = state*6364136223846793005 + 1442695040888963407
		add(10+(state>>32)%4, int64(i/4)*3+100-int64((state>>48)%30), float64(state%7), trace(fmt.Sprintf("%x", state%31)))
	}
	return out
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: generator OUTPUT_DIRECTORY")
	}
	revision, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(revision)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	out := os.Args[1]
	must(os.Mkdir(out, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	enc := record.Encoder{}
	groups := [][][]matcher{
		{}, {{}}, {{{0, "kind", "even"}}}, {{{0, "zone", ""}}}, {{{1, "zone", ""}}},
		{{{2, "__name__", "metric_0[1-5]"}}}, {{{3, "kind", "even"}}},
		{{{0, "kind", "even"}, {0, "zone", ""}}, {{0, "__name__", "metric_01"}}},
		{{{0, "kind", "even"}}, {{0, "kind", "even"}}},
	}
	specs := [][][]*labels.Matcher{}
	for _, sets := range groups {
		ms := [][]*labels.Matcher{}
		for _, set := range sets {
			g := []*labels.Matcher{}
			for _, m := range set {
				g = append(g, labels.MustNewMatcher(labels.MatchType(m.Kind), m.Name, m.Value))
			}
			ms = append(ms, g)
		}
		specs = append(specs, ms)
	}
	cases := []testCase{}
	for _, source := range []string{"mixed", "only", "cutoff"} {
		input := filepath.Join(out, source)
		must(os.MkdirAll(input, 0755))
		wal, err := wlog.NewSize(logger, nil, filepath.Join(input, "wal"), 32768, compression.None)
		must(err)
		defs := []record.RefSeries{}
		for i := 1; i <= 14; i++ {
			l := labels.FromStrings("__name__", fmt.Sprintf("metric_%02d", i), "kind", []string{"even", "odd"}[i%2])
			if i%3 == 0 {
				l = labels.FromStrings("__name__", fmt.Sprintf("metric_%02d", i), "kind", []string{"even", "odd"}[i%2], "zone", "west")
			}
			if i%3 == 1 {
				l = labels.FromStrings("__name__", fmt.Sprintf("metric_%02d", i), "kind", []string{"even", "odd"}[i%2], "zone", "")
			}
			defs = append(defs, record.RefSeries{Ref: chunks.HeadSeriesRef(i), Labels: l})
		}
		defs = append(defs, record.RefSeries{Ref: 101, Labels: defs[0].Labels})
		must(wal.Log(enc.Series(defs, nil)))
		if source != "only" {
			must(wal.Log(enc.Samples([]record.RefSample{{Ref: 14, T: 50, V: 1}, {Ref: 14, T: 1000, V: 2}}, nil)))
		}
		es := entries()
		// Separate records also exercise record boundaries during replay.
		for i := 0; i < len(es); i += 7 {
			must(wal.Log(enc.Exemplars(es[i:min(i+7, len(es))], nil)))
		}
		must(wal.Log(enc.Tombstones([]tombstones.Stone{{Ref: 1, Intervals: tombstones.Intervals{{Mint: -1000, Maxt: 1000}}}}, nil)))
		must(wal.Close())
		if source == "cutoff" {
			cp, err := wlog.NewSize(logger, nil, filepath.Join(input, "wal/checkpoint.00000000"), 32768, compression.None)
			must(err)
			must(cp.Log(enc.MinValidTime(100, nil)))
			must(cp.Log(enc.Series(defs, nil)))
			must(cp.Log(enc.Exemplars([]record.RefExemplar{{Ref: 14, T: 150, V: 1, Labels: labels.FromStrings("trace", "checkpoint")}}, nil)))
			must(cp.Close())
			must(os.Rename(filepath.Join(input, "wal/00000000"), filepath.Join(input, "wal/00000001")))
		}
		wbl, err := wlog.NewSize(logger, nil, filepath.Join(input, "wbl"), 32768, compression.None)
		must(err)
		must(wbl.Log(enc.Exemplars([]record.RefExemplar{{Ref: 1, T: 999, V: 999, Labels: labels.FromStrings("trace", "ignored-wbl")}}, nil)))
		must(wbl.Close())
		for _, capacity := range []int64{0, 1, 2, 5, 512} {
			for _, window := range []int64{-1, 0, 10, 100, math.MaxInt64} {
				temp, err := os.MkdirTemp("", "exemplar-go-")
				must(err)
				copyDir(input, temp)
				opts := tsdb.DefaultOptions()
				opts.NoLockfile = true
				opts.WALSegmentSize = 32768
				opts.WALReplayConcurrency = 1
				opts.HeadChunksWriteQueueSize = 0
				opts.EnableExemplarStorage = true
				opts.MaxExemplars = capacity
				opts.OutOfOrderTimeWindow = window
				db, err := tsdb.Open(temp, logger, nil, opts, nil)
				must(err)
				db.DisableCompactions()
				q, err := db.ExemplarQuerier(context.Background())
				must(err)
				c := testCase{Source: source, Capacity: capacity, Window: window, Series: db.Head().NumSeries(), Queries: []query{}}
				sq, err := db.Querier(math.MinInt64, math.MaxInt64)
				must(err)
				c.LabelValues, _, err = sq.LabelValues(context.Background(), "__name__", nil)
				must(err)
				must(sq.Close())
				if c.LabelValues == nil {
					c.LabelValues = []string{}
				}
				for _, r := range [][2]int64{{-1000, 1001}, {100, 101}, {105, 121}, {500, 501}, {100, 100}, {1001, 1100}} {
					for gi, ms := range specs {
						qr, err := q.Select(r[0], r[1]-1, ms...)
						must(err)
						qrOut := query{Start: r[0], End: r[1], Group: gi, Results: []result{}}
						for _, s := range qr {
							sr := result{Labels: pairs(s.SeriesLabels), Exemplars: []point{}}
							for _, e := range s.Exemplars {
								sr.Exemplars = append(sr.Exemplars, point{pairs(e.Labels), e.Ts, fmt.Sprintf("%016x", math.Float64bits(e.Value)), e.HasTs})
							}
							qrOut.Results = append(qrOut.Results, sr)
						}
						c.Queries = append(c.Queries, qrOut)
					}
				}
				cases = append(cases, c)
				must(db.Close())
				must(os.RemoveAll(temp))
			}
		}
	}
	data, err := json.MarshalIndent(struct {
		Groups [][][]matcher `json:"groups"`
		Cases  []testCase    `json:"cases"`
	}{groups, cases}, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(out, "expected.json"), append(data, '\n'), 0644))
}
