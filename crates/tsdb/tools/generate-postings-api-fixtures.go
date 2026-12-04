// Export Go postings combinator and PostingsForMatchers results.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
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

// Expr describes a postings tree built from lists and Go combinators.
type Expr struct {
	Kind string              `json:"k"`
	Refs []storage.SeriesRef `json:"refs,omitempty"`
	Args []Expr              `json:"args,omitempty"`
}

// Op is one Next or Seek call; T is the Seek target.
type Op struct {
	Seek bool              `json:"seek"`
	T    storage.SeriesRef `json:"t"`
}

// Outcome is the value returned by each call until the first false, then Err.
type Outcome struct {
	Values []storage.SeriesRef `json:"values"`
	Err    bool                `json:"err"`
}

type combinatorCase struct {
	Expr   Expr    `json:"expr"`
	Ops    []Op    `json:"ops"`
	Run    Outcome `json:"run"`
	Expand Outcome `json:"expand"`
	// Fused repeats Run with every node ending permanently after returning false.
	Fused       Outcome `json:"fused"`
	FusedExpand Outcome `json:"fused_expand"`
}

type matcherCase struct {
	Matchers [][3]string `json:"matchers"`
	Ops      []Op        `json:"ops"`
	Run      *Outcome    `json:"run"`
	Expand   *Outcome    `json:"expand"`
	Error    string      `json:"error"`
}

type source struct {
	Kind  string        `json:"kind"`
	Path  string        `json:"path"`
	Cases []matcherCase `json:"cases"`
}

type fixture struct {
	Combinators []combinatorCase `json:"combinators"`
	Sources     []source         `json:"sources"`
}

// lazyErr yields its list and then fails on the next advance.
type lazyErr struct {
	list []storage.SeriesRef
	cur  storage.SeriesRef
	err  error
}

func (p *lazyErr) Next() bool {
	if p.err != nil {
		return false
	}
	if len(p.list) > 0 {
		p.cur, p.list = p.list[0], p.list[1:]
		return true
	}
	p.err = errors.New("lazy failure")
	return false
}

func (p *lazyErr) Seek(x storage.SeriesRef) bool {
	if p.err != nil {
		return false
	}
	if p.cur >= x {
		return true
	}
	for len(p.list) > 0 {
		v := p.list[0]
		p.list = p.list[1:]
		if v >= x {
			p.cur = v
			return true
		}
	}
	p.err = errors.New("lazy failure")
	return false
}

func (p *lazyErr) At() storage.SeriesRef { return p.cur }
func (p *lazyErr) Err() error            { return p.err }

// fusedPostings stops calling its input after it returned false once.
type fusedPostings struct {
	p    index.Postings
	done bool
}

func (f *fusedPostings) Next() bool {
	if f.done {
		return false
	}
	f.done = !f.p.Next()
	return !f.done
}

func (f *fusedPostings) Seek(x storage.SeriesRef) bool {
	if f.done {
		return false
	}
	f.done = !f.p.Seek(x)
	return !f.done
}

func (f *fusedPostings) At() storage.SeriesRef { return f.p.At() }
func (f *fusedPostings) Err() error            { return f.p.Err() }

func fuse(p index.Postings, fused bool) index.Postings {
	if !fused || index.IsEmptyPostingsType(p) {
		return p
	}
	return &fusedPostings{p: p}
}

func build(e Expr) index.Postings { return buildWith(e, false) }

func buildWith(e Expr, fused bool) index.Postings {
	return fuse(buildNode(e, fused), fused)
}

func buildNode(e Expr, fused bool) index.Postings {
	args := func() []index.Postings {
		out := make([]index.Postings, 0, len(e.Args))
		for _, a := range e.Args {
			out = append(out, buildWith(a, fused))
		}
		return out
	}
	switch e.Kind {
	case "list":
		return index.NewListPostings(slices.Clone(e.Refs))
	case "empty":
		return index.EmptyPostings()
	case "err":
		return index.ErrPostings(errors.New("eager failure"))
	case "lazy":
		return &lazyErr{list: slices.Clone(e.Refs)}
	case "intersect":
		return index.Intersect(args()...)
	case "merge":
		return index.Merge(context.Background(), args()...)
	case "without":
		a := args()
		return index.Without(a[0], a[1])
	}
	panic(e.Kind)
}

func run(p index.Postings, ops []Op) Outcome {
	out := Outcome{Values: []storage.SeriesRef{}}
	for _, op := range ops {
		ok := false
		if op.Seek {
			ok = p.Seek(op.T)
		} else {
			ok = p.Next()
		}
		if !ok {
			break
		}
		out.Values = append(out.Values, p.At())
	}
	out.Err = p.Err() != nil
	return out
}

func expand(p index.Postings) Outcome {
	refs, err := index.ExpandPostings(p)
	if refs == nil {
		refs = []storage.SeriesRef{}
	}
	return Outcome{Values: refs, Err: err != nil}
}

func randomList(r *rand.Rand) []storage.SeriesRef {
	n := r.Intn(9)
	out := make([]storage.SeriesRef, 0, n)
	dups := r.Intn(4) == 0
	for range n {
		out = append(out, storage.SeriesRef(1+r.Intn(30)))
	}
	slices.Sort(out)
	if !dups {
		out = slices.Compact(out)
	}
	return out
}

func randomExpr(r *rand.Rand, depth int) Expr {
	k := r.Intn(10)
	if depth == 0 || k < 4 {
		switch r.Intn(12) {
		case 0:
			return Expr{Kind: "empty"}
		case 1:
			return Expr{Kind: "err"}
		case 2, 3:
			return Expr{Kind: "lazy", Refs: randomList(r)}
		default:
			return Expr{Kind: "list", Refs: randomList(r)}
		}
	}
	switch k % 3 {
	case 0:
		return Expr{Kind: "without", Args: []Expr{randomExpr(r, depth-1), randomExpr(r, depth-1)}}
	case 1:
		n := r.Intn(5)
		e := Expr{Kind: "intersect", Args: []Expr{}}
		for range n {
			e.Args = append(e.Args, randomExpr(r, depth-1))
		}
		return e
	default:
		n := r.Intn(5)
		e := Expr{Kind: "merge", Args: []Expr{}}
		for range n {
			e.Args = append(e.Args, randomExpr(r, depth-1))
		}
		return e
	}
}

func randomOps(r *rand.Rand, high int) []Op {
	n := 1 + r.Intn(12)
	ops := make([]Op, 0, n)
	for range n {
		if r.Intn(2) == 0 {
			ops = append(ops, Op{})
		} else {
			ops = append(ops, Op{Seek: true, T: storage.SeriesRef(1 + r.Intn(high))})
		}
	}
	return ops
}

func combinators() []combinatorCase {
	r := rand.New(rand.NewSource(20261116))
	exprs := []Expr{
		{Kind: "intersect", Args: []Expr{}},
		{Kind: "merge", Args: []Expr{}},
		{Kind: "intersect", Args: []Expr{{Kind: "list", Refs: []storage.SeriesRef{1, 2, 3}}}},
		{Kind: "merge", Args: []Expr{{Kind: "list", Refs: []storage.SeriesRef{1, 1, 2}}}},
		{Kind: "intersect", Args: []Expr{{Kind: "empty"}, {Kind: "err"}}},
		{Kind: "intersect", Args: []Expr{{Kind: "list"}, {Kind: "err"}}},
		{Kind: "intersect", Args: []Expr{{Kind: "list"}, {Kind: "merge", Args: []Expr{{Kind: "list", Refs: []storage.SeriesRef{1}}, {Kind: "err"}}}}},
		{Kind: "without", Args: []Expr{{Kind: "empty"}, {Kind: "err"}}},
		{Kind: "without", Args: []Expr{{Kind: "list"}, {Kind: "err"}}},
		{Kind: "without", Args: []Expr{{Kind: "list", Refs: []storage.SeriesRef{1, 2}}, {Kind: "empty"}}},
		{Kind: "without", Args: []Expr{{Kind: "list", Refs: []storage.SeriesRef{1, 2, 3}}, {Kind: "lazy", Refs: []storage.SeriesRef{2}}}},
		{Kind: "merge", Args: []Expr{{Kind: "lazy", Refs: []storage.SeriesRef{1, 4}}, {Kind: "list", Refs: []storage.SeriesRef{1, 2, 3, 5}}}},
		{Kind: "intersect", Args: []Expr{{Kind: "list", Refs: []storage.SeriesRef{1, 1, 2, 2, 3}}, {Kind: "list", Refs: []storage.SeriesRef{1, 2, 2, 3}}}},
	}
	for range 4000 {
		exprs = append(exprs, randomExpr(r, 3))
	}
	out := []combinatorCase{}
	for i, e := range exprs {
		ops := randomOps(r, 35)
		if i < 13 {
			ops = []Op{{}, {Seek: true, T: 2}, {Seek: true, T: 1}, {}, {}, {Seek: true, T: 40}}
		}
		out = append(out, combinatorCase{Expr: e, Ops: ops, Run: run(build(e), ops), Expand: expand(build(e)), Fused: run(buildWith(e, true), ops), FusedExpand: expand(buildWith(e, true))})
	}
	return out
}

var seriesSets = []labels.Labels{
	labels.FromStrings("__name__", "up", "job", "api", "instance", "a:1"),
	labels.FromStrings("__name__", "up", "job", "api", "instance", "b:2", "env", ""),
	labels.FromStrings("__name__", "up", "job", "db", "instance", "a:1", "env", "prod"),
	labels.FromStrings("__name__", "up", "job", "", "instance", "c:3"),
	labels.FromStrings("__name__", "requests", "job", "api", "code", "200"),
	labels.FromStrings("__name__", "requests", "job", "api", "code", "500", "env", "dev"),
	labels.FromStrings("__name__", "requests", "code", "404"),
	labels.FromStrings("__name__", "λ", "unicode", "東京", "job", "x|y"),
	labels.FromStrings("job", "orphan", "empty", ""),
	labels.FromStrings("__name__", "aa", "foo", "bar"),
	labels.FromStrings("__name__", "ab", "foo", "barbaz"),
	labels.FromStrings("__name__", "ba", "foo", "BAR", "env", "prod"),
}

func writeBlock(dir string) {
	input := slices.Clone(seriesSets)
	slices.SortFunc(input, labels.Compare)
	must(os.MkdirAll(dir, 0o755))
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	symbolSet := map[string]bool{}
	for _, ls := range input {
		ls.Range(func(l labels.Label) { symbolSet[l.Name] = true; symbolSet[l.Value] = true })
	}
	symbols := []string{}
	for s := range symbolSet {
		symbols = append(symbols, s)
	}
	slices.Sort(symbols)
	for _, s := range symbols {
		must(iw.AddSymbol(s))
	}
	for i, ls := range input {
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		must(err)
		app.Append(0, 10, float64(i))
		metas := []chunks.Meta{{Chunk: chunk, MinTime: 10, MaxTime: 10}}
		must(cw.WriteChunks(metas...))
		must(iw.AddSeries(storage.SeriesRef(i), ls, metas...))
	}
	must(iw.Close())
	must(cw.Close())
	_, err = tombstones.WriteFile(slog.New(slog.NewTextHandler(io.Discard, nil)), dir, tombstones.NewMemTombstones())
	must(err)
	meta := map[string]any{"ulid": "00000000000000000000000004", "version": 1, "minTime": 10, "maxTime": 11, "stats": map[string]int{"numSamples": len(input), "numSeries": len(input), "numChunks": len(input)}, "compaction": map[string]any{"level": 1, "sources": []string{"00000000000000000000000004"}}}
	b, err := json.MarshalIndent(meta, "", "\t")
	must(err)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), b, 0o644))
}

func writeHead(dir string) {
	w, err := wlog.NewSize(nil, nil, filepath.Join(dir, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	defs := []record.RefSeries{}
	samples := []record.RefSample{}
	for i, ls := range seriesSets {
		ref := chunks.HeadSeriesRef(3 + 4*i)
		defs = append(defs, record.RefSeries{Ref: ref, Labels: ls})
		samples = append(samples, record.RefSample{Ref: ref, T: 10, V: float64(i)})
	}
	must(w.Log(enc.Series(defs, nil)))
	must(w.Log(enc.Samples(samples, nil)))
	must(w.Close())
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
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0o644)
	}))
}

var kinds = map[string]labels.MatchType{"eq": labels.MatchEqual, "ne": labels.MatchNotEqual, "re": labels.MatchRegexp, "nre": labels.MatchNotRegexp}

func matcherCases(ir tsdb.IndexReader) []matcherCase {
	ctx := context.Background()
	names, err := ir.LabelNames(ctx)
	must(err)
	names = append(cloneStrings(names), "missing", "")
	values := map[string][]string{}
	for _, name := range names {
		vs, err := ir.SortedLabelValues(ctx, name, nil)
		must(err)
		values[name] = append(cloneStrings(vs), "", "nope")
	}
	patterns := []string{".*", ".+", "", "a.*", ".*a.*", "x|y", "(?i)bar", "bar|", "api|db", "[a-c].*", "nope|.*"}
	singles := [][3]string{}
	for _, name := range names {
		for _, v := range values[name] {
			for _, k := range []string{"eq", "ne", "re", "nre"} {
				singles = append(singles, [3]string{k, name, v})
			}
		}
		for _, p := range patterns {
			singles = append(singles, [3]string{"re", name, p}, [3]string{"nre", name, p})
		}
	}
	sets := [][][3]string{
		{},
		{{"eq", "", ""}}, {{"ne", "", ""}}, {{"re", "", ""}}, {{"nre", "", ""}},
		{{"eq", "", ""}, {"eq", "job", "api"}},
		{{"eq", "job", "nope"}, {"eq", "", ""}},
		{{"eq", "job", "api"}, {"eq", "", ""}},
		{{"nre", "job", ".*"}, {"eq", "", ""}},
		{{"re", "job", ".+"}, {"ne", "job", "api"}},
		{{"re", "env", "."}, {"ne", "env", "1"}},
		{{"eq", "env", ""}, {"re", "__name__", ".+"}},
		{{"eq", "env", ""}, {"ne", "env", ""}},
		{{"re", "job", ".*"}, {"ne", "job", ""}},
		{{"nre", "job", ".+"}, {"eq", "code", "200"}},
	}
	long := [][3]string{}
	for i := range 25 {
		long = append(long, [3]string{"ne", "job", fmt.Sprintf("v%d", i)})
	}
	long = append(long, [3]string{"eq", "", ""})
	sets = append(sets, long)
	for _, s := range singles {
		sets = append(sets, [][3]string{s})
	}
	r := rand.New(rand.NewSource(int64(len(singles))))
	for range 600 {
		n := 2 + r.Intn(3)
		set := [][3]string{}
		for range n {
			set = append(set, singles[r.Intn(len(singles))])
		}
		sets = append(sets, set)
	}
	out := []matcherCase{}
	for _, set := range sets {
		build := func() ([]*labels.Matcher, error) {
			ms := []*labels.Matcher{}
			for _, m := range set {
				matcher, err := labels.NewMatcher(kinds[m[0]], m[1], m[2])
				if err != nil {
					return nil, err
				}
				ms = append(ms, matcher)
			}
			return ms, nil
		}
		c := matcherCase{Matchers: append([][3]string{}, set...)}
		ms, err := build()
		must(err)
		p, err := tsdb.PostingsForMatchers(ctx, ir, ms...)
		if err != nil {
			c.Error = err.Error()
			out = append(out, c)
			continue
		}
		e := expand(p)
		c.Expand = &e
		c.Ops = []Op{{}}
		if len(e.Values) > 0 {
			mid := e.Values[len(e.Values)/2]
			last := e.Values[len(e.Values)-1]
			c.Ops = []Op{{Seek: true, T: mid}, {Seek: true, T: e.Values[0]}, {}, {Seek: true, T: mid + 1}, {Seek: true, T: last}, {}, {Seek: true, T: last + 1}}
		}
		ms, err = build()
		must(err)
		p, err = tsdb.PostingsForMatchers(ctx, ir, ms...)
		must(err)
		run := run(p, c.Ops)
		c.Run = &run
		out = append(out, c)
	}
	return out
}

func main() {
	if runtime.Version() != "go1.26.11" {
		panic("requires go1.26.11")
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
	must(os.Mkdir(out, 0o755))
	writeBlock(filepath.Join(out, "block"))
	writeHead(filepath.Join(out, "head"))
	f := fixture{Combinators: combinators()}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	blocks := []struct{ path, dir string }{
		{"postings-api/block", filepath.Join(out, "block")},
		{"query", filepath.Join(root, "testdata/tsdb/query")},
		{"index-versions/v1", filepath.Join(root, "testdata/tsdb/index-versions/v1")},
		{"index-versions/v3", filepath.Join(root, "testdata/tsdb/index-versions/v3")},
	}
	for _, b := range blocks {
		block, err := tsdb.OpenBlock(logger, b.dir, nil, nil)
		must(err)
		ir, err := block.Index()
		must(err)
		f.Sources = append(f.Sources, source{Kind: "block", Path: b.path, Cases: matcherCases(ir)})
		must(ir.Close())
		must(block.Close())
	}
	temp, err := os.MkdirTemp("", "postings-api-head-")
	must(err)
	defer os.RemoveAll(temp)
	copyDir(filepath.Join(out, "head"), temp)
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	db, err := tsdb.Open(temp, logger, nil, opts, nil)
	must(err)
	ir, err := db.Head().Index()
	must(err)
	f.Sources = append(f.Sources, source{Kind: "head", Path: "postings-api/head", Cases: matcherCases(ir)})
	must(ir.Close())
	must(db.Close())
	file, err := os.Create(filepath.Join(out, "expected.json"))
	must(err)
	enc := json.NewEncoder(file)
	must(enc.Encode(f))
	must(file.Close())
	cases := 0
	for _, s := range f.Sources {
		cases += len(s.Cases)
	}
	fmt.Println("combinators", len(f.Combinators), "matcher_cases", cases)
}

func cloneStrings(values []string) []string {
	out := make([]string, len(values))
	for i, value := range values {
		out[i] = strings.Clone(value)
	}
	return out
}
