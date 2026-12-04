// generate-search-error-fixtures exports Go metadata search results when some
// sources fail. Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"sort"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

// Block ULID order differs from time order so DB source order is by MinTime.
var blocks = []struct {
	id     string
	start  int64
	series []labels.Labels
}{
	{"00000000000000000000000001", 200, []labels.Labels{
		labels.FromStrings("__name__", "mem", "job", "b", "y", "2"),
		labels.FromStrings("__name__", "up", "job", "a", "x", "1"),
	}},
	{"00000000000000000000000002", 0, []labels.Labels{
		labels.FromStrings("__name__", "cpu", "z", "1"),
		labels.FromStrings("__name__", "up", "job", "b", "x", "2"),
	}},
	{"00000000000000000000000003", 100, []labels.Labels{
		labels.FromStrings("__name__", "disk", "job", "a", "x", "1"),
		labels.FromStrings("__name__", "up", "job", "c", "w", "3"),
	}},
}

func writeBlock(dir, id string, start int64, series []labels.Labels) {
	dir = filepath.Join(dir, id)
	must(os.MkdirAll(dir, 0o755))
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	symbols := map[string]struct{}{}
	for _, s := range series {
		s.Range(func(l labels.Label) { symbols[l.Name] = struct{}{}; symbols[l.Value] = struct{}{} })
	}
	sorted := []string{}
	for s := range symbols {
		sorted = append(sorted, s)
	}
	slices.Sort(sorted)
	for _, s := range sorted {
		must(iw.AddSymbol(s))
	}
	for i, s := range series {
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		must(err)
		t := start + int64(10*i)
		app.Append(0, t, float64(i))
		metas := []chunks.Meta{{Chunk: chunk, MinTime: t, MaxTime: t}}
		must(cw.WriteChunks(metas...))
		must(iw.AddSeries(storage.SeriesRef(i), s, metas...))
	}
	must(iw.Close())
	must(cw.Close())
	meta, err := json.MarshalIndent(map[string]any{"ulid": id, "version": 1, "minTime": start, "maxTime": start + 100, "stats": map[string]int{"numSeries": len(series), "numSamples": len(series), "numChunks": len(series)}, "compaction": map[string]any{"level": 1, "sources": []string{id}}}, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), append(meta, '\n'), 0o644))
}

func writeWAL(dir string) {
	w, err := wlog.NewSize(logger, nil, filepath.Join(dir, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	must(w.Log(enc.Series([]record.RefSeries{
		{Ref: 1, Labels: labels.FromStrings("__name__", "up", "h", "1", "job", "h")},
		{Ref: 2, Labels: labels.FromStrings("__name__", "net", "x", "9")},
	}, nil)))
	must(w.Log(enc.Samples([]record.RefSample{{Ref: 1, T: 300, V: 1}, {Ref: 2, T: 310, V: 2}}, nil)))
	must(w.Close())
}

// Patch replaces bytes in one block's index.
type Patch struct {
	Block  string `json:"block"`
	Offset int    `json:"offset"`
	Bytes  string `json:"bytes"` // Hexadecimal replacement bytes.
}

// Corruption kinds: series record CRC, postings list CRC, and an unknown
// label-name symbol with a recomputed series CRC.
func patches(root, id, kind string) []Patch {
	path := filepath.Join(root, id, "index")
	data, err := os.ReadFile(path)
	must(err)
	r, err := index.NewFileReader(path, index.DecodePostingsRaw)
	must(err)
	defer r.Close()
	if kind == "postings" {
		ranges, err := r.PostingsRanges()
		must(err)
		at := int(ranges[labels.Label{Name: "__name__", Value: "up"}].Start) + 7
		return []Patch{{id, at, hex.EncodeToString([]byte{data[at] ^ 0xff})}}
	}
	p, err := r.Postings(context.Background(), "__name__", "up")
	must(err)
	if !p.Next() {
		panic("missing up series")
	}
	off := int(p.At()) * 16
	length, n := binary.Uvarint(data[off:])
	payload := slices.Clone(data[off+n : off+n+int(length)])
	if kind == "series" {
		at := off + n + int(length) - 1
		return []Patch{{id, at, hex.EncodeToString([]byte{data[at] ^ 0xff})}}
	}
	if payload[0] >= 0x80 || payload[1] >= 0x80 {
		panic("unexpected series layout")
	}
	payload[1] = 0x7f
	crc := crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli))
	sum := binary.BigEndian.AppendUint32(nil, crc)
	return []Patch{{id, off + n + 1, "7f"}, {id, off + n + int(length), hex.EncodeToString(sum)}}
}

func copyDir(from, to string, wal bool) {
	must(filepath.WalkDir(from, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(from, path)
		if err != nil {
			return err
		}
		if !wal && (rel == "wal" || strings.HasPrefix(rel, "wal/")) {
			return filepath.SkipDir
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

type filter string

func (f filter) Accept(value string) (bool, float64) {
	if f == "weighted" {
		sum := 0
		for _, b := range []byte(value) {
			sum = (sum + int(b)) % 17
		}
		return len(value)%3 != 2, float64(sum) / 16
	}
	return true, 1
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
type outcome struct {
	Results  []result `json:"results"`
	Errors   []string `json:"errors"`
	GoErrors []string `json:"go_errors"`
	// StrictErrors adds postings errors that Go's LabelNamesFor ignores.
	StrictErrors []string `json:"strict_errors,omitempty"`
}

// strictNames lists, in source order, each block's search error or else the
// error left on its matcher postings, which LabelNamesFor never checks.
func strictNames(dir string, start, end int64, c *query) []string {
	matchers := []*labels.Matcher{}
	for _, p := range c.Matchers {
		kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp}[p.Kind]
		matchers = append(matchers, labels.MustNewMatcher(kind, p.Name, p.Value))
	}
	opened := openBlocks(dir)
	out := []string{}
	for _, b := range opened {
		if !b.OverlapsClosedInterval(start, end) {
			continue
		}
		bq, err := tsdb.NewBlockQuerier(b, start, end)
		must(err)
		set := bq.(storage.Searcher).SearchLabelNames(context.Background(), nil, matchers...)
		for set.Next() {
		}
		if err := set.Err(); err != nil {
			out = append(out, class(err))
		} else if len(matchers) > 0 {
			ir, err := b.Index()
			must(err)
			p, err := tsdb.PostingsForMatchers(context.Background(), ir, matchers...)
			must(err)
			for p.Next() {
			}
			if p.Err() != nil {
				out = append(out, class(p.Err()))
			}
			must(ir.Close())
		}
		must(set.Close())
		must(bq.Close())
	}
	for _, b := range opened {
		must(b.Close())
	}
	return out
}

type query struct {
	Probe      string             `json:"probe,omitempty"`
	Dir        string             `json:"dir"`
	Corruption string             `json:"corruption"`
	Start      int64              `json:"start"`
	End        int64              `json:"end"`
	Limit      int                `json:"limit"`
	Order      int                `json:"order"`
	Filter     string             `json:"filter"`
	Matchers   []predicate        `json:"matchers"`
	Names      outcome            `json:"names"`
	Values     map[string]outcome `json:"values"`
}

func flatten(err error) []error {
	if err == nil {
		return nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		out := []error{}
		for _, e := range j.Unwrap() {
			out = append(out, flatten(e)...)
		}
		return out
	}
	return []error{err}
}

func class(err error) string {
	switch s := err.Error(); {
	case errors.Is(err, context.Canceled):
		return "cancelled"
	case strings.Contains(s, "invalid checksum"):
		return "checksum"
	case strings.Contains(s, "unknown symbol"):
		return "symbol"
	default:
		panic(s)
	}
}

// collect drains a set; cancel, when set, runs after the first result.
func collect(set storage.SearchResultSet, cancel func()) outcome {
	out := outcome{Results: []result{}, Errors: []string{}, GoErrors: []string{}}
	for set.Next() {
		r := set.At()
		out.Results = append(out.Results, result{strings.Clone(r.Value), r.Score})
		if cancel != nil {
			cancel()
			cancel = nil
		}
	}
	for _, err := range flatten(set.Err()) {
		out.Errors = append(out.Errors, class(err))
		out.GoErrors = append(out.GoErrors, err.Error())
	}
	if len(set.Warnings()) != 0 {
		panic("unexpected search warning")
	}
	if set.Next() {
		panic("search resumed after exhaustion")
	}
	must(set.Close())
	return out
}

var labelNames = []string{"__name__", "job", "x", "absent"}

func search(q storage.Querier, c *query, ctx context.Context, cancel func()) {
	s, ok := q.(storage.Searcher)
	if !ok {
		panic("missing Searcher")
	}
	matchers := []*labels.Matcher{}
	for _, p := range c.Matchers {
		kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp}[p.Kind]
		matchers = append(matchers, labels.MustNewMatcher(kind, p.Name, p.Value))
	}
	hints := &storage.SearchHints{Limit: c.Limit, OrderBy: storage.Ordering(c.Order)}
	if c.Filter != "all" {
		hints.Filter = filter(c.Filter)
	}
	c.Values = map[string]outcome{}
	c.Names = collect(s.SearchLabelNames(ctx, hints, matchers...), cancel)
	for _, name := range labelNames {
		c.Values[name] = collect(s.SearchLabelValues(ctx, name, hints, matchers...), cancel)
	}
	must(q.Close())
}

func dbOptions() *tsdb.Options {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	return opts
}

// openBlocks opens the blocks in MinTime order.
func openBlocks(dir string) []*tsdb.Block {
	opened := []*tsdb.Block{}
	for _, b := range blocks {
		block, err := tsdb.OpenBlock(logger, filepath.Join(dir, b.id), nil, nil)
		must(err)
		opened = append(opened, block)
	}
	sort.Slice(opened, func(i, j int) bool { return opened[i].Meta().MinTime < opened[j].Meta().MinTime })
	return opened
}

// blockMerge mirrors Store: block queriers in MinTime order, merged like DB.Querier.
func blockMerge(dir string, start, end int64) (storage.Querier, func()) {
	opened := openBlocks(dir)
	queriers := []storage.Querier{}
	for _, b := range opened {
		if b.OverlapsClosedInterval(start, end) {
			q, err := tsdb.NewBlockQuerier(b, start, end)
			must(err)
			queriers = append(queriers, q)
		}
	}
	return storage.NewMergeQuerier(queriers, nil, storage.ChainedSeriesMerge), func() {
		for _, b := range opened {
			must(b.Close())
		}
	}
}

func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-search-error-fixtures.go OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := os.Args[1]
	input := filepath.Join(root, "input")
	must(os.MkdirAll(input, 0o755))
	for _, b := range blocks {
		writeBlock(input, b.id, b.start, b.series)
	}
	writeWAL(input)

	// Blocks by time: 02 [0,100), 03 [100,200), 01 [200,300); head [300,311).
	p := func(kinds ...string) map[string]string {
		m := map[string]string{}
		for i, id := range []string{"00000000000000000000000002", "00000000000000000000000003", "00000000000000000000000001"} {
			if kinds[i] != "" {
				m[id] = kinds[i]
			}
		}
		return m
	}
	layouts := []struct {
		name  string
		kinds map[string]string
	}{
		{"none", p("", "", "")},
		{"first-series", p("series", "", "")},
		{"first-postings", p("postings", "", "")},
		{"first-symbol", p("symbol", "", "")},
		{"middle-series", p("", "series", "")},
		{"middle-postings", p("", "postings", "")},
		{"middle-symbol", p("", "symbol", "")},
		{"last-series", p("", "", "series")},
		{"last-postings", p("", "", "postings")},
		{"last-symbol", p("", "", "symbol")},
		{"series-then-symbol", p("series", "", "symbol")},
		{"symbol-then-series", p("symbol", "", "series")},
		{"postings-then-symbol", p("postings", "symbol", "")},
		{"all", p("series", "postings", "symbol")},
	}
	corruptions := map[string][]Patch{}
	for _, l := range layouts {
		corruptions[l.name] = []Patch{}
		for _, b := range blocks {
			if kind, ok := l.kinds[b.id]; ok {
				corruptions[l.name] = append(corruptions[l.name], patches(input, b.id, kind)...)
			}
		}
	}
	data, err := json.MarshalIndent(corruptions, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(root, "corruptions.json"), append(data, '\n'), 0o644))

	out, err := os.Create(filepath.Join(root, "cases.jsonl"))
	must(err)
	enc := json.NewEncoder(out)
	enc.SetEscapeHTML(false)
	count := 0
	prepare := func(layout string, wal bool) string {
		temp, err := os.MkdirTemp("", "tsdb-search-errors-")
		must(err)
		copyDir(input, temp, wal)
		for _, patch := range corruptions[layout] {
			path := filepath.Join(temp, patch.Block, "index")
			data, err := os.ReadFile(path)
			must(err)
			bytes, err := hex.DecodeString(patch.Bytes)
			must(err)
			copy(data[patch.Offset:], bytes)
			must(os.WriteFile(path, data, 0o644))
		}
		return temp
	}
	matcherSets := [][]predicate{{}, {{"=~", "__name__", ".+"}}, {{"=", "__name__", "up"}}, {{"!=", "job", ""}}, {{"=", "x", "1"}}}
	ranges := [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 100}, {250, 400}}
	for _, layout := range layouts {
		for _, dir := range []string{"blocks", "head"} {
			temp := prepare(layout.name, dir == "head")
			db, err := tsdb.Open(temp, logger, nil, dbOptions(), nil)
			must(err)
			db.DisableCompactions()
			for _, bounds := range ranges {
				for _, matchers := range matcherSets {
					for _, f := range []string{"all", "weighted"} {
						for order := 0; order < 3; order++ {
							for _, limit := range []int{0, 1, 2} {
								c := query{Dir: dir, Corruption: layout.name, Start: bounds[0], End: bounds[1], Limit: limit, Order: order, Filter: f, Matchers: matchers}
								q, err := db.Querier(bounds[0], bounds[1]-1)
								must(err)
								search(q, &c, context.Background(), nil)
								// DBReadOnly is reopened for each querier.
								ro, err := tsdb.OpenDBReadOnly(temp, "", logger)
								must(err)
								q, err = ro.Querier(bounds[0], bounds[1]-1)
								must(err)
								other := c
								search(q, &other, context.Background(), nil)
								must(ro.Close())
								if !reflect.DeepEqual(c, other) {
									panic(fmt.Sprintf("DB and DBReadOnly differ: %+v %+v", c, other))
								}
								if dir == "blocks" {
									q, done := blockMerge(temp, bounds[0], bounds[1]-1)
									other := c
									search(q, &other, context.Background(), nil)
									done()
									if !reflect.DeepEqual(c, other) {
										panic(fmt.Sprintf("DB and block merge differ: %+v %+v", c, other))
									}
								}
								if strict := strictNames(temp, bounds[0], bounds[1]-1, &c); !slices.Equal(strict, c.Names.Errors) {
									c.Names.StrictErrors = strict
								}
								must(enc.Encode(c))
								count++
							}
						}
					}
				}
			}
			// Cancellation probes: after the first result, and before searching.
			for _, probe := range []string{"cancel-after-first", "cancel-before"} {
				if layout.name != "none" && layout.name != "first-series" {
					continue
				}
				ctx, cancel := context.WithCancel(context.Background())
				c := query{Probe: probe, Dir: dir, Corruption: layout.name, Start: math.MinInt64, End: math.MaxInt64, Filter: "all", Matchers: matcherSets[1]}
				q, err := db.Querier(math.MinInt64, math.MaxInt64-1)
				must(err)
				if probe == "cancel-before" {
					cancel()
					search(q, &c, ctx, nil)
				} else {
					// A fresh context per call keeps later calls independent.
					s := q.(storage.Searcher)
					hints := &storage.SearchHints{}
					m := labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")
					c.Names = collect(s.SearchLabelNames(ctx, hints, m), cancel)
					c.Values = map[string]outcome{}
					for _, name := range labelNames {
						ctx, cancel := context.WithCancel(context.Background())
						c.Values[name] = collect(s.SearchLabelValues(ctx, name, hints, m), cancel)
						cancel()
					}
					must(q.Close())
				}
				cancel()
				must(enc.Encode(c))
				count++
			}
			must(db.Close())
			must(os.RemoveAll(temp))
		}
	}
	must(out.Close())
	fmt.Println(count, "cases")
}
