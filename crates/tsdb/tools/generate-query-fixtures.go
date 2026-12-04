// generate-query-fixtures writes a block and query results using Prometheus packages.
// Run from the pinned Prometheus checkout documented in testdata/tsdb/QUERY.md.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

type point struct {
	Timestamp int64  `json:"timestamp"`
	Bits      string `json:"bits"`
}
type selected struct {
	Labels  map[string]string `json:"labels"`
	Samples []point           `json:"samples"`
}
type matcher struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}
type query struct {
	Start       int64               `json:"start"`
	End         int64               `json:"end"`
	Matchers    []matcher           `json:"matchers"`
	Series      []selected          `json:"series"`
	LabelNames  []string            `json:"label_names"`
	LabelValues map[string][]string `json:"label_values"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func writeJSON(path string, value any) {
	b, err := json.MarshalIndent(value, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0o644))
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-query-fixtures.go OUTPUT_DIRECTORY")
	}
	commit, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(commit)) != "0e62286556b1cb798d0afdde11f11689b6cfcd7a" {
		panic("unexpected Prometheus checkout")
	}
	dir := os.Args[1]
	must(os.MkdirAll(filepath.Dir(dir), 0o755))
	must(os.Mkdir(dir, 0o755))
	input := []labels.Labels{
		labels.FromStrings("__name__", "query_metric", "id", "missing"),
		labels.FromStrings("__name__", "query_metric", "id", "empty", "opt", ""),
		labels.FromStrings("__name__", "query_metric", "id", "value", "opt", "prod"),
		labels.FromStrings("__name__", "query_metric", "id", "newline", "opt", "line\nbreak"),
		labels.FromStrings("__name__", "query_metric", "id", "unicode", "opt", "東京", "region", "eu"),
		labels.FromStrings("__name__", "query_metric", "id", "deleted", "opt", "gone", "deleted_only", "yes"),
	}
	slices.SortFunc(input, labels.Compare)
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
	numSamples := 0
	for i, ls := range input {
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		must(err)
		for _, t := range []int64{0, 10, 20} {
			if ls.Get("id") == "missing" && t == 10 {
				continue
			}
			app.Append(0, t, float64(i*100)+float64(t))
			numSamples++
		}
		meta := chunks.Meta{Chunk: chunk, MinTime: 0, MaxTime: 20}
		metas := []chunks.Meta{meta}
		must(cw.WriteChunks(metas...))
		must(iw.AddSeries(storage.SeriesRef(i), ls, metas...))
	}
	must(iw.Close())
	must(cw.Close())
	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	must(err)
	defer ir.Close()
	cr, err := chunks.NewDirReader(filepath.Join(dir, "chunks"), nil)
	must(err)
	defer cr.Close()
	name, value := index.AllPostingsKey()
	posts, err := ir.Postings(context.Background(), name, value)
	must(err)
	stones := tombstones.NewMemTombstones()
	builder := labels.NewScratchBuilder(0)
	for posts.Next() {
		var metas []chunks.Meta
		must(ir.Series(posts.At(), &builder, &metas))
		switch builder.Labels().Get("id") {
		case "deleted":
			stones.AddInterval(posts.At(), tombstones.Interval{Mint: 0, Maxt: 20})
		case "value":
			stones.AddInterval(posts.At(), tombstones.Interval{Mint: 10, Maxt: 10})
		}
	}
	must(posts.Err())
	_, err = tombstones.WriteFile(slog.Default(), dir, stones)
	must(err)
	persisted, _, err := tombstones.ReadTombstones(dir)
	must(err)
	defer persisted.Close()
	posts, err = ir.Postings(context.Background(), name, value)
	must(err)
	live := []selected{}
	for posts.Next() {
		var metas []chunks.Meta
		must(ir.Series(posts.At(), &builder, &metas))
		s := selected{Labels: map[string]string{}, Samples: []point{}}
		builder.Labels().Range(func(l labels.Label) { s.Labels[l.Name] = l.Value })
		ivs, err := persisted.Get(posts.At())
		must(err)
		for _, meta := range metas {
			chunk, iterable, err := cr.ChunkOrIterable(meta)
			must(err)
			if iterable != nil {
				panic("unexpected iterable")
			}
			it := chunk.Iterator(nil)
			for it.Next() != chunkenc.ValNone {
				t, v := it.At()
				deleted := false
				for _, iv := range ivs {
					deleted = deleted || iv.Mint <= t && t <= iv.Maxt
				}
				if !deleted {
					s.Samples = append(s.Samples, point{t, fmt.Sprintf("%016x", math.Float64bits(v))})
				}
			}
			must(it.Err())
		}
		live = append(live, s)
	}
	must(posts.Err())
	cases := [][]matcher{
		{}, {{"=", "opt", ""}}, {{"!=", "opt", ""}}, {{"=~", "opt", ".*"}}, {{"=~", "opt", ".+"}},
		{{"!~", "opt", ".+"}}, {{"!=", "opt", "prod"}}, {{"!~", "opt", "prod|東京"}},
		{{"=~", "opt", "line.break"}}, {{"=~", "opt", "東京"}}, {{"=~", "opt", "prod|東京"}},
		{{"=~", "opt", "rod"}}, {{"=", "absent", ""}}, {{"!=", "absent", ""}},
		{{"=", "id", "deleted"}}, {{"=", "id", "value"}}, {{"=", "id", "missing"}},
		{{"!=", "opt", ""}, {"!~", "opt", "prod"}}, {{"=", "opt", "prod"}, {"!=", "opt", "prod"}},
		{{"=", "__name__", "query_metric"}, {"=~", "id", "empty|missing"}},
	}
	queries := []query{}
	for _, interval := range [][2]int64{{0, 21}, {10, 11}, {1, 10}, {20, 21}, {0, 0}, {21, 100}} {
		for _, ms := range cases {
			q := query{Start: interval[0], End: interval[1], Matchers: ms, Series: []selected{}, LabelNames: []string{}, LabelValues: map[string][]string{}}
			matchers := []*labels.Matcher{}
			for _, m := range ms {
				kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}[m.Kind]
				compiled, err := labels.NewMatcher(kind, m.Name, m.Value)
				must(err)
				matchers = append(matchers, compiled)
			}
			values := map[string]map[string]bool{}
			for _, s := range live {
				matched := true
				for _, m := range matchers {
					matched = matched && m.Matches(s.Labels[m.Name])
				}
				if !matched {
					continue
				}
				selected := selected{Labels: s.Labels, Samples: []point{}}
				for _, p := range s.Samples {
					if interval[0] <= p.Timestamp && p.Timestamp < interval[1] {
						selected.Samples = append(selected.Samples, p)
					}
				}
				if len(selected.Samples) == 0 {
					continue
				}
				q.Series = append(q.Series, selected)
				for name, value := range s.Labels {
					if values[name] == nil {
						values[name] = map[string]bool{}
					}
					values[name][value] = true
				}
			}
			for name, values := range values {
				q.LabelNames = append(q.LabelNames, name)
				result := []string{}
				for value := range values {
					result = append(result, value)
				}
				slices.Sort(result)
				q.LabelValues[name] = result
			}
			slices.Sort(q.LabelNames)
			queries = append(queries, q)
		}
	}
	writeJSON(filepath.Join(dir, "expected.json"), queries)
	writeJSON(filepath.Join(dir, "meta.json"), map[string]any{"ulid": "00000000000000000000000003", "version": 1, "minTime": 0, "maxTime": 21, "stats": map[string]int{"numSamples": numSamples, "numSeries": len(input), "numChunks": len(input), "numTombstones": int(stones.Total())}})
	fmt.Printf("Wrote %d series, %d raw samples and %d query cases to %s\n", len(input), numSamples, len(queries), dir)
}
