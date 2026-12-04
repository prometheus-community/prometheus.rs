// generate-index-version-fixtures exports Go oracle results for legacy indexes.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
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
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type point struct {
	Timestamp int64  `json:"timestamp"`
	Bits      string `json:"bits"`
}

type series struct {
	Labels  map[string]string `json:"labels"`
	Samples []point           `json:"samples"`
}

type indexed struct {
	Reference uint64            `json:"reference"`
	Labels    map[string]string `json:"labels"`
	Chunks    []chunk           `json:"chunks"`
}

type chunk struct {
	MinTime   int64  `json:"min_time"`
	MaxTime   int64  `json:"max_time"`
	Reference uint64 `json:"reference"`
}

type oracle struct {
	Version     int                 `json:"version"`
	Index       []indexed           `json:"index"`
	Series      []series            `json:"series"`
	LabelNames  []string            `json:"label_names"`
	LabelValues map[string][]string `json:"label_values"`
}

func labelMap(ls labels.Labels) map[string]string {
	out := map[string]string{}
	ls.Range(func(l labels.Label) { out[l.Name] = l.Value })
	return out
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-index-version-fixtures.go RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := os.Args[2]
	must(os.Mkdir(root, 0o755))
	for _, version := range []int{1, 3} {
		source := "tsdb/testdata/index_format_v1"
		if version == 3 {
			source = filepath.Join(os.Args[1], "testdata/tsdb/xor")
		}
		dir := filepath.Join(root, fmt.Sprintf("v%d", version))
		must(os.MkdirAll(filepath.Join(dir, "chunks"), 0o755))
		for _, name := range []string{"meta.json", "index", "tombstones", "chunks/000001"} {
			data, err := os.ReadFile(filepath.Join(source, name))
			must(err)
			if name == "index" && version == 3 {
				// The pinned reader uses identical V2 and V3 decoding paths.
				data[4] = 3
			}
			must(os.WriteFile(filepath.Join(dir, name), data, 0o644))
		}
		export(dir, version)
	}
}

func export(dir string, version int) {
	b, err := tsdb.OpenBlock(slog.Default(), dir, nil, nil)
	must(err)
	defer b.Close()
	ir, err := b.Index()
	must(err)
	defer ir.Close()
	ctx := context.Background()
	out := oracle{Version: version, Index: []indexed{}, Series: []series{}, LabelValues: map[string][]string{}}
	name, value := index.AllPostingsKey()
	p, err := ir.Postings(ctx, name, value)
	must(err)
	var builder labels.ScratchBuilder
	var metas []chunks.Meta
	for p.Next() {
		must(ir.Series(p.At(), &builder, &metas))
		s := indexed{Reference: uint64(p.At()), Labels: labelMap(builder.Labels()), Chunks: []chunk{}}
		for _, m := range metas {
			s.Chunks = append(s.Chunks, chunk{m.MinTime, m.MaxTime, uint64(m.Ref)})
		}
		out.Index = append(out.Index, s)
	}
	must(p.Err())
	q, err := tsdb.NewBlockQuerier(b, math.MinInt64, math.MaxInt64)
	must(err)
	defer q.Close()
	matcher := labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*")
	ss := q.Select(ctx, true, nil, matcher)
	for ss.Next() {
		s := series{Labels: labelMap(ss.At().Labels()), Samples: []point{}}
		it := ss.At().Iterator(nil)
		for kind := it.Next(); kind != chunkenc.ValNone; kind = it.Next() {
			if kind != chunkenc.ValFloat {
				panic("unexpected sample kind")
			}
			t, v := it.At()
			s.Samples = append(s.Samples, point{t, fmt.Sprintf("%016x", math.Float64bits(v))})
		}
		must(it.Err())
		out.Series = append(out.Series, s)
	}
	must(ss.Err())
	out.LabelNames, _, err = q.LabelNames(ctx, nil, matcher)
	must(err)
	for _, name := range out.LabelNames {
		out.LabelValues[name], _, err = q.LabelValues(ctx, name, nil, matcher)
		must(err)
	}
	data, err := json.MarshalIndent(out, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(dir, "expected.json"), append(data, '\n'), 0o644))
}
