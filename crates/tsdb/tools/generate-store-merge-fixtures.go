// generate-store-merge-fixtures writes distinct overlapping blocks for merge tests.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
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

func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-store-merge-fixtures.go OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0o755))
	timestamps := [][]int64{{-100, 0, 10, 20, 40, 60, 80}, {-50, 0, 15, 40, 70, 90}, {0, 20, 30, 40, 100}}
	for block, times := range timestamps {
		id := block + 1
		name := fmt.Sprintf("%026d", id)
		dir := filepath.Join(root, name)
		must(os.Mkdir(dir, 0o755))
		iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
		must(err)
		cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
		must(err)
		must(iw.AddSymbol("__name__"))
		must(iw.AddSymbol("merge_metric"))
		metas := make([]chunks.Meta, 0, len(times))
		for i, t := range times {
			encoding := chunkenc.Encoding((id+i)%6 + 1)
			if t == 40 {
				encoding = chunkenc.EncHistogramST
				if id == 3 {
					encoding = chunkenc.EncFloatHistogramST
				}
			}
			chunk, err := chunkenc.NewEmptyChunk(encoding)
			must(err)
			app, err := chunk.Appender()
			must(err)
			st := -int64(id * 1000)
			n := uint64(id*1000) + uint64(t+100)
			h := &histogram.Histogram{Schema: 2, Count: n, Sum: float64(n) * 1.25, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(n)}}
			must(h.Validate())
			switch encoding {
			case chunkenc.EncXOR, chunkenc.EncXOR2:
				app.Append(st, t, float64(n))
			case chunkenc.EncHistogram, chunkenc.EncHistogramST:
				_, _, _, err = app.AppendHistogram(nil, st, t, h, false)
				must(err)
			case chunkenc.EncFloatHistogram, chunkenc.EncFloatHistogramST:
				fh := h.ToFloat(nil)
				fh.Count += 0.5
				fh.PositiveBuckets[0] += 0.5
				fh.Sum += 0.125
				must(fh.Validate())
				_, _, _, err = app.AppendFloatHistogram(nil, st, t, fh, false)
				must(err)
			}
			metas = append(metas, chunks.Meta{Chunk: chunk, MinTime: t, MaxTime: t})
		}
		must(cw.WriteChunks(metas...))
		must(iw.AddSeries(storage.SeriesRef(0), labels.FromStrings("__name__", "merge_metric"), metas...))
		must(iw.Close())
		must(cw.Close())
		meta, err := json.MarshalIndent(map[string]any{"ulid": name, "version": 1, "minTime": times[0], "maxTime": times[len(times)-1] + 1, "stats": map[string]int{"numSeries": 1, "numSamples": len(times), "numChunks": len(times)}}, "", "  ")
		must(err)
		must(os.WriteFile(filepath.Join(dir, "meta.json"), append(meta, '\n'), 0o644))
	}
	oracle(root)
}

type queryResult struct {
	Range   [2]int64    `json:"range"`
	Points  [][2]int64  `json:"points"`
	Targets []int64     `json:"targets"`
	Seek    []*[2]int64 `json:"seek"`
}

func oracle(root string) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	blocks := []*tsdb.Block{}
	for i := 1; i <= 3; i++ {
		b, err := tsdb.OpenBlock(logger, filepath.Join(root, fmt.Sprintf("%026d", i)), nil, nil)
		must(err)
		blocks = append(blocks, b)
		defer b.Close()
	}
	read := func(it chunkenc.Iterator, typ chunkenc.ValueType) [2]int64 {
		var n int64
		switch typ {
		case chunkenc.ValFloat:
			_, v := it.At()
			n = int64(v)
		case chunkenc.ValHistogram:
			_, h := it.AtHistogram(nil)
			n = int64(h.Count)
		case chunkenc.ValFloatHistogram:
			_, h := it.AtFloatHistogram(nil)
			n = int64(h.Count)
		}
		return [2]int64{it.AtT(), (n - it.AtT() - 100) / 1000}
	}
	results := []queryResult{}
	specs := []queryResult{}
	for _, bounds := range [][2]int64{{-200, 200}, {0, 101}, {1, 20}, {40, 41}, {41, 60}, {100, 101}, {101, 200}, {0, 0}} {
		specs = append(specs, queryResult{Range: bounds})
	}
	for _, first := range []int64{-200, -100, -99, -50, 0, 1, 20, 21, 40, 41, 80, 100, 101} {
		for _, second := range []int64{-200, -50, 0, 20, 40, 80, 100, 101} {
			specs = append(specs, queryResult{Range: [2]int64{-200, 200}, Targets: []int64{first, second, 0, 60, 100, -200}})
		}
	}
	for _, r := range specs {
		r.Points = [][2]int64{}
		r.Seek = []*[2]int64{}
		qs := []storage.Querier{}
		if r.Range[0] < r.Range[1] {
			for _, b := range blocks {
				if b.Meta().MinTime < r.Range[1] && b.Meta().MaxTime > r.Range[0] {
					q, err := tsdb.NewBlockQuerier(b, r.Range[0], r.Range[1]-1)
					must(err)
					qs = append(qs, q)
				}
			}
		}
		q := storage.NewMergeQuerier(qs, nil, storage.ChainedSeriesMerge)
		set := q.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", "merge_metric"))
		for set.Next() {
			it := set.At().Iterator(nil)
			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				r.Points = append(r.Points, read(it, typ))
			}
			must(it.Err())
			it = set.At().Iterator(nil)
			for _, target := range r.Targets {
				typ := it.Next()
				if typ != chunkenc.ValNone {
					typ = it.Seek(target)
				}
				if typ == chunkenc.ValNone {
					r.Seek = append(r.Seek, nil)
				} else {
					p := read(it, typ)
					r.Seek = append(r.Seek, &p)
				}
				must(it.Err())
			}
		}
		must(set.Err())
		must(q.Close())
		results = append(results, r)
	}
	b, err := json.MarshalIndent(results, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(root, "expected.json"), append(b, '\n'), 0644))
}
