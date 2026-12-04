// generate-index-chunk-ref-fixtures writes an index whose series repeat a
// chunk reference, so the second chunk reference delta is zero, and exports
// what the Go index reader decodes from it.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type chunk struct {
	MinTime   int64  `json:"min_time"`
	MaxTime   int64  `json:"max_time"`
	Reference uint64 `json:"reference"`
}

type indexed struct {
	Reference uint64            `json:"reference"`
	Labels    map[string]string `json:"labels"`
	Chunks    []chunk           `json:"chunks"`
}

func main() {
	if len(os.Args) != 2 {
		panic("usage: generate-index-chunk-ref-fixtures OUTPUT_DIR")
	}
	out := os.Args[1]
	must(os.Mkdir(out, 0o755))
	path := filepath.Join(out, "index")
	ctx := context.Background()

	// The Go writer rejects decreasing chunk references but accepts equal
	// ones, and encodes each reference after the first as a signed delta.
	series := []struct {
		labels labels.Labels
		chunks []chunks.Meta
	}{
		{labels.FromStrings("a", "1"), []chunks.Meta{
			{Ref: 8, MinTime: 0, MaxTime: 10},
			{Ref: 8, MinTime: 11, MaxTime: 20},
			{Ref: 8, MinTime: 21, MaxTime: 30},
		}},
		{labels.FromStrings("a", "2"), []chunks.Meta{
			{Ref: 16, MinTime: 0, MaxTime: 10},
			{Ref: 16, MinTime: 11, MaxTime: 20},
			{Ref: 24, MinTime: 21, MaxTime: 30},
		}},
	}
	w, err := index.NewWriter(ctx, path)
	must(err)
	for _, symbol := range []string{"1", "2", "a"} {
		must(w.AddSymbol(symbol))
	}
	for i, s := range series {
		must(w.AddSeries(storage.SeriesRef(i+1), s.labels, s.chunks...))
	}
	must(w.Close())

	ir, err := index.NewFileReader(path, index.DecodePostingsRaw)
	must(err)
	defer ir.Close()
	name, value := index.AllPostingsKey()
	p, err := ir.Postings(ctx, name, value)
	must(err)
	var builder labels.ScratchBuilder
	var metas []chunks.Meta
	var expected []indexed
	for p.Next() {
		must(ir.Series(p.At(), &builder, &metas))
		got := indexed{Reference: uint64(p.At()), Labels: builder.Labels().Map()}
		for _, meta := range metas {
			got.Chunks = append(got.Chunks, chunk{meta.MinTime, meta.MaxTime, uint64(meta.Ref)})
		}
		expected = append(expected, got)
	}
	must(p.Err())

	f, err := os.Create(filepath.Join(out, "expected.json"))
	must(err)
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	must(enc.Encode(expected))
	must(f.Close())
}
