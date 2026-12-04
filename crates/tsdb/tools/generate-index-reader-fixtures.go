// generate-index-reader-fixtures exports the persisted IndexReader helpers.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/index"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type query struct {
	Operation  string                `json:"operation"`
	Name       string                `json:"name"`
	Values     []string              `json:"values"`
	Filter     string                `json:"filter"`
	Input      []storage.SeriesRef   `json:"input"`
	Refs       []storage.SeriesRef   `json:"refs"`
	LabelNames []string              `json:"label_names"`
	Seek       []*storage.SeriesRef  `json:"seek"`
	Shards     [][]storage.SeriesRef `json:"shards"`
}

type fixture struct {
	Path    string              `json:"path"`
	Symbols []string            `json:"symbols"`
	Targets []storage.SeriesRef `json:"targets"`
	Queries []query             `json:"queries"`
}

func expand(p index.Postings) []storage.SeriesRef {
	refs := []storage.SeriesRef{}
	for p.Next() {
		refs = append(refs, p.At())
	}
	must(p.Err())
	return refs
}

func cloneStrings(values []string) []string {
	result := make([]string, len(values))
	for i, value := range values {
		result[i] = strings.Clone(value)
	}
	return result
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-index-reader-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	ctx := context.Background()
	out := []fixture{}
	for _, path := range []string{"query", "encodings", "index-versions/v1", "index-versions/v3"} {
		b, err := tsdb.OpenBlock(slog.Default(), filepath.Join(os.Args[1], "testdata/tsdb", path), nil, nil)
		must(err)
		ir, err := b.Index()
		must(err)
		f := fixture{Path: path, Symbols: []string{}, Queries: []query{}}
		symbols := ir.Symbols()
		for symbols.Next() {
			f.Symbols = append(f.Symbols, strings.Clone(symbols.At()))
		}
		must(symbols.Err())
		p, err := ir.Postings(ctx, "", "")
		must(err)
		all := expand(p)
		f.Targets = []storage.SeriesRef{all[0], all[len(all)/2], all[0], all[len(all)-1], all[0], all[len(all)-1]}
		add := func(q query, makePostings func() index.Postings) {
			q.Refs = expand(makePostings())
			names, err := ir.LabelNamesFor(ctx, makePostings())
			must(err)
			q.LabelNames = cloneStrings(names)
			p := makePostings()
			targets := f.Targets
			if q.Operation == "sorted" {
				// SortedPostings preserves caller order; seek requires ordered input.
				targets = nil
			}
			for _, target := range targets {
				// Rust seek consumes its result. Move past Go's retained current item.
				if p.Next() && p.Seek(target) {
					ref := p.At()
					q.Seek = append(q.Seek, &ref)
				} else {
					q.Seek = append(q.Seek, nil)
				}
			}
			must(p.Err())
			for shard := uint64(0); shard < 3; shard++ {
				q.Shards = append(q.Shards, expand(ir.ShardedPostings(makePostings(), shard, 3)))
			}
			f.Queries = append(f.Queries, q)
		}
		names, err := ir.LabelNames(ctx)
		must(err)
		for _, name := range append(cloneStrings(names), "", "missing_label") {
			values := []string{""}
			if name != "" {
				values, err = ir.LabelValues(ctx, name, nil)
				must(err)
			}
			values = cloneStrings(values)
			slices.Sort(values)
			reversed := slices.Clone(values)
			slices.Reverse(reversed)
			repeated := append(slices.Clone(reversed), values...)
			repeated = append(repeated, "nonexistent_value")
			selections := [][]string{{}, {"nonexistent_value"}, values, reversed, repeated}
			if len(values) != 0 {
				selections = append(selections, values[:1])
			}
			for _, selection := range selections {
				q := query{Operation: "values", Name: name, Values: cloneStrings(selection)}
				add(q, func() index.Postings {
					p, err := ir.Postings(ctx, name, slices.Clone(selection)...)
					must(err)
					return p
				})
			}
			add(query{Operation: "all", Name: name}, func() index.Postings { return ir.PostingsForAllLabelValues(ctx, name) })
			for _, filter := range []string{"all", "none", "even_bytes", "contains_zero"} {
				match := func(s string) bool {
					switch filter {
					case "all":
						return true
					case "none":
						return false
					case "even_bytes":
						return len(s)%2 == 0
					default:
						return strings.Contains(s, "0")
					}
				}
				add(query{Operation: "filter", Name: name, Filter: filter}, func() index.Postings { return ir.PostingsForLabelMatching(ctx, name, match) })
			}
		}
		reversed := slices.Clone(all)
		slices.Reverse(reversed)
		for _, refs := range [][]storage.SeriesRef{{}, all[:1], all, reversed, {all[len(all)-1], all[0], all[0]}} {
			add(query{Operation: "sorted", Input: refs}, func() index.Postings { return ir.SortedPostings(index.NewListPostings(refs)) })
		}
		must(ir.Close())
		must(b.Close())
		out = append(out, f)
	}
	data, err := json.MarshalIndent(out, "", "  ")
	must(err)
	must(os.WriteFile(os.Args[2], append(data, '\n'), 0o644))
}
