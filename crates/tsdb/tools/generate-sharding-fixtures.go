// generate-sharding-fixtures exports stable hashes, postings and query shards.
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

type hashCase struct {
	Labels map[string]string `json:"labels"`
	Hash   string            `json:"hash"`
}

type selected struct {
	Labels     map[string]string `json:"labels"`
	Timestamps []int64           `json:"timestamps"`
}

type shardCase struct {
	Fixture string     `json:"fixture"`
	Index   uint64     `json:"index"`
	Count   uint64     `json:"count"`
	Refs    []uint64   `json:"refs"`
	Series  []selected `json:"series"`
}

func labelMap(ls labels.Labels) map[string]string {
	m := map[string]string{}
	ls.Range(func(l labels.Label) { m[l.Name] = l.Value })
	return m
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-sharding-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	out := struct {
		Hashes []hashCase  `json:"hashes"`
		Shards []shardCase `json:"shards"`
	}{Hashes: []hashCase{}, Shards: []shardCase{}}
	addHash := func(ls labels.Labels) {
		out.Hashes = append(out.Hashes, hashCase{labelMap(ls), fmt.Sprintf("%016x", labels.StableHash(ls))})
	}
	addHash(labels.EmptyLabels())
	addHash(labels.FromStrings("hello", "world"))
	addHash(labels.FromStrings("__name__", "metric", "label", "value"))
	addHash(labels.FromStrings("a", "", "b", "東京\x00\n", "é", "🙂"))
	for _, n := range []int{1, 7, 8, 15, 16, 31, 32, 33, 63, 64, 65, 127, 128, 247, 248, 249, 250, 251, 252, 253, 254, 255, 256, 257, 1021, 1022, 1023, 1024, 1025, 4096} {
		addHash(labels.FromStrings("a", strings.Repeat("x", n), "b", "end"))
	}
	for _, fixture := range []string{"query", "encodings", "index-versions/v1", "index-versions/v3"} {
		b, err := tsdb.OpenBlock(slog.Default(), filepath.Join(os.Args[1], "testdata/tsdb", fixture), nil, nil)
		must(err)
		ir, err := b.Index()
		must(err)
		allName, allValue := index.AllPostingsKey()
		all, err := ir.Postings(context.Background(), allName, allValue)
		must(err)
		var builder labels.ScratchBuilder
		var metas []chunks.Meta
		for all.Next() {
			must(ir.Series(all.At(), &builder, &metas))
			addHash(builder.Labels())
		}
		must(all.Err())
		for _, count := range []uint64{1, 2, 7, 64, math.MaxUint64} {
			indices := []uint64{0}
			if count > 1 {
				indices = append(indices, count/2)
				if count/2 != count-1 {
					indices = append(indices, count-1)
				}
			}
			for _, shard := range indices {
				c := shardCase{Fixture: fixture, Index: shard, Count: count, Refs: []uint64{}, Series: []selected{}}
				all, err := ir.Postings(context.Background(), allName, allValue)
				must(err)
				p := ir.ShardedPostings(all, shard, count)
				for p.Next() {
					c.Refs = append(c.Refs, uint64(p.At()))
				}
				must(p.Err())
				q, err := tsdb.NewBlockQuerier(b, math.MinInt64, math.MaxInt64)
				must(err)
				hints := &storage.SelectHints{Start: math.MinInt64, End: math.MaxInt64, ShardIndex: shard, ShardCount: count}
				set := q.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*"))
				for set.Next() {
					s := selected{Labels: labelMap(set.At().Labels()), Timestamps: []int64{}}
					it := set.At().Iterator(nil)
					for kind := it.Next(); kind != chunkenc.ValNone; kind = it.Next() {
						s.Timestamps = append(s.Timestamps, it.AtT())
					}
					must(it.Err())
					// Rust selection omits series without surviving samples.
					if len(s.Timestamps) > 0 {
						c.Series = append(c.Series, s)
					}
				}
				must(set.Err())
				must(q.Close())
				out.Shards = append(out.Shards, c)
			}
		}
		must(ir.Close())
		must(b.Close())
	}
	for _, fixture := range []string{"st", "legacy", "checkpoint", "counter-hints", "semantic"} {
		data, err := os.ReadFile(filepath.Join(os.Args[1], "testdata/tsdb/tsdb", fixture, "expected.json"))
		must(err)
		var expected struct {
			Series []selected `json:"series"`
		}
		must(json.Unmarshal(data, &expected))
		for _, series := range expected.Series {
			addHash(labels.FromMap(series.Labels))
		}
	}
	data, err := json.MarshalIndent(out, "", "  ")
	must(err)
	must(os.WriteFile(os.Args[2], append(data, '\n'), 0o644))
}
