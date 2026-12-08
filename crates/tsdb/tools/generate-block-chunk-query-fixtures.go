// generate-block-chunk-query-fixtures exports the real Go block chunk querier.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding byte   `json:"encoding"`
	Hex      string `json:"hex"`
	Count    int    `json:"count"`
}
type series struct {
	Labels map[string]string `json:"labels"`
	Chunks []chunk           `json:"chunks"`
	Error  bool              `json:"error"`
}
type query struct {
	Source     string   `json:"source"`
	Start      int64    `json:"start"`
	End        int64    `json:"end"`
	Override   bool     `json:"override"`
	Untrimmed  bool     `json:"untrimmed"`
	SeriesOnly bool     `json:"series_only"`
	ShardCount uint64   `json:"shard_count"`
	ShardIndex uint64   `json:"shard_index"`
	Limit      int      `json:"limit"`
	Matcher    string   `json:"matcher"`
	Series     []series `json:"series"`
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: generator FIXTURES_DIRECTORY OUTPUT_JSONL")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if string(head) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f\n" {
		panic("unexpected Prometheus commit")
	}
	f, err := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(err)
	defer f.Close()
	encoder := json.NewEncoder(f)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, source := range []string{"xor", "encodings", "histogram-projection/block", "index-versions/v1", "index-versions/v3", "block-reader/renamed", "query"} {
		b, err := tsdb.OpenBlock(logger, filepath.Join(os.Args[1], source), nil, nil)
		must(err)
		ir, err := b.Index()
		must(err)
		k, v := index.AllPostingsKey()
		p, err := ir.Postings(context.Background(), k, v)
		must(err)
		times := []int64{-1, 0, 1, 2, 3, 4, 5, 10, 11, 19, 20, 21, 99, 100, 101, 127, 128, 129, 1000}
		builder := labels.NewScratchBuilder(0)
		for p.Next() {
			var metas []chunks.Meta
			must(ir.Series(p.At(), &builder, &metas))
			for _, m := range metas {
				for _, t := range []int64{m.MinTime, m.MaxTime} {
					if t > math.MinInt64 {
						times = append(times, t-1)
					}
					times = append(times, t)
					if t < math.MaxInt64 {
						times = append(times, t+1)
					}
				}
			}
		}
		must(p.Err())
		must(ir.Close())
		slices.Sort(times)
		times = slices.Compact(times)
		ranges := [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 21}, {1, 20}, {2, 3}, {4, 5}, {6, 19}}
		for i, t := range times {
			if i+1 < len(times) {
				ranges = append(ranges, [2]int64{t, times[i+1]})
			}
		}
		for _, r := range ranges {
			for mode := 0; mode < 10; mode++ {
				q := query{Source: source, Start: r[0], End: r[1], Override: mode == 1, Untrimmed: mode == 2 || mode == 4, SeriesOnly: mode == 3 || mode == 4, Series: []series{}}
				switch mode {
				case 5, 6, 7:
					q.ShardCount = 3
					q.ShardIndex = uint64(mode - 5)
				case 8:
					q.Limit = 1
				case 9:
					q.Matcher = ".*hist.*"
				}
				start, end := q.Start, q.End
				if q.Override {
					start, end = 0, 1
				}
				reader, err := tsdb.NewBlockChunkQuerier(b, start, end-1)
				must(err)
				hint := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed, ShardCount: q.ShardCount, ShardIndex: q.ShardIndex, Limit: q.Limit}
				if q.SeriesOnly {
					hint.Func = "series"
				}
				match := labels.MustNewMatcher(labels.MatchEqual, "", "")
				if q.Matcher != "" {
					match = labels.MustNewMatcher(labels.MatchRegexp, "__name__", q.Matcher)
				}
				set := reader.Select(context.Background(), true, hint, match)
				for set.Next() {
					s := set.At()
					out := series{Labels: map[string]string{}, Chunks: []chunk{}}
					s.Labels().Range(func(l labels.Label) { out.Labels[l.Name] = l.Value })
					it := s.Iterator(nil)
					for it.Next() {
						c := it.At()
						out.Chunks = append(out.Chunks, chunk{c.MinTime, c.MaxTime, byte(c.Chunk.Encoding()), hex.EncodeToString(c.Chunk.Bytes()), c.Chunk.NumSamples()})
					}
					out.Error = it.Err() != nil
					q.Series = append(q.Series, out)
				}
				must(set.Err())
				must(reader.Close())
				must(encoder.Encode(q))
			}
		}
		must(b.Close())
	}
	must(f.Sync())
}
