// generate-presence-fixtures exports Go series presence and sample timestamps.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

type series struct {
	Labels map[string]string `json:"labels"`
	Times  []int64           `json:"times"`
}
type query struct {
	Source string   `json:"source"`
	Start  int64    `json:"start"`
	End    int64    `json:"end"`
	Series []series `json:"series"`
}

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
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0644)
	}))
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-presence-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	result := []query{}
	boundaries := []int64{-1, 0, 1, 9, 10, 11, 19, 20, 21, 99, 100, 101, 139, 140, 141, 199, 200, 201, 204, 205, 206, 209, 210, 211, 219, 220, 221, 229, 230, 231, 239, 240, 241, 249, 250, 251, 299, 300, 301, 399, 400, 401, 429, 430, 431, 489, 490, 491, 499, 500, 501}
	ranges := [][2]int64{{math.MinInt64, math.MaxInt64}}
	for i := 1; i < len(boundaries); i++ {
		ranges = append(ranges, [2]int64{boundaries[i-1], boundaries[i]})
	}
	for _, source := range []string{"block/query", "store/query", "tsdb/legacy", "tsdb/st", "tsdb/discovery", "tsdb/checkpoint", "tsdb/semantic"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		if strings.HasPrefix(source, "tsdb/") {
			temp, err := os.MkdirTemp("", "tsdb-presence-oracle-")
			must(err)
			copyDir(filepath.Join(root, source), temp)
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
			opts.WALSegmentSize = 32768
			opts.WALReplayConcurrency = 1
			opts.OutOfOrderTimeWindow = 100000
			opts.SamplesPerChunk = 4
			opts.HeadChunksWriteQueueSize = 0
			opts.OutOfOrderCapMax = 2
			if source != "tsdb/legacy" {
				opts.FloatChunkEncoding = chunkenc.EncXOR2
				opts.EnableSTStorage = true
				opts.EnableHistogramSTEncoding = true
			}
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			open = db.Querier
			close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		} else {
			block, err := tsdb.OpenBlock(logger, filepath.Join(root, "query"), nil, nil)
			must(err)
			open = func(start, end int64) (storage.Querier, error) {
				if source == "store/query" && (end < block.Meta().MinTime || start >= block.Meta().MaxTime) {
					return storage.NoopQuerier(), nil
				}
				return tsdb.NewBlockQuerier(block, start, end)
			}
			close = func() { must(block.Close()) }
		}
		for _, bounds := range ranges {
			q := query{Source: source, Start: bounds[0], End: bounds[1], Series: []series{}}
			reader, err := open(q.Start, q.End-1)
			must(err)
			set := reader.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchEqual, "", ""))
			for set.Next() {
				s := set.At()
				r := series{Labels: map[string]string{}, Times: []int64{}}
				s.Labels().Range(func(l labels.Label) { r.Labels[strings.Clone(l.Name)] = strings.Clone(l.Value) })
				it := s.Iterator(nil)
				for it.Next() != chunkenc.ValNone {
					r.Times = append(r.Times, it.AtT())
				}
				must(it.Err())
				q.Series = append(q.Series, r)
			}
			must(set.Err())
			must(reader.Close())
			result = append(result, q)
		}
		close()
	}
	data, err := json.MarshalIndent(result, "", "  ")
	must(err)
	must(os.WriteFile(os.Args[2], append(data, '\n'), 0644))
}
