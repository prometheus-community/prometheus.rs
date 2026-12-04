// Export real Go merged block/head encoded queries, preserving physical groups.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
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
	"runtime"
	"strings"
)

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
		dst := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, data, 0644)
	}))
}

type chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Count    int    `json:"count"`
	Hex      string `json:"hex"`
}
type series struct {
	Labels [][2]string `json:"labels"`
	Chunks []int       `json:"chunks"`
	Error  bool        `json:"error"`
}
type query struct {
	Unsupported bool     `json:"unsupported,omitempty"`
	Range       [2]int64 `json:"range"`
	Selection   [2]int64 `json:"selection"`
	Untrimmed   bool     `json:"untrimmed"`
	Mode        int      `json:"mode"`
	Series      []series `json:"series"`
}
type config struct {
	CostSampling bool    `json:"cost_sampling,omitempty"`
	Layer        string  `json:"layer"`
	Input        string  `json:"input"`
	ST           bool    `json:"st"`
	Range        int64   `json:"range"`
	Target       int     `json:"target"`
	Encoding     uint8   `json:"encoding"`
	Cap          int64   `json:"cap"`
	Chunks       []chunk `json:"chunks"`
	Queries      []query `json:"queries"`
}

func run(root string, c config) config {
	temp, err := os.MkdirTemp("", "merged-chunks-go-")
	must(err)
	defer os.RemoveAll(temp)
	copyDir(filepath.Join(root, "testdata/tsdb", c.Input), temp)
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.SamplesPerChunk = c.Target
	opts.MinBlockDuration = c.Range
	opts.MaxBlockDuration = c.Range
	opts.FloatChunkEncoding = chunkenc.Encoding(c.Encoding)
	opts.EnableSTStorage = c.Encoding == 4 || c.ST
	opts.EnableHistogramSTEncoding = c.ST
	opts.OutOfOrderCapMax = c.Cap
	opts.OutOfOrderTimeWindow = 100000
	opts.EnableSharding = true
	db, err := tsdb.Open(temp, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	ctx := context.Background()
	pool := map[chunk]int{}
	c.Chunks = []chunk{}
	c.Queries = []query{}
	windows := [][2]int64{{math.MinInt64, math.MaxInt64}, {-100, 300}, {0, 1}, {50, 51}, {150, 201}, {250, 400}, {999999, 1000000}}
	provider, supported := db.CostSamplingQueryable()
	if !supported || provider == nil {
		panic("DB must expose the cost sampling provider")
	}
	if c.CostSampling {
		// Probe the exact native/OOO/block participation boundaries.
		bounds := []int64{db.Head().MinTime(), db.Head().MaxTime(), db.Head().MinOOOTime(), db.Head().MaxOOOTime()}
		for _, block := range db.Blocks() {
			bounds = append(bounds, block.MinTime(), block.MaxTime())
		}
		seen := map[[2]int64]bool{}
		for _, w := range windows {
			seen[w] = true
		}
		for _, b := range bounds {
			if b == math.MinInt64 || b == math.MaxInt64 {
				continue
			}
			for _, w := range [][2]int64{{b - 1, b}, {b, b + 1}, {b - 1, b + 1}} {
				if !seen[w] {
					windows = append(windows, w)
					seen[w] = true
				}
			}
		}
	}
	for _, window := range windows {
		for _, selection := range [][2]int64{window, {math.MinInt64, math.MaxInt64}, {25, 176}} {
			for _, untrimmed := range []bool{false, true} {
				for mode := 0; mode < 6; mode++ {
					var qr storage.ChunkQuerier
					if c.CostSampling {
						qr, err = provider.ChunkQuerier(window[0], window[1]-1)
						plain, sampleErr := provider.Querier(window[0], window[1]-1)
						if errors.Is(err, storage.ErrCostSamplingUnsupported) {
							if !errors.Is(sampleErr, storage.ErrCostSamplingUnsupported) || qr != nil || plain != nil {
								panic("sample/chunk unsupported mismatch")
							}
							c.Queries = append(c.Queries, query{Range: window, Selection: selection, Untrimmed: untrimmed, Mode: mode, Unsupported: true, Series: []series{}})
							continue
						}
						must(err)
						must(sampleErr)
						must(plain.Close())
					} else if c.Layer == "store" {
						qs := []storage.ChunkQuerier{}
						for _, block := range db.Blocks() {
							if block.OverlapsClosedInterval(window[0], window[1]-1) {
								q, err := tsdb.NewBlockChunkQuerier(block, window[0], window[1]-1)
								must(err)
								qs = append(qs, q)
							}
						}
						qr = storage.NewMergeChunkQuerier(qs, nil, storage.NewCompactingChunkSeriesMergerWithFloatEncoding(storage.ChainedSeriesMerge, func() chunkenc.Encoding { return chunkenc.Encoding(c.Encoding) }))
					} else {
						qr, err = db.ChunkQuerier(window[0], window[1]-1)
						must(err)
					}
					hints := &storage.SelectHints{Start: selection[0], End: selection[1] - 1, DisableTrimming: untrimmed}
					ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "", "")}
					if mode == 1 {
						m, err := labels.NewMatcher(labels.MatchRegexp, "__name__", "scalar.*|.*hist.*|float.*|integer.*|mixed.*")
						must(err)
						ms = []*labels.Matcher{m}
						hints.Func = "series"
						hints.Limit = 1
					}
					if mode == 2 || mode == 3 {
						hints.ShardCount = 3
						hints.ShardIndex = uint64((mode - 2) * 2)
					}
					if mode == 4 {
						hints.Func = "series"
					}
					if mode == 5 {
						hints.Limit = 3
					}
					set := qr.Select(ctx, true, hints, ms...)
					q := query{Range: window, Selection: selection, Untrimmed: untrimmed, Mode: mode, Series: []series{}}
					for set.Next() {
						ss := set.At()
						out := series{Labels: [][2]string{}, Chunks: []int{}}
						ss.Labels().Range(func(l labels.Label) {
							out.Labels = append(out.Labels, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)})
						})
						it := ss.Iterator(nil)
						for it.Next() {
							m := it.At()
							ch := chunk{Min: m.MinTime, Max: m.MaxTime, Encoding: uint8(m.Chunk.Encoding()), Count: m.Chunk.NumSamples(), Hex: hex.EncodeToString(m.Chunk.Bytes())}
							id, ok := pool[ch]
							if !ok {
								id = len(c.Chunks)
								pool[ch] = id
								c.Chunks = append(c.Chunks, ch)
							}
							out.Chunks = append(out.Chunks, id)
						}
						out.Error = it.Err() != nil
						q.Series = append(q.Series, out)
					}
					must(set.Err())
					must(qr.Close())
					c.Queries = append(c.Queries, q)
				}
			}
		}
	}
	return c
}
func main() {
	if len(os.Args) != 3 && (len(os.Args) != 4 || os.Args[3] != "--cost-sampling") {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL [--cost-sampling]")
	}
	if runtime.Version() != "go1.26.10" {
		panic("requires go1.26.10")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	root := os.Args[1]
	configs := []config{}
	for _, input := range []string{"scalar-replay", "histogram-replay", "ooo-histogram"} {
		raw, err := os.ReadFile(filepath.Join(root, "testdata/tsdb", input, "expected.json"))
		must(err)
		var cs []config
		must(json.Unmarshal(raw, &cs))
		for _, c := range cs {
			c.Input = input + "/input"
			configs = append(configs, c)
		}
	}
	for _, input := range []string{"tsdb/st", "tsdb/legacy", "tsdb/checkpoint", "tsdb/counter-hints", "tsdb/discovery", "tsdb/semantic", "source-merge/input"} {
		configs = append(configs, config{Input: input})
	}
	for _, input := range []string{"aliases", "empty", "deleted", "zero", "zero-alias", "zero-after-delete"} {
		for _, r := range []int64{50, 7200000} {
			configs = append(configs, config{Input: "head-index/" + input, Range: r})
		}
	}
	for _, st := range []bool{false, true} {
		for _, cap := range []int64{1, 3, 32} {
			for _, r := range []int64{100, 7200000} {
				configs = append(configs, config{Input: "mixed-head/input", ST: st, Cap: cap, Range: r})
			}
		}
	}
	for _, layer := range []string{"store", "tsdb"} {
		for _, st := range []bool{false, true} {
			for _, cap := range []int64{1, 32} {
				for _, encoding := range []uint8{1, 4} {
					if st && encoding == 1 {
						continue
					}
					configs = append(configs, config{Input: "source-merge/input", Layer: layer, ST: st, Cap: cap, Encoding: encoding})
				}
			}
		}
	}
	for _, encoding := range []uint8{1, 4} {
		configs = append(configs, config{Input: "store-merge", Layer: "store", Encoding: encoding})
	}
	f, err := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	written := 0
	for _, c := range configs {
		if len(os.Args) == 4 {
			if c.Layer == "store" {
				continue
			}
			c.CostSampling = true
		}
		if c.Range == 0 {
			c.Range = 7200000
		}
		if c.Target == 0 {
			c.Target = 120
		}
		if c.Encoding == 0 {
			c.Encoding = 4
		}
		if c.Cap == 0 {
			c.Cap = 32
		}
		must(enc.Encode(run(root, c)))
		written++
	}
	fmt.Println("configurations", written)
}
