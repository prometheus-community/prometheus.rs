// Export real Go encoded head chunk queries, preserving physical groups.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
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
	Ref    uint64      `json:"ref"`
	Labels [][2]string `json:"labels"`
	Chunks []int       `json:"chunks"`
	Error  bool        `json:"error"`
}
type query struct {
	Range     [2]int64 `json:"range"`
	Selection [2]int64 `json:"selection"`
	Untrimmed bool     `json:"untrimmed"`
	Mode      int      `json:"mode"`
	Series    []series `json:"series"`
}
type config struct {
	Input    string  `json:"input"`
	ST       bool    `json:"st"`
	Range    int64   `json:"range"`
	Target   int     `json:"target"`
	Encoding uint8   `json:"encoding"`
	Cap      int64   `json:"cap"`
	Chunks   []chunk `json:"chunks"`
	Queries  []query `json:"queries"`
}
type combined struct {
	*tsdb.Head
	index  tsdb.IndexReader
	chunks tsdb.ChunkReader
}

func (c combined) Index() (tsdb.IndexReader, error)  { return c.index, nil }
func (c combined) Chunks() (tsdb.ChunkReader, error) { return c.chunks, nil }
func run(root string, c config) config {
	temp, err := os.MkdirTemp("", "head-chunks-go-")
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
	base, err := db.Head().Index()
	must(err)
	refs := map[string]uint64{}
	p, err := base.Postings(ctx, "", "")
	must(err)
	for p.Next() {
		var b labels.ScratchBuilder
		must(base.Series(p.At(), &b, nil))
		refs[b.Labels().String()] = uint64(p.At())
	}
	must(p.Err())
	must(base.Close())
	pool := map[chunk]int{}
	c.Chunks = []chunk{}
	c.Queries = []query{}
	for _, window := range [][2]int64{{math.MinInt64, math.MaxInt64}, {-100, 300}, {0, 1}, {50, 51}, {150, 201}, {250, 400}, {999999, 1000000}} {
		for _, selection := range [][2]int64{window, {math.MinInt64, math.MaxInt64}, {25, 176}} {
			for _, untrimmed := range []bool{false, true} {
				for mode := 0; mode < 4; mode++ {
					ino := max(window[0], db.Head().MinTime())
					ir := tsdb.NewHeadAndOOOIndexReader(db.Head(), ino, window[0], window[1]-1, 0)
					cr := tsdb.NewHeadAndOOOChunkReader(db.Head(), window[0], window[1]-1, nil, nil, 0)
					qr, err := tsdb.NewBlockChunkQuerier(combined{db.Head(), ir, cr}, window[0], window[1]-1)
					must(err)
					hints := &storage.SelectHints{Start: selection[0], End: selection[1] - 1, DisableTrimming: untrimmed}
					ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "", "")}
					if mode == 1 {
						m, err := labels.NewMatcher(labels.MatchRegexp, "__name__", "scalar.*|.*hist.*")
						must(err)
						ms = []*labels.Matcher{m}
						hints.Func = "series"
						hints.Limit = 1
					}
					if mode >= 2 {
						hints.ShardCount = 3
						hints.ShardIndex = uint64((mode - 2) * 2)
					}
					set := qr.Select(ctx, true, hints, ms...)
					q := query{Range: window, Selection: selection, Untrimmed: untrimmed, Mode: mode, Series: []series{}}
					for set.Next() {
						ss := set.At()
						out := series{Ref: refs[ss.Labels().String()], Labels: [][2]string{}, Chunks: []int{}}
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
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL")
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
	f, err := os.Create(os.Args[2])
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, c := range configs {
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
	}
	fmt.Println("configurations", len(configs))
}
