// Export direct combined head index metadata and raw ChunkOrIterable results.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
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

func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func floats(values []float64) []string {
	out := []string{}
	for _, v := range values {
		out = append(out, bits(v))
	}
	return out
}

type point struct {
	Time      int64                      `json:"time"`
	Start     int64                      `json:"start"`
	Kind      string                     `json:"kind"`
	Hint      histogram.CounterResetHint `json:"hint"`
	Schema    int32                      `json:"schema"`
	Threshold string                     `json:"threshold"`
	Sum       string                     `json:"sum"`
	Count     any                        `json:"count"`
	Zero      any                        `json:"zero"`
	Positive  []histogram.Span           `json:"positive"`
	Negative  []histogram.Span           `json:"negative"`
	PB        any                        `json:"pb"`
	NB        any                        `json:"nb"`
	Custom    []string                   `json:"custom"`
	Value     string                     `json:"value,omitempty"`
}

func read(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	p := point{Time: it.AtT(), Start: it.AtST()}
	if typ == chunkenc.ValFloat {
		p.Kind = "scalar"
		_, v := it.At()
		p.Value = bits(v)
	} else if typ == chunkenc.ValHistogram {
		_, h := it.AtHistogram(nil)
		p.Kind = "integer"
		p.Hint = h.CounterResetHint
		p.Schema = h.Schema
		p.Threshold = bits(h.ZeroThreshold)
		p.Sum = bits(h.Sum)
		p.Count = h.Count
		p.Zero = h.ZeroCount
		p.Positive = h.PositiveSpans
		p.Negative = h.NegativeSpans
		p.PB = h.PositiveBuckets
		p.NB = h.NegativeBuckets
		p.Custom = floats(h.CustomValues)
	} else {
		_, h := it.AtFloatHistogram(nil)
		p.Kind = "float"
		p.Hint = h.CounterResetHint
		p.Schema = h.Schema
		p.Threshold = bits(h.ZeroThreshold)
		p.Sum = bits(h.Sum)
		p.Count = bits(h.Count)
		p.Zero = bits(h.ZeroCount)
		p.Positive = h.PositiveSpans
		p.Negative = h.NegativeSpans
		p.PB = floats(h.PositiveBuckets)
		p.NB = floats(h.NegativeBuckets)
		p.Custom = floats(h.CustomValues)
	}
	return p
}

type payload struct {
	Encoding uint8  `json:"encoding"`
	Count    int    `json:"count"`
	Hex      string `json:"hex"`
}
type group struct {
	Ref       uint64   `json:"ref"`
	Min       int64    `json:"min"`
	Max       int64    `json:"max"`
	ReadMax   int64    `json:"read_max"`
	Composite bool     `json:"composite"`
	Payload   int      `json:"payload"`
	Points    [][]int  `json:"points"`
	Seek      [][]*int `json:"seek"`
}
type query struct {
	Ref     uint64      `json:"ref"`
	Range   [2]int64    `json:"range"`
	InOrder int64       `json:"in_order"`
	Default bool        `json:"default"`
	Labels  [][2]string `json:"labels"`
	Groups  []group     `json:"groups"`
}
type config struct {
	Input    string    `json:"input"`
	ST       bool      `json:"st"`
	Range    int64     `json:"range"`
	Target   int       `json:"target"`
	Encoding uint8     `json:"encoding"`
	Cap      int64     `json:"cap"`
	Points   []point   `json:"points"`
	Payloads []payload `json:"payloads"`
	Targets  []int64   `json:"targets"`
	Queries  []query   `json:"queries"`
}

func run(root string, c config) config {
	temp, err := os.MkdirTemp("", "head-combined-go-")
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
	db, err := tsdb.Open(temp, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	c.Points = []point{}
	c.Payloads = []payload{}
	c.Queries = []query{}
	c.Targets = []int64{math.MinInt64, 0, 25, 25, -100, 75, 150, 220, math.MaxInt64}
	pointPool := map[string]int{}
	payloadPool := map[payload]int{}
	intern := func(it chunkenc.Iterator, typ chunkenc.ValueType, project bool) int {
		if project && typ == chunkenc.ValHistogram {
			typ = chunkenc.ValFloatHistogram
		}
		p := read(it, typ)
		b, err := json.Marshal(p)
		must(err)
		key := string(b)
		id, ok := pointPool[key]
		if !ok {
			id = len(c.Points)
			pointPool[key] = id
			c.Points = append(c.Points, p)
		}
		return id
	}
	for _, window := range [][2]int64{{math.MinInt64, math.MaxInt64}, {-100, 300}, {0, 1}, {50, 51}, {150, 201}, {250, 400}, {999999, 1000000}} {
		for mode, ino := range []int64{max(window[0], db.Head().MinTime()), math.MinInt64, window[1]} {
			ir := tsdb.NewHeadAndOOOIndexReader(db.Head(), ino, window[0], window[1]-1, 0)
			cr := tsdb.NewHeadAndOOOChunkReader(db.Head(), window[0], window[1]-1, nil, nil, 0)
			refs, err := ir.Postings(context.Background(), "", "")
			must(err)
			for refs.Next() {
				var b labels.ScratchBuilder
				var metas []chunks.Meta
				must(ir.Series(refs.At(), &b, &metas))
				q := query{Ref: uint64(refs.At()), Range: window, InOrder: ino, Default: mode == 0, Labels: [][2]string{}, Groups: []group{}}
				b.Labels().Range(func(l labels.Label) { q.Labels = append(q.Labels, [2]string{l.Name, l.Value}) })
				for _, m := range metas {
					chunk, it, err := cr.ChunkOrIterable(m)
					must(err)
					copied, copyIt, readMax, err := cr.ChunkOrIterableWithCopy(m)
					must(err)
					g := group{Ref: uint64(m.Ref), Min: m.MinTime, Max: m.MaxTime, ReadMax: readMax, Composite: it != nil, Payload: -1, Points: [][]int{}, Seek: [][]*int{}}
					var source chunkenc.Iterable = it
					if chunk != nil {
						if it != nil || copied == nil || copyIt != nil || !bytes.Equal(chunk.Bytes(), copied.Bytes()) {
							panic("inconsistent physical copy")
						}
						p := payload{uint8(chunk.Encoding()), chunk.NumSamples(), hex.EncodeToString(chunk.Bytes())}
						id, ok := payloadPool[p]
						if !ok {
							id = len(c.Payloads)
							payloadPool[p] = id
							c.Payloads = append(c.Payloads, p)
						}
						g.Payload = id
						source = chunk
					} else if it == nil || copied != nil || copyIt == nil {
						panic("inconsistent composite")
					}
					for _, projected := range []bool{false, true} {
						ids := []int{}
						iter := source.Iterator(nil)
						for typ := iter.Next(); typ != chunkenc.ValNone; typ = iter.Next() {
							ids = append(ids, intern(iter, typ, projected))
						}
						must(iter.Err())
						g.Points = append(g.Points, ids)
						seeks := []*int{}
						iter = source.Iterator(nil)
						for _, target := range c.Targets {
							typ := iter.Next()
							if typ != chunkenc.ValNone {
								typ = iter.Seek(target)
							}
							if typ == chunkenc.ValNone {
								seeks = append(seeks, nil)
							} else {
								id := intern(iter, typ, projected)
								seeks = append(seeks, &id)
							}
							must(iter.Err())
						}
						g.Seek = append(g.Seek, seeks)
					}
					q.Groups = append(q.Groups, g)
				}
				c.Queries = append(c.Queries, q)
			}
			must(refs.Err())
			must(ir.Close())
			must(cr.Close())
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
