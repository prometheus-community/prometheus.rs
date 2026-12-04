// Export direct physical head chunk reference lookups and reader-range behavior.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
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

type payload struct {
	Encoding uint8  `json:"encoding"`
	Count    int    `json:"count"`
	Hex      string `json:"hex"`
	Max      int64  `json:"max"`
}
type lookup struct {
	Ref     uint64 `json:"ref"`
	Results []int  `json:"results"`
}
type config struct {
	Input    string      `json:"input"`
	ST       bool        `json:"st"`
	Range    int64       `json:"range"`
	Target   int         `json:"target"`
	Encoding uint8       `json:"encoding"`
	Cap      int64       `json:"cap"`
	Windows  []*[2]int64 `json:"windows"`
	Payloads []payload   `json:"payloads"`
	Lookups  []lookup    `json:"lookups"`
}

// A nonexistent OOO state currently panics in Go; record that separately.
func read(r tsdb.ChunkReader, ref chunks.ChunkRef) (result *payload, panicked bool) {
	defer func() {
		if value := recover(); value != nil {
			if _, ok := value.(runtime.Error); !ok || uint64(ref)&(1<<23) == 0 || !strings.Contains(fmt.Sprint(value), "invalid memory address or nil pointer dereference") {
				panic(value)
			}
			result = nil
			panicked = true
		}
	}()
	// Regular Head.Chunks ignores the metadata's time bounds; its reader owns them.
	meta := chunks.Meta{Ref: ref, MinTime: math.MaxInt64, MaxTime: math.MinInt64}
	c, iterable, err := r.ChunkOrIterable(meta)
	if errors.Is(err, storage.ErrNotFound) {
		return nil, false
	}
	must(err)
	if iterable != nil || c == nil {
		panic("unexpected physical iterable")
	}
	copied, it, maxTime, err := r.(tsdb.ChunkReaderWithCopy).ChunkOrIterableWithCopy(meta)
	must(err)
	if it != nil || copied == nil || copied.Encoding() != c.Encoding() || !bytes.Equal(c.Bytes(), copied.Bytes()) {
		panic("copy changed physical bytes")
	}
	return &payload{uint8(c.Encoding()), c.NumSamples(), hex.EncodeToString(c.Bytes()), maxTime}, false
}
func run(root string, c config) config {
	temp, err := os.MkdirTemp("", "head-chunk-reader-go-")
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
	ir, err := db.Head().Index()
	must(err)
	defer ir.Close()
	readers := []tsdb.ChunkReader{}
	c.Windows = []*[2]int64{nil, {-200, 0}, {0, 1}, {1, 101}, {100, 201}, {999999, 1000000}}
	for _, window := range c.Windows {
		var r tsdb.ChunkReader
		if window == nil {
			r, err = db.Head().Chunks()
		} else {
			r, err = tsdb.NewRangeHead(db.Head(), window[0], window[1]-1).Chunks()
		}
		must(err)
		readers = append(readers, r)
		defer r.Close()
	}
	c.Payloads = []payload{}
	c.Lookups = []lookup{}
	pool := map[payload]int{}
	seen := map[chunks.ChunkRef]bool{}
	add := func(ref chunks.ChunkRef) int {
		if seen[ref] {
			panic("duplicate probe")
		}
		seen[ref] = true
		l := lookup{Ref: uint64(ref), Results: []int{}}
		for _, r := range readers {
			p, panicked := read(r, ref)
			id := -1
			if panicked {
				id = -2
			} else if p != nil {
				var ok bool
				id, ok = pool[*p]
				if !ok {
					id = len(c.Payloads)
					pool[*p] = id
					c.Payloads = append(c.Payloads, *p)
				}
			}
			l.Results = append(l.Results, id)
		}
		c.Lookups = append(c.Lookups, l)
		return l.Results[0]
	}
	refs, err := ir.Postings(context.Background(), "", "")
	must(err)
	for refs.Next() {
		sid := chunks.HeadSeriesRef(refs.At())
		var b labels.ScratchBuilder
		var metas []chunks.Meta
		must(ir.Series(refs.At(), &b, &metas))
		for _, m := range metas {
			add(m.Ref)
		}
		for _, cid := range []uint64{0, 1, 1<<23 - 1} {
			ref := chunks.ChunkRef(chunks.NewHeadChunkRef(sid, chunks.HeadChunkID(cid)))
			if !seen[ref] {
				add(ref)
			}
		}
		for cid := uint64(0); cid < 1<<23; cid++ {
			ref := chunks.ChunkRef(chunks.NewHeadChunkRef(sid, chunks.HeadChunkID(cid|1<<23)))
			if add(ref) < 0 {
				break
			}
		}
	}
	must(refs.Err())
	for _, ref := range []chunks.ChunkRef{0, math.MaxUint64} {
		if !seen[ref] {
			add(ref)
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
	for _, input := range []string{"tsdb/st", "tsdb/legacy", "tsdb/checkpoint", "tsdb/counter-hints", "tsdb/discovery", "tsdb/semantic", "mixed-head/input", "source-merge/input"} {
		configs = append(configs, config{Input: input})
	}
	for _, input := range []string{"aliases", "empty", "deleted", "zero", "zero-alias", "zero-after-delete"} {
		for _, r := range []int64{50, 7200000} {
			configs = append(configs, config{Input: "head-index/" + input, Range: r})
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
