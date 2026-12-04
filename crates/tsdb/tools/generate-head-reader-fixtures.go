// Export physical Go head chunks from existing replay inputs.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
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
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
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
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0644)
	}))
}

type physical struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Count    int    `json:"count"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
	OOO      bool   `json:"ooo"`
}
type series struct {
	Labels [][2]string `json:"labels"`
	Chunks []physical  `json:"chunks"`
}
type config struct {
	Input    string    `json:"input"`
	ST       bool      `json:"st"`
	Range    int64     `json:"range"`
	Target   int       `json:"target"`
	Encoding uint8     `json:"encoding"`
	Cap      int64     `json:"cap"`
	Series   []*series `json:"series"`
}

func read(c chunkenc.Chunk, ooo bool) physical {
	p := physical{Min: math.MaxInt64, Max: math.MinInt64, Count: c.NumSamples(), Encoding: uint8(c.Encoding()), Hex: hex.EncodeToString(c.Bytes()), OOO: ooo}
	it := c.Iterator(nil)
	for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
		p.Min = min(p.Min, it.AtT())
		p.Max = max(p.Max, it.AtT())
	}
	must(it.Err())
	return p
}
func run(root string, cfg config) config {
	temp, err := os.MkdirTemp("", "head-reader-go-")
	must(err)
	defer os.RemoveAll(temp)
	copyDir(filepath.Join(root, "testdata/tsdb", cfg.Input, "input"), temp)
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.SamplesPerChunk = cfg.Target
	opts.MinBlockDuration = cfg.Range
	opts.MaxBlockDuration = cfg.Range
	opts.FloatChunkEncoding = chunkenc.Encoding(cfg.Encoding)
	opts.EnableSTStorage = cfg.Encoding == 4 || cfg.ST
	opts.EnableHistogramSTEncoding = cfg.ST
	opts.OutOfOrderCapMax = cfg.Cap
	opts.OutOfOrderTimeWindow = 100000
	db, err := tsdb.Open(temp, slog.New(slog.NewTextHandler(io.Discard, nil)), nil, opts, nil)
	must(err)
	db.DisableCompactions()
	ir, err := db.Head().Index()
	must(err)
	cr, err := db.Head().Chunks()
	must(err)
	name, value := index.AllPostingsKey()
	refs, err := ir.Postings(context.Background(), name, value)
	must(err)
	refs = ir.SortedPostings(refs)
	byRef := map[chunks.HeadSeriesRef]*series{}
	for refs.Next() {
		var b labels.ScratchBuilder
		var metas []chunks.Meta
		must(ir.Series(refs.At(), &b, &metas))
		s := &series{Labels: [][2]string{}, Chunks: []physical{}}
		b.Labels().Range(func(l labels.Label) { s.Labels = append(s.Labels, [2]string{l.Name, l.Value}) })
		for _, meta := range metas {
			c, iterable, err := cr.ChunkOrIterable(meta)
			must(err)
			if iterable != nil {
				panic("in-order head returned iterable")
			}
			s.Chunks = append(s.Chunks, read(c, false))
		}
		byRef[chunks.HeadSeriesRef(refs.At())] = s
		cfg.Series = append(cfg.Series, s)
	}
	must(refs.Err())
	must(ir.Close())
	must(cr.Close())
	// Flush active OOO chunks with Go itself, then read every physical OOO
	// payload through the official disk mapper. No composite is flattened.
	_, err = tsdb.NewOOOCompactionHead(context.Background(), db.Head())
	must(err)
	must(db.Close())
	dm, err := chunks.NewChunkDiskMapper(nil, filepath.Join(temp, "chunks_head"), chunkenc.NewPool(), 65536, 0)
	must(err)
	must(dm.IterateAllChunks(func(ref chunks.HeadSeriesRef, disk chunks.ChunkDiskMapperRef, _, _ int64, _ uint16, _ chunkenc.Encoding, ooo bool) error {
		if !ooo {
			return nil
		}
		c, err := dm.Chunk(disk)
		if err != nil {
			return err
		}
		s := byRef[ref]
		if s == nil {
			return fmt.Errorf("unknown OOO series %d", ref)
		}
		s.Chunks = append(s.Chunks, read(c, true))
		return nil
	}))
	must(dm.Close())
	return cfg
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator rust-repo output.jsonl")
	}
	commit, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(commit)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	f, err := os.Create(os.Args[2])
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	for _, input := range []string{"scalar-replay", "histogram-replay", "ooo-histogram"} {
		b, err := os.ReadFile(filepath.Join(os.Args[1], "testdata/tsdb", input, "expected.json"))
		must(err)
		var settings []config
		must(json.Unmarshal(b, &settings))
		for _, cfg := range settings {
			cfg.Input = input
			cfg.Series = nil
			if cfg.Range == 0 {
				cfg.Range = 7200000
			}
			if cfg.Target == 0 {
				cfg.Target = 120
			}
			if cfg.Encoding == 0 {
				cfg.Encoding = 4
			}
			if cfg.Cap == 0 {
				cfg.Cap = 32
			}
			cfg = run(os.Args[1], cfg)
			if !slices.IsSortedFunc(cfg.Series, func(a, b *series) int { return strings.Compare(fmt.Sprint(a.Labels), fmt.Sprint(b.Labels)) }) {
				panic("series not sorted")
			}
			must(enc.Encode(cfg))
		}
	}
}
