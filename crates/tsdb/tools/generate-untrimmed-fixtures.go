// generate-untrimmed-fixtures exports Go chunk selection with optional trimming.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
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
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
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
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0644)
	}))
}

type point struct {
	Time  int64  `json:"time"`
	Start int64  `json:"start"`
	Kind  string `json:"kind"`
	Bits  string `json:"bits"`
}

func readPoint(it chunkenc.Iterator, kind chunkenc.ValueType) point {
	p := point{Time: it.AtT(), Start: it.AtST()}
	var value float64
	switch kind {
	case chunkenc.ValFloat:
		p.Kind = "float"
		_, value = it.At()
	case chunkenc.ValHistogram:
		p.Kind = "histogram"
		_, h := it.AtHistogram(nil)
		value = h.Sum
	case chunkenc.ValFloatHistogram:
		p.Kind = "float_histogram"
		_, h := it.AtFloatHistogram(nil)
		value = h.Sum
	default:
		panic("unexpected type")
	}
	p.Bits = fmt.Sprintf("%016x", math.Float64bits(value))
	return p
}

type selected struct {
	Labels map[string]string `json:"labels"`
	Points []point           `json:"points"`
	Seek   []*point          `json:"seek"`
}
type query struct {
	Candidates []point    `json:"candidates,omitempty"`
	Source     string     `json:"source"`
	Start      int64      `json:"start"`
	End        int64      `json:"end"`
	Untrimmed  bool       `json:"untrimmed"`
	ShardCount uint64     `json:"shard_count"`
	Limit      int        `json:"limit"`
	Targets    []int64    `json:"targets"`
	Series     []selected `json:"series"`
}

// ChainedSeriesMerge permits any overlapping sample. Record source alternatives.
func candidates(root string, q query, logger *slog.Logger) []point {
	result := []point{}
	for _, id := range []string{"00000000000000000000000001", "00000000000000000000000002", "00000000000000000000000003"} {
		b, err := tsdb.OpenBlock(logger, filepath.Join(root, "store-merge", id), nil, nil)
		must(err)
		if q.End <= b.Meta().MinTime || q.Start >= b.Meta().MaxTime {
			must(b.Close())
			continue
		}
		reader, err := tsdb.NewBlockQuerier(b, q.Start, q.End-1)
		must(err)
		set := reader.Select(context.Background(), true, &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed, ShardCount: q.ShardCount}, labels.MustNewMatcher(labels.MatchEqual, "", ""))
		for set.Next() {
			s := set.At()
			if !labels.Equal(s.Labels(), labels.FromStrings("__name__", "merge_metric")) {
				panic("unexpected alternative labels")
			}
			it := s.Iterator(nil)
			for k := it.Next(); k != chunkenc.ValNone; k = it.Next() {
				result = append(result, readPoint(it, k))
			}
			must(it.Err())
		}
		must(set.Err())
		must(reader.Close())
		must(b.Close())
	}
	return result
}

func headFixture(root, out string, logger *slog.Logger) {
	b, err := tsdb.OpenBlock(logger, filepath.Join(root, "encodings"), nil, nil)
	must(err)
	ir, err := b.Index()
	must(err)
	cr, err := b.Chunks()
	must(err)
	mapper, err := chunks.NewChunkDiskMapper(nil, filepath.Join(out, "chunks_head"), chunkenc.NewPool(), chunks.DefaultWriteBufferSize, 0)
	must(err)
	p, err := ir.Postings(context.Background(), "", "")
	must(err)
	defs := []record.RefSeries{}
	var builder labels.ScratchBuilder
	var metas []chunks.Meta
	ref := chunks.HeadSeriesRef(0)
	for p.Next() {
		ref++
		must(ir.Series(p.At(), &builder, &metas))
		owned := map[string]string{}
		builder.Labels().Range(func(l labels.Label) { owned[strings.Clone(l.Name)] = strings.Clone(l.Value) })
		defs = append(defs, record.RefSeries{Ref: ref, Labels: labels.FromMap(owned)})
		for _, m := range metas {
			ch, it, err := cr.ChunkOrIterable(m)
			must(err)
			if it != nil {
				panic("unexpected iterable")
			}
			mapper.WriteChunk(ref, m.MinTime, m.MaxTime, ch, false, must)
		}
	}
	must(p.Err())
	must(mapper.Close())
	must(cr.Close())
	must(ir.Close())
	must(b.Close())
	ooo := ref + 1
	defs = append(defs, record.RefSeries{Ref: ooo, Labels: labels.FromStrings("__name__", "ooo_union")})
	enc := record.Encoder{}
	wal, err := wlog.NewSize(logger, nil, filepath.Join(out, "wal"), 32768, compression.None)
	must(err)
	must(wal.Log(enc.Series(defs, nil), enc.Tombstones([]tombstones.Stone{{Ref: 1, Intervals: tombstones.Intervals{{Mint: 10, Maxt: 10}}}, {Ref: storage.SeriesRef(ooo), Intervals: tombstones.Intervals{{Mint: 20, Maxt: 20}}}}, nil)))
	must(wal.Close())
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(out, "wbl"), 32768, compression.None)
	must(err)
	samples := []record.RefSample{}
	for i, t := range []int64{0, 30, 10, 40, 20, 50, 10, 60} {
		samples = append(samples, record.RefSample{Ref: ooo, T: t, V: float64(i)})
	}
	must(wbl.Log(enc.Samples(samples, nil)))
	must(wbl.Close())
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-untrimmed-fixtures.go RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	out := os.Args[2]
	must(os.MkdirAll(out, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	headFixture(root, filepath.Join(out, "head"), logger)
	results := []query{}
	for _, source := range []string{"block/query", "block/xor", "block/encodings", "block/v1", "block/v3", "store/merge", "tsdb/blocks", "tsdb/head", "tsdb/head-cutoff"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		if strings.HasPrefix(source, "tsdb/") {
			temp, err := os.MkdirTemp("", "untrimmed-go-")
			must(err)
			if strings.HasPrefix(source, "tsdb/head") {
				copyDir(filepath.Join(out, "head"), temp)
				if source == "tsdb/head-cutoff" {
					copyDir(filepath.Join(root, "query"), filepath.Join(temp, "00000000000000000000000003"))
				}
			} else {
				copyDir(filepath.Join(root, "store-merge"), temp)
			}
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
			opts.EnableSharding = true
			opts.WALSegmentSize = 32768
			opts.WALReplayConcurrency = 1
			opts.HeadChunksWriteQueueSize = 0
			opts.OutOfOrderTimeWindow = 100000
			opts.OutOfOrderCapMax = 2
			opts.FloatChunkEncoding = chunkenc.EncXOR2
			opts.EnableSTStorage = true
			opts.EnableHistogramSTEncoding = true
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			open = db.Querier
			close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		} else {
			paths := []string{filepath.Join(root, strings.TrimPrefix(source, "block/"))}
			if source == "block/v1" || source == "block/v3" {
				paths = []string{filepath.Join(root, "index-versions", strings.TrimPrefix(source, "block/"))}
			}
			if source == "store/merge" {
				paths = nil
				for _, id := range []string{"00000000000000000000000001", "00000000000000000000000002", "00000000000000000000000003"} {
					paths = append(paths, filepath.Join(root, "store-merge", id))
				}
			}
			blocks := []*tsdb.Block{}
			for _, path := range paths {
				b, err := tsdb.OpenBlock(logger, path, nil, nil)
				must(err)
				blocks = append(blocks, b)
			}
			open = func(start, end int64) (storage.Querier, error) {
				readers := []storage.Querier{}
				for _, b := range blocks {
					if source == "store/merge" && (end < b.Meta().MinTime || start >= b.Meta().MaxTime) {
						continue
					}
					q, err := tsdb.NewBlockQuerier(b, start, end)
					if err != nil {
						return nil, err
					}
					readers = append(readers, q)
				}
				if len(readers) == 0 {
					return storage.NoopQuerier(), nil
				}
				if len(readers) == 1 {
					return readers[0], nil
				}
				return storage.NewMergeQuerier(readers, nil, storage.ChainedSeriesMerge), nil
			}
			close = func() {
				for _, b := range blocks {
					must(b.Close())
				}
			}
		}
		for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {-1000, -999}, {-850, -799}, {0, 1}, {1, 2}, {5, 6}, {10, 11}, {15, 16}, {20, 21}, {30, 31}, {60, 61}, {100, 101}, {200, 201}, {240, 241}} {
			for _, untrimmed := range []bool{false, true} {
				for _, shards := range []uint64{0, 2} {
					for _, limit := range []int{0, 1} {
						q := query{Source: source, Start: bounds[0], End: bounds[1], Untrimmed: untrimmed, ShardCount: shards, Limit: limit, Targets: []int64{math.MinInt64, bounds[0], math.MinInt64, bounds[1], math.MaxInt64, 0}, Series: []selected{}}
						reader, err := open(q.Start, q.End-1)
						must(err)
						hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: untrimmed, ShardCount: shards, Limit: limit}
						set := reader.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchEqual, "", ""))
						for set.Next() {
							s := set.At()
							v := selected{Labels: map[string]string{}, Points: []point{}, Seek: []*point{}}
							s.Labels().Range(func(l labels.Label) { v.Labels[strings.Clone(l.Name)] = strings.Clone(l.Value) })
							it := s.Iterator(nil)
							for k := it.Next(); k != chunkenc.ValNone; k = it.Next() {
								v.Points = append(v.Points, readPoint(it, k))
							}
							must(it.Err())
							it = s.Iterator(nil)
							for _, t := range q.Targets {
								if it.Next() == chunkenc.ValNone {
									v.Seek = append(v.Seek, nil)
									continue
								}
								k := it.Seek(t)
								if k == chunkenc.ValNone {
									v.Seek = append(v.Seek, nil)
								} else {
									p := readPoint(it, k)
									v.Seek = append(v.Seek, &p)
								}
							}
							must(it.Err())
							q.Series = append(q.Series, v)
						}
						must(set.Err())
						must(reader.Close())
						if source == "store/merge" || source == "tsdb/blocks" {
							q.Candidates = candidates(root, q, logger)
						}
						results = append(results, q)
					}
				}
			}
		}
		close()
	}
	data, err := json.MarshalIndent(results, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(out, "expected.json"), append(data, '\n'), 0644))
}
