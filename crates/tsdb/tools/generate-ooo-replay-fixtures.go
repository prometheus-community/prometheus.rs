// generate-ooo-replay-fixtures exports direct Go queries after capped WBL replay.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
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
func fixture(path string, logger *slog.Logger) {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(path, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	defs := []record.RefSeries{}
	for i, name := range []string{"ordered", "shuffled", "duplicates", "mixed", "partial_delete", "whole_delete", "marker", "anchor", "random_0", "random_1", "random_2", "random_3"} {
		defs = append(defs, record.RefSeries{Ref: chunks.HeadSeriesRef(i + 1), Labels: labels.FromStrings("__name__", name)})
	}
	must(wal.Log(enc.Series(defs, nil)))
	ino := []record.RefSample{}
	for i := 1; i <= 7; i++ {
		ino = append(ino, record.RefSample{Ref: chunks.HeadSeriesRef(i), T: 1000, V: 1000})
	}
	ino = append(ino, record.RefSample{Ref: 8, T: 0, V: 0})
	must(wal.Log(enc.Samples(ino, nil)))
	must(wal.Log(enc.Tombstones([]tombstones.Stone{
		{Ref: 5, Intervals: tombstones.Intervals{{Mint: 20, Maxt: 20}}},
		{Ref: 6, Intervals: tombstones.Intervals{{Mint: 0, Maxt: 100}}},
		{Ref: 8, Intervals: tombstones.Intervals{{Mint: -100, Maxt: -100}}},
	}, nil)))
	must(wal.Close())
	mapper, err := chunks.NewChunkDiskMapper(nil, filepath.Join(path, "chunks_head"), chunkenc.NewPool(), chunks.DefaultWriteBufferSize, 0)
	must(err)
	chunk := chunkenc.NewXORChunk()
	app, err := chunk.Appender()
	must(err)
	app.Append(0, -100, -100)
	ref := mapper.WriteChunk(8, -100, -100, chunk, true, must)
	must(mapper.Close())
	wbl, err := wlog.NewSize(logger, nil, filepath.Join(path, "wbl"), 32768, compression.None)
	must(err)
	appendFloats := func(ref chunks.HeadSeriesRef, times ...int64) {
		samples := []record.RefSample{}
		for i, t := range times {
			samples = append(samples, record.RefSample{Ref: ref, T: t, V: float64(100*int(ref) + i)})
		}
		must(wbl.Log(enc.Samples(samples, nil)))
	}
	appendFloats(1, 10, 20, 30, 40, 50, 60, 70, 80, 90)
	appendFloats(2, 90, 10, 80, 20, 70, 30, 60, 40, 50)
	appendFloats(3, 10, 10, 20, 10, 30, 20, 40, 50, 50, 60)
	appendFloats(4, 10, 20, 40, 50)
	histograms, _ := enc.HistogramSamples([]record.RefHistogramSample{{Ref: 4, T: 30, H: &histogram.Histogram{Schema: 0, Count: 1, ZeroCount: 1, Sum: 1}}}, nil)
	must(wbl.Log(histograms))
	appendFloats(5, 10, 30)
	appendFloats(6, 10, 30)
	appendFloats(7, 30, 10, 20, 40, 50)
	must(wbl.Log(enc.MmapMarkers([]record.RefMmapMarker{{Ref: 7, MmapRef: ref}}, nil)))
	appendFloats(7, 80, 60, 70)
	state := uint64(0x13579)
	for ref := chunks.HeadSeriesRef(9); ref <= 12; ref++ {
		times := []int64{}
		for i := 0; i < 160; i++ {
			state = state*6364136223846793005 + 1442695040888963407
			times = append(times, int64(state>>32)%100)
		}
		appendFloats(ref, times...)
	}
	must(wbl.Close())
}

type series struct {
	Name   string   `json:"name"`
	Times  []int64  `json:"times"`
	Values []string `json:"values"`
}
type query struct {
	Seeks  []int64  `json:"seeks,omitempty"`
	Cap    int64    `json:"cap"`
	Start  int64    `json:"start"`
	End    int64    `json:"end"`
	Series []series `json:"series"`
}

func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-ooo-replay-fixtures.go OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	out := os.Args[1]
	must(os.Mkdir(out, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	fixture(filepath.Join(out, "database"), logger)
	results := []query{}
	for _, cap := range []int64{1, 2, 3, 4, 5, 32, 255} {
		temp, err := os.MkdirTemp("", "tsdb-ooo-oracle-")
		must(err)
		copyDir(filepath.Join(out, "database"), temp)
		opts := tsdb.DefaultOptions()
		opts.NoLockfile = true
		opts.OutOfOrderTimeWindow = 100000
		opts.OutOfOrderCapMax = cap
		opts.WALReplayConcurrency = 1
		opts.HeadChunksWriteQueueSize = 0
		opts.WALSegmentSize = 32768
		db, err := tsdb.Open(temp, logger, nil, opts, nil)
		must(err)
		db.DisableCompactions()
		ranges := [][2]int64{{-101, 1001}, {0, 100}, {10, 31}, {20, 21}}
		for t := int64(0); t < 101; t++ {
			ranges = append(ranges, [2]int64{t, t + 1})
		}
		queries := []query{}
		for _, bounds := range ranges {
			queries = append(queries, query{Cap: cap, Start: bounds[0], End: bounds[1]})
		}
		for _, bounds := range [][2]int64{{-101, 1001}, {0, 100}, {17, 63}} {
			for _, seeks := range [][]int64{{0, 0, 20, 10, 50, 50, 90}, {20, 20, 20, 60, 80}, {-100, -100, 99, 1000}, {15, 75, 75, 100}} {
				queries = append(queries, query{Cap: cap, Start: bounds[0], End: bounds[1], Seeks: seeks})
			}
		}
		for _, q := range queries {
			q.Series = []series{}
			reader, err := db.Querier(q.Start, q.End-1)
			must(err)
			set := reader.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchEqual, "", ""))
			for set.Next() {
				selected := set.At()
				s := series{Name: strings.Clone(selected.Labels().Get("__name__")), Times: []int64{}, Values: []string{}}
				it := selected.Iterator(nil)
				add := func(typ chunkenc.ValueType) {
					s.Times = append(s.Times, it.AtT())
					value := "histogram"
					if typ == chunkenc.ValFloat {
						_, v := it.At()
						value = fmt.Sprintf("%g", v)
					}
					s.Values = append(s.Values, value)
				}
				// Advance first to adapt Go's idempotent Seek to consuming Rust seek.
				for _, target := range q.Seeks {
					if it.Next() == chunkenc.ValNone {
						break
					}
					typ := it.Seek(target)
					if typ == chunkenc.ValNone {
						break
					}
					add(typ)
				}
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					add(typ)
				}

				must(it.Err())
				q.Series = append(q.Series, s)
			}
			must(set.Err())
			must(reader.Close())
			results = append(results, q)
		}
		must(db.Close())
		must(os.RemoveAll(temp))
	}
	data, err := json.MarshalIndent(results, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(out, "expected.json"), append(data, '\n'), 0644))
}
