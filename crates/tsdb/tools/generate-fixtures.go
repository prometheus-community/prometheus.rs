// generate-fixtures writes a deterministic block using the Prometheus writers.
// Run it from the pinned Prometheus checkout documented in testdata/tsdb/README.md.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

type sample struct {
	Timestamp int64  `json:"timestamp"`
	ValueBits string `json:"value_bits"`
}

type expectedSeries struct {
	Labels     map[string]string `json:"labels"`
	Chunks     int               `json:"chunks"`
	RawSamples []sample          `json:"raw_samples"`
	Samples    []sample          `json:"samples"`
}

type series struct {
	labels labels.Labels
	chunks [][]sample
}

func point(t int64, value float64) sample {
	return sample{t, fmt.Sprintf("%016x", math.Float64bits(value))}
}

func value(s sample) float64 {
	var bits uint64
	_, err := fmt.Sscanf(s.ValueBits, "%x", &bits)
	must(err)
	return math.Float64frombits(bits)
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

func writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0o644))
}

func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-fixtures.go OUTPUT_DIRECTORY")
	}
	dir := os.Args[1]
	// Require a new directory to avoid overwriting unrelated data.
	must(os.MkdirAll(filepath.Dir(dir), 0o755))
	must(os.Mkdir(dir, 0o755))

	input := []series{
		{
			labels: labels.FromStrings("__name__", "counter_total", "instance", "localhost:9090"),
			chunks: [][]sample{
				{point(-1000, 0), point(-900, 1), point(-800, 1), point(-699, 2.5), point(-400, 3), point(0, 4)},
				{point(100, 5), point(200, 6), point(301, 7), point(1000, 8)},
			},
		},
		{
			labels: labels.FromStrings("__name__", "special_values", "job", "test"),
			chunks: [][]sample{{
				point(-10, math.Copysign(0, -1)), point(0, 0), point(10, math.Inf(1)),
				point(20, math.Inf(-1)), point(31, math.Float64frombits(0x7ff8000000000001)),
				point(42, math.Float64frombits(0x7ff0000000000002)), point(53, math.SmallestNonzeroFloat64),
			}},
		},
		{
			labels: labels.FromStrings("__name__", "温度_celsius", "city", "Zürich", "zone", "東京"),
			chunks: [][]sample{{point(-500, 21.25), point(-300, 21.5), point(0, 20.5), point(500, 22)}},
		},
	}
	slices.SortFunc(input, func(a, b series) int { return labels.Compare(a.labels, b.labels) })

	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	symbolSet := map[string]struct{}{}
	for _, s := range input {
		s.labels.Range(func(l labels.Label) {
			symbolSet[l.Name] = struct{}{}
			symbolSet[l.Value] = struct{}{}
		})
	}
	symbols := make([]string, 0, len(symbolSet))
	for s := range symbolSet {
		symbols = append(symbols, s)
	}
	slices.Sort(symbols)
	for _, s := range symbols {
		must(iw.AddSymbol(s))
	}
	var numSamples, numChunks int
	for i, s := range input {
		metas := make([]chunks.Meta, 0, len(s.chunks))
		for _, points := range s.chunks {
			chunk := chunkenc.NewXORChunk()
			app, err := chunk.Appender()
			must(err)
			for _, p := range points {
				app.Append(0, p.Timestamp, value(p))
			}
			metas = append(metas, chunks.Meta{Chunk: chunk, MinTime: points[0].Timestamp, MaxTime: points[len(points)-1].Timestamp})
			numSamples += len(points)
			numChunks++
		}
		must(cw.WriteChunks(metas...))
		must(iw.AddSeries(storage.SeriesRef(i), s.labels, metas...))
	}
	must(iw.Close())
	must(cw.Close())

	// Read the writer-assigned series references before attaching tombstones.
	ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	must(err)
	defer ir.Close()
	cr, err := chunks.NewDirReader(filepath.Join(dir, "chunks"), nil)
	must(err)
	defer cr.Close()
	name, val := index.AllPostingsKey()
	postings, err := ir.Postings(context.Background(), name, val)
	must(err)
	stones := tombstones.NewMemTombstones()
	builder := labels.NewScratchBuilder(0)
	var expected []expectedSeries
	for postings.Next() {
		var metas []chunks.Meta
		must(ir.Series(postings.At(), &builder, &metas))
		ls := builder.Labels()
		e := expectedSeries{Labels: map[string]string{}, Chunks: len(metas)}
		ls.Range(func(l labels.Label) { e.Labels[l.Name] = l.Value })
		if ls.Get("__name__") == "counter_total" {
			stones.AddInterval(postings.At(), tombstones.Interval{Mint: -900, Maxt: -800}, tombstones.Interval{Mint: 200, Maxt: 200})
		}
		intervals, err := stones.Get(postings.At())
		must(err)
		for _, meta := range metas {
			chunk, iterable, err := cr.ChunkOrIterable(meta)
			must(err)
			if iterable != nil || chunk.Encoding() != chunkenc.EncXOR {
				panic("expected an XOR chunk")
			}
			it := chunk.Iterator(nil)
			for it.Next() != chunkenc.ValNone {
				t, v := it.At()
				p := point(t, v)
				e.RawSamples = append(e.RawSamples, p)
				deleted := false
				for _, iv := range intervals {
					deleted = deleted || (iv.Mint <= t && t <= iv.Maxt)
				}
				if !deleted {
					e.Samples = append(e.Samples, p)
				}
			}
			must(it.Err())
		}
		// The reference oracle must also match every input bit, including NaNs.
		var want []sample
		for _, points := range input[len(expected)].chunks {
			want = append(want, points...)
		}
		if !slices.Equal(e.RawSamples, want) {
			panic("Prometheus decoder did not reproduce input samples")
		}
		expected = append(expected, e)
	}
	must(postings.Err())
	_, err = tombstones.WriteFile(slog.Default(), dir, stones)
	must(err)
	writeJSON(filepath.Join(dir, "expected.json"), map[string]any{"series": expected})
	writeJSON(filepath.Join(dir, "meta.json"), map[string]any{
		"ulid": "00000000000000000000000001", "version": 1,
		"minTime": -1000, "maxTime": 1001,
		"stats":      map[string]int{"numSamples": numSamples, "numSeries": len(input), "numChunks": numChunks, "numTombstones": int(stones.Total())},
		"compaction": map[string]any{"level": 1, "sources": []string{"00000000000000000000000001"}},
	})
	fmt.Printf("Wrote %d series, %d chunks and %d samples to %s\n", len(expected), numChunks, numSamples, dir)
}
