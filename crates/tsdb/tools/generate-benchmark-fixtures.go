// generate-benchmark-fixtures writes a deterministic mixed TSDB benchmark block.
// Run it from the pinned Prometheus checkout documented in testdata/tsdb/README.md.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const benchmarkCommit = "bd517f6636ce1b6263dada9dfecb3fe92c84d96f"
const benchmarkStart int64 = 1700000000000
const benchmarkStep int64 = 15000

type benchmarkSeries struct {
	labels   labels.Labels
	number   int
	encoding chunkenc.Encoding
}

func mustBenchmark(err error) {
	if err != nil {
		panic(err)
	}
}

func main() {
	seriesCount := flag.Int("series", 10000, "number of series")
	sampleCount := flag.Int("samples", 240, "samples per series")
	ulid := flag.String("ulid", "00000000000000000000000010", "block ULID")
	flag.Parse()
	if flag.NArg() != 1 || *seriesCount < 1 || *sampleCount < 1 {
		panic("usage: go run generate-benchmark-fixtures.go [-series 10000] [-samples 240] [-ulid ULID] OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	mustBenchmark(err)
	if strings.TrimSpace(string(head)) != benchmarkCommit {
		panic("run from pinned Prometheus checkout")
	}
	dir := flag.Arg(0)
	mustBenchmark(os.MkdirAll(filepath.Dir(dir), 0o755))
	mustBenchmark(os.Mkdir(dir, 0o755))
	input := make([]benchmarkSeries, 0, *seriesCount)
	for i := 0; i < *seriesCount; i++ {
		encoding, kind, name := chunkenc.EncXOR2, "scalar", "request_count"
		if i%5 == 3 {
			encoding, kind, name = chunkenc.EncHistogramST, "histogram", "request_duration"
		}
		if i%5 == 4 {
			encoding, kind, name = chunkenc.EncFloatHistogramST, "float_histogram", "request_size"
		}
		input = append(input, benchmarkSeries{
			labels: labels.FromStrings("__name__", name, "instance", fmt.Sprintf("host-%05d", i), "job", []string{"api", "worker", "gateway", "scheduler"}[i%4], "region", fmt.Sprintf("region-%02d", i%10), "cluster", fmt.Sprintf("cluster-%03d", i%100), "sample_type", kind),
			number: i, encoding: encoding,
		})
	}
	slices.SortFunc(input, func(a, b benchmarkSeries) int { return labels.Compare(a.labels, b.labels) })
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	mustBenchmark(err)
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"), chunks.WithSegmentSize(8*1024*1024))
	mustBenchmark(err)
	symbolSet := map[string]struct{}{}
	for _, series := range input {
		series.labels.Range(func(label labels.Label) { symbolSet[label.Name] = struct{}{}; symbolSet[label.Value] = struct{}{} })
	}
	symbols := make([]string, 0, len(symbolSet))
	for symbol := range symbolSet {
		symbols = append(symbols, symbol)
	}
	slices.Sort(symbols)
	for _, symbol := range symbols {
		mustBenchmark(iw.AddSymbol(symbol))
	}
	chunkCount := 0
	for i, series := range input {
		var metas []chunks.Meta
		for first := 0; first < *sampleCount; first += 120 {
			count := min(120, *sampleCount-first)
			chunk, err := chunkenc.NewEmptyChunk(series.encoding)
			mustBenchmark(err)
			app, err := chunk.Appender()
			mustBenchmark(err)
			for offset := 0; offset < count; offset++ {
				j := first + offset
				t := benchmarkStart + int64(j)*benchmarkStep
				st := benchmarkStart - 60000
				var recoded bool
				var next chunkenc.Chunk
				switch series.encoding {
				case chunkenc.EncXOR2:
					app.Append(st, t, float64(series.number*100+j*5)+math.Sin(float64(j)/13)*0.125)
				case chunkenc.EncHistogramST:
					next, recoded, app, err = app.AppendHistogram(nil, st, t, benchmarkHistogram(series.number, j), false)
				case chunkenc.EncFloatHistogramST:
					h := benchmarkHistogram(series.number, j).ToFloat(nil)
					h.Count += 0.5
					h.PositiveBuckets[0] += 0.5
					next, recoded, app, err = app.AppendFloatHistogram(nil, st, t, h, false)
				}
				mustBenchmark(err)
				if next != nil {
					if !recoded {
						panic("unexpected chunk split")
					}
					chunk = next
				}
			}
			if chunk.NumSamples() != count {
				panic("unexpected sample count")
			}
			metas = append(metas, chunks.Meta{Chunk: chunk, MinTime: benchmarkStart + int64(first)*benchmarkStep, MaxTime: benchmarkStart + int64(first+count-1)*benchmarkStep})
		}
		mustBenchmark(cw.WriteChunks(metas...))
		mustBenchmark(iw.AddSeries(storage.SeriesRef(i), series.labels, metas...))
		chunkCount += len(metas)
	}
	mustBenchmark(iw.Close())
	mustBenchmark(cw.Close())
	_, err = tombstones.WriteFile(slog.Default(), dir, tombstones.NewMemTombstones())
	mustBenchmark(err)
	meta := map[string]any{"ulid": *ulid, "version": 1, "minTime": benchmarkStart, "maxTime": benchmarkStart + int64(*sampleCount-1)*benchmarkStep + 1, "stats": map[string]int{"numSeries": *seriesCount, "numSamples": *seriesCount * *sampleCount, "numChunks": chunkCount}, "compaction": map[string]any{"level": 1, "sources": []string{*ulid}}}
	data, err := json.MarshalIndent(meta, "", "  ")
	mustBenchmark(err)
	mustBenchmark(os.WriteFile(filepath.Join(dir, "meta.json"), append(data, '\n'), 0o644))
	fmt.Printf("Wrote %d series, %d chunks, %d samples to %s\n", *seriesCount, chunkCount, *seriesCount**sampleCount, dir)
}

func benchmarkHistogram(series, sample int) *histogram.Histogram {
	n := int64(sample + 1)
	h := &histogram.Histogram{Schema: 2, ZeroThreshold: 0.001, ZeroCount: uint64(n), Count: uint64(n * 12), Sum: float64(n) * 3.25,
		PositiveSpans: []histogram.Span{{Offset: -2, Length: 4}, {Offset: 3, Length: 2}}, NegativeSpans: []histogram.Span{{Offset: -1, Length: 2}},
		PositiveBuckets: []int64{n, n, 0, -n, 0, 0}, NegativeBuckets: []int64{n, n},
	}
	if series%4 == 0 {
		h.Schema = histogram.CustomBucketsSchema
		h.ZeroThreshold, h.ZeroCount = 0, 0
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 6}}
		h.NegativeSpans, h.NegativeBuckets = nil, nil
		h.CustomValues = []float64{0.01, 0.1, 0.5, 1, 2, 10}
		h.Count = uint64(n * 8)
	}
	if series%7 == 0 {
		h.CounterResetHint = histogram.GaugeType
	}
	mustBenchmark(h.Validate())
	return h
}
