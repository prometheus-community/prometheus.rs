// generate-series-chunk-fixtures invokes Go's real storage series encoder.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"strconv"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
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
	Bits      string                     `json:"bits,omitempty"`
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
}

func read(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	p := point{Time: it.AtT(), Start: it.AtST()}
	if typ == chunkenc.ValFloat {
		p.Kind = "scalar"
		_, v := it.At()
		p.Bits = bits(v)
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

type chunk struct {
	Min   int64 `json:"min"`
	Max   int64 `json:"max"`
	Bytes int   `json:"bytes"`
	Count int   `json:"count"`
}

func typed[T any](value any) T {
	b, e := json.Marshal(value)
	must(e)
	var result T
	must(json.Unmarshal(b, &result))
	return result
}
func number(value string) float64 {
	b, e := strconv.ParseUint(value, 16, 64)
	must(e)
	return math.Float64frombits(b)
}
func numbers(values []string) []float64 {
	out := []float64{}
	for _, v := range values {
		out = append(out, number(v))
	}
	return out
}
func integer(p point) *histogram.Histogram {
	return &histogram.Histogram{CounterResetHint: p.Hint, Schema: p.Schema, ZeroThreshold: number(p.Threshold), Sum: number(p.Sum), Count: typed[uint64](p.Count), ZeroCount: typed[uint64](p.Zero), PositiveSpans: p.Positive, NegativeSpans: p.Negative, PositiveBuckets: typed[[]int64](p.PB), NegativeBuckets: typed[[]int64](p.NB), CustomValues: numbers(p.Custom)}
}
func floating(p point) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{CounterResetHint: p.Hint, Schema: p.Schema, ZeroThreshold: number(p.Threshold), Sum: number(p.Sum), Count: number(typed[string](p.Count)), ZeroCount: number(typed[string](p.Zero)), PositiveSpans: p.Positive, NegativeSpans: p.Negative, PositiveBuckets: numbers(typed[[]string](p.PB)), NegativeBuckets: numbers(typed[[]string](p.NB)), CustomValues: numbers(p.Custom)}
}

type iterable []point

func (p iterable) Labels() labels.Labels { return labels.EmptyLabels() }

func (p iterable) Iterator(chunkenc.Iterator) chunkenc.Iterator { return &iterator{p: p, i: -1} }

type iterator struct {
	p []point
	i int
}

func (i *iterator) Next() chunkenc.ValueType {
	i.i++
	if i.i >= len(i.p) {
		return chunkenc.ValNone
	}
	switch i.p[i.i].Kind {
	case "scalar":
		return chunkenc.ValFloat
	case "integer":
		return chunkenc.ValHistogram
	default:
		return chunkenc.ValFloatHistogram
	}
}
func (i *iterator) Seek(t int64) chunkenc.ValueType {
	for v := i.Next(); v != chunkenc.ValNone; v = i.Next() {
		if i.AtT() >= t {
			return v
		}
	}
	return chunkenc.ValNone
}
func (i *iterator) At() (int64, float64) { return i.AtT(), number(i.p[i.i].Bits) }
func (i *iterator) AtT() int64           { return i.p[i.i].Time }
func (i *iterator) AtST() int64          { return i.p[i.i].Start }
func (i *iterator) AtHistogram(*histogram.Histogram) (int64, *histogram.Histogram) {
	return i.AtT(), integer(i.p[i.i])
}
func (i *iterator) AtFloatHistogram(*histogram.FloatHistogram) (int64, *histogram.FloatHistogram) {
	return i.AtT(), floating(i.p[i.i])
}
func (*iterator) Err() error { return nil }

type encoded struct {
	Min      int64   `json:"min"`
	Max      int64   `json:"max"`
	Encoding uint8   `json:"encoding"`
	Hex      string  `json:"hex"`
	Decoded  []point `json:"decoded"`
}
type testCase struct {
	Name          string    `json:"name"`
	Points        []point   `json:"points"`
	FloatEncoding uint8     `json:"float_encoding"`
	Fail          bool      `json:"fail"`
	Error         string    `json:"error,omitempty"`
	Chunks        []encoded `json:"chunks"`
}

type failingSeries struct{ iterable }

func (p failingSeries) Iterator(chunkenc.Iterator) chunkenc.Iterator {
	return failingIterator{p.iterable.Iterator(nil)}
}

type failingIterator struct{ chunkenc.Iterator }

func (failingIterator) Err() error { return errors.New("synthetic input failure") }

func run(name string, points []point, encoding chunkenc.Encoding, fail bool) testCase {
	q := testCase{Name: name, Points: points, FloatEncoding: uint8(encoding), Fail: fail, Chunks: []encoded{}}
	var series storage.Series = iterable(points)
	if fail {
		series = failingSeries{iterable(points)}
	}
	it := storage.NewSeriesToChunkEncoderWithFloatEncoding(series, encoding).Iterator(nil)
	for it.Next() {
		m := it.At()
		out := encoded{Min: m.MinTime, Max: m.MaxTime, Encoding: uint8(m.Chunk.Encoding()), Hex: hex.EncodeToString(m.Chunk.Bytes()), Decoded: []point{}}
		d := m.Chunk.Iterator(nil)
		for v := d.Next(); v != chunkenc.ValNone; v = d.Next() {
			out.Decoded = append(out.Decoded, read(d, v))
		}
		must(d.Err())
		q.Chunks = append(q.Chunks, out)
	}
	if err := it.Err(); err != nil {
		q.Error = err.Error()
	}
	return q
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator SAMPLE_CHUNKS_JSONL OUTPUT_JSONL")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if string(rev) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f\n" {
		panic("unexpected Go revision")
	}
	input, e := os.Open(os.Args[1])
	must(e)
	defer input.Close()
	d := json.NewDecoder(input)
	d.UseNumber()
	output, e := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(e)
	defer output.Close()
	enc := json.NewEncoder(output)
	emit := func(name string, points []point, fail bool) {
		for _, encoding := range []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2} {
			must(enc.Encode(run(name, points, encoding, fail)))
		}
	}
	representatives := map[string]point{}
	for {
		var c testCase
		e = d.Decode(&c)
		if e == io.EOF {
			break
		}
		must(e)
		emit(c.Name, c.Points, false)
		for _, p := range c.Points {
			if _, ok := representatives[p.Kind]; !ok {
				representatives[p.Kind] = p
			}
		}
	}
	for _, kind := range []string{"scalar", "integer", "float"} {
		for _, length := range []int{0, 1, 119, 120, 121, 239, 240, 241, 1000} {
			for _, mode := range []string{"classic", "known", "alternating", "at-cut", "before-cut", "after-cut"} {
				ps := []point{}
				for i := 0; i < length; i++ {
					p := representatives[kind]
					p.Time = int64(i)*10 + 10
					p.Start = 0
					if mode == "known" || (mode == "alternating" && i%2 == 0) || (mode == "at-cut" && i >= 120) || (mode == "before-cut" && i >= 119) || (mode == "after-cut" && i >= 121) {
						p.Start = p.Time - 1
					}
					ps = append(ps, p)
				}
				emit(fmt.Sprintf("boundary/%s/%d/%s", kind, length, mode), ps, false)
				if length == 1000 {
					emit(fmt.Sprintf("late-error/%s/%s", kind, mode), ps, true)
				}
			}
		}
	}
	// Layout recoding must preserve the current sample count; appender splits reset it.
	for _, kind := range []string{"integer", "float"} {
		for _, gauge := range []bool{false, true} {
			for _, st := range []bool{false, true} {
				ps := []point{}
				for i := 0; i < 500; i++ {
					count := int64(i + 1)
					hint := histogram.UnknownCounterReset
					width := 2
					if gauge {
						hint = histogram.GaugeType
						width += (i / 17) % 8
					} else {
						count = int64(i%185 + 1)
					}
					h := &histogram.Histogram{CounterResetHint: hint, Schema: 1, Count: uint64(count) * uint64(width), Sum: float64(count), PositiveSpans: []histogram.Span{{Offset: -3, Length: uint32(width)}}, PositiveBuckets: make([]int64, width)}
					h.PositiveBuckets[0] = count
					p := point{Time: int64(i)*10 + 10, Kind: kind, Hint: hint, Schema: h.Schema, Threshold: bits(0), Sum: bits(h.Sum), Count: h.Count, Zero: uint64(0), Positive: h.PositiveSpans, Negative: []histogram.Span{}, PB: h.PositiveBuckets, NB: []int64{}, Custom: []string{}}
					if st {
						p.Start = p.Time - 1
					}
					if kind == "float" {
						f := h.ToFloat(nil)
						p.Count = bits(f.Count)
						p.Zero = bits(0)
						p.PB = floats(f.PositiveBuckets)
						p.NB = []string{}
					}
					ps = append(ps, p)
				}
				emit(fmt.Sprintf("count-after-recoding/%s/gauge=%v/st=%v", kind, gauge, st), ps, false)
			}
		}
	}
	must(output.Sync())
}
