// generate-sample-chunk-fixtures invokes Go's real composite iterable chunk path.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"io"
	"math"
	"os"
	"os/exec"
	"strconv"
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

type chunkReader struct{ p []point }

func (c chunkReader) ChunkOrIterable(chunks.Meta) (chunkenc.Chunk, chunkenc.Iterable, error) {
	return nil, iterable(c.p), nil
}
func (chunkReader) Close() error { return nil }

type indexReader struct {
	tsdb.IndexReader
	p []point
}

func (i indexReader) Series(_ storage.SeriesRef, b *labels.ScratchBuilder, c *[]chunks.Meta) error {
	b.Reset()
	b.Add("__name__", "composite")
	min, max := int64(0), int64(0)
	if len(i.p) > 0 {
		min, max = i.p[0].Time, i.p[len(i.p)-1].Time
	}
	*c = []chunks.Meta{{MinTime: min, MaxTime: max}}
	return nil
}

type encoded struct {
	Min      int64   `json:"min"`
	Max      int64   `json:"max"`
	Encoding uint8   `json:"encoding"`
	Hex      string  `json:"hex"`
	Decoded  []point `json:"decoded"`
}
type testCase struct {
	Name   string    `json:"name"`
	Points []point   `json:"points"`
	Chunks []encoded `json:"chunks"`
}

func run(name string, points []point) testCase {
	q := testCase{Name: name, Points: points, Chunks: []encoded{}}
	set := tsdb.NewBlockChunkSeriesSet(ulid.ULID{}, indexReader{p: points}, chunkReader{points}, tombstones.NewMemTombstones(), index.NewListPostings([]storage.SeriesRef{1}), math.MinInt64, math.MaxInt64, false)
	for set.Next() {
		it := set.At().Iterator(nil)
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
		must(it.Err())
	}
	must(set.Err())
	return q
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator HISTOGRAM_ENCODING_JSONL OUTPUT_JSONL")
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
	var mixed []point
	representatives := map[string]point{}
	for {
		var record struct {
			Case *struct {
				Name     string  `json:"name"`
				Points   []point `json:"points"`
				Encoding uint8   `json:"encoding"`
			} `json:"case"`
		}
		e = d.Decode(&record)
		if e == io.EOF {
			break
		}
		must(e)
		if record.Case == nil {
			continue
		}
		c := record.Case
		if len(c.Points) > 0 {
			if _, ok := representatives[c.Points[0].Kind]; !ok {
				representatives[c.Points[0].Kind] = c.Points[0]
			}
		}
		if c.Encoding < 5 {
			for i := range c.Points {
				c.Points[i].Start = 0
			}
		}
		must(enc.Encode(run(fmt.Sprintf("%s/%d", c.Name, c.Encoding), c.Points)))
		if len(mixed) < 2000 && len(c.Points) > 0 {
			for _, p := range c.Points {
				p.Time = int64(len(mixed)) * 10
				p.Start = 0
				if len(mixed)%17 < 6 {
					p.Start = p.Time - 5
				}
				mixed = append(mixed, p)
			}
			mixed = append(mixed, point{Time: int64(len(mixed)) * 10, Kind: "scalar", Bits: bits(1)})
		}
	}
	must(enc.Encode(run("mixed-types-and-st", mixed)))
	mixed = nil
	for i := 0; i < 60; i++ {
		var p point
		switch i % 3 {
		case 0:
			p = point{Kind: "scalar", Bits: bits(float64(i))}
		case 1:
			p = representatives["integer"]
		case 2:
			p = representatives["float"]
		}
		p.Time = int64(i) * 10
		p.Start = 0
		if i%7 > 3 {
			p.Start = p.Time - 1
		}
		mixed = append(mixed, p)
	}
	must(enc.Encode(run("all-type-transitions", mixed)))
	for _, floatingKind := range []bool{false, true} {
		for _, storeST := range []bool{false, true} {
			ps := []point{}
			for i := 0; i < 300; i++ {
				n := 2 + (i/3)%7
				offset := -3 - (i/5)%3
				h := &histogram.Histogram{Schema: int32((i / 37) % 3), Count: uint64((i + 1) * 10), Sum: float64(i), ZeroThreshold: float64((i / 31) % 2), PositiveSpans: []histogram.Span{{Offset: int32(offset), Length: uint32(n)}}}
				if (i/43)%2 == 1 {
					h.CounterResetHint = histogram.GaugeType
				}
				if i%11 == 0 {
					h.PositiveSpans = []histogram.Span{{Offset: int32(offset), Length: 1}, {Offset: 0, Length: 0}, {Offset: 0, Length: uint32(n - 1)}}
				}
				prev := int64(0)
				for j := 0; j < n; j++ {
					v := int64(i + 1)
					if (offset+j)%3 == 0 {
						v = 0
					}
					h.PositiveBuckets = append(h.PositiveBuckets, v-prev)
					prev = v
				}
				p := point{Time: int64(i) * 10, Kind: "integer", Hint: h.CounterResetHint, Schema: h.Schema, Threshold: bits(h.ZeroThreshold), Sum: bits(h.Sum), Count: h.Count, Zero: uint64(0), Positive: h.PositiveSpans, Negative: []histogram.Span{}, PB: h.PositiveBuckets, NB: []int64{}, Custom: []string{}}
				if storeST && i%201 > 127 {
					p.Start = p.Time - 5
				}
				if floatingKind {
					f := h.ToFloat(nil)
					p.Kind = "float"
					p.Count = bits(f.Count)
					p.Zero = bits(0)
					p.PB = floats(f.PositiveBuckets)
					p.NB = []string{}
				}
				ps = append(ps, p)
			}
			must(enc.Encode(run(fmt.Sprintf("layout-evolution/float=%v/st=%v", floatingKind, storeST), ps)))
		}
	}

	for _, kind := range []string{"constant", "random", "start-transitions"} {
		ps := []point{}
		state := uint64(0x12345678)
		for i := 0; i < 20000; i++ {
			state = state*6364136223846793005 + 1442695040888963407
			v := bits(1)
			st := int64(0)
			if kind == "random" {
				v = fmt.Sprintf("%016x", state)
			}
			if kind == "start-transitions" && i%201 > 127 {
				st = int64(i)*10 - 5
			}
			ps = append(ps, point{Time: int64(i) * 10, Start: st, Kind: "scalar", Bits: v})
		}
		must(enc.Encode(run(kind, ps)))
	}
	must(output.Sync())
}
