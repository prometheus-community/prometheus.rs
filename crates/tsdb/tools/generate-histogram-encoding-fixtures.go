// generate-histogram-encoding-fixtures exports append-only native histogram payloads.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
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
	if typ == chunkenc.ValHistogram {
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
func appendPoint(app chunkenc.Appender, p point) (chunkenc.Appender, error) {
	if p.Kind == "integer" {
		_, _, next, err := app.AppendHistogram(nil, p.Start, p.Time, &histogram.Histogram{
			CounterResetHint: p.Hint, Schema: p.Schema, ZeroThreshold: number(p.Threshold), Sum: number(p.Sum),
			Count: typed[uint64](p.Count), ZeroCount: typed[uint64](p.Zero), PositiveSpans: p.Positive, NegativeSpans: p.Negative,
			PositiveBuckets: typed[[]int64](p.PB), NegativeBuckets: typed[[]int64](p.NB), CustomValues: numbers(p.Custom),
		}, true)
		return next, err
	}
	_, _, next, err := app.AppendFloatHistogram(nil, p.Start, p.Time, &histogram.FloatHistogram{
		CounterResetHint: p.Hint, Schema: p.Schema, ZeroThreshold: number(p.Threshold), Sum: number(p.Sum),
		Count: number(typed[string](p.Count)), ZeroCount: number(typed[string](p.Zero)), PositiveSpans: p.Positive, NegativeSpans: p.Negative,
		PositiveBuckets: numbers(typed[[]string](p.PB)), NegativeBuckets: numbers(typed[[]string](p.NB)), CustomValues: numbers(p.Custom),
	}, true)
	return next, err
}

type snapshot struct {
	Count int    `json:"count"`
	Hex   string `json:"hex"`
}
type testcase struct {
	Name       string     `json:"name"`
	Encoding   uint8      `json:"encoding"`
	Points     []point    `json:"points"`
	Snapshots  []snapshot `json:"snapshots"`
	Decoded    []point    `json:"decoded"`
	ErrorIndex int        `json:"error_index,omitempty"`
	Error      string     `json:"error,omitempty"`
}
type capacityCase struct {
	Encoding uint8  `json:"encoding"`
	Count    int    `json:"count"`
	Hex      string `json:"hex"`
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-histogram-encoding-fixtures.go REPLAY_EXPECTED_JSON OUTPUT_JSON")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Go revision")
	}
	data, e := os.ReadFile(os.Args[1])
	must(e)
	var input []struct {
		ST     bool  `json:"st"`
		Range  int64 `json:"range"`
		Series []struct {
			Name   string  `json:"name"`
			Points []point `json:"points"`
			Chunks []struct {
				Min int64 `json:"min"`
				Max int64 `json:"max"`
			} `json:"chunks"`
		} `json:"series"`
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	must(decoder.Decode(&input))
	cases := []testcase{}
	for _, config := range input {
		for _, series := range config.Series {
			enc := uint8(2)
			if series.Points[0].Kind == "float" {
				enc = 3
			}
			if config.ST {
				enc += 3
			}
			for index, c := range series.Chunks {
				points := []point{}
				for _, p := range series.Points {
					if p.Time >= c.Min && p.Time <= c.Max {
						points = append(points, p)
					}
				}
				for _, mode := range []string{"full", "trim", "deleted"} {
					selected := []point{}
					for i, p := range points {
						if mode == "trim" && (i == 0 || i == len(points)-1) {
							continue
						}
						if mode == "deleted" && i%3 == 1 {
							continue
						}
						selected = append(selected, p)
					}
					cases = append(cases, testcase{Name: fmt.Sprintf("replay/%d/%s/%d/%s", config.Range, series.Name, index, mode), Encoding: enc, Points: selected})
				}
			}
			cases = append(cases, testcase{Name: fmt.Sprintf("across-chunks/%d/%s", config.Range, series.Name), Encoding: enc, Points: series.Points})
		}
	}
	for _, enc := range []uint8{2, 3, 5, 6} {
		base := point{Time: -10, Start: -20, Kind: "integer", Hint: histogram.UnknownCounterReset, Schema: 1, Threshold: bits(0), Sum: bits(0), Count: uint64(3), Zero: uint64(0), Positive: []histogram.Span{{Offset: 0, Length: 3}}, Negative: []histogram.Span{}, PB: []int64{1, -1, 1}, NB: []int64{}, Custom: []string{}}
		add := func(name string, ps []point) {
			if enc == 3 || enc == 6 {
				out := []point{}
				for _, p := range ps {
					p.Kind = "float"
					p.Count = bits(float64(typed[uint64](p.Count)))
					p.Zero = bits(float64(typed[uint64](p.Zero)))
					convert := func(v any) []string {
						var total int64
						out := []string{}
						for _, n := range typed[[]int64](v) {
							total += n
							out = append(out, bits(float64(total)))
						}
						return out
					}
					p.PB = convert(p.PB)
					p.NB = convert(p.NB)
					out = append(out, p)
				}
				ps = out
			}
			cases = append(cases, testcase{Name: name, Encoding: enc, Points: ps})
		}
		for _, hint := range []histogram.CounterResetHint{histogram.UnknownCounterReset, histogram.CounterReset, histogram.NotCounterReset, histogram.GaugeType} {
			a := base
			a.Hint = hint
			b := a
			b.Time = 0
			b.Hint = histogram.NotCounterReset
			if hint == histogram.GaugeType {
				b.Hint = hint
			}
			add(fmt.Sprintf("first-hint-%d", hint), []point{a, b})
		}
		a := base
		b := a
		b.Time = 0
		b.Positive = []histogram.Span{{Offset: 0, Length: 1}, {Offset: 1, Length: 1}}
		b.PB = []int64{1, 0}
		add("counter-backward-empty-bucket", []point{a, b})
		a.Hint = histogram.GaugeType
		b.Hint = a.Hint
		add("gauge-backward-rejected", []point{a, b})
		a = base
		b = base
		b.Time = 0
		b.Positive = []histogram.Span{{Offset: 0, Length: 1}, {Offset: 0, Length: 0}, {Offset: 0, Length: 2}}
		add("equivalent-spans", []point{a, b})
		b = base
		b.Time = 0
		b.Sum = "7ff0000000000002"
		b.Schema = -999
		b.Positive = nil
		b.PB = nil
		add("stale-fields-ignored", []point{a, b, b})
		add("stale-first", []point{b, b})
		c := base
		c.Time = 1
		add("stale-then-live-rejected", []point{a, b, c})
		for _, schema := range []int32{-9, -4, 0, 8, 9, 20, 52, -53} {
			a = base
			a.Schema = schema
			if schema == -53 {
				a.Custom = []string{bits(-1), bits(0), bits(0.001), bits(33554.430), bits(33554.431), bits(math.Inf(1))}
			}
			b = a
			b.Time = 0
			add(fmt.Sprintf("schema-%d", schema), []point{a, b})
		}
		for _, threshold := range []float64{math.Copysign(0, -1), math.Ldexp(1, -244), math.Ldexp(1, -243), math.Ldexp(1, -128), math.Ldexp(1, 10), math.Ldexp(1, 11), 0.1, math.Inf(1)} {
			a = base
			a.Threshold = bits(threshold)
			b = a
			b.Time = 0
			add("threshold-"+bits(threshold), []point{a, b})
		}
	}
	for i := range cases {
		c := &cases[i]
		chunk, e := chunkenc.NewEmptyChunk(chunkenc.Encoding(c.Encoding))
		must(e)
		app, e := chunk.Appender()
		must(e)
		c.Snapshots = []snapshot{{0, hex.EncodeToString(chunk.Bytes())}}
		c.Decoded = []point{}
		for j, p := range c.Points {
			next, e := appendPoint(app, p)
			if e != nil {
				c.ErrorIndex = j + 1
				c.Error = e.Error()
				break
			}
			app = next
			n := j + 1
			if n <= 3 || n == 127 || n == 128 || n == 129 || n%37 == 0 || n == len(c.Points) {
				c.Snapshots = append(c.Snapshots, snapshot{n, hex.EncodeToString(chunk.Bytes())})
			}
		}
		if c.ErrorIndex == 0 {
			it := chunk.Iterator(nil)
			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				c.Decoded = append(c.Decoded, read(it, typ))
			}
			must(it.Err())
		}
	}
	capacity := []capacityCase{}
	for _, enc := range []uint8{2, 3, 5, 6} {
		limit := 65535
		if enc >= 5 {
			limit = 16383
		}
		c, e := chunkenc.NewEmptyChunk(chunkenc.Encoding(enc))
		must(e)
		app, e := c.Appender()
		must(e)
		for i := 0; i < limit; i++ {
			if enc == 2 || enc == 5 {
				_, _, app, e = app.AppendHistogram(nil, 0, int64(i), &histogram.Histogram{}, true)
			} else {
				_, _, app, e = app.AppendFloatHistogram(nil, 0, int64(i), &histogram.FloatHistogram{}, true)
			}
			must(e)
		}
		capacity = append(capacity, capacityCase{enc, limit, hex.EncodeToString(c.Bytes())})
		func() {
			defer func() {
				if recover() == nil {
					panic("Go accepted capacity overflow")
				}
			}()
			if enc == 2 || enc == 5 {
				_, _, _, _ = app.AppendHistogram(nil, 0, int64(limit), &histogram.Histogram{}, true)
			} else {
				_, _, _, _ = app.AppendFloatHistogram(nil, 0, int64(limit), &histogram.FloatHistogram{}, true)
			}
		}()
	}
	out, err := os.Create(os.Args[2])
	must(err)
	encoder := json.NewEncoder(out)
	for _, c := range cases {
		must(encoder.Encode(struct {
			Case testcase `json:"case"`
		}{c}))
	}
	for _, c := range capacity {
		must(encoder.Encode(struct {
			Capacity capacityCase `json:"capacity"`
		}{c}))
	}
	must(out.Close())
}
