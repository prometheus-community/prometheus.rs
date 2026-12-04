// generate-wal-record-fixtures emits WAL payloads with Go-decoded exact-bit oracles.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
// go run /path/to/prometheus.rs/crates/tsdb/tools/generate-wal-record-fixtures.go > wal-records.json.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/encoding"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

type object = map[string]any
type fixture struct {
	Name          string `json:"name"`
	Hex           string `json:"hex"`
	Expected      any    `json:"expected"`
	ValidPrefixes []int  `json:"valid_prefixes"`
}

func validPrefix(b []byte) (valid bool) {
	defer func() {
		if recover() != nil {
			valid = false
		}
	}()
	oracle(b)
	return true
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func pairs(ls labels.Labels) [][2]string {
	out := make([][2]string, 0, ls.Len())
	ls.Range(func(l labels.Label) { out = append(out, [2]string{l.Name, l.Value}) })
	return out
}
func floats(v []float64) []string {
	out := make([]string, 0, len(v))
	for _, x := range v {
		out = append(out, bits(x))
	}
	return out
}
func spans(v []histogram.Span) []object {
	out := make([]object, 0, len(v))
	for _, s := range v {
		out = append(out, object{"offset": s.Offset, "length": s.Length})
	}
	return out
}
func ints(v []int64) []int64 { out := make([]int64, len(v)); copy(out, v); return out }
func hist(h *histogram.Histogram) object {
	return object{"hint": h.CounterResetHint, "schema": h.Schema, "zero_threshold": bits(h.ZeroThreshold), "zero_count": h.ZeroCount, "count": h.Count, "sum": bits(h.Sum), "positive_spans": spans(h.PositiveSpans), "negative_spans": spans(h.NegativeSpans), "positive_buckets": ints(h.PositiveBuckets), "negative_buckets": ints(h.NegativeBuckets), "custom_values": floats(h.CustomValues)}
}
func fhist(h *histogram.FloatHistogram) object {
	return object{"hint": h.CounterResetHint, "schema": h.Schema, "zero_threshold": bits(h.ZeroThreshold), "zero_count": bits(h.ZeroCount), "count": bits(h.Count), "sum": bits(h.Sum), "positive_spans": spans(h.PositiveSpans), "negative_spans": spans(h.NegativeSpans), "positive_buckets": floats(h.PositiveBuckets), "negative_buckets": floats(h.NegativeBuckets), "custom_values": floats(h.CustomValues)}
}
func sample(ref uint64, t, st int64, typ string, value any) object {
	return object{"reference": ref, "timestamp": t, "start": st, "type": typ, "value": value}
}
func oracle(b []byte) any {
	d := record.NewDecoder(nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	items := []object{}
	variant := ""
	switch d.Type(b) {
	case record.Series:
		variant = "series"
		v, e := d.Series(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, object{"reference": uint64(s.Ref), "labels": pairs(s.Labels)})
		}
	case record.Samples, record.SamplesV2:
		variant = "samples"
		v, e := d.Samples(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, sample(uint64(s.Ref), s.T, s.ST, "float", bits(s.V)))
		}
	case record.HistogramSamples, record.CustomBucketsHistogramSamples, record.HistogramSamplesV2:
		variant = "samples"
		v, e := d.HistogramSamples(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, sample(uint64(s.Ref), s.T, s.ST, "histogram", hist(s.H)))
		}
	case record.FloatHistogramSamples, record.CustomBucketsFloatHistogramSamples, record.FloatHistogramSamplesV2:
		variant = "samples"
		v, e := d.FloatHistogramSamples(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, sample(uint64(s.Ref), s.T, s.ST, "float_histogram", fhist(s.FH)))
		}
	case record.Tombstones:
		variant = "tombstones"
		v, e := d.Tombstones(b, nil)
		must(e)
		for _, s := range v {
			for _, iv := range s.Intervals {
				items = append(items, object{"reference": uint64(s.Ref), "min_time": iv.Mint, "max_time": iv.Maxt})
			}
		}
	case record.Exemplars:
		variant = "exemplars"
		v, e := d.Exemplars(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, object{"reference": uint64(s.Ref), "timestamp": s.T, "value": bits(s.V), "labels": pairs(s.Labels)})
		}
	case record.MmapMarkers:
		variant = "mmap_markers"
		v, e := d.MmapMarkers(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, object{"reference": uint64(s.Ref), "chunk_reference": uint64(s.MmapRef)})
		}
	case record.Metadata:
		variant = "metadata"
		v, e := d.Metadata(b, nil)
		must(e)
		for _, s := range v {
			items = append(items, object{"reference": uint64(s.Ref), "metric_type": s.Type, "unit": s.Unit, "help": s.Help})
		}
	case record.MinValidTime:
		v, e := d.MinValidTime(b)
		must(e)
		return object{"variant": "min_valid_time", "time": v}
	default:
		return object{"variant": "unknown", "kind": b[0]}
	}
	return object{"variant": variant, "items": items}
}
func main() {
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	var fixtures []fixture
	add := func(name string, b []byte) {
		prefixes := []int{}
		for end := 1; end < len(b); end++ {
			if validPrefix(b[:end]) {
				prefixes = append(prefixes, end)
			}
		}
		fixtures = append(fixtures, fixture{name, hex.EncodeToString(b), oracle(b), prefixes})
	}
	e := record.Encoder{}
	add("series_unicode_and_empty", e.Series([]record.RefSeries{{Ref: math.MaxUint64, Labels: labels.FromStrings("__name__", "temperature", "地域", "東京", "empty", "")}, {Ref: 0, Labels: labels.EmptyLabels()}}, nil))
	add("tombstones_extremes", e.Tombstones([]tombstones.Stone{{Ref: math.MaxUint64, Intervals: tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MaxInt64}, {Mint: -5, Maxt: -1}}}, {Ref: 0, Intervals: tombstones.Intervals{{Mint: 1, Maxt: 1}}}}, nil))
	add("exemplars_negative_deltas", e.Exemplars([]record.RefExemplar{{Ref: 100, T: 100, V: math.Float64frombits(0x8000000000000000), Labels: labels.FromStrings("trace_id", "abc")}, {Ref: 0, T: -100, V: math.Float64frombits(0x7ff8000000001234), Labels: labels.FromStrings("地域", "東京")}, {Ref: math.MaxUint64, T: math.MinInt64, V: math.Inf(1), Labels: labels.EmptyLabels()}}, nil))
	add("mmap_markers_extremes", e.MmapMarkers([]record.RefMmapMarker{{Ref: 1, MmapRef: chunks.ChunkDiskMapperRef(0x100000008)}, {Ref: math.MaxUint64, MmapRef: chunks.ChunkDiskMapperRef(math.MaxUint64)}}, nil))
	add("metadata_unicode_and_unknown_type", e.Metadata([]record.RefMetadata{{Ref: math.MaxUint64, Type: 255, Unit: "秒", Help: "temperature\n東京"}, {Ref: 0, Type: 1}}, nil))
	b := encoding.Encbuf{}
	b.PutByte(byte(record.Metadata))
	b.PutUvarint64(5)
	b.PutByte(2)
	b.PutUvarint(5)
	for _, p := range [][2]string{{"UNIT", "s"}, {"FUTURE", "ignored"}, {"HELP", "first"}, {"HELP", ""}, {"HELP", "last"}} {
		b.PutUvarintStr(p[0])
		b.PutUvarintStr(p[1])
	}
	add("metadata_unknown_duplicate_empty_fields", b.Get())
	for _, t := range []int64{math.MinInt64, -1, 0, math.MaxInt64} {
		add(fmt.Sprintf("min_valid_time_%d", t), e.MinValidTime(t, nil))
	}
	values := []uint64{0x8000000000000000, 0x7ff0000000000002, 0x7ff8000000001234, 1, 0x7ff0000000000000, 0xfff0000000000000}
	refs := []chunks.HeadSeriesRef{math.MaxUint64, 0, 100, 1, math.MaxInt64, math.MaxUint64}
	times := []int64{math.MinInt64, math.MaxInt64, -1, 0, 1, math.MinInt64}
	starts := []int64{math.MinInt64, math.MinInt64, 0, math.MaxInt64, -1, -1}
	var samples []record.RefSample
	for i, v := range values {
		samples = append(samples, record.RefSample{Ref: refs[i], T: times[i], ST: starts[i], V: math.Float64frombits(v)})
	}
	add("samples_v1_extremes", e.Samples(samples, nil))
	e.EnableSTStorage = true
	add("samples_v2_all_st_markers_and_wrapping", e.Samples(samples, nil))
	h := &histogram.Histogram{Schema: 2, CounterResetHint: histogram.CounterReset, ZeroThreshold: math.Float64frombits(1), ZeroCount: math.MaxUint64, Count: math.MaxUint64, Sum: math.Float64frombits(0x7ff8000000001234), PositiveSpans: []histogram.Span{{Offset: -20, Length: 2}, {Offset: 0, Length: 0}}, NegativeSpans: []histogram.Span{{Offset: 3, Length: 2}}, PositiveBuckets: []int64{math.MinInt64, math.MaxInt64}, NegativeBuckets: []int64{7, -5}}
	custom := &histogram.Histogram{Schema: -53, CounterResetHint: histogram.GaugeType, Count: 3, Sum: 4.5, PositiveSpans: []histogram.Span{{Offset: 0, Length: 3}}, PositiveBuckets: []int64{1, 0, 0}, CustomValues: []float64{-2.5, 0.001, math.Float64frombits(0x8000000000000000)}}
	fh := &histogram.FloatHistogram{Schema: -4, CounterResetHint: histogram.NotCounterReset, ZeroThreshold: 0.125, ZeroCount: 0.5, Count: 9.5, Sum: math.Float64frombits(0x7ff0000000000002), PositiveSpans: []histogram.Span{{Offset: -2, Length: 3}}, NegativeSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []float64{math.Float64frombits(0x8000000000000000), math.Float64frombits(1), 2.5}, NegativeBuckets: []float64{math.Float64frombits(0x7ff8000000001234)}}
	fcustom := &histogram.FloatHistogram{Schema: -53, CounterResetHint: histogram.GaugeType, Count: 1.5, Sum: 2.5, PositiveSpans: []histogram.Span{{Offset: 0, Length: 2}}, PositiveBuckets: []float64{0.5, 1}, CustomValues: []float64{-2.5, 0.001}}
	for _, v2 := range []bool{false, true} {
		e.EnableSTStorage = v2
		suffix := "v1"
		if v2 {
			suffix = "v2"
		}
		var hs []record.RefHistogramSample
		var fs []record.RefFloatHistogramSample
		for i := range refs {
			hi := h.Copy()
			hi.CounterResetHint = histogram.CounterResetHint(i % 4)
			fi := fh.Copy()
			fi.CounterResetHint = histogram.CounterResetHint(i % 4)
			hs = append(hs, record.RefHistogramSample{Ref: refs[i], T: times[i], ST: starts[i], H: hi})
			fs = append(fs, record.RefFloatHistogramSample{Ref: refs[i], T: times[i], ST: starts[i], FH: fi})
		}
		r, rest := e.HistogramSamples(hs, nil)
		if len(rest) != 0 {
			panic("unexpected custom histograms")
		}
		add("histogram_"+suffix+"_extremes", r)
		rf, restf := e.FloatHistogramSamples(fs, nil)
		if len(restf) != 0 {
			panic("unexpected custom float histograms")
		}
		add("float_histogram_"+suffix+"_extremes", rf)
		add("custom_histogram_"+suffix, e.CustomBucketsHistogramSamples([]record.RefHistogramSample{{Ref: 5, T: -2, ST: -3, H: custom}}, nil))
		add("custom_float_histogram_"+suffix, e.CustomBucketsFloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 5, T: -2, ST: -3, FH: fcustom}}, nil))
		if v2 {
			mixed, _ := e.HistogramSamples([]record.RefHistogramSample{{Ref: 100, T: 100, ST: 10, H: custom}, {Ref: 1, T: -1, ST: 0, H: h}}, nil)
			add("mixed_histogram_v2", mixed)
			mixedf, _ := e.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 100, T: 100, ST: 10, FH: fcustom}, {Ref: 1, T: -1, ST: 0, FH: fh}}, nil)
			add("mixed_float_histogram_v2", mixedf)
		}
	}
	for kind := byte(1); kind <= 13; kind++ {
		add(fmt.Sprintf("empty_type_%d", kind), []byte{kind})
	}
	add("unknown_type", []byte{255, 1, 2, 3})
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	must(enc.Encode(fixtures))
}
