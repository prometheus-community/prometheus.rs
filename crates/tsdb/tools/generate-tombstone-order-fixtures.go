// Export actual Go tombstone decoding and block sample/chunk queries.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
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
	Value     string                     `json:"bits,omitempty"`
}

func read(it chunkenc.Iterator, typ chunkenc.ValueType) point {
	p := point{Time: it.AtT(), Start: it.AtST()}
	if typ == chunkenc.ValFloat {
		p.Kind = "scalar"
		_, v := it.At()
		p.Value = bits(v)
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

type stone struct {
	Ref       storage.SeriesRef    `json:"reference"`
	Intervals tombstones.Intervals `json:"intervals"`
}
type orderedStones []stone

func (s orderedStones) Get(ref storage.SeriesRef) (tombstones.Intervals, error) {
	for _, v := range s {
		if v.Ref == ref {
			return v.Intervals, nil
		}
	}
	return nil, nil
}
func (s orderedStones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	for _, v := range s {
		if err := f(v.Ref, v.Intervals); err != nil {
			return err
		}
	}
	return nil
}
func (s orderedStones) Total() uint64 {
	var n uint64
	for _, v := range s {
		n += uint64(len(v.Intervals))
	}
	return n
}
func (orderedStones) Close() error { return nil }

type group struct {
	Ref       uint64     `json:"ref"`
	Intervals [][2]int64 `json:"intervals"`
}
type decoded struct {
	Hex    string  `json:"hex"`
	Total  uint64  `json:"total"`
	Groups []group `json:"groups"`
}

func file(stones orderedStones) []byte {
	b, e := tombstones.Encode(stones)
	must(e)
	out := binary.BigEndian.AppendUint32(nil, tombstones.MagicTombstone)
	out = append(out, b...)
	return binary.BigEndian.AppendUint32(out, crc32.Checksum(b[1:], crc32.MakeTable(crc32.Castagnoli)))
}
func describe(raw []byte, reader tombstones.Reader) decoded {
	d := decoded{Hex: hex.EncodeToString(raw), Total: reader.Total(), Groups: []group{}}
	must(reader.Iter(func(ref storage.SeriesRef, ivs tombstones.Intervals) error {
		g := group{Ref: uint64(ref), Intervals: [][2]int64{}}
		got, e := reader.Get(ref)
		must(e)
		if !slices.Equal(got, ivs) {
			panic("Get/Iter disagree")
		}
		for _, iv := range ivs {
			g.Intervals = append(g.Intervals, [2]int64{iv.Mint, iv.Maxt})
		}
		d.Groups = append(d.Groups, g)
		return nil
	}))
	slices.SortFunc(d.Groups, func(a, b group) int {
		if a.Ref < b.Ref {
			return -1
		}
		if a.Ref > b.Ref {
			return 1
		}
		return 0
	})
	return d
}
func normCase(enc *json.Encoder, stones orderedStones) {
	raw := file(stones)
	reader, e := tombstones.Decode(raw[4 : len(raw)-4])
	must(e)
	must(enc.Encode(describe(raw, reader)))
	must(reader.Close())
}
func normalization(path string) {
	f, e := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(e)
	defer f.Close()
	enc := json.NewEncoder(f)
	values := []int64{math.MinInt64, -2, -1, 0, 1, 2, math.MaxInt64}
	pool := []tombstones.Interval{}
	for _, a := range values {
		for _, b := range values {
			pool = append(pool, tombstones.Interval{Mint: a, Maxt: b})
		}
	}
	normCase(enc, nil)
	for _, a := range pool {
		normCase(enc, orderedStones{{7, tombstones.Intervals{a}}})
	}
	for _, a := range pool {
		for _, b := range pool {
			for _, c := range pool {
				normCase(enc, orderedStones{{7, tombstones.Intervals{a, b, c}}})
			}
		}
	}
	for _, a := range pool {
		normCase(enc, orderedStones{{0, tombstones.Intervals{a}}, {math.MaxUint64, tombstones.Intervals{a}}, {0, tombstones.Intervals{{Mint: 0, Maxt: 0}}}, {7, tombstones.Intervals{{Mint: 1, Maxt: -1}}}})
	}
	must(f.Sync())
}
func input(dir string) []storage.SeriesRef {
	must(os.Mkdir(dir, 0755))
	cw, e := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(e)
	iw, e := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(e)
	must(iw.AddSymbol("__name__"))
	for codec := 1; codec <= 6; codec++ {
		must(iw.AddSymbol(fmt.Sprintf("codec_%d", codec)))
	}
	for codec := 1; codec <= 6; codec++ {
		metas := []chunks.Meta{}
		for part := 0; part < 2; part++ {
			ch, e := chunkenc.NewEmptyChunk(chunkenc.Encoding(codec))
			must(e)
			app, e := ch.Appender()
			must(e)
			start := int64(part * 30)
			for i := 0; i < 3; i++ {
				t := start + int64(i*10)
				st := start - 5
				n := uint64(i + 1)
				var next chunkenc.Chunk
				var recoded bool
				switch codec {
				case 1, 4:
					app.Append(st, t, float64(part*10+i)+0.25)
				case 2, 5:
					h := &histogram.Histogram{Schema: 0, ZeroThreshold: 0.001, ZeroCount: n, Count: 2 * n, Sum: float64(n) * 1.5, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(n)}}
					next, recoded, app, e = app.AppendHistogram(nil, st, t, h, false)
				case 3, 6:
					h := &histogram.FloatHistogram{Schema: 0, ZeroThreshold: 0.001, ZeroCount: float64(n) + 0.5, Count: float64(2*n) + 0.5, Sum: float64(n) * 1.5, PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []float64{float64(n)}}
					next, recoded, app, e = app.AppendFloatHistogram(nil, st, t, h, false)
				}
				must(e)
				if next != nil {
					if !recoded {
						panic("unexpected split")
					}
					ch = next
				}
			}
			metas = append(metas, chunks.Meta{Chunk: ch, MinTime: start, MaxTime: start + 20})
		}
		must(cw.WriteChunks(metas...))
		must(iw.AddSeries(storage.SeriesRef(codec), labels.FromStrings("__name__", fmt.Sprintf("codec_%d", codec)), metas...))
	}
	must(iw.Close())
	must(cw.Close())
	meta := []byte(`{"version":1,"ulid":"00000000000000000000000001","minTime":0,"maxTime":51,"stats":{"numSeries":6,"numChunks":12,"numSamples":36}}`)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), meta, 0644))
	ir, e := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
	must(e)
	defer ir.Close()
	k, v := index.AllPostingsKey()
	p, e := ir.Postings(context.Background(), k, v)
	must(e)
	refs := []storage.SeriesRef{}
	for p.Next() {
		refs = append(refs, p.At())
	}
	must(p.Err())
	return refs
}

type encoded struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type seriesResult struct {
	Name   string    `json:"name"`
	Points []int     `json:"points"`
	Seek   [][]*int  `json:"seek"`
	Chunks []encoded `json:"chunks"`
}
type query struct {
	Start     int64          `json:"start"`
	End       int64          `json:"end"`
	Untrimmed bool           `json:"untrimmed"`
	Targets   [][]int64      `json:"targets"`
	Series    []seriesResult `json:"series"`
}
type result struct {
	Name    string  `json:"name"`
	Stones  decoded `json:"stones"`
	Points  []point `json:"points"`
	Queries []query `json:"queries"`
}

func run(dir string, name string, stones orderedStones, enc *json.Encoder) {
	raw := file(stones)
	must(os.WriteFile(filepath.Join(dir, "tombstones"), raw, 0644))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	b, e := tsdb.OpenBlock(logger, dir, nil, tsdb.DefaultPostingsDecoderFactory)
	must(e)
	defer func() { must(b.Close()) }()
	tr, e := b.Tombstones()
	must(e)
	defer tr.Close()
	out := result{Name: name, Stones: describe(raw, tr), Points: []point{}, Queries: []query{}}
	interned := map[string]int{}
	intern := func(it chunkenc.Iterator, typ chunkenc.ValueType) int {
		p := read(it, typ)
		raw, e := json.Marshal(p)
		must(e)
		s := string(raw)
		if id, ok := interned[s]; ok {
			return id
		}
		id := len(out.Points)
		out.Points = append(out.Points, p)
		interned[s] = id
		return id
	}
	for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {-1, 51}, {1, 50}, {0, 1}, {10, 21}, {15, 35}, {30, 51}, {21, 30}} {
		for _, untrimmed := range []bool{false, true} {
			q := query{Start: bounds[0], End: bounds[1], Untrimmed: untrimmed, Targets: [][]int64{{-1, -1, 11, 0, 35, 60}, {11, 35, 5, 49, 60, -1}, {40, 0, 10, 60, 0, 50}}, Series: []seriesResult{}}
			hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: untrimmed}
			matcher := labels.MustNewMatcher(labels.MatchEqual, "", "")
			qr, e := tsdb.NewBlockQuerier(b, q.Start, q.End-1)
			must(e)
			set := qr.Select(context.Background(), true, hints, matcher)
			for set.Next() {
				s := set.At()
				sr := seriesResult{Name: s.Labels().Get("__name__"), Points: []int{}, Seek: [][]*int{}, Chunks: []encoded{}}
				it := s.Iterator(nil)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					sr.Points = append(sr.Points, intern(it, typ))
				}
				must(it.Err())
				for _, targets := range q.Targets {
					it = s.Iterator(nil)
					seeks := []*int{}
					for _, target := range targets {
						typ := it.Next()
						if typ != chunkenc.ValNone {
							typ = it.Seek(target)
						}
						if typ == chunkenc.ValNone {
							seeks = append(seeks, nil)
						} else {
							id := intern(it, typ)
							seeks = append(seeks, &id)
						}
						must(it.Err())
					}
					sr.Seek = append(sr.Seek, seeks)
				}
				q.Series = append(q.Series, sr)
			}
			must(set.Err())
			must(qr.Close())
			cr, e := tsdb.NewBlockChunkQuerier(b, q.Start, q.End-1)
			must(e)
			cs := cr.Select(context.Background(), true, hints, matcher)
			n := 0
			for cs.Next() {
				s := cs.At()
				if n >= len(q.Series) || q.Series[n].Name != s.Labels().Get("__name__") {
					panic("sample/chunk series disagree")
				}
				it := s.Iterator(nil)
				for it.Next() {
					c := it.At()
					q.Series[n].Chunks = append(q.Series[n].Chunks, encoded{c.MinTime, c.MaxTime, uint8(c.Chunk.Encoding()), hex.EncodeToString(c.Chunk.Bytes())})
				}
				must(it.Err())
				n++
			}
			must(cs.Err())
			must(cr.Close())
			if n != len(q.Series) {
				panic("chunk series count")
			}
			out.Queries = append(out.Queries, q)
		}
	}
	must(enc.Encode(out))
}
func main() {
	if len(os.Args) != 2 || runtime.Version() != "go1.26.10" {
		panic("usage: generator NEW_OUTPUT_DIRECTORY; requires Go 1.26.10")
	}
	revision, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(revision)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	normalization(filepath.Join(root, "normalization.jsonl"))
	dir := filepath.Join(root, "input")
	refs := input(dir)
	f, e := os.OpenFile(filepath.Join(root, "queries.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(e)
	defer f.Close()
	enc := json.NewEncoder(f)
	pool := tombstones.Intervals{{Mint: 0, Maxt: 0}, {Mint: 10, Maxt: 10}, {Mint: 0, Maxt: 10}, {Mint: 10, Maxt: 0}, {Mint: 20, Maxt: 0}, {Mint: 0, Maxt: -1}, {Mint: 50, Maxt: 30}, {Mint: math.MaxInt64, Maxt: math.MinInt64}, {Mint: math.MinInt64, Maxt: math.MaxInt64}}
	run(dir, "empty", nil, enc)
	n := 0
	emit := func(ivs tombstones.Intervals) {
		stones := orderedStones{}
		for _, ref := range refs {
			stones = append(stones, stone{ref, ivs})
		}
		run(dir, fmt.Sprintf("case-%d", n), stones, enc)
		n++
	}
	for _, a := range pool {
		for _, b := range pool {
			for _, c := range pool {
				emit(tombstones.Intervals{a, b, c})
			}
		}
	}
	seed := uint64(918273)
	values := []int64{math.MinInt64, -1, 0, 1, 9, 10, 11, 19, 20, 21, 29, 30, 31, 39, 40, 41, 49, 50, 51, math.MaxInt64}
	next := func() int64 {
		seed ^= seed << 13
		seed ^= seed >> 7
		seed ^= seed << 17
		return values[seed%uint64(len(values))]
	}
	for i := 0; i < 128; i++ {
		ivs := tombstones.Intervals{}
		for j := 0; j < 12; j++ {
			ivs = append(ivs, tombstones.Interval{Mint: next(), Maxt: next()})
		}
		emit(ivs)
	}
	must(f.Sync())
	must(os.Remove(filepath.Join(dir, "tombstones")))
	fmt.Fprintln(os.Stderr, "complete", n+1, "block cases")
}
