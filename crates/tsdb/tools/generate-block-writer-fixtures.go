// generate-block-writer-fixtures writes a block with Prometheus's own writers
// for comparison with the Rust BlockWriter, and dumps blocks with Go's reader.
//
// Run from an export of Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f:
//
//	go run /path/to/prometheus.rs/crates/tsdb/tools/generate-block-writer-fixtures.go generate OUTPUT_DIRECTORY
//	go run /path/to/prometheus.rs/crates/tsdb/tools/generate-block-writer-fixtures.go dump BLOCK_DIRECTORY > go-dump.txt
//
// generate writes OUTPUT_DIRECTORY/input.json and OUTPUT_DIRECTORY/<ULID>/,
// mirroring LeveledCompactor.write: chunks.Writer with a small segment size,
// index.Writer with every symbol plus the empty one, tombstones and meta.json
// marshaled from tsdb.BlockMeta exactly as writeMetaFile does.
//
// dump opens a block with tsdb.OpenBlock and prints its metadata, tombstones,
// every series with its chunks and decoded samples, and the number of samples
// a querier returns after tombstones, in the text format of the Rust test.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"

	"github.com/oklog/ulid/v2"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

const pinnedCommit = "bd517f6636ce1b6263dada9dfecb3fe92c84d96f"

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func checkCommit() {
	if b, err := os.ReadFile(".prometheus-commit"); err == nil {
		if strings.TrimSpace(string(b)) != pinnedCommit {
			panic("run from an export of the pinned Prometheus commit")
		}
		return
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	check(err)
	if strings.TrimSpace(string(head)) != pinnedCommit {
		panic("run from the pinned Prometheus commit")
	}
}

type inputChunk struct {
	MinTime  int64  `json:"minTime"`
	MaxTime  int64  `json:"maxTime"`
	Encoding int    `json:"encoding"`
	Data     string `json:"data"`
}

type inputSeries struct {
	Labels [][2]string  `json:"labels"`
	Chunks []inputChunk `json:"chunks"`
}

type inputTombstone struct {
	Series  int   `json:"series"`
	MinTime int64 `json:"minTime"`
	MaxTime int64 `json:"maxTime"`
}

type input struct {
	ULID         string                   `json:"ulid"`
	MinTime      int64                    `json:"minTime"`
	MaxTime      int64                    `json:"maxTime"`
	SegmentSize  int64                    `json:"segmentSize"`
	ExtraSymbols []string                 `json:"extraSymbols"`
	Series       []inputSeries            `json:"series"`
	Tombstones   []inputTombstone         `json:"tombstones"`
	Compaction   tsdb.BlockMetaCompaction `json:"compaction"`
}

// sortedTombstones iterates in reference order; MemTombstones iterates a Go
// map, so its file layout is random when several series have tombstones.
type sortedTombstones struct{ *tombstones.MemTombstones }

func (t sortedTombstones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	var refs []storage.SeriesRef
	check(t.MemTombstones.Iter(func(ref storage.SeriesRef, _ tombstones.Intervals) error {
		refs = append(refs, ref)
		return nil
	}))
	slices.Sort(refs)
	for _, ref := range refs {
		ivs, err := t.Get(ref)
		check(err)
		if err := f(ref, ivs); err != nil {
			return err
		}
	}
	return nil
}

// rng is a deterministic linear congruential generator.
type rng uint64

func (r *rng) next() uint64 {
	*r = *r*6364136223846793005 + 1442695040888963407
	return uint64(*r >> 11)
}

func (r *rng) intn(n int) int { return int(r.next() % uint64(n)) }

func floatValue(r *rng, i int) float64 {
	special := []uint64{0x8000000000000000, 0x7ff8000000001234, 0x7ff0000000000002, 0x7ff0000000000000, 0xfff0000000000000, 1}
	if r.intn(7) == 0 {
		return math.Float64frombits(special[r.intn(len(special))])
	}
	return float64(i)*1.5 + float64(r.intn(1000))/7
}

func intHistogram(i int, custom bool) *histogram.Histogram {
	h := &histogram.Histogram{
		Schema:          1,
		ZeroThreshold:   0.001,
		ZeroCount:       uint64(i),
		Count:           uint64(3*i + 3),
		Sum:             float64(i) * 2.5,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets: []int64{int64(i + 1), 1},
	}
	if custom {
		h.Schema = histogram.CustomBucketsSchema
		h.ZeroThreshold = 0
		h.Count = uint64(2*i + 3)
		h.ZeroCount = 0
		h.CustomValues = []float64{1, 2.5}
	}
	return h
}

func floatHistogram(i int) *histogram.FloatHistogram {
	return &histogram.FloatHistogram{
		Schema:          -2,
		ZeroThreshold:   0.5,
		ZeroCount:       float64(i) + 0.25,
		Count:           float64(3*i) + 4.25,
		Sum:             float64(i) * -1.25,
		PositiveSpans:   []histogram.Span{{Offset: -1, Length: 1}, {Offset: 2, Length: 1}},
		PositiveBuckets: []float64{float64(i) + 1.5, float64(i) + 2.5},
		NegativeSpans:   []histogram.Span{{Offset: 0, Length: 1}},
		NegativeBuckets: []float64{0.5},
	}
}

func encodeChunk(r *rng, enc chunkenc.Encoding, start int64, n int, withST bool) (chunks.Meta, inputChunk) {
	c, err := chunkenc.NewEmptyChunk(enc)
	check(err)
	app, err := c.Appender()
	check(err)
	t := start
	for i := range n {
		st := int64(0)
		if withST {
			st = start - 1000
		}
		var next chunkenc.Chunk
		switch enc {
		case chunkenc.EncXOR, chunkenc.EncXOR2:
			app.Append(st, t, floatValue(r, i))
		case chunkenc.EncHistogram, chunkenc.EncHistogramST:
			next, _, app, err = app.AppendHistogram(nil, st, t, intHistogram(i, n%2 == 0), false)
		case chunkenc.EncFloatHistogram, chunkenc.EncFloatHistogramST:
			next, _, app, err = app.AppendFloatHistogram(nil, st, t, floatHistogram(i), false)
		}
		check(err)
		if next != nil {
			panic("unexpected chunk split")
		}
		if i < n-1 {
			t += int64(1 + r.intn(30000))
		}
	}
	meta := chunks.Meta{Chunk: c, MinTime: start, MaxTime: t}
	return meta, inputChunk{MinTime: start, MaxTime: t, Encoding: int(enc), Data: hex.EncodeToString(c.Bytes())}
}

func generate(dir string) {
	r := rng(42)
	id := ulid.MustParse("01JBWRTFX0000000000000BKWR")
	in := input{
		ULID:         id.String(),
		MinTime:      -3_600_000,
		MaxTime:      7_200_000,
		SegmentSize:  1100,
		ExtraSymbols: []string{"unused symbol"},
	}
	encodings := []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2, chunkenc.EncHistogram, chunkenc.EncFloatHistogram, chunkenc.EncHistogramST, chunkenc.EncFloatHistogramST}
	var sets []labels.Labels
	names := []string{"up", "http_requests_total", "température_°C", "請求"}
	for i := range 24 {
		b := labels.NewScratchBuilder(4)
		b.Add("__name__", names[i%len(names)])
		b.Add("instance", fmt.Sprintf("host-%d:9090", i%5))
		if i%3 == 0 {
			b.Add("zone", []string{"東京", "Zürich", "a<b&c>"}[i%3])
		}
		b.Add("série", fmt.Sprint(i))
		b.Sort()
		sets = append(sets, b.Labels())
	}
	slices.SortFunc(sets, labels.Compare)
	var metas [][]chunks.Meta
	for i, lset := range sets {
		s := inputSeries{}
		lset.Range(func(l labels.Label) { s.Labels = append(s.Labels, [2]string{l.Name, l.Value}) })
		start := in.MinTime + int64(r.intn(10000))
		var ms []chunks.Meta
		count := 1 + r.intn(4)
		if i == 11 {
			count = 14 // Batches cut within one series, after a fresh segment.
		}
		for j := range count {
			enc := encodings[(i+j)%len(encodings)]
			n := 1 + r.intn(40)
			if i == 5 && j == 0 {
				n = 120 // One chunk larger than a segment.
			}
			withST := (enc == chunkenc.EncXOR2 || enc == chunkenc.EncHistogramST || enc == chunkenc.EncFloatHistogramST) && j%2 == 0
			m, c := encodeChunk(&r, enc, start, n, withST)
			ms = append(ms, m)
			s.Chunks = append(s.Chunks, c)
			start = m.MaxTime + 1 + int64(r.intn(5000))
		}
		metas = append(metas, ms)
		in.Series = append(in.Series, s)
	}
	in.Tombstones = []inputTombstone{
		{Series: 3, MinTime: 0, MaxTime: 100_000},
		{Series: 3, MinTime: 100_001, MaxTime: 150_000},
		{Series: 3, MinTime: math.MinInt64, MaxTime: -3_000_000},
		{Series: 0, MinTime: -1, MaxTime: math.MaxInt64},
		{Series: 17, MinTime: 5, MaxTime: 5},
	}
	in.Compaction = tsdb.BlockMetaCompaction{
		Level:   2,
		Sources: []ulid.ULID{ulid.MustParse("01JBWRTFX000000000000SRC01"), ulid.MustParse("01JBWRTFX000000000000SRC02")},
		Parents: []tsdb.BlockDesc{
			{ULID: ulid.MustParse("01JBWRTFX000000000000SRC01"), MinTime: -3_600_000, MaxTime: 0},
			{ULID: ulid.MustParse("01JBWRTFX000000000000SRC02"), MinTime: 0, MaxTime: 7_200_000},
		},
	}
	in.Compaction.SetOutOfOrder()

	check(os.MkdirAll(dir, 0o755))
	b, err := json.MarshalIndent(in, "", "  ")
	check(err)
	check(os.WriteFile(filepath.Join(dir, "input.json"), append(b, '\n'), 0o644))
	writeBlock(dir, in, sets, metas)
}

// writeBlock mirrors LeveledCompactor.write and DefaultBlockPopulator.
func writeBlock(parent string, in input, sets []labels.Labels, metas [][]chunks.Meta) {
	id := ulid.MustParse(in.ULID)
	tmp := filepath.Join(parent, id.String()+".tmp-for-creation")
	check(os.MkdirAll(tmp, 0o777))
	cw, err := chunks.NewWriter(filepath.Join(tmp, "chunks"), chunks.WithSegmentSize(in.SegmentSize))
	check(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(tmp, "index"))
	check(err)
	symbolSet := map[string]struct{}{"": {}}
	for _, s := range in.ExtraSymbols {
		symbolSet[s] = struct{}{}
	}
	for _, lset := range sets {
		lset.Range(func(l labels.Label) { symbolSet[l.Name] = struct{}{}; symbolSet[l.Value] = struct{}{} })
	}
	symbols := make([]string, 0, len(symbolSet))
	for s := range symbolSet {
		symbols = append(symbols, s)
	}
	slices.Sort(symbols)
	for _, s := range symbols {
		check(iw.AddSymbol(s))
	}
	meta := &tsdb.BlockMeta{ULID: id, MinTime: in.MinTime, MaxTime: in.MaxTime, Compaction: in.Compaction}
	for i, lset := range sets {
		chks := metas[i]
		check(cw.WriteChunks(chks...))
		check(iw.AddSeries(storage.SeriesRef(i), lset, chks...))
		meta.Stats.NumChunks += uint64(len(chks))
		meta.Stats.NumSeries++
		for _, chk := range chks {
			samples := uint64(chk.Chunk.NumSamples())
			meta.Stats.NumSamples += samples
			switch chk.Chunk.Encoding() {
			case chunkenc.EncHistogram, chunkenc.EncFloatHistogram, chunkenc.EncHistogramST, chunkenc.EncFloatHistogramST:
				meta.Stats.NumHistogramSamples += samples
			case chunkenc.EncXOR, chunkenc.EncXOR2:
				meta.Stats.NumFloatSamples += samples
			}
		}
	}
	check(cw.Close())
	check(iw.Close())

	// Series references are only known from the written index.
	ir, err := index.NewFileReader(filepath.Join(tmp, "index"), index.DecodePostingsRaw)
	check(err)
	p, err := ir.Postings(context.Background(), "", "")
	check(err)
	refs, err := index.ExpandPostings(p)
	check(err)
	check(ir.Close())
	stones := tombstones.NewMemTombstones()
	for _, t := range in.Tombstones {
		stones.AddInterval(refs[t.Series], tombstones.Interval{Mint: t.MinTime, Maxt: t.MaxTime})
	}
	meta.Stats.NumTombstones = stones.Total()

	// writeMetaFile: version 1, MarshalIndent with tabs, no trailing newline.
	meta.Version = 1
	jsonMeta, err := json.MarshalIndent(meta, "", "\t")
	check(err)
	check(os.WriteFile(filepath.Join(tmp, "meta.json"), jsonMeta, 0o666))
	_, err = tombstones.WriteFile(nil, tmp, sortedTombstones{stones})
	check(err)
	check(os.Rename(tmp, filepath.Join(parent, id.String())))
}

func bits(f float64) string { return fmt.Sprintf("%016x", math.Float64bits(f)) }

func spans(s []histogram.Span) string {
	var parts []string
	for _, sp := range s {
		parts = append(parts, fmt.Sprintf("%d:%d", sp.Offset, sp.Length))
	}
	return strings.Join(parts, ",")
}

func floats(v []float64) string {
	var parts []string
	for _, f := range v {
		parts = append(parts, bits(f))
	}
	return strings.Join(parts, ",")
}

func ints(v []int64) string {
	var parts []string
	for _, i := range v {
		parts = append(parts, fmt.Sprint(i))
	}
	return strings.Join(parts, ",")
}

// sample renders one sample in the format the Rust test prints.
func sample(it chunkenc.Iterator, vt chunkenc.ValueType) string {
	t, st := it.AtT(), it.AtST()
	switch vt {
	case chunkenc.ValFloat:
		_, f := it.At()
		return fmt.Sprintf("%d %d F %s", t, st, bits(f))
	case chunkenc.ValHistogram:
		_, h := it.AtHistogram(nil)
		return fmt.Sprintf("%d %d H %d %d %s %d %d %s p[%s] %s n[%s] %s c[%s]", t, st, h.CounterResetHint, h.Schema, bits(h.ZeroThreshold), h.ZeroCount, h.Count, bits(h.Sum),
			spans(h.PositiveSpans), ints(h.PositiveBuckets), spans(h.NegativeSpans), ints(h.NegativeBuckets), floats(h.CustomValues))
	case chunkenc.ValFloatHistogram:
		_, h := it.AtFloatHistogram(nil)
		return fmt.Sprintf("%d %d FH %d %d %s %s %s %s p[%s] %s n[%s] %s c[%s]", t, st, h.CounterResetHint, h.Schema, bits(h.ZeroThreshold), bits(h.ZeroCount), bits(h.Count), bits(h.Sum),
			spans(h.PositiveSpans), floats(h.PositiveBuckets), spans(h.NegativeSpans), floats(h.NegativeBuckets), floats(h.CustomValues))
	}
	panic("unexpected value type")
}

func joinStrings(v []string) string { return strings.Join(v, ",") }

func dump(dir string) {
	b, err := tsdb.OpenBlock(nil, dir, nil, nil)
	check(err)
	defer b.Close()
	m := b.Meta()
	var sources, parents []string
	for _, s := range m.Compaction.Sources {
		sources = append(sources, s.String())
	}
	for _, p := range m.Compaction.Parents {
		parents = append(parents, fmt.Sprintf("%s:%d:%d", p.ULID, p.MinTime, p.MaxTime))
	}
	fmt.Printf("meta %s %d %d %d samples=%d/%d/%d series=%d chunks=%d tombstones=%d level=%d sources=%s parents=%s deletable=%t failed=%t hints=%s\n",
		m.ULID, m.MinTime, m.MaxTime, m.Version, m.Stats.NumSamples, m.Stats.NumFloatSamples, m.Stats.NumHistogramSamples,
		m.Stats.NumSeries, m.Stats.NumChunks, m.Stats.NumTombstones, m.Compaction.Level, joinStrings(sources), joinStrings(parents),
		m.Compaction.Deletable, m.Compaction.Failed, joinStrings(m.Compaction.Hints))

	tr, err := b.Tombstones()
	check(err)
	defer tr.Close()
	var stones []string
	check(tr.Iter(func(ref storage.SeriesRef, ivs tombstones.Intervals) error {
		for _, iv := range ivs {
			stones = append(stones, fmt.Sprintf("tombstone %020d %d %d", uint64(ref), iv.Mint, iv.Maxt))
		}
		return nil
	}))
	// Go iterates tombstones in map order; sort references for a stable dump.
	slices.Sort(stones)
	for _, s := range stones {
		fmt.Println(s)
	}

	ir, err := b.Index()
	check(err)
	defer ir.Close()
	cr, err := b.Chunks()
	check(err)
	defer cr.Close()
	q, err := tsdb.NewBlockQuerier(b, math.MinInt64, math.MaxInt64)
	check(err)
	defer q.Close()

	p, err := ir.Postings(context.Background(), "", "")
	check(err)
	var builder labels.ScratchBuilder
	var chks []chunks.Meta
	for p.Next() {
		ref := p.At()
		check(ir.Series(ref, &builder, &chks))
		lset := builder.Labels()
		var ls []string
		lset.Range(func(l labels.Label) { ls = append(ls, l.Name+"="+l.Value) })
		fmt.Printf("series %d %s\n", ref, joinStrings(ls))
		for _, m := range chks {
			c, iterable, err := cr.ChunkOrIterable(m)
			check(err)
			if iterable != nil {
				panic("unexpected iterable")
			}
			fmt.Printf("chunk %d %d %d %d %s\n", m.MinTime, m.MaxTime, uint64(m.Ref), int(c.Encoding()), hex.EncodeToString(c.Bytes()))
			it := c.Iterator(nil)
			for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
				fmt.Println(sample(it, vt))
			}
			check(it.Err())
		}
		var matchers []*labels.Matcher
		lset.Range(func(l labels.Label) {
			matchers = append(matchers, labels.MustNewMatcher(labels.MatchEqual, l.Name, l.Value))
		})
		queried := 0
		ss := q.Select(context.Background(), false, nil, matchers...)
		for ss.Next() {
			it := ss.At().Iterator(nil)
			for vt := it.Next(); vt != chunkenc.ValNone; vt = it.Next() {
				queried++
			}
			check(it.Err())
		}
		check(ss.Err())
		fmt.Printf("queried %d\n", queried)
	}
	check(p.Err())
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: generate-block-writer-fixtures.go generate OUTPUT_DIRECTORY | dump BLOCK_DIRECTORY")
	}
	checkCommit()
	switch os.Args[1] {
	case "generate":
		generate(os.Args[2])
	case "dump":
		dump(os.Args[2])
	default:
		panic("unknown mode " + os.Args[1])
	}
}
