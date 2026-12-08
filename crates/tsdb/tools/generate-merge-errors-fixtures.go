// Export Go merge iteration over positioned head sources and failing sources.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
//
// The seek group positions head sources just before reversed-interval gaps,
// inside real DB queriers and caller-composed merges with external blocks. The
// errors group corrupts block and persisted head chunks and records samples,
// seeks and compacted chunks returned before Go's joined error.
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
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
func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func floats(values []float64) []string {
	out := []string{}
	for _, v := range values {
		out = append(out, bits(v))
	}
	return out
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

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

func scalarAt(t int64, src int) float64 { return float64(src*1000) + float64(t) + 0.25 }

// Counters reset at the given time, producing reset chunks and hints.
func histogramAt(t int64, src int, reset int64) *histogram.Histogram {
	count := uint64(10 + t)
	if t >= reset {
		count = uint64(1 + t - reset)
	}
	return &histogram.Histogram{Count: count + uint64(src), Sum: float64(src*1000) + float64(t) + 0.5, Schema: 1, ZeroThreshold: 0.001,
		ZeroCount: uint64(src), PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
}

// Block sources share the series f (scalar), g (float histogram) and h (integer histogram).
type blockSpec struct {
	ULID  string
	Src   int
	Times []int64
	Per   int
	Min   int64
	Max   int64
	Reset int64
}

const headReset = 150

var (
	blockA = blockSpec{"01JA0000000000000000000001", 1, []int64{0, 10, 20, 30, 40, 50, 60, 70, 80, 90}, 4, 0, 100, 50}
	blockB = blockSpec{"01JA0000000000000000000002", 2, []int64{5, 25, 30, 45, 60, 65, 85}, 3, 0, 100, 50}
	blockC = blockSpec{"01JA0000000000000000000003", 3, []int64{0, 30, 35, 60, 95}, 2, 0, 100, 50}
	// External blocks overlap the head, so head sources stay positioned in a merge.
	blockX = blockSpec{"01JB0000000000000000000001", 4, []int64{101, 112, 123, 131, 146, 152, 164, 177, 186, 199}, 3, 100, 200, 160}
	blockY = blockSpec{"01JB0000000000000000000002", 5, []int64{103, 118, 127, 138, 143, 158, 161, 173, 188, 192}, 4, 100, 200, 160}
)

// Dense head samples: a 30 ms chunk range cuts chunks of four to six samples.
func headTimes() []int64 {
	out := []int64{}
	for t := int64(100); t < 200; t += 5 {
		out = append(out, t)
	}
	return out
}

var names = []string{"f", "g", "h"}

type builder struct {
	metas []chunks.Meta
	chunk chunkenc.Chunk
	app   chunkenc.Appender
	n     int
}

func (b *builder) cut(c chunkenc.Chunk, t int64) {
	app, err := c.Appender()
	must(err)
	b.metas = append(b.metas, chunks.Meta{Chunk: c, MinTime: t, MaxTime: t})
	b.chunk, b.app, b.n = c, app, 0
}

func (b *builder) add(kind string, t int64, s blockSpec) {
	if b.chunk == nil || b.n == s.Per {
		switch kind {
		case "f":
			b.cut(chunkenc.NewXORChunk(), t)
		case "h":
			b.cut(chunkenc.NewHistogramChunk(), t)
		default:
			b.cut(chunkenc.NewFloatHistogramChunk(), t)
		}
	}
	var next chunkenc.Chunk
	recoded := false
	switch kind {
	case "f":
		b.app.Append(0, t, scalarAt(t, s.Src))
	case "h":
		c, r, app, err := b.app.AppendHistogram(nil, 0, t, histogramAt(t, s.Src, s.Reset), false)
		must(err)
		b.app, next, recoded = app, c, r
	default:
		c, r, app, err := b.app.AppendFloatHistogram(nil, 0, t, histogramAt(t, s.Src, s.Reset).ToFloat(nil), false)
		must(err)
		b.app, next, recoded = app, c, r
	}
	if recoded {
		panic("unexpected recoding")
	}
	if next != nil {
		// A counter reset starts a new chunk with a reset header.
		b.metas = append(b.metas, chunks.Meta{Chunk: next, MinTime: t})
		b.chunk, b.n = next, 0
	}
	b.metas[len(b.metas)-1].MaxTime = t
	b.n++
}

func seriesRef(dir, name string) (*tsdb.Block, tsdb.IndexReader, storage.SeriesRef) {
	b, err := tsdb.OpenBlock(logger, dir, nil, nil)
	must(err)
	ir, err := b.Index()
	must(err)
	p, err := ir.Postings(context.Background(), "__name__", name)
	must(err)
	if !p.Next() {
		panic("missing series")
	}
	return b, ir, p.At()
}

func writeBlock(root string, s blockSpec, ivs tombstones.Intervals) {
	dir := filepath.Join(root, s.ULID)
	must(os.MkdirAll(dir, 0755))
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	for _, sym := range append([]string{"__name__"}, names...) {
		must(iw.AddSymbol(sym))
	}
	numChunks := 0
	for i, name := range names {
		b := builder{}
		for _, t := range s.Times {
			b.add(name, t, s)
		}
		must(cw.WriteChunks(b.metas...))
		must(iw.AddSeries(storage.SeriesRef(i+1), labels.FromStrings("__name__", name), b.metas...))
		numChunks += len(b.metas)
	}
	must(iw.Close())
	must(cw.Close())
	meta := fmt.Sprintf(`{"version":1,"ulid":"%s","minTime":%d,"maxTime":%d,"stats":{"numSeries":3,"numChunks":%d,"numSamples":%d},"compaction":{"level":1,"sources":["%s"]}}`,
		s.ULID, s.Min, s.Max, numChunks, 3*len(s.Times), s.ULID)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte(meta), 0644))
	stones := tombstones.NewMemTombstones()
	if len(ivs) > 0 {
		// Tombstones need the actual series references from the block index.
		for _, name := range names {
			b, ir, ref := seriesRef(dir, name)
			for _, iv := range ivs {
				stones.AddInterval(ref, iv)
			}
			must(ir.Close())
			must(b.Close())
		}
	}
	_, err = tombstones.WriteFile(logger, dir, sortedStones{stones})
	must(err)
}

// MemTombstones iterates a map; sorted references keep the file deterministic.
type sortedStones struct {
	*tombstones.MemTombstones
}

func (s sortedStones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	refs := []storage.SeriesRef{}
	must(s.MemTombstones.Iter(func(ref storage.SeriesRef, _ tombstones.Intervals) error {
		refs = append(refs, ref)
		return nil
	}))
	slices.Sort(refs)
	for _, ref := range refs {
		ivs, err := s.Get(ref)
		if err != nil {
			return err
		}
		if err := f(ref, ivs); err != nil {
			return err
		}
	}
	return nil
}

// A V1 WAL head without persisted chunks, for the seek group.
func writeWALHead(root string, ivs tombstones.Intervals) {
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	refs := []record.RefSeries{}
	for i, name := range names {
		refs = append(refs, record.RefSeries{Ref: chunks.HeadSeriesRef(i + 1), Labels: labels.FromStrings("__name__", name)})
	}
	must(wal.Log(enc.Series(refs, nil)))
	for _, t := range headTimes() {
		must(wal.Log(enc.Samples([]record.RefSample{{Ref: 1, T: t, V: scalarAt(t, 9)}}, nil)))
		b, _ := enc.FloatHistogramSamples([]record.RefFloatHistogramSample{{Ref: 2, T: t, FH: histogramAt(t, 9, headReset).ToFloat(nil)}}, nil)
		must(wal.Log(b))
		b, _ = enc.HistogramSamples([]record.RefHistogramSample{{Ref: 3, T: t, H: histogramAt(t, 9, headReset)}}, nil)
		must(wal.Log(b))
	}
	if len(ivs) > 0 {
		stones := []tombstones.Stone{}
		for i := range names {
			stones = append(stones, tombstones.Stone{Ref: storage.SeriesRef(i + 1), Intervals: ivs})
		}
		must(wal.Log(enc.Tombstones(stones, nil)))
	}
	must(wal.Close())
}

func dbOptions(chunkRange int64) *tsdb.Options {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = 32768
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.MinBlockDuration = chunkRange
	opts.MaxBlockDuration = chunkRange
	opts.FloatChunkEncoding = chunkenc.EncXOR
	return opts
}

// A head written by a real Go appender, leaving persisted chunks_head files
// for every chunk cut by the 30 ms range and the open chunk in the WAL.
func writeAppendedHead(root string) {
	db, err := tsdb.Open(root, logger, nil, dbOptions(30), nil)
	must(err)
	db.DisableCompactions()
	app := db.Appender(context.Background())
	for _, t := range headTimes() {
		_, err := app.Append(0, labels.FromStrings("__name__", "f"), t, scalarAt(t, 9))
		must(err)
		_, err = app.AppendHistogram(0, labels.FromStrings("__name__", "g"), t, nil, histogramAt(t, 9, headReset).ToFloat(nil))
		must(err)
		_, err = app.AppendHistogram(0, labels.FromStrings("__name__", "h"), t, histogramAt(t, 9, headReset), nil)
		must(err)
	}
	must(app.Commit())
	must(db.Close())
}

type file struct {
	Path string `json:"path"`
	Hex  string `json:"hex"`
	Size int    `json:"size"`
}

// Record files with trailing zero bytes omitted.
func files(root string) []file {
	out := []file{}
	must(filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		n := len(b)
		for n > 0 && b[n-1] == 0 {
			n--
		}
		out = append(out, file{Path: filepath.ToSlash(rel), Hex: hex.EncodeToString(b[:n]), Size: len(b)})
		return nil
	}))
	return out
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
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0644)
	}))
}

// Corruption of one chunk record. Block records are length, encoding, data,
// CRC; head records are reference, bounds, encoding, length, data, CRC.
type patch struct {
	Source string `json:"source"`
	Series string `json:"series"`
	Chunk  int    `json:"chunk"`
	Kind   string `json:"kind"`
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Apply one corruption kind. crc flips the last payload byte and keeps the old
// CRC; encoding writes an unknown tag and count adds three to the sample count
// header, both with a recomputed CRC.
func corrupt(b []byte, crcFrom, encPos, dataPos, dataLen int, kind string) {
	crcPos := dataPos + dataLen
	switch kind {
	case "crc":
		b[crcPos-1] ^= 0x01
		return
	case "encoding":
		b[encPos] = 0x09
	case "count":
		binary.BigEndian.PutUint16(b[dataPos:], binary.BigEndian.Uint16(b[dataPos:])+3)
	default:
		panic(kind)
	}
	binary.BigEndian.PutUint32(b[crcPos:], crc32.Checksum(b[crcFrom:crcPos], castagnoli))
}

func pick(n, ordinal int) int {
	if ordinal < 0 {
		ordinal += n
	}
	if ordinal < 0 || ordinal >= n {
		panic("chunk ordinal out of range")
	}
	return ordinal
}

func patchBlock(root string, p patch) {
	ulid := map[string]string{"A": blockA.ULID, "B": blockB.ULID, "C": blockC.ULID}[p.Source]
	dir := filepath.Join(root, ulid)
	b, ir, ref := seriesRef(dir, p.Series)
	var builder labels.ScratchBuilder
	metas := []chunks.Meta{}
	must(ir.Series(ref, &builder, &metas))
	must(ir.Close())
	must(b.Close())
	seq, off := chunks.BlockChunkRef(metas[pick(len(metas), p.Chunk)].Ref).Unpack()
	path := filepath.Join(dir, "chunks", fmt.Sprintf("%06d", seq+1))
	data, err := os.ReadFile(path)
	must(err)
	length, n := binary.Uvarint(data[off:])
	corrupt(data, off+n, off+n, off+n+1, int(length), p.Kind)
	must(os.WriteFile(path, data, 0644))
}

// Head series references follow the appender's creation order.
func patchHead(root string, p patch) {
	path := filepath.Join(root, "chunks_head", "000001")
	data, err := os.ReadFile(path)
	must(err)
	want := uint64(slices.Index(names, p.Series) + 1)
	type rec struct{ off, enc, dataPos, dataLen int }
	recs := []rec{}
	for off := 8; off+25 < len(data); {
		ref := binary.BigEndian.Uint64(data[off:])
		mint := binary.BigEndian.Uint64(data[off+8:])
		maxt := binary.BigEndian.Uint64(data[off+16:])
		if ref == 0 && mint == 0 && maxt == 0 {
			break
		}
		length, n := binary.Uvarint(data[off+25:])
		r := rec{off, off + 24, off + 25 + n, int(length)}
		if ref == want {
			recs = append(recs, r)
		}
		off = r.dataPos + r.dataLen + 4
	}
	r := recs[pick(len(recs), p.Chunk)]
	corrupt(data, r.off, r.enc, r.dataPos, r.dataLen, p.Kind)
	must(os.WriteFile(path, data, 0644))
}

type opsResult struct {
	Results   []*int   `json:"results"`
	ErrorStep int      `json:"error_step"`
	Errors    []string `json:"errors"`
}
type sampleSeries struct {
	Labels   [][2]string `json:"labels"`
	Points   []int       `json:"points"`
	Errors   []string    `json:"errors"`
	GoErrors []string    `json:"go_errors,omitempty"`
	Ops      []opsResult `json:"ops"`
}
type chunkSeries struct {
	Labels   [][2]string `json:"labels"`
	Chunks   []int       `json:"chunks"`
	Errors   []string    `json:"errors"`
	GoErrors []string    `json:"go_errors,omitempty"`
}
type query struct {
	Tree      int            `json:"tree"`
	Start     int64          `json:"start"`
	End       int64          `json:"end"`
	Untrimmed bool           `json:"untrimmed"`
	Error     string         `json:"error,omitempty"`
	Series    []sampleSeries `json:"series"`
	Chunks    []chunkSeries  `json:"chunks,omitempty"`
}
type policyResult struct {
	Policy  string  `json:"policy"`
	Error   string  `json:"error,omitempty"`
	Queries []query `json:"queries"`
}
type source struct {
	Name      string     `json:"name"`
	Intervals [][2]int64 `json:"intervals"`
}
type pooledChunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type result struct {
	ID       string         `json:"id"`
	Group    string         `json:"group"`
	Sources  []source       `json:"sources"`
	Patches  []patch        `json:"patches"`
	Files    []file         `json:"files"`
	Trees    []string       `json:"trees"`
	Ops      [][]string     `json:"ops"`
	Points   []point        `json:"points"`
	Pool     []pooledChunk  `json:"pool"`
	Policies []policyResult `json:"policies"`
}

// Each seek is a consuming seek: Next followed by Seek on the merged iterator.
var seekOps = [][]string{
	{"n", "s101", "s106", "n", "s108", "n", "s126", "s131", "n", "s152", "s161", "n", "s186", "n"},
	{"s100", "s104", "n", "s109", "s124", "n", "s133", "n", "s156", "s163", "n", "s184", "s187", "n"},
	{"n", "n", "n", "s108", "n", "s128", "n", "s158", "n", "s188", "n"},
	{"s50", "s103", "s107", "s111", "s122", "s127", "s132", "s147", "s153", "s162", "s166", "s182", "s186", "s191"},
	{"n", "s95", "s110", "n", "n", "s130", "n", "n", "s160", "n", "s185", "n"},
	{"n", "n", "n", "n", "n", "n", "n", "n", "n", "n", "n", "n", "s107", "n", "s134", "n", "n"},
	{"s99", "n", "s112", "n", "s137", "n", "s141", "s146", "n", "s171", "n", "s196", "n"},
	{"n", "s0", "s90", "s105", "n", "s120", "n", "s150", "n", "s180", "n", "n"},
	{"s102", "n", "s119", "s121", "n", "s139", "s144", "n", "s166", "s174", "n", "s194"},
	{"s105", "s105", "n", "s125", "s125", "n", "s155", "n", "s181", "n"},
}

var errorOps = [][]string{
	{"s50", "n"},
	{"s95", "n", "n"},
	{"n", "s30", "n", "s70", "n"},
	{"s120", "n", "s160", "n", "s199"},
	{"n", "n", "n", "s99", "n"},
	{"s0", "s45", "s90", "s110", "s130", "s175", "s190"},
	{"s200", "n"},
	{"n", "s15", "s40", "n", "s65", "s88", "n", "s105", "s145", "n", "s185", "n"},
	{"s140", "n", "n", "n"},
}

var seekWindows = [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 200}, {95, 175}, {100, 200}, {105, 150}, {125, 190}}
var errorWindows = [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 100}, {25, 75}, {55, 150}, {95, 175}, {130, 200}}

// Trees: D the DB querier, H the head part of DB.Querier (DB policies only),
// X and Y external blocks overlapping the head, arrays nested merges.
var readOnlyTrees = []string{`"D"`, `["D","X"]`, `["X","D"]`, `["Y",["D","X"]]`, `[["X","Y"],"D"]`}
var dbTrees = append(slices.Clone(readOnlyTrees), `["H","X"]`, `["X","H"]`, `[["H","X"],"Y"]`, `["Y","H","X"]`)

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

func flatten(err error) []error {
	if err == nil {
		return nil
	}
	if j, ok := err.(interface{ Unwrap() []error }); ok {
		out := []error{}
		for _, e := range j.Unwrap() {
			out = append(out, flatten(e)...)
		}
		return out
	}
	return []error{err}
}

func class(err error) string {
	switch s := err.Error(); {
	case strings.Contains(s, "checksum mismatch"):
		return "checksum"
	case strings.Contains(s, "invalid chunk encoding"):
		return "encoding"
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return "eof"
	default:
		panic(s)
	}
}

type collector struct {
	r       *result
	points  map[string]int
	pool    map[string]int
	tempDir string
}

func (c *collector) clean(err error) string {
	return strings.ReplaceAll(err.Error(), c.tempDir, "<dir>")
}

func (c *collector) errs(err error) ([]string, []string) {
	classes, texts := []string{}, []string{}
	for _, e := range flatten(err) {
		classes = append(classes, class(e))
		texts = append(texts, c.clean(e))
	}
	return classes, texts
}

func (c *collector) point(it chunkenc.Iterator, typ chunkenc.ValueType) *int {
	p := read(it, typ)
	raw, err := json.Marshal(p)
	must(err)
	if id, ok := c.points[string(raw)]; ok {
		return &id
	}
	id := len(c.r.Points)
	c.r.Points = append(c.r.Points, p)
	c.points[string(raw)] = id
	return &id
}

func (c *collector) chunk(m chunks.Meta) int {
	p := pooledChunk{m.MinTime, m.MaxTime, uint8(m.Chunk.Encoding()), hex.EncodeToString(m.Chunk.Bytes())}
	raw, err := json.Marshal(p)
	must(err)
	if id, ok := c.pool[string(raw)]; ok {
		return id
	}
	id := len(c.r.Pool)
	c.r.Pool = append(c.r.Pool, p)
	c.pool[string(raw)] = id
	return id
}

func (c *collector) samples(q *query, qr storage.Querier, ops [][]string) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+"))
	for set.Next() {
		s := set.At()
		out := sampleSeries{Labels: labelPairs(s.Labels()), Points: []int{}, Ops: []opsResult{}}
		it := s.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			out.Points = append(out.Points, *c.point(it, typ))
		}
		out.Errors, out.GoErrors = c.errs(it.Err())
		for _, sequence := range ops {
			it = s.Iterator(nil)
			r := opsResult{Results: []*int{}, ErrorStep: -1, Errors: []string{}}
			for step, op := range sequence {
				typ := it.Next()
				if op != "n" && typ != chunkenc.ValNone {
					target, err := strconv.ParseInt(op[1:], 10, 64)
					must(err)
					typ = it.Seek(target)
				}
				if err := it.Err(); err != nil {
					// Go leaves the iterator undefined after an error.
					r.ErrorStep = step
					r.Errors, _ = c.errs(err)
					break
				}
				if typ == chunkenc.ValNone {
					r.Results = append(r.Results, nil)
				} else {
					r.Results = append(r.Results, c.point(it, typ))
				}
			}
			out.Ops = append(out.Ops, r)
		}
		q.Series = append(q.Series, out)
	}
	if err := set.Err(); err != nil {
		q.Error = c.clean(err)
	}
}

func (c *collector) chunks(q *query, qr storage.ChunkQuerier) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+"))
	q.Chunks = []chunkSeries{}
	for set.Next() {
		s := set.At()
		out := chunkSeries{Labels: labelPairs(s.Labels()), Chunks: []int{}}
		it := s.Iterator(nil)
		for it.Next() {
			out.Chunks = append(out.Chunks, c.chunk(it.At()))
		}
		out.Errors, out.GoErrors = c.errs(it.Err())
		q.Chunks = append(q.Chunks, out)
	}
	if err := set.Err(); err != nil {
		panic(err)
	}
}

func (c *collector) guard(p *policyResult, f func()) {
	defer func() {
		if v := recover(); v != nil {
			p.Error = strings.ReplaceAll(fmt.Sprint("panic: ", v), c.tempDir, "<dir>")
			p.Queries = []query{}
		}
	}()
	f()
}

// Queriers available to a tree; each closes with the outermost merge.
type members struct {
	d, h     func() storage.Querier
	external map[string]*tsdb.Block
	mint     int64
	maxt     int64
}

func (m members) build(node any) storage.Querier {
	switch n := node.(type) {
	case string:
		switch n {
		case "D":
			return m.d()
		case "H":
			return m.h()
		default:
			q, err := tsdb.NewBlockQuerier(m.external[n], m.mint, m.maxt)
			must(err)
			return q
		}
	case []any:
		children := []storage.Querier{}
		for _, child := range n {
			children = append(children, m.build(child))
		}
		return storage.NewMergeQuerier(children, nil, storage.ChainedSeriesMerge)
	}
	panic("tree node")
}

func tree(s string) any {
	var v any
	must(json.Unmarshal([]byte(s), &v))
	return v
}

func openExternal(root string) (map[string]*tsdb.Block, func()) {
	out := map[string]*tsdb.Block{}
	for name, s := range map[string]blockSpec{"X": blockX, "Y": blockY} {
		b, err := tsdb.OpenBlock(logger, filepath.Join(root, "ext", name, s.ULID), nil, nil)
		must(err)
		out[name] = b
	}
	return out, func() {
		for _, b := range out {
			must(b.Close())
		}
	}
}

func headQuerier(head *tsdb.Head, mint, maxt int64) storage.Querier {
	if head.MinOOOTime() <= head.MaxOOOTime() {
		panic("unexpected out-of-order head")
	}
	q, err := tsdb.NewBlockQuerier(tsdb.NewRangeHead(head, mint, maxt), mint, maxt)
	must(err)
	return q
}

func (c *collector) seekQueries(p *policyResult, trees []string, d func(mint, maxt int64) (storage.Querier, func()), h func(mint, maxt int64) storage.Querier, external map[string]*tsdb.Block) {
	for ti, t := range trees {
		for _, w := range seekWindows {
			for _, untrimmed := range []bool{false, true} {
				q := query{Tree: ti, Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}}
				var done func()
				m := members{
					d: func() storage.Querier {
						qr, f := d(q.Start, q.End-1)
						done = f
						return qr
					},
					h:        func() storage.Querier { return h(q.Start, q.End-1) },
					external: external,
					mint:     q.Start,
					maxt:     q.End - 1,
				}
				qr := m.build(tree(t))
				c.samples(&q, qr, seekOps)
				must(qr.Close())
				if done != nil {
					done()
				}
				p.Queries = append(p.Queries, q)
			}
		}
	}
}

// A second Querier on the same DBReadOnly is avoided; every query reopens it.
func (c *collector) seekReadOnly(input string) policyResult {
	p := policyResult{Policy: "read-only", Queries: []query{}}
	temp, err := os.MkdirTemp("", "merge-errors-go-ro-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		external, closeExternal := openExternal(temp)
		defer closeExternal()
		d := func(mint, maxt int64) (storage.Querier, func()) {
			db, err := tsdb.OpenDBReadOnly(filepath.Join(temp, "db"), "", logger)
			must(err)
			qr, err := db.Querier(mint, maxt)
			must(err)
			return qr, func() { must(db.Close()) }
		}
		c.seekQueries(&p, readOnlyTrees, d, nil, external)
	})
	return p
}

func (c *collector) seekDB(input, policy string, chunkRange int64) policyResult {
	p := policyResult{Policy: policy, Queries: []query{}}
	temp, err := os.MkdirTemp("", "merge-errors-go-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		external, closeExternal := openExternal(temp)
		defer closeExternal()
		db, err := tsdb.Open(filepath.Join(temp, "db"), logger, nil, dbOptions(chunkRange), nil)
		must(err)
		defer db.Close()
		db.DisableCompactions()
		d := func(mint, maxt int64) (storage.Querier, func()) {
			qr, err := db.Querier(mint, maxt)
			must(err)
			return qr, nil
		}
		h := func(mint, maxt int64) storage.Querier { return headQuerier(db.Head(), mint, maxt) }
		c.seekQueries(&p, dbTrees, d, h, external)
		// The head emulation next to the DB's blocks must equal DB.Querier.
		for _, w := range seekWindows {
			for _, untrimmed := range []bool{false, true} {
				want := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}}
				got := want
				qr, err := db.Querier(w[0], w[1]-1)
				must(err)
				c.samples(&want, qr, seekOps)
				must(qr.Close())
				parts := []storage.Querier{headQuerier(db.Head(), w[0], w[1]-1)}
				for _, b := range db.Blocks() {
					bq, err := tsdb.NewBlockQuerier(b, w[0], w[1]-1)
					must(err)
					parts = append(parts, bq)
				}
				qr = storage.NewMergeQuerier(parts, nil, storage.ChainedSeriesMerge)
				c.samples(&got, qr, seekOps)
				must(qr.Close())
				a, err := json.Marshal(want)
				must(err)
				b, err := json.Marshal(got)
				must(err)
				if string(a) != string(b) {
					panic("head emulation differs from DB.Querier in " + c.r.ID)
				}
			}
		}
	})
	return p
}

func (c *collector) errorQueries(p *policyResult, open func(mint, maxt int64) (storage.Querier, storage.ChunkQuerier, func())) {
	for _, w := range errorWindows {
		for _, untrimmed := range []bool{false, true} {
			q := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}}
			qr, cq, done := open(q.Start, q.End-1)
			c.samples(&q, qr, errorOps)
			c.chunks(&q, cq)
			must(qr.Close())
			must(cq.Close())
			done()
			p.Queries = append(p.Queries, q)
		}
	}
}

func (c *collector) errorReadOnly(input string) policyResult {
	p := policyResult{Policy: "read-only", Queries: []query{}}
	temp, err := os.MkdirTemp("", "merge-errors-go-ro-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		c.errorQueries(&p, func(mint, maxt int64) (storage.Querier, storage.ChunkQuerier, func()) {
			// Separate handles: DBReadOnly closes the head of an earlier querier.
			db, err := tsdb.OpenDBReadOnly(filepath.Join(temp, "db"), "", logger)
			must(err)
			qr, err := db.Querier(mint, maxt)
			must(err)
			cdb, err := tsdb.OpenDBReadOnly(filepath.Join(temp, "db"), "", logger)
			must(err)
			cq, err := cdb.ChunkQuerier(mint, maxt)
			must(err)
			return qr, cq, func() { must(db.Close()); must(cdb.Close()) }
		})
	})
	return p
}

func (c *collector) errorDB(input string) policyResult {
	p := policyResult{Policy: "db", Queries: []query{}}
	temp, err := os.MkdirTemp("", "merge-errors-go-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.guard(&p, func() {
		db, err := tsdb.Open(filepath.Join(temp, "db"), logger, nil, dbOptions(30), nil)
		if err != nil {
			p.Error = c.clean(err)
			return
		}
		defer db.Close()
		db.DisableCompactions()
		c.errorQueries(&p, func(mint, maxt int64) (storage.Querier, storage.ChunkQuerier, func()) {
			qr, err := db.Querier(mint, maxt)
			must(err)
			cq, err := db.ChunkQuerier(mint, maxt)
			must(err)
			return qr, cq, func() {}
		})
	})
	return p
}

func pairs(ivs tombstones.Intervals) [][2]int64 {
	out := [][2]int64{}
	for _, iv := range ivs {
		out = append(out, [2]int64{iv.Mint, iv.Maxt})
	}
	return out
}

// Head sequences keep the head positioned before reversed gaps inside one
// chunk under both the 30 ms and the two-hour chunk range.
func headSequences() []tombstones.Intervals {
	iv := func(a, b int64) tombstones.Interval { return tombstones.Interval{Mint: a, Maxt: b} }
	return []tombstones.Intervals{
		{},
		{iv(115, 100), iv(110, 110)},
		{iv(145, 120), iv(130, 135)},
		{iv(175, 150), iv(160, 165)},
		{iv(195, 180), iv(185, 185)},
		{iv(190, 105), iv(150, 150)},
		{iv(145, 120), iv(130, 135), iv(175, 150), iv(160, 165)},
		{iv(115, 100), iv(110, 110), iv(145, 120), iv(125, 125)},
		{iv(140, 125), iv(130, 130)},
		{iv(math.MaxInt64, math.MinInt64), iv(110, 110)},
		{iv(120, 120), iv(145, 125), iv(135, 140)},
		{iv(170, 100), iv(105, 165)},
		{iv(195, 100), iv(150, 100), iv(105, 125)},
	}
}

var externalSequences = []tombstones.Intervals{
	{},
	{{Mint: 130, Maxt: 112}},
	{{Mint: 150, Maxt: 120}, {Mint: 140, Maxt: 146}},
}

type errorLayout struct {
	name    string
	patches []patch
}

func errorLayouts() []errorLayout {
	out := []errorLayout{{name: "none"}}
	targets := []patch{{"A", "f", 1, ""}, {"B", "g", 0, ""}, {"C", "h", -1, ""}, {"head", "f", 1, ""}, {"head", "h", 0, ""}}
	for _, t := range targets {
		for _, kind := range []string{"crc", "encoding", "count"} {
			t.Kind = kind
			out = append(out, errorLayout{fmt.Sprintf("%s.%s.%d:%s", t.Source, t.Series, t.Chunk, kind), []patch{t}})
		}
	}
	multi := [][]patch{
		{{"A", "f", 1, "crc"}, {"B", "f", 0, "encoding"}},
		{{"A", "f", 1, "encoding"}, {"B", "f", 0, "count"}},
		{{"A", "f", 1, "count"}, {"B", "f", 0, "crc"}},
		{{"B", "f", 0, "crc"}, {"A", "f", 1, "encoding"}},
		{{"A", "f", 0, "encoding"}, {"B", "f", 1, "crc"}, {"C", "f", 0, "count"}},
		{{"head", "f", 1, "encoding"}, {"A", "f", 1, "crc"}},
		{{"head", "f", 0, "count"}, {"C", "f", -1, "encoding"}},
		{{"A", "g", 1, "count"}, {"B", "g", 1, "count"}},
		{{"A", "h", 0, "crc"}, {"head", "h", 1, "count"}},
		{{"C", "g", 0, "encoding"}, {"B", "g", 0, "crc"}, {"A", "g", 0, "count"}},
	}
	for _, ps := range multi {
		parts := []string{}
		for _, p := range ps {
			parts = append(parts, fmt.Sprintf("%s.%s.%d:%s", p.Source, p.Series, p.Chunk, p.Kind))
		}
		out = append(out, errorLayout{strings.Join(parts, "+"), ps})
	}
	return out
}

func main() {
	if len(os.Args) != 2 || runtime.Version() != "go1.26.11" {
		panic("usage: generator NEW_OUTPUT_DIRECTORY; requires Go 1.26.11")
	}
	revision, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(revision)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	f, err := os.OpenFile(filepath.Join(root, "cases.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	work := filepath.Join(root, "work")
	must(os.Mkdir(work, 0755))
	n := 0
	emit := func(r result, run func(*collector, string) []policyResult, input string) {
		r.Files = files(input)
		c := collector{r: &r, points: map[string]int{}, pool: map[string]int{}}
		r.Policies = run(&c, input)
		must(enc.Encode(r))
		must(os.RemoveAll(input))
		n++
	}
	for hi, hivs := range headSequences() {
		for xi, xivs := range externalSequences {
			input := filepath.Join(work, fmt.Sprint(n))
			db := filepath.Join(input, "db")
			must(os.MkdirAll(db, 0755))
			r := result{ID: fmt.Sprintf("seek/%d-%d", hi, xi), Group: "seek", Patches: []patch{}, Trees: dbTrees, Ops: seekOps, Points: []point{}, Pool: []pooledChunk{}}
			for _, b := range []blockSpec{blockA, blockB} {
				writeBlock(db, b, nil)
				r.Sources = append(r.Sources, source{Name: b.ULID, Intervals: [][2]int64{}})
			}
			writeWALHead(db, hivs)
			r.Sources = append(r.Sources, source{Name: "head", Intervals: pairs(hivs)})
			writeBlock(filepath.Join(input, "ext", "X"), blockX, xivs)
			writeBlock(filepath.Join(input, "ext", "Y"), blockY, xivs)
			r.Sources = append(r.Sources, source{Name: "X", Intervals: pairs(xivs)}, source{Name: "Y", Intervals: pairs(xivs)})
			emit(r, func(c *collector, input string) []policyResult {
				return []policyResult{c.seekReadOnly(input), c.seekDB(input, "db", 30), c.seekDB(input, "db-wide", 7200000)}
			}, input)
		}
	}
	stoneVariants := []tombstones.Intervals{{}, {{Mint: 42, Maxt: 47}}}
	for _, layout := range errorLayouts() {
		for si, ivs := range stoneVariants {
			input := filepath.Join(work, fmt.Sprint(n))
			db := filepath.Join(input, "db")
			must(os.MkdirAll(db, 0755))
			r := result{ID: fmt.Sprintf("errors/%s/%d", layout.name, si), Group: "errors", Patches: layout.patches, Trees: []string{`"D"`}, Ops: errorOps, Points: []point{}, Pool: []pooledChunk{}}
			if r.Patches == nil {
				r.Patches = []patch{}
			}
			writeAppendedHead(db)
			for _, b := range []blockSpec{blockA, blockB, blockC} {
				writeBlock(db, b, ivs)
				r.Sources = append(r.Sources, source{Name: b.ULID, Intervals: pairs(ivs)})
			}
			r.Sources = append(r.Sources, source{Name: "head", Intervals: [][2]int64{}})
			for _, p := range layout.patches {
				if p.Source == "head" {
					patchHead(db, p)
				} else {
					patchBlock(db, p)
				}
			}
			emit(r, func(c *collector, input string) []policyResult {
				return []policyResult{c.errorReadOnly(input), c.errorDB(input)}
			}, input)
		}
	}
	must(os.Remove(work))
	must(f.Sync())
	fmt.Fprintln(os.Stderr, "complete", n, "cases")
}
