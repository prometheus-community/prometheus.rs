// Export actual Go head startup from chunk snapshots written by real DBs closed
// with EnableMemorySnapshotOnShutdown, including later WAL writes and damage.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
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
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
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

const segmentSize = 2 * 32768

// Writer and reader settings shared by every Go DB.
func options(modern bool, exemplars int64) *tsdb.Options {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = segmentSize
	opts.WALReplayConcurrency = 1
	opts.HeadChunksWriteQueueSize = 0
	opts.BlockReloadInterval = 24 * time.Hour
	opts.OutOfOrderTimeWindow = 100000
	opts.EnableExemplarStorage = exemplars > 0
	opts.MaxExemplars = exemplars
	if modern {
		opts.FloatChunkEncoding = chunkenc.EncXOR2
		opts.EnableSTStorage = true
		opts.EnableHistogramSTEncoding = true
	} else {
		opts.FloatChunkEncoding = chunkenc.EncXOR
	}
	return opts
}

func name(n string) labels.Labels { return labels.FromStrings("__name__", n) }

func scalarAt(t int64, src int) float64 { return float64(src*100000) + float64(t)*1.5 + 0.25 }
func startAt(t int64) int64 {
	if t%40 == 0 {
		return 0
	}
	return t - 3
}

// Counter histograms reset at 800 and grow a bucket at 400.
func histogramAt(t int64, src int, hint histogram.CounterResetHint) *histogram.Histogram {
	count := uint64(10 + t)
	if t >= 800 && hint != histogram.GaugeType {
		count = uint64(1 + t - 800)
	}
	if hint == histogram.GaugeType {
		count = uint64(5 + (t/10)%7)
	}
	h := &histogram.Histogram{CounterResetHint: hint, Count: count, Sum: float64(src*1000) + float64(t) + 0.5, Schema: 1, ZeroThreshold: 0.001,
		PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(count)}}
	if t >= 400 && hint != histogram.GaugeType {
		h.PositiveSpans = []histogram.Span{{Offset: 0, Length: 2}}
		h.PositiveBuckets = []int64{int64(count) - 1, -int64(count) + 2}
	}
	return h
}

func times(from, to, step int64) []int64 {
	out := []int64{}
	for t := from; t <= to; t += step {
		out = append(out, t)
	}
	return out
}

type appendFn func(app storage.AppenderV2)

func appendAll(db *tsdb.DB, steps []appendFn) {
	for _, step := range steps {
		app := db.AppenderV2(context.Background())
		step(app)
		must(app.Commit())
	}
}

func float(series string, t int64, v float64, ex ...exemplar.Exemplar) appendFn {
	return func(app storage.AppenderV2) {
		_, err := app.Append(0, name(series), startAt(t), t, v, nil, nil, storage.AppendV2Options{Exemplars: ex})
		must(err)
	}
}
func hist(series string, t int64, h *histogram.Histogram, ex ...exemplar.Exemplar) appendFn {
	return func(app storage.AppenderV2) {
		_, err := app.Append(0, name(series), startAt(t), t, 0, h, nil, storage.AppendV2Options{Exemplars: ex})
		must(err)
	}
}
func fhist(series string, t int64, h *histogram.FloatHistogram) appendFn {
	return func(app storage.AppenderV2) {
		_, err := app.Append(0, name(series), startAt(t), t, 0, nil, h, storage.AppendV2Options{})
		must(err)
	}
}
func trace(t int64) []exemplar.Exemplar {
	return []exemplar.Exemplar{{Labels: labels.FromStrings("trace_id", strconv.FormatInt(t, 36)), Value: float64(t) / 7, Ts: t, HasTs: true}}
}

// Enough WAL segments for Head.Truncate to write a checkpoint.
func bulk(db *tsdb.DB, from int64) {
	steps := []appendFn{}
	for k := int64(0); k < 400; k++ {
		for i := 0; i < 30; i++ {
			steps = append(steps, float(fmt.Sprintf("bulk_%02d", i), from+5*k, scalarAt(from+5*k, 50+i)))
		}
	}
	appendAll(db, steps)
}

// Run 1 ingests through a real DB and closes it, writing the chunk snapshot.
func run1(dir string, modern, truncate bool) map[string]chunks.HeadSeriesRef {
	opts := options(modern, 8)
	opts.EnableMemorySnapshotOnShutdown = true
	db, err := tsdb.Open(dir, logger, nil, opts, nil)
	must(err)
	db.DisableCompactions()
	steps := []appendFn{}
	for _, t := range times(10, 3000, 10) {
		var ex []exemplar.Exemplar
		if t%500 == 0 {
			ex = trace(t)
		}
		steps = append(steps, float("f", t, scalarAt(t, 1), ex...))
		if t <= 1500 {
			var ex []exemplar.Exemplar
			if t%300 == 0 {
				ex = trace(t + 1)
			}
			steps = append(steps, hist("h", t, histogramAt(t, 2, histogram.UnknownCounterReset), ex...))
			steps = append(steps, fhist("g", t, histogramAt(t, 3, histogram.UnknownCounterReset).ToFloat(nil)))
		}
		if t <= 600 {
			steps = append(steps, hist("gg", t, histogramAt(t, 4, histogram.GaugeType)))
		}
		if t <= 200 {
			steps = append(steps, float("s", t, scalarAt(t, 5)), hist("hs", t, histogramAt(t, 6, histogram.UnknownCounterReset)))
		}
		if t <= 100 {
			steps = append(steps, float("old", t, scalarAt(t, 7)), float("x", t, scalarAt(t, 8)))
		}
		if t <= 1000 {
			steps = append(steps, float("o", t, scalarAt(t, 9)))
		}
	}
	stale := math.Float64frombits(value.StaleNaN)
	steps = append(steps, float("s", 210, stale), float("hs", 210, stale), float("one", 1500, 42.5),
		float("x", 100, scalarAt(100, 8), trace(2000)...))
	// Out-of-order samples go to the WBL and the OOO head.
	for _, t := range []int64{15, 505, 25} {
		steps = append(steps, float("o", t, scalarAt(t, 19)))
	}
	appendAll(db, steps)
	ctx := context.Background()
	must(db.Delete(ctx, 100, 200, labels.MustNewMatcher(labels.MatchEqual, "__name__", "f")))
	must(db.Delete(ctx, 2950, 2980, labels.MustNewMatcher(labels.MatchEqual, "__name__", "f")))
	must(db.Delete(ctx, 50, 60, labels.MustNewMatcher(labels.MatchEqual, "__name__", "g")))
	must(db.Delete(ctx, 1450, 1460, labels.MustNewMatcher(labels.MatchEqual, "__name__", "h")))
	refs := map[string]chunks.HeadSeriesRef{}
	ir, err := db.Head().Index()
	must(err)
	k, v := index.AllPostingsKey()
	p, err := ir.Postings(ctx, k, v)
	must(err)
	var builder labels.ScratchBuilder
	for p.Next() {
		must(ir.Series(p.At(), &builder, nil))
		refs[builder.Labels().Get("__name__")] = chunks.HeadSeriesRef(p.At())
	}
	must(ir.Close())
	if truncate {
		bulk(db, 1000)
		must(db.Head().Truncate(1000))
	}
	must(db.Close())
	return refs
}

// A later run without snapshots leaves the old snapshot behind a longer WAL.
func run2Off(dir string, modern, truncate bool) {
	db, err := tsdb.Open(dir, logger, nil, options(modern, 8), nil)
	must(err)
	db.DisableCompactions()
	steps := []appendFn{}
	for _, t := range times(3010, 4000, 10) {
		steps = append(steps, float("f", t, scalarAt(t, 21)))
		if t <= 3400 {
			steps = append(steps, hist("h", t-1500, histogramAt(t-1500, 22, histogram.UnknownCounterReset)), float("r2", t, scalarAt(t, 23)))
		}
	}
	appendAll(db, steps)
	db.ForceHeadMMap()
	if truncate {
		bulk(db, 3000)
		must(db.Head().Truncate(2000))
	}
	must(db.Close())
}

type snapshotName struct {
	path            string
	segment, offset int
}

func findSnapshot(dir string) snapshotName {
	path, segment, offset, err := tsdb.LastChunkSnapshot(dir)
	must(err)
	return snapshotName{path, segment, offset}
}

func rename(dir string, s snapshotName, segment, offset int, suffix string) {
	must(os.Rename(s.path, filepath.Join(dir, fmt.Sprintf("chunk_snapshot.%06d.%010d%s", segment, offset, suffix))))
}

func readRecords(dir string) [][]byte {
	sr, err := wlog.NewSegmentsReader(dir)
	must(err)
	defer sr.Close()
	r := wlog.NewReader(sr)
	out := [][]byte{}
	for r.Next() {
		out = append(out, slices.Clone(r.Record()))
	}
	must(r.Err())
	return out
}

// Rewrite snapshot records with Go's WAL writer, as ChunkSnapshot does.
func rewrite(s snapshotName, mutate func([][]byte) [][]byte) {
	recs := mutate(readRecords(s.path))
	must(os.RemoveAll(s.path))
	w, err := wlog.New(nil, nil, s.path, compression.None)
	must(err)
	for _, rec := range recs {
		must(w.Log(rec))
	}
	must(w.Close())
}

// Go encodes snapshot tombstones in map order. Sorting references keeps each
// reference's intervals and is one of the orders Go can write.
func canonicalTombstones(s snapshotName) {
	rewrite(s, func(recs [][]byte) [][]byte {
		for i, rec := range recs {
			if rec[0] != 2 {
				continue
			}
			l, k := binary.Uvarint(rec[1:])
			tr, err := tombstones.Decode(rec[1+k : 1+k+int(l)])
			must(err)
			refs := []storage.SeriesRef{}
			must(tr.Iter(func(ref storage.SeriesRef, _ tombstones.Intervals) error {
				refs = append(refs, ref)
				return nil
			}))
			slices.Sort(refs)
			body := []byte{1}
			for _, ref := range refs {
				ivs, err := tr.Get(ref)
				must(err)
				for _, iv := range ivs {
					body = binary.AppendUvarint(body, uint64(ref))
					body = binary.AppendVarint(body, iv.Mint)
					body = binary.AppendVarint(body, iv.Maxt)
				}
			}
			out := binary.AppendUvarint([]byte{2}, uint64(len(body)))
			recs[i] = append(out, body...)
		}
		return recs
	})
}

// Locate the head chunk bytes inside a series snapshot record.
func chunkField(rec []byte) (encoding, data int) {
	off := 1 + 8
	n, k := binary.Uvarint(rec[off:])
	off += k
	for i := 0; i < int(n)*2; i++ {
		l, k := binary.Uvarint(rec[off:])
		off += k + int(l)
	}
	off += 8
	if flag, k := binary.Uvarint(rec[off:]); flag == 0 {
		return -1, -1
	} else {
		off += k
	}
	off += 16
	encoding = off
	_, k = binary.Uvarint(rec[off+1:])
	return encoding, off + 1 + k
}

func seriesRecord(recs [][]byte, ref chunks.HeadSeriesRef) int {
	for i, rec := range recs {
		if rec[0] == 1 && binary.BigEndian.Uint64(rec[1:]) == uint64(ref) {
			return i
		}
	}
	panic("missing series record")
}

func flip(path string, offset int64) {
	b, err := os.ReadFile(path)
	must(err)
	b[offset] ^= 0x5a
	must(os.WriteFile(path, b, 0o644))
}

const blockULID = "01JA0000000000000000000001"

// A block ending at maxTime sets the replay cutoff for the reopened head.
func writeBlock(dir string, maxTime int64) {
	dir = filepath.Join(dir, blockULID)
	must(os.MkdirAll(dir, 0o755))
	cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
	must(err)
	iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
	must(err)
	must(iw.AddSymbol("__name__"))
	must(iw.AddSymbol("blk"))
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	must(err)
	for _, t := range []int64{0, maxTime / 2, maxTime - 1} {
		app.Append(0, t, scalarAt(t, 90))
	}
	metas := []chunks.Meta{{Chunk: c, MinTime: 0, MaxTime: maxTime - 1}}
	must(cw.WriteChunks(metas...))
	must(iw.AddSeries(1, name("blk"), metas...))
	must(iw.Close())
	must(cw.Close())
	meta := fmt.Sprintf(`{"version":1,"ulid":"%s","minTime":0,"maxTime":%d,"stats":{"numSeries":1,"numChunks":1,"numSamples":3},"compaction":{"level":1,"sources":["%s"]}}`, blockULID, maxTime, blockULID)
	must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte(meta), 0o644))
	_, err = tombstones.WriteFile(logger, dir, tombstones.NewMemTombstones())
	must(err)
}

// Later WAL records as a crashed second run would leave them.
func extraWAL(dir string, modern bool, refs map[string]chunks.HeadSeriesRef, redeclare bool) {
	w, err := wlog.NewSize(logger, nil, filepath.Join(dir, "wal"), segmentSize, compression.None)
	must(err)
	enc := record.Encoder{EnableSTStorage: modern}
	if redeclare {
		// Existing series records reset the restored head chunk; 101 aliases g.
		must(w.Log(enc.Series([]record.RefSeries{{Ref: refs["f"], Labels: name("f")}, {Ref: 101, Labels: name("g")}}, nil)))
	}
	must(w.Log(enc.Series([]record.RefSeries{{Ref: 100, Labels: name("n")}}, nil)))
	samples := []record.RefSample{}
	for _, t := range []int64{-5, 0, 5, 2995, 3000, 3010, 3020} {
		samples = append(samples, record.RefSample{Ref: refs["f"], T: t, ST: startAt(t), V: scalarAt(t, 31)})
	}
	// Restored series skip t <= 0 (Go's zero mmMaxTime); f at 5 still widens
	// the head bounds although the restored chunks reject it.
	for _, t := range []int64{-3, 220, 230} {
		samples = append(samples, record.RefSample{Ref: refs["s"], T: t, V: scalarAt(t, 32)})
	}
	samples = append(samples, record.RefSample{Ref: refs["hs"], T: 220, V: math.Float64frombits(value.StaleNaN)})
	samples = append(samples, record.RefSample{Ref: refs["gg"], T: 610, V: math.Float64frombits(value.StaleNaN)})
	for _, t := range times(10, 50, 10) {
		samples = append(samples, record.RefSample{Ref: 100, T: t, V: scalarAt(t, 33)})
	}
	must(w.Log(enc.Samples(samples, nil)))
	hs := []record.RefHistogramSample{}
	for _, t := range []int64{1500, 1510, 1520} {
		hs = append(hs, record.RefHistogramSample{Ref: refs["h"], T: t, ST: startAt(t), H: histogramAt(t, 34, histogram.UnknownCounterReset)})
	}
	hs = append(hs, record.RefHistogramSample{Ref: refs["hs"], T: 230, H: histogramAt(230, 35, histogram.UnknownCounterReset)})
	b, _ := enc.HistogramSamples(hs, nil)
	must(w.Log(b))
	fh := []record.RefFloatHistogramSample{}
	for _, t := range []int64{1510, 1520} {
		ref := refs["g"]
		if redeclare {
			ref = 101
		}
		fh = append(fh, record.RefFloatHistogramSample{Ref: ref, T: t, FH: histogramAt(t, 36, histogram.UnknownCounterReset).ToFloat(nil)})
	}
	b, _ = enc.FloatHistogramSamples(fh, nil)
	must(w.Log(b))
	must(w.Log(enc.Exemplars([]record.RefExemplar{{Ref: refs["f"], T: 3010, V: 1.5, Labels: labels.FromStrings("trace_id", "late")}}, nil)))
	must(w.Log(enc.Tombstones([]tombstones.Stone{
		{Ref: storage.SeriesRef(refs["f"]), Intervals: tombstones.Intervals{{Mint: 3005, Maxt: 3010}}},
		{Ref: storage.SeriesRef(refs["h"]), Intervals: tombstones.Intervals{{Mint: 1455, Maxt: 1505}}},
	}, nil)))
	must(w.Close())
}

// A persisted chunk reaching the restored head chunk of f replaces it.
func overlapChunk(dir string, refs map[string]chunks.HeadSeriesRef, minTime int64) {
	mapper, err := chunks.NewChunkDiskMapper(nil, filepath.Join(dir, "chunks_head"), chunkenc.NewPool(), chunks.DefaultWriteBufferSize, 0)
	must(err)
	c := chunkenc.NewXORChunk()
	app, err := c.Appender()
	must(err)
	for _, t := range []int64{minTime, minTime + 15} {
		app.Append(0, t, scalarAt(t, 41))
	}
	mapper.WriteChunk(refs["f"], minTime, minTime+15, c, false, must)
	must(mapper.Close())
}

func headFiles(dir string) []string {
	entries, err := os.ReadDir(filepath.Join(dir, "chunks_head"))
	must(err)
	out := []string{}
	for _, e := range entries {
		out = append(out, filepath.Join(dir, "chunks_head", e.Name()))
	}
	return out
}

// Restored head chunk minimum of f, from the snapshot record.
func snapshotHeadMin(s snapshotName, refs map[string]chunks.HeadSeriesRef) int64 {
	recs := readRecords(s.path)
	rec := recs[seriesRecord(recs, refs["f"])]
	e, _ := chunkField(rec)
	return int64(binary.BigEndian.Uint64(rec[e-16:]))
}

type input struct {
	Name   string `json:"name"`
	Modern bool   `json:"modern_writer"`
}

func build(dir string, in input) {
	must(os.Mkdir(dir, 0o755))
	variant := in.Name
	truncate := variant == "truncated-writer"
	refs := run1(dir, in.Modern, truncate)
	s := findSnapshot(dir)
	canonicalTombstones(s)
	switch variant {
	case "plain", "truncated-writer":
	case "extra-wal":
		extraWAL(dir, in.Modern, refs, false)
	case "redeclare":
		extraWAL(dir, in.Modern, refs, true)
	case "offset-zero":
		rename(dir, s, s.segment, 0, "")
	case "offset-page":
		rename(dir, s, s.segment, s.offset-32768, "")
	case "offset-beyond":
		extraWAL(dir, in.Modern, refs, false)
		rename(dir, s, s.segment, s.offset+32768, "")
	case "outdated":
		extraWAL(dir, in.Modern, refs, false)
		rename(dir, s, s.segment+5, s.offset, "")
	case "next-segment":
		// The segment Go creates when opening the WAL; nothing is replayed.
		extraWAL(dir, in.Modern, refs, false)
		_, last, err := wlog.Segments(filepath.Join(dir, "wal"))
		must(err)
		rename(dir, s, last+1, 0, "")
	case "tmp-suffix":
		rename(dir, s, s.segment, s.offset, ".tmp")
	case "non-directory":
		extraWAL(dir, in.Modern, refs, false)
		must(os.WriteFile(filepath.Join(dir, "chunk_snapshot.000000"), []byte("x"), 0o644))
	case "crc":
		extraWAL(dir, in.Modern, refs, false)
		flip(filepath.Join(s.path, "00000000"), 200)
	case "torn":
		// Go pads the short segment with zeros, failing a record checksum.
		must(os.Truncate(filepath.Join(s.path, "00000000"), 2000))
	case "short-padding":
		// Only padding is missing; Go's segment reader supplies the zeros.
		must(os.Truncate(filepath.Join(s.path, "00000000"), 16384))
	case "empty-directory":
		extraWAL(dir, in.Modern, refs, false)
		must(os.Remove(filepath.Join(s.path, "00000000")))
	case "unknown-record":
		rewrite(s, func(recs [][]byte) [][]byte { return append(recs, []byte{9, 1, 2, 3}) })
	case "no-exemplars":
		rewrite(s, func(recs [][]byte) [][]byte {
			return slices.DeleteFunc(recs, func(rec []byte) bool { return rec[0] == 3 })
		})
	case "truncated-exemplars":
		rewrite(s, func(recs [][]byte) [][]byte {
			for i, rec := range recs {
				if rec[0] == 3 {
					recs[i] = rec[:len(rec)-3]
				}
			}
			return recs
		})
	case "bad-encoding":
		rewrite(s, func(recs [][]byte) [][]byte {
			e, _ := chunkField(recs[seriesRecord(recs, refs["f"])])
			recs[seriesRecord(recs, refs["f"])][e] = 7
			return recs
		})
	case "bad-chunk":
		rewrite(s, func(recs [][]byte) [][]byte {
			rec := recs[seriesRecord(recs, refs["h"])]
			_, d := chunkField(rec)
			binary.BigEndian.PutUint16(rec[d:], binary.BigEndian.Uint16(rec[d:])+40)
			return recs
		})
	case "trailing-bytes":
		// Go ignores bytes after a complete series record.
		rewrite(s, func(recs [][]byte) [][]byte {
			i := seriesRecord(recs, refs["f"])
			recs[i] = append(slices.Clone(recs[i]), 1, 2, 3)
			return recs
		})
	case "signed-name":
		// Go's Atoi accepts signs in snapshot names.
		must(os.Rename(s.path, filepath.Join(dir, fmt.Sprintf("chunk_snapshot.+%d.+%d", s.segment, s.offset))))
		extraWAL(dir, in.Modern, refs, false)
	case "orphan-tombstone":
		// Snapshot tombstones are keyed by reference, even without a series.
		rewrite(s, func(recs [][]byte) [][]byte {
			body := []byte{1}
			for _, iv := range [][3]int64{{200, 20, 30}, {201, 0, 100}} {
				body = binary.AppendUvarint(body, uint64(iv[0]))
				body = binary.AppendVarint(body, iv[1])
				body = binary.AppendVarint(body, iv[2])
			}
			return append(recs[:len(recs):len(recs)], append(binary.AppendUvarint([]byte{2}, uint64(len(body))), body...))
		})
		w, err := wlog.NewSize(logger, nil, filepath.Join(dir, "wal"), segmentSize, compression.None)
		must(err)
		enc := record.Encoder{EnableSTStorage: in.Modern}
		must(w.Log(enc.Series([]record.RefSeries{{Ref: 200, Labels: name("orphan")}}, nil)))
		samples := []record.RefSample{}
		for _, t := range times(10, 50, 10) {
			samples = append(samples, record.RefSample{Ref: 200, T: t, V: scalarAt(t, 37)})
		}
		must(w.Log(enc.Samples(samples, nil)))
		must(w.Close())
	case "older-valid-newer-corrupt":
		extraWAL(dir, in.Modern, refs, false)
		recs := readRecords(s.path)
		w, err := wlog.New(nil, nil, filepath.Join(dir, fmt.Sprintf("chunk_snapshot.%06d.%010d", s.segment, s.offset+1)), compression.None)
		must(err)
		for _, rec := range recs[:len(recs)/2] {
			must(w.Log(rec))
		}
		must(w.Log([]byte{0}))
		must(w.Close())
	case "mmap-overlap":
		overlapChunk(dir, refs, snapshotHeadMin(s, refs))
		extraWAL(dir, in.Modern, refs, false)
	case "head-corrupt":
		files := headFiles(dir)
		flip(files[len(files)-1], 8+30)
		extraWAL(dir, in.Modern, refs, false)
	case "block":
		writeBlock(dir, 1200)
		extraWAL(dir, in.Modern, refs, false)
	case "block-crc":
		writeBlock(dir, 1200)
		flip(filepath.Join(s.path, "00000000"), 200)
	case "block-head-corrupt":
		writeBlock(dir, 1200)
		files := headFiles(dir)
		flip(files[len(files)-1], 8+30)
	case "early-block":
		// A cutoff below all head data keeps Go's pre-Init head bound.
		writeBlock(dir, 5)
	case "early-block-crc":
		// A failed snapshot resets the head and forgets that bound.
		writeBlock(dir, 5)
		flip(filepath.Join(s.path, "00000000"), 200)
	case "early-block-head-corrupt":
		// So does head chunk recovery, with or without snapshots.
		writeBlock(dir, 5)
		files := headFiles(dir)
		flip(files[len(files)-1], 8+30)
	case "run2-off":
		run2Off(dir, in.Modern, false)
	case "run2-off-truncate":
		run2Off(dir, in.Modern, true)
	default:
		panic(variant)
	}
}

func inputs() []input {
	out := []input{}
	for _, n := range []string{"plain", "extra-wal", "redeclare", "offset-zero", "offset-beyond",
		"outdated", "next-segment", "tmp-suffix", "non-directory", "crc", "torn", "short-padding", "empty-directory",
		"unknown-record", "no-exemplars", "truncated-exemplars", "bad-encoding", "bad-chunk", "trailing-bytes",
		"signed-name", "orphan-tombstone", "older-valid-newer-corrupt", "mmap-overlap", "head-corrupt", "block", "block-crc", "block-head-corrupt", "early-block", "early-block-crc", "early-block-head-corrupt",
		"run2-off", "run2-off-truncate", "truncated-writer"} {
		out = append(out, input{Name: n, Modern: true})
	}
	// Classic writer WAL segments span two pages, so a page offset is meaningful.
	for _, n := range []string{"plain", "extra-wal", "redeclare", "offset-page", "block", "run2-off"} {
		out = append(out, input{Name: n, Modern: false})
	}
	return out
}

type policySpec struct {
	Name      string `json:"name"`
	Snapshot  bool   `json:"snapshot"`
	Modern    bool   `json:"modern"`
	Exemplars int64  `json:"max_exemplars"`
	ReadOnly  bool   `json:"read_only"`
}

var policies = []policySpec{
	{Name: "on-modern", Snapshot: true, Modern: true, Exemplars: 8},
	{Name: "on-classic", Snapshot: true, Modern: false, Exemplars: 8},
	{Name: "on-small", Snapshot: true, Modern: true, Exemplars: 3},
	{Name: "on-noex", Snapshot: true, Modern: true, Exemplars: 0},
	{Name: "off-modern", Snapshot: false, Modern: true, Exemplars: 8},
	{Name: "off-classic", Snapshot: false, Modern: false, Exemplars: 8},
	{Name: "read-only", ReadOnly: true},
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

type file struct {
	Path string `json:"path"`
	Hex  string `json:"hex"`
	Size int    `json:"size"`
}

// Record files with trailing zero bytes omitted; empty directories are kept.
func files(root string) ([]file, []string) {
	out, dirs := []file{}, []string{}
	must(filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if d.IsDir() {
			if rel != "." {
				dirs = append(dirs, filepath.ToSlash(rel))
			}
			return nil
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
	return out, dirs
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
			return os.MkdirAll(dest, 0o755)
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0o644)
	}))
}

type encoded struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type headSeries struct {
	Ref       uint64      `json:"ref"`
	Labels    [][2]string `json:"labels"`
	Intervals [][2]int64  `json:"intervals,omitempty"`
}
type sampleSeries struct {
	Labels [][2]string `json:"labels"`
	Points []int       `json:"points"`
	Seek   [][]*int    `json:"seek"`
	Error  string      `json:"error,omitempty"`
}
type chunkSeries struct {
	Labels [][2]string `json:"labels"`
	Chunks []int       `json:"chunks"`
	Error  string      `json:"error,omitempty"`
}
type query struct {
	Start      int64          `json:"start"`
	End        int64          `json:"end"`
	Untrimmed  bool           `json:"untrimmed"`
	Error      string         `json:"error,omitempty"`
	Series     []sampleSeries `json:"series"`
	ChunkError string         `json:"chunk_error,omitempty"`
	Chunks     []chunkSeries  `json:"chunk_series"`
}
type exemplarPoint struct {
	Labels [][2]string `json:"labels"`
	Time   int64       `json:"time"`
	Bits   string      `json:"bits"`
}
type exemplarSeries struct {
	Labels    [][2]string     `json:"labels"`
	Exemplars []exemplarPoint `json:"exemplars"`
}
type probe struct {
	End   int64 `json:"end"`
	Error bool  `json:"sharding_error"`
}

// headStats holds the head counters that replay and snapshot loading derive.
type headStats struct {
	Series          uint64 `json:"num_series"`
	Stale           uint64 `json:"num_stale_series"`
	Histograms      uint64 `json:"num_native_histogram_series"`
	TombstonesTotal uint64 `json:"tombstones_total"`
	MinOOO          int64  `json:"min_ooo_time"`
	MaxOOO          int64  `json:"max_ooo_time"`
}

type policyResult struct {
	Policy          policySpec       `json:"policy"`
	Error           string           `json:"error,omitempty"`
	ReplayErrors    float64          `json:"snapshot_replay_errors"`
	WALCorruptions  float64          `json:"wal_corruptions"`
	SnapshotDeleted bool             `json:"snapshot_deleted"`
	Series          []headSeries     `json:"head_series,omitempty"`
	Tombstones      []headSeries     `json:"tombstones,omitempty"`
	HeadMin         *int64           `json:"head_min_time,omitempty"`
	HeadMax         *int64           `json:"head_max_time,omitempty"`
	Stats           *headStats       `json:"head_stats,omitempty"`
	Exemplars       []exemplarSeries `json:"exemplars,omitempty"`
	Probes          []probe          `json:"probes"`
	Queries         []query          `json:"queries"`
}
type result struct {
	Input    input          `json:"input"`
	Files    []file         `json:"files"`
	Dirs     []string       `json:"dirs"`
	Targets  [][]int64      `json:"targets"`
	Points   []point        `json:"points"`
	Chunks   []encoded      `json:"chunks"`
	Policies []policyResult `json:"policies"`
}

var windows = [][2]int64{{math.MinInt64, math.MaxInt64}, {1, 1000}, {900, 1600}, {2400, 3100}, {3000, 4100}, {-10, 11}}
var targets = [][]int64{{-1, 15, 1205, 1500, 3005, 5000}, {1000, 1000, 200, 2990, 3990, -1}}
var probeEnds = []int64{1, 6, 11, 1200, 1201, math.MaxInt64}

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}

type collector struct {
	r       *result
	points  map[string]int
	chunks  map[encoded]int
	tempDir string
}

func (c *collector) clean(err error) string {
	return strings.ReplaceAll(err.Error(), c.tempDir, "<dir>")
}
func (c *collector) point(it chunkenc.Iterator, typ chunkenc.ValueType) int {
	p := read(it, typ)
	raw, err := json.Marshal(p)
	must(err)
	if id, ok := c.points[string(raw)]; ok {
		return id
	}
	id := len(c.r.Points)
	c.r.Points = append(c.r.Points, p)
	c.points[string(raw)] = id
	return id
}
func (c *collector) chunk(e encoded) int {
	if id, ok := c.chunks[e]; ok {
		return id
	}
	id := len(c.r.Chunks)
	c.r.Chunks = append(c.r.Chunks, e)
	c.chunks[e] = id
	return id
}

func matcher() *labels.Matcher { return labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+") }

func (c *collector) samples(q *query, qr storage.Querier) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, matcher())
	for set.Next() {
		s := set.At()
		out := sampleSeries{Labels: labelPairs(s.Labels()), Points: []int{}, Seek: [][]*int{}}
		it := s.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			out.Points = append(out.Points, c.point(it, typ))
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
		for _, sequence := range targets {
			it = s.Iterator(nil)
			seeks := []*int{}
			for _, target := range sequence {
				typ := it.Next()
				if typ != chunkenc.ValNone {
					typ = it.Seek(target)
				}
				if typ == chunkenc.ValNone {
					seeks = append(seeks, nil)
				} else {
					id := c.point(it, typ)
					seeks = append(seeks, &id)
				}
				if err := it.Err(); err != nil && out.Error == "" {
					out.Error = c.clean(err)
				}
			}
			out.Seek = append(out.Seek, seeks)
		}
		q.Series = append(q.Series, out)
	}
	if err := set.Err(); err != nil {
		q.Error = c.clean(err)
	}
}

func (c *collector) chunkSet(q *query, qr storage.ChunkQuerier) {
	hints := &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: q.Untrimmed}
	set := qr.Select(context.Background(), true, hints, matcher())
	for set.Next() {
		s := set.At()
		out := chunkSeries{Labels: labelPairs(s.Labels()), Chunks: []int{}}
		it := s.Iterator(nil)
		for it.Next() {
			m := it.At()
			out.Chunks = append(out.Chunks, c.chunk(encoded{m.MinTime, m.MaxTime, uint8(m.Chunk.Encoding()), hex.EncodeToString(m.Chunk.Bytes())}))
		}
		if err := it.Err(); err != nil {
			out.Error = c.clean(err)
		}
		q.Chunks = append(q.Chunks, out)
	}
	if err := set.Err(); err != nil {
		q.ChunkError = c.clean(err)
	}
}

type queryable interface {
	Querier(mint, maxt int64) (storage.Querier, error)
	ChunkQuerier(mint, maxt int64) (storage.ChunkQuerier, error)
}

func (c *collector) queries(p *policyResult, open func() (queryable, func())) {
	for _, end := range probeEnds {
		db, done := open()
		qr, err := db.Querier(math.MinInt64, end-1)
		must(err)
		hints := &storage.SelectHints{Start: math.MinInt64, End: end - 1, ShardIndex: 0, ShardCount: 2}
		set := qr.Select(context.Background(), true, hints, matcher())
		for set.Next() {
		}
		p.Probes = append(p.Probes, probe{End: end, Error: set.Err() != nil})
		must(qr.Close())
		done()
	}
	for _, w := range windows {
		for _, untrimmed := range []bool{false, true} {
			q := query{Start: w[0], End: w[1], Untrimmed: untrimmed, Series: []sampleSeries{}, Chunks: []chunkSeries{}}
			db, done := open()
			qr, err := db.Querier(q.Start, q.End-1)
			if err != nil {
				q.Error = c.clean(err)
			} else {
				c.samples(&q, qr)
				must(qr.Close())
			}
			done()
			db, done = open()
			cq, err := db.ChunkQuerier(q.Start, q.End-1)
			if err != nil {
				q.ChunkError = c.clean(err)
			} else {
				c.chunkSet(&q, cq)
				must(cq.Close())
			}
			done()
			p.Queries = append(p.Queries, q)
		}
	}
}

func snapshotsPresent(dir string) bool {
	_, _, _, err := tsdb.LastChunkSnapshot(dir)
	return err == nil
}

func (c *collector) defaultDB(input string, spec policySpec) policyResult {
	p := policyResult{Policy: spec, Queries: []query{}, Probes: []probe{}}
	temp, err := os.MkdirTemp("", "chunk-snapshot-go-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	before := snapshotsPresent(temp)
	opts := options(spec.Modern, spec.Exemplars)
	opts.EnableMemorySnapshotOnShutdown = spec.Snapshot
	reg := prometheus.NewRegistry()
	db, err := tsdb.Open(temp, logger, reg, opts, nil)
	if err != nil {
		p.Error = c.clean(err)
		return p
	}
	// Closing would write a new snapshot; the copy is discarded instead.
	defer db.Close()
	db.DisableCompactions()
	p.SnapshotDeleted = before && !snapshotsPresent(temp)
	families, err := reg.Gather()
	must(err)
	for _, f := range families {
		switch f.GetName() {
		case "prometheus_tsdb_snapshot_replay_error_total":
			p.ReplayErrors = f.GetMetric()[0].GetCounter().GetValue()
		case "prometheus_tsdb_wal_corruptions_total":
			// Go repaired the WAL by truncating it, then kept the partial head.
			p.WALCorruptions = f.GetMetric()[0].GetCounter().GetValue()
		}
	}
	head := db.Head()
	mint, maxt := head.MinTime(), head.MaxTime()
	p.HeadMin, p.HeadMax = &mint, &maxt
	ctx := context.Background()
	tr, err := head.Tombstones()
	must(err)
	p.Stats = &headStats{
		Series:          head.NumSeries(),
		Stale:           head.NumStaleSeries(),
		Histograms:      head.NumNativeHistogramSeries(),
		TombstonesTotal: tr.Total(),
		MinOOO:          head.MinOOOTime(),
		MaxOOO:          head.MaxOOOTime(),
	}
	ir, err := head.Index()
	must(err)
	k, v := index.AllPostingsKey()
	postings, err := ir.Postings(ctx, k, v)
	must(err)
	var builder labels.ScratchBuilder
	p.Series = []headSeries{}
	for postings.Next() {
		must(ir.Series(postings.At(), &builder, nil))
		p.Series = append(p.Series, headSeries{Ref: uint64(postings.At()), Labels: labelPairs(builder.Labels())})
	}
	must(postings.Err())
	slices.SortFunc(p.Series, func(a, b headSeries) int { return int(a.Ref) - int(b.Ref) })
	p.Tombstones = []headSeries{}
	must(tr.Iter(func(ref storage.SeriesRef, ivs tombstones.Intervals) error {
		hs := headSeries{Ref: uint64(ref), Intervals: [][2]int64{}}
		if err := ir.Series(ref, &builder, nil); err == nil {
			hs.Labels = labelPairs(builder.Labels())
		}
		for _, iv := range ivs {
			hs.Intervals = append(hs.Intervals, [2]int64{iv.Mint, iv.Maxt})
		}
		p.Tombstones = append(p.Tombstones, hs)
		return nil
	}))
	slices.SortFunc(p.Tombstones, func(a, b headSeries) int { return int(a.Ref) - int(b.Ref) })
	must(ir.Close())
	eq, err := db.ExemplarQuerier(ctx)
	must(err)
	results, err := eq.Select(math.MinInt64, math.MaxInt64, []*labels.Matcher{matcher()})
	must(err)
	p.Exemplars = []exemplarSeries{}
	for _, r := range results {
		es := exemplarSeries{Labels: labelPairs(r.SeriesLabels), Exemplars: []exemplarPoint{}}
		for _, e := range r.Exemplars {
			es.Exemplars = append(es.Exemplars, exemplarPoint{Labels: labelPairs(e.Labels), Time: e.Ts, Bits: bits(e.Value)})
		}
		p.Exemplars = append(p.Exemplars, es)
	}
	slices.SortFunc(p.Exemplars, func(a, b exemplarSeries) int {
		return strings.Compare(fmt.Sprint(a.Labels), fmt.Sprint(b.Labels))
	})
	c.queries(&p, func() (queryable, func()) { return db, func() {} })
	return p
}

func (c *collector) readOnly(input string, spec policySpec) policyResult {
	p := policyResult{Policy: spec, Queries: []query{}, Probes: []probe{}}
	temp, err := os.MkdirTemp("", "chunk-snapshot-go-ro-")
	must(err)
	defer os.RemoveAll(temp)
	c.tempDir = temp
	copyDir(input, temp)
	c.queries(&p, func() (queryable, func()) {
		db, err := tsdb.OpenDBReadOnly(temp, "", logger)
		must(err)
		return db, func() { must(db.Close()) }
	})
	p.SnapshotDeleted = !snapshotsPresent(temp) && snapshotsPresent(input)
	return p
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
	must(os.Mkdir(root, 0o755))
	f, err := os.OpenFile(filepath.Join(root, "cases.jsonl"), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o644)
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)
	work := filepath.Join(root, "work")
	must(os.Mkdir(work, 0o755))
	for i, in := range inputs() {
		dir := filepath.Join(work, strconv.Itoa(i))
		build(dir, in)
		fs, dirs := files(dir)
		r := result{Input: in, Files: fs, Dirs: dirs, Targets: targets, Points: []point{}, Chunks: []encoded{}}
		c := collector{r: &r, points: map[string]int{}, chunks: map[encoded]int{}}
		for _, spec := range policies {
			if spec.ReadOnly {
				r.Policies = append(r.Policies, c.readOnly(dir, spec))
			} else {
				r.Policies = append(r.Policies, c.defaultDB(dir, spec))
			}
		}
		must(enc.Encode(r))
		must(os.RemoveAll(dir))
	}
	must(os.Remove(work))
	must(f.Sync())
	fmt.Fprintln(os.Stderr, "complete", len(inputs()), "inputs")
}
