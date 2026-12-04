// generate-write-api-fixtures runs scripted appender sessions against a real Go
// TSDB and records every Append/Commit result and query dump. It is the oracle
// for the Rust write path (appender, WAL/WBL, isolation, out-of-order).
// Run from an export of Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11:
//
//	go run /path/to/prometheus.rs/crates/tsdb/tools/generate-write-api-fixtures.go generate NEW_OUTPUT_DIRECTORY
//	go run /path/to/prometheus.rs/crates/tsdb/tools/generate-write-api-fixtures.go read DATA_DIRECTORY OPTIONS_JSON
//
// See testdata/tsdb/write-api/README.md for the script and result formats.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/common/model"

	"github.com/prometheus/prometheus/model/exemplar"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/metadata"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"github.com/prometheus/prometheus/util/compression"
)

const (
	pinnedCommit = "bd517f6636ce1b6263dada9dfecb3fe92c84d96f"
	pinnedGo     = "go1.26.11"
	// T0 is 2023-11-14T22:13:20Z, aligned on a 2h chunk range boundary.
	t0     = int64(1699999200000)
	second = int64(1000)
	minute = 60 * second
	hour   = 60 * minute
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// Options are the per-script TSDB overrides on top of tsdb.DefaultOptions.
type Options struct {
	OOOWindow       int64 `json:"out_of_order_time_window_ms"`
	OOOCapMax       int64 `json:"out_of_order_cap_max"`
	StoreST         bool  `json:"store_st"`
	SamplesPerChunk int   `json:"samples_per_chunk"`
	MaxExemplars    int64 `json:"max_exemplars"`
	// Compaction scenarios only: block ranges, retention, WAL segment size,
	// and dumps of the blocks and WAL, WBL and head chunk file names.
	MinBlockMs     int64  `json:"min_block_duration_ms,omitempty"`
	MaxBlockMs     int64  `json:"max_block_duration_ms,omitempty"`
	RetentionMs    *int64 `json:"retention_duration_ms,omitempty"`
	MaxBytes       int64  `json:"max_bytes,omitempty"`
	WALSegmentSize int    `json:"wal_segment_size,omitempty"`
	Compaction     bool   `json:"compaction,omitempty"`
	// MmapOnCommit calls DB.ForceHeadMMap after every successful commit.
	// Go has no such option: it stands for a Rust head chunk m-map
	// interval of zero, which m-maps from every commit with samples.
	MmapOnCommit bool `json:"mmap_on_commit,omitempty"`
	// WALCompression is the WAL record compression: "snappy", or empty for
	// none. Checkpoints use the compression of the WAL.
	WALCompression string `json:"wal_compression,omitempty"`
}

func defaultOptions() Options {
	return Options{OOOCapMax: 32, SamplesPerChunk: 120}
}

func (o Options) tsdbOptions() *tsdb.Options {
	opts := tsdb.DefaultOptions()
	// Single-threaded WAL/WBL replay keeps concurrent appendChunkAndMmap
	// writes to chunks_head in deterministic WAL order, and a long reload
	// interval prevents background mmapHeadChunks ticks during slow runs.
	opts.WALReplayConcurrency = 1
	opts.BlockReloadInterval = 24 * time.Hour
	opts.OutOfOrderTimeWindow = o.OOOWindow
	opts.OutOfOrderCapMax = o.OOOCapMax
	opts.SamplesPerChunk = o.SamplesPerChunk
	if o.StoreST {
		// Mirrors --enable-feature=st-storage: ST storage requires XOR2 floats.
		opts.EnableSTStorage = true
		opts.FloatChunkEncoding = chunkenc.EncXOR2
		opts.EnableHistogramSTEncoding = true
	}
	if o.MaxExemplars > 0 {
		opts.EnableExemplarStorage = true
		opts.MaxExemplars = o.MaxExemplars
	}
	if o.MinBlockMs > 0 {
		opts.MinBlockDuration = o.MinBlockMs
	}
	if o.MaxBlockMs > 0 {
		opts.MaxBlockDuration = o.MaxBlockMs
	}
	if o.RetentionMs != nil {
		opts.RetentionDuration = *o.RetentionMs
	}
	opts.MaxBytes = o.MaxBytes
	if o.WALSegmentSize > 0 {
		opts.WALSegmentSize = o.WALSegmentSize
	}
	switch o.WALCompression {
	case "":
	case "snappy":
		opts.WALCompression = compression.Snappy
	default:
		panic("bad wal_compression " + o.WALCompression)
	}
	return opts
}

// Exemplar is the script and dump form of an exemplar.
type Exemplar struct {
	Labels [][2]string `json:"labels"`
	Value  string      `json:"value"`
	T      int64       `json:"t"`
}

// Meta is the script form of metric metadata.
type Meta struct {
	Type string `json:"type"`
	Unit string `json:"unit"`
	Help string `json:"help"`
}

// Op is one script step.
type Op struct {
	Op         string          `json:"op"`
	App        int             `json:"app,omitempty"`
	Q          int             `json:"q,omitempty"`
	Labels     *[][2]string    `json:"labels,omitempty"`
	T          *int64          `json:"t,omitempty"`
	ST         *int64          `json:"st,omitempty"`
	Kind       string          `json:"kind,omitempty"`
	Value      json.RawMessage `json:"value,omitempty"`
	DiscardOOO bool            `json:"discard_ooo,omitempty"`
	Exemplar   *Exemplar       `json:"exemplar,omitempty"`
	Metadata   *Meta           `json:"metadata,omitempty"`
	// A bulk op appends the float Value at T to the series Labels plus
	// i="From" to i="Count-1".
	From  int `json:"from,omitempty"`
	Count int `json:"count,omitempty"`
	// A delete op calls DB.Delete(Mint, Maxt, Matchers...); each matcher
	// is [type, name, value] with type =, !=, =~ or !~.
	Mint     *int64       `json:"mint,omitempty"`
	Maxt     *int64       `json:"maxt,omitempty"`
	Matchers *[][3]string `json:"matchers,omitempty"`
}

// Sample is one dumped sample.
type Sample struct {
	T     int64           `json:"t"`
	ST    int64           `json:"st"`
	Type  string          `json:"type"`
	Value json.RawMessage `json:"value"`
}

// Series is one dumped series.
type Series struct {
	Labels  [][2]string `json:"labels"`
	Samples []Sample    `json:"samples"`
}

// ExemplarSeries is the exemplar dump of one series.
type ExemplarSeries struct {
	Labels    [][2]string `json:"labels"`
	Exemplars []Exemplar  `json:"exemplars"`
}

// HeadRange is the head time range at dump time.
type HeadRange struct {
	MinTime int64 `json:"min_time"`
	MaxTime int64 `json:"max_time"`
}

// Dump is a full query of the database.
type Dump struct {
	Series    []Series          `json:"series"`
	Head      *HeadRange        `json:"head,omitempty"`
	Exemplars *[]ExemplarSeries `json:"exemplars,omitempty"`
	Files     *DirState         `json:"files,omitempty"`
}

// BlockDump describes one persisted block without its random ULID.
type BlockDump struct {
	MinTime    int64             `json:"min_time"`
	MaxTime    int64             `json:"max_time"`
	Level      int               `json:"level"`
	Sources    int               `json:"sources"`
	Parents    int               `json:"parents"`
	Hints      []string          `json:"hints"`
	NumSamples uint64            `json:"num_samples"`
	NumSeries  uint64            `json:"num_series"`
	NumChunks  uint64            `json:"num_chunks"`
	Digests    map[string]string `json:"digests"`
	// Deletion scenarios only: meta.json numTombstones and the decoded
	// tombstones as [ref, mint, maxt] by reference, in interval order. Go
	// writes the tombstones file in map order, so with more than one series
	// its digest is left out of Digests.
	NumTombstones uint64     `json:"num_tombstones,omitempty"`
	Tombstones    [][3]int64 `json:"tombstones,omitempty"`
}

// DirState lists the blocks and the WAL, WBL and head chunk file names.
type DirState struct {
	Blocks     []BlockDump `json:"blocks"`
	WAL        []string    `json:"wal"`
	WBL        []string    `json:"wbl"`
	ChunksHead []string    `json:"chunks_head"`
}

// names lists the entries below dir, recursively, as slash-separated paths.
func names(dir string) []string {
	out := []string{}
	_ = filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil || path == dir || d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		must(err)
		out = append(out, filepath.ToSlash(rel))
		return nil
	})
	sort.Strings(out)
	return out
}

// dirState hashes every block file except meta.json and lists log files.
func dirState(dir string) *DirState {
	st := &DirState{Blocks: []BlockDump{}, WAL: names(filepath.Join(dir, "wal")), WBL: names(filepath.Join(dir, "wbl")), ChunksHead: names(filepath.Join(dir, "chunks_head"))}
	entries, err := os.ReadDir(dir)
	must(err)
	for _, e := range entries {
		data, err := os.ReadFile(filepath.Join(dir, e.Name(), "meta.json"))
		if err != nil {
			continue
		}
		var meta tsdb.BlockMeta
		must(json.Unmarshal(data, &meta))
		b := BlockDump{
			MinTime: meta.MinTime, MaxTime: meta.MaxTime, Level: meta.Compaction.Level,
			Sources: len(meta.Compaction.Sources), Parents: len(meta.Compaction.Parents),
			Hints: append([]string{}, meta.Compaction.Hints...), NumSamples: meta.Stats.NumSamples,
			NumSeries: meta.Stats.NumSeries, NumChunks: meta.Stats.NumChunks, Digests: map[string]string{},
		}
		b.NumTombstones = meta.Stats.NumTombstones
		stones, _, err := tombstones.ReadTombstones(filepath.Join(dir, e.Name()))
		must(err)
		refs := map[storage.SeriesRef]bool{}
		must(stones.Iter(func(ref storage.SeriesRef, ivs tombstones.Intervals) error {
			refs[ref] = true
			for _, iv := range ivs {
				b.Tombstones = append(b.Tombstones, [3]int64{int64(ref), iv.Mint, iv.Maxt})
			}
			return nil
		}))
		// Stable: intervals of one reference keep their order.
		sort.SliceStable(b.Tombstones, func(i, j int) bool { return b.Tombstones[i][0] < b.Tombstones[j][0] })
		for _, name := range names(filepath.Join(dir, e.Name())) {
			if name == "meta.json" || (name == "tombstones" && len(refs) > 1) {
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, e.Name(), name))
			must(err)
			sum := sha256.Sum256(data)
			b.Digests[name] = hex.EncodeToString(sum[:])
		}
		st.Blocks = append(st.Blocks, b)
	}
	sort.Slice(st.Blocks, func(i, j int) bool {
		a, b := st.Blocks[i], st.Blocks[j]
		if a.MinTime != b.MinTime {
			return a.MinTime < b.MinTime
		}
		if a.MaxTime != b.MaxTime {
			return a.MaxTime < b.MaxTime
		}
		return a.Level < b.Level
	})
	return st
}

// Result is the Go outcome of one op.
type Result struct {
	Error string `json:"error"`
	Dump  *Dump  `json:"dump,omitempty"`
}

// Scenario is a script plus the Go results, parallel to Ops.
type Scenario struct {
	Name    string   `json:"name"`
	Options Options  `json:"options"`
	Ops     []Op     `json:"ops"`
	Results []Result `json:"results,omitempty"`
	// SHA-256 of every file Go left in wal/, wbl/ and chunks_head/ after the
	// last op and Close, keyed by relative path.
	Files map[string]string `json:"files,omitempty"`
}

// fileDigests hashes the WAL, WBL and head chunk files of a closed database.
func fileDigests(dir string) map[string]string {
	out := map[string]string{}
	for _, sub := range []string{"wal", "wbl", "chunks_head"} {
		entries, err := os.ReadDir(filepath.Join(dir, sub))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		must(err)
		for _, e := range entries {
			if e.IsDir() {
				// Checkpoints: hash their segments too.
				inner, err := os.ReadDir(filepath.Join(dir, sub, e.Name()))
				must(err)
				for _, f := range inner {
					data, err := os.ReadFile(filepath.Join(dir, sub, e.Name(), f.Name()))
					must(err)
					sum := sha256.Sum256(data)
					out[sub+"/"+e.Name()+"/"+f.Name()] = hex.EncodeToString(sum[:])
				}
				continue
			}
			data, err := os.ReadFile(filepath.Join(dir, sub, e.Name()))
			must(err)
			sum := sha256.Sum256(data)
			out[sub+"/"+e.Name()] = hex.EncodeToString(sum[:])
		}
	}
	return out
}

// Encoding helpers, shared with testdata/tsdb/wal-records.json.

type object = map[string]any

func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func raw(v any) json.RawMessage {
	b, err := json.Marshal(v)
	must(err)
	return b
}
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

// Decoding helpers for scripts.

func unbits(s string) float64 {
	if len(s) != 16 {
		panic("float bits must have 16 hex digits: " + s)
	}
	u, err := strconv.ParseUint(s, 16, 64)
	must(err)
	return math.Float64frombits(u)
}

type histJSON struct {
	Hint            uint8             `json:"hint"`
	Schema          int32             `json:"schema"`
	ZeroThreshold   string            `json:"zero_threshold"`
	ZeroCount       json.RawMessage   `json:"zero_count"`
	Count           json.RawMessage   `json:"count"`
	Sum             string            `json:"sum"`
	PositiveSpans   []histogram.Span  `json:"positive_spans"`
	NegativeSpans   []histogram.Span  `json:"negative_spans"`
	PositiveBuckets []json.RawMessage `json:"positive_buckets"`
	NegativeBuckets []json.RawMessage `json:"negative_buckets"`
	CustomValues    []string          `json:"custom_values"`
}

func strictUnmarshal(b []byte, v any) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.DisallowUnknownFields()
	must(d.Decode(v))
}
func unspans(v []histogram.Span) []histogram.Span {
	if len(v) == 0 {
		return nil
	}
	return v
}
func unfloats(v []string) []float64 {
	if len(v) == 0 {
		return nil
	}
	out := make([]float64, len(v))
	for i, s := range v {
		out[i] = unbits(s)
	}
	return out
}
func rawUint(b json.RawMessage) uint64 {
	u, err := strconv.ParseUint(string(b), 10, 64)
	must(err)
	return u
}
func rawInt(b json.RawMessage) int64 {
	i, err := strconv.ParseInt(string(b), 10, 64)
	must(err)
	return i
}
func rawFloat(b json.RawMessage) float64 {
	var s string
	must(json.Unmarshal(b, &s))
	return unbits(s)
}
func parseHist(b json.RawMessage) *histogram.Histogram {
	var j histJSON
	strictUnmarshal(b, &j)
	h := &histogram.Histogram{CounterResetHint: histogram.CounterResetHint(j.Hint), Schema: j.Schema, ZeroThreshold: unbits(j.ZeroThreshold), ZeroCount: rawUint(j.ZeroCount), Count: rawUint(j.Count), Sum: unbits(j.Sum), PositiveSpans: unspans(j.PositiveSpans), NegativeSpans: unspans(j.NegativeSpans), CustomValues: unfloats(j.CustomValues)}
	for _, x := range j.PositiveBuckets {
		h.PositiveBuckets = append(h.PositiveBuckets, rawInt(x))
	}
	for _, x := range j.NegativeBuckets {
		h.NegativeBuckets = append(h.NegativeBuckets, rawInt(x))
	}
	return h
}
func parseFloatHist(b json.RawMessage) *histogram.FloatHistogram {
	var j histJSON
	strictUnmarshal(b, &j)
	h := &histogram.FloatHistogram{CounterResetHint: histogram.CounterResetHint(j.Hint), Schema: j.Schema, ZeroThreshold: unbits(j.ZeroThreshold), ZeroCount: rawFloat(j.ZeroCount), Count: rawFloat(j.Count), Sum: unbits(j.Sum), PositiveSpans: unspans(j.PositiveSpans), NegativeSpans: unspans(j.NegativeSpans), CustomValues: unfloats(j.CustomValues)}
	for _, x := range j.PositiveBuckets {
		h.PositiveBuckets = append(h.PositiveBuckets, rawFloat(x))
	}
	for _, x := range j.NegativeBuckets {
		h.NegativeBuckets = append(h.NegativeBuckets, rawFloat(x))
	}
	return h
}

// toLabels keeps duplicates and empty values so Go can validate them.
func toLabels(p [][2]string) labels.Labels {
	ls := make([]labels.Label, 0, len(p))
	for _, l := range p {
		ls = append(ls, labels.Label{Name: l[0], Value: l[1]})
	}
	return labels.New(ls...)
}

func classify(err error) string {
	var herr histogram.Error
	switch {
	case err == nil:
		return ""
	case errors.Is(err, storage.ErrOutOfOrderSample):
		return "out_of_order"
	case errors.Is(err, storage.ErrOutOfBounds):
		return "out_of_bounds"
	case errors.Is(err, storage.ErrTooOldSample):
		return "too_old"
	case errors.Is(err, storage.ErrDuplicateSampleForTimestamp):
		return "duplicate"
	case errors.Is(err, storage.ErrOutOfOrderExemplar):
		return "out_of_order_exemplar"
	case errors.Is(err, storage.ErrDuplicateExemplar):
		return "duplicate_exemplar"
	case errors.Is(err, storage.ErrExemplarLabelLength):
		return "exemplar_labels_too_long"
	case errors.Is(err, storage.ErrExemplarsDisabled):
		return "exemplars_disabled"
	case errors.Is(err, tsdb.ErrInvalidSample) && strings.Contains(err.Error(), "empty labelset"):
		return "empty_labels"
	case errors.Is(err, tsdb.ErrInvalidSample) && strings.Contains(err.Error(), "is not unique"):
		return "duplicate_label_names"
	case errors.As(err, &herr):
		return "invalid_histogram"
	case strings.HasPrefix(err.Error(), "unknown HeadSeriesRef when trying to add exemplar"),
		strings.HasPrefix(err.Error(), "unknown series when trying to add metadata"):
		// Exemplars and metadata for a series that Append never created.
		return "series_not_found"
	}
	return "other:" + err.Error()
}

// Database access.

var matchAll = labels.MustNewMatcher(labels.MatchEqual, "", "")

func dumpQuerier(q storage.Querier) []Series {
	out := []Series{}
	set := q.Select(context.Background(), true, nil, matchAll)
	for set.Next() {
		s := set.At()
		series := Series{Labels: pairs(s.Labels()), Samples: []Sample{}}
		it := s.Iterator(nil)
		for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
			smp := Sample{T: it.AtT(), ST: it.AtST()}
			switch typ {
			case chunkenc.ValFloat:
				_, v := it.At()
				smp.Type, smp.Value = "float", raw(bits(v))
			case chunkenc.ValHistogram:
				_, h := it.AtHistogram(nil)
				smp.Type, smp.Value = "histogram", raw(hist(h))
			case chunkenc.ValFloatHistogram:
				_, h := it.AtFloatHistogram(nil)
				smp.Type, smp.Value = "float_histogram", raw(fhist(h))
			default:
				panic(fmt.Sprintf("unexpected value type %v", typ))
			}
			series.Samples = append(series.Samples, smp)
		}
		must(it.Err())
		out = append(out, series)
	}
	must(set.Err())
	return out
}

func dumpDB(db *tsdb.DB, o Options, series []Series) *Dump {
	d := &Dump{Series: series}
	if o.Compaction {
		d.Files = dirState(db.Dir())
	}
	if mint, maxt := db.Head().MinTime(), db.Head().MaxTime(); mint <= maxt {
		d.Head = &HeadRange{MinTime: mint, MaxTime: maxt}
	}
	if o.MaxExemplars > 0 {
		eq, err := db.ExemplarQuerier(context.Background())
		must(err)
		res, err := eq.Select(math.MinInt64, math.MaxInt64, []*labels.Matcher{matchAll})
		must(err)
		sort.Slice(res, func(i, j int) bool { return labels.Compare(res[i].SeriesLabels, res[j].SeriesLabels) < 0 })
		ex := []ExemplarSeries{}
		for _, r := range res {
			s := ExemplarSeries{Labels: pairs(r.SeriesLabels), Exemplars: []Exemplar{}}
			for _, e := range r.Exemplars {
				s.Exemplars = append(s.Exemplars, Exemplar{Labels: pairs(e.Labels), Value: bits(e.Value), T: e.Ts})
			}
			ex = append(ex, s)
		}
		d.Exemplars = &ex
	}
	return d
}

func fullDump(db *tsdb.DB, o Options) *Dump {
	q, err := db.Querier(math.MinInt64, math.MaxInt64)
	must(err)
	series := dumpQuerier(q)
	must(q.Close())
	return dumpDB(db, o, series)
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

func openDB(dir string, o Options) *tsdb.DB {
	db, err := tsdb.Open(dir, logger, nil, o.tsdbOptions(), nil)
	must(err)
	// Background compaction would make results timing dependent.
	db.DisableCompactions()
	return db
}

// appender is either a V1 or a V2 appender; see usesV2.
type appender struct {
	v1 storage.Appender
	v2 storage.AppenderV2
}

// usesV2 reports whether any append of appender id carries a start timestamp.
// Only AppenderV2 can store ST at this commit.
func usesV2(ops []Op, id int) bool {
	for _, op := range ops {
		if op.App == id && op.Op == "append" && op.ST != nil && *op.ST != 0 {
			return true
		}
	}
	return false
}

func run(dir string, sc *Scenario) {
	db := openDB(dir, sc.Options)
	apps := map[int]*appender{}
	queriers := map[int]storage.Querier{}
	var compacting chan error
	ctx := context.Background()
	for _, op := range sc.Ops {
		var err error
		var dump *Dump
		a := apps[op.App]
		switch op.Op {
		case "appender":
			if _, ok := apps[op.App]; ok || op.App == 0 {
				panic("bad appender id")
			}
			if usesV2(sc.Ops, op.App) {
				apps[op.App] = &appender{v2: db.AppenderV2(ctx)}
			} else {
				apps[op.App] = &appender{v1: db.Appender(ctx)}
			}
		case "append":
			ls := toLabels(*op.Labels)
			var v float64
			var h *histogram.Histogram
			var fh *histogram.FloatHistogram
			switch op.Kind {
			case "float":
				var s string
				must(json.Unmarshal(op.Value, &s))
				v = unbits(s)
			case "histogram":
				h = parseHist(op.Value)
			case "float_histogram":
				fh = parseFloatHist(op.Value)
			default:
				panic("bad kind " + op.Kind)
			}
			st := int64(0)
			if op.ST != nil {
				st = *op.ST
			}
			if a.v2 != nil {
				_, err = a.v2.Append(0, ls, st, *op.T, v, h, fh, storage.AOptions{RejectOutOfOrder: op.DiscardOOO})
				break
			}
			if st != 0 {
				panic("V1 appender with ST")
			}
			if op.DiscardOOO {
				a.v1.SetOptions(&storage.AppendOptions{DiscardOutOfOrder: true})
			}
			if h == nil && fh == nil {
				_, err = a.v1.Append(0, ls, *op.T, v)
			} else {
				_, err = a.v1.AppendHistogram(0, ls, *op.T, h, fh)
			}
			if op.DiscardOOO {
				a.v1.SetOptions(nil)
			}
		case "bulk":
			var s string
			must(json.Unmarshal(op.Value, &s))
			v := unbits(s)
			for i := op.From; i < op.Count && err == nil; i++ {
				ls := toLabels(append(append([][2]string{}, *op.Labels...), [2]string{"i", strconv.Itoa(i)}))
				_, err = a.v1.Append(0, ls, *op.T, v)
			}
		case "exemplar":
			e := exemplar.Exemplar{Labels: toLabels(op.Exemplar.Labels), Value: unbits(op.Exemplar.Value), Ts: op.Exemplar.T, HasTs: true}
			if a.v2 != nil {
				_, err = a.v2.(storage.ExemplarAppenderV2).AppendExemplars(0, toLabels(*op.Labels), []exemplar.Exemplar{e})
			} else {
				_, err = a.v1.AppendExemplar(0, toLabels(*op.Labels), e)
			}
		case "metadata":
			if a.v2 != nil {
				panic("metadata on an AppenderV2 is not scripted")
			}
			_, err = a.v1.UpdateMetadata(0, toLabels(*op.Labels), metadata.Metadata{Type: model.MetricType(op.Metadata.Type), Unit: op.Metadata.Unit, Help: op.Metadata.Help})
		case "commit", "rollback":
			if a.v2 != nil {
				if op.Op == "commit" {
					err = a.v2.Commit()
				} else {
					err = a.v2.Rollback()
				}
			} else {
				if op.Op == "commit" {
					err = a.v1.Commit()
				} else {
					err = a.v1.Rollback()
				}
			}
			if op.Op == "commit" && err == nil && sc.Options.MmapOnCommit {
				db.ForceHeadMMap()
			}
			delete(apps, op.App)
		case "querier":
			if _, ok := queriers[op.Q]; ok || op.Q == 0 {
				panic("bad querier id")
			}
			queriers[op.Q], err = db.Querier(math.MinInt64, math.MaxInt64)
			must(err)
		case "read":
			q := queriers[op.Q]
			dump = dumpDB(db, sc.Options, dumpQuerier(q))
			must(q.Close())
			delete(queriers, op.Q)
		case "dump":
			dump = fullDump(db, sc.Options)
		case "compact":
			err = db.Compact(ctx)
		case "delete":
			ms := []*labels.Matcher{}
			for _, m := range *op.Matchers {
				types := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}
				t, ok := types[m[0]]
				if !ok {
					panic("bad matcher type " + m[0])
				}
				ms = append(ms, labels.MustNewMatcher(t, m[1], m[2]))
			}
			err = db.Delete(ctx, *op.Mint, *op.Maxt, ms...)
		case "clean_tombstones":
			err = db.CleanTombstones()
		case "mmap":
			// The minute loop's m-mapping of completed head chunks.
			db.ForceHeadMMap()
		case "compact_start":
			// Compact concurrently; head compaction waits for open
			// appenders overlapping the block, as DB.Compact does.
			compacting = make(chan error, 1)
			go func() { compacting <- db.Compact(ctx) }()
			time.Sleep(time.Second)
		case "compact_wait":
			err = <-compacting
			compacting = nil
		case "reopen":
			if len(apps) != 0 || len(queriers) != 0 {
				panic("reopen with open appenders or queriers")
			}
			must(db.Close())
			db = openDB(dir, sc.Options)
		default:
			panic("unknown op " + op.Op)
		}
		sc.Results = append(sc.Results, Result{Error: classify(err), Dump: dump})
	}
	if len(apps) != 0 || len(queriers) != 0 {
		panic(sc.Name + ": unfinished appenders or queriers")
	}
	must(db.Close())
}

// Script builders.

type builder struct {
	sc Scenario
}

func scenario(name string, o Options) *builder {
	return &builder{sc: Scenario{Name: name, Options: o, Ops: []Op{}}}
}

func lbl(kv ...string) [][2]string {
	out := [][2]string{}
	for i := 0; i < len(kv); i += 2 {
		out = append(out, [2]string{kv[i], kv[i+1]})
	}
	return out
}
func metric(name string, kv ...string) [][2]string {
	return lbl(append([]string{"__name__", name}, kv...)...)
}
func i64(v int64) *int64 { return &v }

func (b *builder) add(op Op) *builder { b.sc.Ops = append(b.sc.Ops, op); return b }
func (b *builder) appender(n int) *builder {
	return b.add(Op{Op: "appender", App: n})
}
func (b *builder) commit(n int) *builder   { return b.add(Op{Op: "commit", App: n}) }
func (b *builder) rollback(n int) *builder { return b.add(Op{Op: "rollback", App: n}) }
func (b *builder) querier(q int) *builder  { return b.add(Op{Op: "querier", Q: q}) }
func (b *builder) read(q int) *builder     { return b.add(Op{Op: "read", Q: q}) }
func (b *builder) dump() *builder          { return b.add(Op{Op: "dump"}) }
func (b *builder) reopen() *builder        { return b.add(Op{Op: "reopen"}) }
func (b *builder) reopenDump() *builder    { return b.reopen().dump() }
func (b *builder) compact() *builder       { return b.add(Op{Op: "compact"}) }
func (b *builder) bulk(n int, ls [][2]string, from, count int, t int64, v float64) *builder {
	l := ls
	return b.add(Op{Op: "bulk", App: n, Labels: &l, From: from, Count: count, T: i64(t), Value: raw(bits(v))})
}
func (b *builder) mmap() *builder         { return b.add(Op{Op: "mmap"}) }
func (b *builder) compactStart() *builder { return b.add(Op{Op: "compact_start"}) }
func (b *builder) compactWait() *builder  { return b.add(Op{Op: "compact_wait"}) }
func (b *builder) del(mint, maxt int64, ms ...[3]string) *builder {
	// No matchers is [], not null.
	ms = append([][3]string{}, ms...)
	return b.add(Op{Op: "delete", Mint: &mint, Maxt: &maxt, Matchers: &ms})
}
func (b *builder) cleanTombstones() *builder { return b.add(Op{Op: "clean_tombstones"}) }

func (b *builder) sample(n int, ls [][2]string, st, t int64, kind string, v json.RawMessage, discard bool) *builder {
	l := ls
	return b.add(Op{Op: "append", App: n, Labels: &l, T: i64(t), ST: i64(st), Kind: kind, Value: v, DiscardOOO: discard})
}
func (b *builder) f(n int, ls [][2]string, t int64, v float64) *builder {
	return b.sample(n, ls, 0, t, "float", raw(bits(v)), false)
}
func (b *builder) fbits(n int, ls [][2]string, t int64, u uint64) *builder {
	return b.f(n, ls, t, math.Float64frombits(u))
}
func (b *builder) fst(n int, ls [][2]string, st, t int64, v float64) *builder {
	return b.sample(n, ls, st, t, "float", raw(bits(v)), false)
}
func (b *builder) fdiscard(n int, ls [][2]string, t int64, v float64) *builder {
	return b.sample(n, ls, 0, t, "float", raw(bits(v)), true)
}
func (b *builder) h(n int, ls [][2]string, t int64, h *histogram.Histogram) *builder {
	return b.sample(n, ls, 0, t, "histogram", raw(hist(h)), false)
}
func (b *builder) hst(n int, ls [][2]string, st, t int64, h *histogram.Histogram) *builder {
	return b.sample(n, ls, st, t, "histogram", raw(hist(h)), false)
}
func (b *builder) fh(n int, ls [][2]string, t int64, h *histogram.FloatHistogram) *builder {
	return b.sample(n, ls, 0, t, "float_histogram", raw(fhist(h)), false)
}
func (b *builder) fhst(n int, ls [][2]string, st, t int64, h *histogram.FloatHistogram) *builder {
	return b.sample(n, ls, st, t, "float_histogram", raw(fhist(h)), false)
}
func (b *builder) exemplar(n int, ls [][2]string, t int64, v float64, el [][2]string) *builder {
	l := ls
	return b.add(Op{Op: "exemplar", App: n, Labels: &l, Exemplar: &Exemplar{Labels: el, Value: bits(v), T: t}})
}
func (b *builder) metadata(n int, ls [][2]string, typ, unit, help string) *builder {
	l := ls
	return b.add(Op{Op: "metadata", App: n, Labels: &l, Metadata: &Meta{Type: typ, Unit: unit, Help: help}})
}

// floatsTx appends one float per timestamp in its own appender and commits.
func (b *builder) floatsTx(n int, ls [][2]string, ts ...int64) *builder {
	b.appender(n)
	for _, t := range ts {
		b.f(n, ls, t, float64(t-t0)/1000)
	}
	return b.commit(n)
}

// Histogram builders.

func deltas(c []uint64) []int64 {
	out := []int64{}
	prev := int64(0)
	for _, x := range c {
		out = append(out, int64(x)-prev)
		prev = int64(x)
	}
	return out
}

// ih builds an exponential integer histogram from absolute bucket counts.
func ih(schema int32, zc uint64, pos, neg []uint64, sum float64) *histogram.Histogram {
	h := &histogram.Histogram{Schema: schema, ZeroThreshold: 0.001, ZeroCount: zc, Count: zc, Sum: sum}
	if len(pos) > 0 {
		h.PositiveSpans = []histogram.Span{{Offset: -1, Length: uint32(len(pos))}}
		h.PositiveBuckets = deltas(pos)
	}
	if len(neg) > 0 {
		h.NegativeSpans = []histogram.Span{{Offset: 2, Length: uint32(len(neg))}}
		h.NegativeBuckets = deltas(neg)
	}
	for _, c := range append(append([]uint64{}, pos...), neg...) {
		h.Count += c
	}
	return h
}

// cb builds a custom-bucket integer histogram (schema -53).
func cb(pos []uint64, bounds []float64, sum float64) *histogram.Histogram {
	h := &histogram.Histogram{Schema: histogram.CustomBucketsSchema, Sum: sum, CustomValues: bounds, PositiveSpans: []histogram.Span{{Offset: 0, Length: uint32(len(pos))}}, PositiveBuckets: deltas(pos)}
	for _, c := range pos {
		h.Count += c
	}
	return h
}

func gauge(h *histogram.Histogram) *histogram.Histogram {
	h = h.Copy()
	h.CounterResetHint = histogram.GaugeType
	return h
}

func fl(h *histogram.Histogram) *histogram.FloatHistogram { return h.ToFloat(nil) }

func fgauge(h *histogram.FloatHistogram) *histogram.FloatHistogram {
	h = h.Copy()
	h.CounterResetHint = histogram.GaugeType
	return h
}

// Deterministic generator for the pseudo-random scenarios.

type rng uint64

func (r *rng) next() uint64 {
	*r += 0x9e3779b97f4a7c15
	z := uint64(*r)
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}
func (r *rng) n(k int) int              { return int(r.next() % uint64(k)) }
func (r *rng) chance(p int) bool        { return r.n(100) < p }
func (r *rng) between(a, b int64) int64 { return a + int64(r.next()%uint64(b-a+1)) }

func randomScenario(seed uint64, window int64, cap int64, appends int) *builder {
	o := defaultOptions()
	o.OOOWindow = window
	o.OOOCapMax = cap
	o.SamplesPerChunk = 40
	b := scenario(fmt.Sprintf("random_seed_%d_window_%d_cap_%d", seed, window, cap), o)
	r := rng(seed)
	type rs struct {
		ls     [][2]string
		kind   string
		counts []uint64
		custom bool
	}
	series := []*rs{
		{ls: metric("rand_float", "i", "0"), kind: "float"},
		{ls: metric("rand_float", "i", "1"), kind: "float"},
		{ls: metric("rand_float", "i", "2"), kind: "float"},
		{ls: metric("rand_hist", "i", "0"), kind: "histogram", counts: []uint64{1, 2, 3}},
		{ls: metric("rand_hist", "i", "1"), kind: "histogram", counts: []uint64{0, 4}, custom: true},
		{ls: metric("rand_fhist", "i", "0"), kind: "float_histogram", counts: []uint64{2, 2}},
		{ls: metric("rand_mixed", "i", "0"), kind: "float"},
	}
	cursor := t0
	nextApp := 1
	nextQ := 1
	open := []int{}
	openQ := []int{}
	done := 0
	for done < appends || len(open) > 0 || len(openQ) > 0 {
		switch {
		case done < appends && (len(open) == 0 || (len(open) < 2 && r.chance(5))):
			b.appender(nextApp)
			open = append(open, nextApp)
			nextApp++
		case done < appends && r.chance(90):
			app := open[r.n(len(open))]
			s := series[r.n(len(series))]
			if s.ls[0][1] == "rand_mixed" && r.chance(20) {
				if s.kind == "float" {
					s.kind = "histogram"
				} else {
					s.kind = "float"
				}
			}
			var t int64
			switch x := r.n(100); {
			case x < 70:
				cursor += r.between(1, 30) * second
				t = cursor
			case x < 80:
				t = cursor
			case x < 95:
				t = cursor - r.between(1, 45)*minute
			default:
				t = cursor - r.between(1, 3)*hour
			}
			if r.chance(3) {
				b.fbits(app, s.ls, t, value.StaleNaN)
			} else {
				switch s.kind {
				case "float":
					b.f(app, s.ls, t, float64(r.n(1000))/8)
				default:
					if r.chance(10) {
						for i := range s.counts {
							s.counts[i] = uint64(r.n(3))
						}
					} else {
						for i := range s.counts {
							s.counts[i] += uint64(r.n(3))
						}
					}
					var h *histogram.Histogram
					if s.custom {
						h = cb(s.counts, []float64{0.5}[:len(s.counts)-1], float64(r.n(100)))
					} else {
						h = ih(int32(r.n(3)), 1, s.counts, nil, float64(r.n(100)))
					}
					if s.kind == "float_histogram" {
						b.fh(app, s.ls, t, fl(h))
					} else {
						b.h(app, s.ls, t, h)
					}
				}
			}
			done++
		case len(open) > 0:
			i := r.n(len(open))
			if r.chance(80) {
				b.commit(open[i])
			} else {
				b.rollback(open[i])
			}
			open = append(open[:i], open[i+1:]...)
			if len(open) == 0 {
				switch {
				case len(openQ) > 0 && r.chance(50):
					b.read(openQ[0])
					openQ = openQ[1:]
				case done < appends && r.chance(15):
					b.querier(nextQ)
					openQ = append(openQ, nextQ)
					nextQ++
				case r.chance(15):
					b.dump()
				case len(openQ) == 0 && r.chance(8):
					b.reopen()
				}
			}
		default:
			b.read(openQ[0])
			openQ = openQ[1:]
		}
	}
	return b.dump().reopenDump()
}

func scenarios() []*builder {
	var out []*builder
	add := func(b *builder) { out = append(out, b) }
	d := defaultOptions()
	ooo := func(w int64) Options { o := defaultOptions(); o.OOOWindow = w; return o }
	a := metric("up", "job", "a")
	bb := metric("up", "job", "b")

	// In-order floats crossing the 120-sample chunk cut and a 2h chunk range boundary.
	{
		b := scenario("inorder_chunk_cut", d).appender(1)
		for i := int64(0); i < 300; i++ {
			b.f(1, a, t0+i*15*second, float64(i))
		}
		b.commit(1).dump().reopenDump()
		add(b)
	}
	{
		o := d
		o.SamplesPerChunk = 30
		b := scenario("inorder_small_chunks_many_commits", o)
		for c := int64(0); c < 10; c++ {
			b.appender(int(c + 1))
			for i := int64(0); i < 25; i++ {
				b.f(int(c+1), a, t0+(c*25+i)*10*second, float64(c*25+i)/3)
			}
			b.commit(int(c + 1))
		}
		add(b.dump().reopenDump())
	}
	{
		b := scenario("inorder_chunk_range_boundary", d).appender(1)
		for i := int64(-5); i < 5; i++ {
			b.f(1, a, t0+2*hour+i*minute, float64(i))
		}
		add(b.commit(1).dump().reopenDump())
	}
	// Exact duplicates are accepted and kept once.
	add(scenario("exact_duplicate", d).
		appender(1).f(1, a, t0, 1).commit(1).
		appender(2).f(2, a, t0, 1).commit(2).
		appender(3).f(3, a, t0+second, 2).f(3, a, t0+second, 2).commit(3).
		dump().reopenDump())
	// Different value at the same timestamp.
	add(scenario("duplicate_different_value", d).
		appender(1).f(1, a, t0, 1).commit(1).
		appender(2).f(2, a, t0, 2).commit(2).
		appender(3).f(3, a, t0+second, 1).f(3, a, t0+second, 2).commit(3).
		appender(4).f(4, a, t0+2*second, 1).commit(4).
		appender(5).fbits(5, a, t0+2*second, 0x8000000000000000).commit(5).
		dump().reopenDump())
	// NaN comparison is bitwise; stale NaN differs from ordinary NaN.
	add(scenario("nan_vs_stale_nan", d).
		appender(1).fbits(1, a, t0, 0x7ff8000000000001).commit(1).
		appender(2).fbits(2, a, t0, 0x7ff8000000000001).commit(2).
		appender(3).fbits(3, a, t0, value.StaleNaN).commit(3).
		appender(4).fbits(4, a, t0, 0x7ff8000000000002).commit(4).
		appender(5).fbits(5, a, t0+second, value.StaleNaN).commit(5).
		appender(6).fbits(6, a, t0+second, value.StaleNaN).commit(6).
		appender(7).fbits(7, a, t0+second, 0x7ff8000000000001).commit(7).
		dump().reopenDump())
	// Out-of-order without a window.
	add(scenario("out_of_order_without_window", d).
		floatsTx(1, a, t0+10*minute).
		appender(2).f(2, a, t0+5*minute, 7).f(2, bb, t0+5*minute, 8).f(2, a, t0+11*minute, 9).commit(2).
		dump().reopenDump())
	// Out of bounds: older than head maxt - 1h on a series whose own maxt is older.
	add(scenario("out_of_bounds", d).
		floatsTx(1, a, t0).
		floatsTx(2, bb, t0+3*hour).
		appender(3).f(3, a, t0+minute, 1).f(3, a, t0+2*hour-second, 2).f(3, a, t0+2*hour, 3).f(3, bb, t0+hour, 4).commit(3).
		dump().reopenDump())
	// Out-of-bounds bound is captured at appender creation.
	add(scenario("out_of_bounds_appender_snapshot", d).
		floatsTx(1, a, t0).
		appender(2).appender(3).
		f(3, bb, t0+3*hour, 1).commit(3).
		f(2, a, t0+minute, 2).commit(2).
		appender(4).f(4, a, t0+2*minute, 3).commit(4).
		dump().reopenDump())
	// OOO window: accept within, too_old beyond.
	add(scenario("ooo_window_accept_and_too_old", ooo(30*minute)).
		floatsTx(1, a, t0+hour).
		appender(2).f(2, a, t0+40*minute, 1).f(2, a, t0+30*minute, 2).f(2, a, t0+29*minute, 3).f(2, bb, t0, 4).commit(2).
		dump().
		appender(3).f(3, bb, t0-time30(), 5).f(3, a, t0+50*minute, 6).commit(3).
		dump().reopenDump())
	// OOO duplicates within the active OOO head chunk.
	add(scenario("ooo_duplicate_active_chunk", ooo(hour)).
		floatsTx(1, a, t0+hour).
		appender(2).f(2, a, t0+40*minute, 1).commit(2).
		appender(3).f(3, a, t0+40*minute, 2).commit(3).
		appender(4).f(4, a, t0+40*minute, 1).commit(4).
		appender(5).f(5, a, t0+30*minute, 5).f(5, a, t0+30*minute, 6).commit(5).
		dump().reopenDump().
		appender(6).f(6, a, t0+40*minute, 3).commit(6).
		dump())
	// OOO across cap boundaries.
	for _, cap := range []int64{1, 3, 32} {
		o := ooo(hour)
		o.OOOCapMax = cap
		b := scenario(fmt.Sprintf("ooo_cap_%d", cap), o).floatsTx(1, a, t0+hour)
		order := []int64{50, 10, 30, 20, 40, 5, 45, 15, 35, 25, 55, 1, 59, 2, 58, 3, 57, 4, 56, 6, 54, 7, 53, 8, 52, 9, 51, 11, 49, 12, 48, 13, 47, 14, 46, 16, 44, 17, 43, 18, 42}
		for i := 0; i < len(order); i += 7 {
			end := min(i+7, len(order))
			app := 2 + i/7
			b.appender(app)
			for _, m := range order[i:end] {
				b.f(app, a, t0+m*minute, float64(m))
			}
			b.commit(app)
		}
		add(b.dump().reopenDump())
	}
	// DiscardOutOfOrder rejects only OOO samples.
	add(scenario("discard_out_of_order", ooo(hour)).
		floatsTx(1, a, t0+hour).
		appender(2).fdiscard(2, a, t0+30*minute, 1).f(2, a, t0+31*minute, 2).fdiscard(2, a, t0+2*hour, 3).fdiscard(2, a, t0+2*hour, 3).commit(2).
		appender(3).fdiscard(3, bb, t0, 4).commit(3).
		dump().reopenDump())
	add(scenario("discard_out_of_order_without_window", d).
		floatsTx(1, a, t0+hour).
		appender(2).fdiscard(2, a, t0+30*minute, 1).fdiscard(2, a, t0+2*hour, 2).commit(2).
		dump())
	// Same-batch reordering.
	for _, w := range []int64{0, hour} {
		add(scenario(fmt.Sprintf("same_batch_reorder_window_%d", w), ooo(w)).
			appender(1).f(1, a, t0+200*second, 1).f(1, a, t0+150*second, 2).f(1, a, t0+250*second, 3).f(1, a, t0+250*second, 4).commit(1).
			appender(2).f(2, a, t0+300*second, 5).f(2, a, t0+100*second, 6).commit(2).
			dump().reopenDump())
	}
	// Two interleaved appenders on the same series committing in reverse order.
	for _, w := range []int64{0, hour} {
		add(scenario(fmt.Sprintf("interleaved_appenders_window_%d", w), ooo(w)).
			floatsTx(1, a, t0).
			appender(2).appender(3).
			f(2, a, t0+10*second, 1).f(3, a, t0+20*second, 2).f(2, a, t0+30*second, 3).f(3, a, t0+5*second, 4).f(3, a, t0+30*second, 5).
			commit(3).commit(2).
			dump().reopenDump())
	}
	// Two appenders on a series that does not exist yet.
	add(scenario("interleaved_appenders_new_series", d).
		appender(1).appender(2).
		f(1, a, t0+20*second, 1).f(2, a, t0+10*second, 2).
		commit(2).commit(1).
		dump().reopenDump())
	// Rollback, including a new series.
	add(scenario("rollback", d).
		floatsTx(1, a, t0).
		appender(2).f(2, a, t0+second, 1).f(2, bb, t0+second, 2).rollback(2).
		dump().
		appender(3).f(3, a, t0+second, 3).commit(3).
		dump().reopenDump())
	add(scenario("rollback_only_appender", d).
		appender(1).f(1, a, t0, 1).rollback(1).
		dump().
		appender(2).f(2, a, t0-hour, 2).commit(2).
		dump().reopenDump())
	add(scenario("rollback_ooo", ooo(hour)).
		floatsTx(1, a, t0+hour).
		appender(2).f(2, a, t0+30*minute, 1).f(2, bb, t0+30*minute, 2).rollback(2).
		dump().reopenDump())
	// Isolation.
	add(scenario("isolation_inorder", d).
		floatsTx(1, a, t0).
		querier(1).
		appender(2).f(2, a, t0+second, 1).f(2, bb, t0+second, 2).
		querier(2).
		commit(2).
		querier(3).
		read(1).read(2).read(3).dump().reopenDump())
	add(scenario("isolation_ooo", ooo(hour)).
		floatsTx(1, a, t0+hour).
		querier(1).
		appender(2).f(2, a, t0+30*minute, 1).f(2, a, t0+2*hour, 2).f(2, bb, t0+30*minute, 3).
		querier(2).
		commit(2).
		read(1).read(2).dump().reopenDump())
	add(scenario("isolation_rollback", d).
		floatsTx(1, a, t0).
		appender(2).f(2, a, t0+second, 1).
		querier(1).
		rollback(2).
		read(1).dump())
	// Integer histograms.
	{
		b := scenario("int_histograms", d).appender(1)
		for i := uint64(0); i < 10; i++ {
			b.h(1, metric("h"), t0+int64(i)*15*second, ih(1, i, []uint64{i, 2 * i, 3 * i}, []uint64{i}, float64(i)*1.5))
		}
		b.commit(1).appender(2)
		for i := uint64(10); i < 140; i++ {
			b.h(2, metric("h"), t0+int64(i)*15*second, ih(1, i, []uint64{i, 2 * i, 3 * i}, []uint64{i}, float64(i)*1.5))
		}
		add(b.commit(2).dump().reopenDump())
	}
	// Histogram layout change within a chunk (new buckets appear).
	add(scenario("int_histogram_layout_change", d).
		appender(1).
		h(1, metric("h"), t0, ih(0, 1, []uint64{1}, nil, 1)).
		h(1, metric("h"), t0+second, ih(0, 1, []uint64{1, 2}, nil, 2)).
		h(1, metric("h"), t0+2*second, ih(2, 1, []uint64{1, 2}, nil, 3)).
		h(1, metric("h"), t0+3*second, ih(2, 2, []uint64{2, 2}, []uint64{1}, 4)).
		commit(1).dump().reopenDump())
	// Float histograms.
	{
		b := scenario("float_histograms", d).appender(1)
		for i := uint64(0); i < 10; i++ {
			fh := fl(ih(-2, i, []uint64{i, i + 1}, nil, float64(i)/3))
			fh.Sum = float64(i) / 3
			b.fh(1, metric("fh"), t0+int64(i)*15*second, fh)
		}
		add(b.commit(1).dump().reopenDump())
	}
	// Custom buckets.
	add(scenario("custom_bucket_histograms", d).
		appender(1).
		h(1, metric("cb"), t0, cb([]uint64{1, 2, 3}, []float64{0.1, 1}, 5)).
		h(1, metric("cb"), t0+second, cb([]uint64{2, 3, 4}, []float64{0.1, 1}, 6)).
		h(1, metric("cb"), t0+2*second, cb([]uint64{2, 3, 4, 5}, []float64{0.1, 1, 10}, 7)).
		fh(1, metric("cbf"), t0, fl(cb([]uint64{1, 1}, []float64{2.5}, 1))).
		fh(1, metric("cbf"), t0+second, fl(cb([]uint64{1, 2}, []float64{2.5}, 1.5))).
		commit(1).
		appender(2).h(2, metric("cb"), t0+3*second, cb([]uint64{3, 3, 4, 5}, []float64{0.1, 1, 10}, 8)).commit(2).
		dump().reopenDump())
	// Counter resets.
	add(scenario("histogram_counter_reset", d).
		appender(1).
		h(1, metric("h"), t0, ih(0, 5, []uint64{5, 5}, nil, 10)).
		h(1, metric("h"), t0+second, ih(0, 6, []uint64{6, 6}, nil, 12)).
		h(1, metric("h"), t0+2*second, ih(0, 1, []uint64{1, 1}, nil, 2)).
		h(1, metric("h"), t0+3*second, ih(0, 2, []uint64{2, 2}, nil, 4)).
		fh(1, metric("fh"), t0, fl(ih(0, 5, []uint64{5}, nil, 10))).
		fh(1, metric("fh"), t0+second, fl(ih(0, 1, []uint64{1}, nil, 1))).
		commit(1).
		appender(2).h(2, metric("h"), t0+4*second, ih(0, 1, []uint64{1, 1}, nil, 1)).commit(2).
		dump().reopenDump())
	// Gauge histograms.
	add(scenario("gauge_histograms", d).
		appender(1).
		h(1, metric("g"), t0, gauge(ih(0, 5, []uint64{5, 5}, nil, 10))).
		h(1, metric("g"), t0+second, gauge(ih(0, 1, []uint64{1, 1}, nil, 2))).
		h(1, metric("g"), t0+2*second, gauge(ih(0, 3, []uint64{3, 3}, nil, 4))).
		fh(1, metric("gf"), t0, fgauge(fl(ih(0, 5, []uint64{5}, nil, 10)))).
		fh(1, metric("gf"), t0+second, fgauge(fl(ih(0, 1, []uint64{1}, nil, 1)))).
		commit(1).dump().reopenDump())
	// Stale float marker on histogram series.
	add(scenario("stale_marker_on_histogram", d).
		appender(1).
		h(1, metric("h"), t0, ih(0, 1, []uint64{1}, nil, 1)).
		fh(1, metric("fh"), t0, fl(ih(0, 1, []uint64{1}, nil, 1))).
		fbits(1, metric("h"), t0+second, value.StaleNaN).
		fbits(1, metric("fh"), t0+second, value.StaleNaN).
		commit(1).
		appender(2).
		h(2, metric("h"), t0+2*second, ih(0, 1, []uint64{1}, nil, 1)).
		fh(2, metric("fh"), t0+2*second, fl(ih(0, 1, []uint64{1}, nil, 1))).
		commit(2).
		appender(3).
		fbits(3, metric("h"), t0+3*second, value.StaleNaN).
		fbits(3, metric("fh"), t0+3*second, value.StaleNaN).
		commit(3).
		dump().reopenDump())
	// A float stale marker converted at commit, followed by histograms in the same appender.
	add(scenario("stale_marker_then_histograms_same_appender", d).
		appender(1).h(1, metric("h"), t0, ih(0, 1, []uint64{1}, nil, 1)).commit(1).
		appender(2).
		fbits(2, metric("h"), t0+second, value.StaleNaN).
		h(2, metric("h"), t0+2*second, ih(0, 2, []uint64{2}, nil, 2)).
		commit(2).
		appender(3).h(3, metric("h"), t0+3*second, ih(0, 3, []uint64{3}, nil, 3)).commit(3).
		appender(4).
		fbits(4, metric("h"), t0+4*second, value.StaleNaN).
		h(4, metric("h"), t0+5*second, ih(0, 4, []uint64{4}, nil, 4)).
		h(4, metric("h"), t0+5*second, ih(0, 5, []uint64{5}, nil, 5)).
		commit(4).
		dump().reopenDump())
	// Switching a series between float and histogram.
	add(scenario("float_histogram_switch_within_appender", d).
		appender(1).
		f(1, a, t0, 1).
		h(1, a, t0+second, ih(0, 1, []uint64{1}, nil, 1)).
		f(1, a, t0+2*second, 2).
		fh(1, a, t0+3*second, fl(ih(0, 1, []uint64{1}, nil, 1))).
		h(1, a, t0+4*second, ih(0, 1, []uint64{1}, nil, 1)).
		f(1, a, t0+4*second, 3).
		commit(1).dump().reopenDump())
	add(scenario("float_histogram_switch_across_commits", d).
		floatsTx(1, a, t0).
		appender(2).h(2, a, t0+second, ih(0, 1, []uint64{1}, nil, 1)).commit(2).
		appender(3).f(3, a, t0+second, 2).commit(3).
		appender(4).f(4, a, t0+2*second, 3).commit(4).
		appender(5).h(5, a, t0+2*second, ih(0, 1, []uint64{1}, nil, 1)).commit(5).
		appender(6).fh(6, a, t0+3*second, fl(ih(0, 1, []uint64{1}, nil, 1))).commit(6).
		dump().reopenDump())
	add(scenario("histogram_duplicates", ooo(hour)).
		appender(1).h(1, metric("h"), t0+hour, ih(0, 1, []uint64{1}, nil, 1)).commit(1).
		appender(2).h(2, metric("h"), t0+hour, ih(0, 1, []uint64{1}, nil, 1)).commit(2).
		appender(3).h(3, metric("h"), t0+hour, ih(0, 2, []uint64{1}, nil, 1)).commit(3).
		appender(4).h(4, metric("h"), t0+30*minute, ih(0, 1, []uint64{1}, nil, 1)).fh(4, metric("h"), t0+40*minute, fl(ih(0, 1, []uint64{1}, nil, 1))).commit(4).
		appender(5).h(5, metric("h"), t0+30*minute, ih(0, 9, []uint64{1}, nil, 1)).commit(5).
		dump().reopenDump())
	// OOO histograms.
	add(scenario("ooo_histograms", ooo(hour)).
		appender(1).h(1, metric("h"), t0+hour, ih(0, 4, []uint64{4}, nil, 4)).fh(1, metric("fh"), t0+hour, fl(ih(0, 4, []uint64{4}, nil, 4))).commit(1).
		appender(2).
		h(2, metric("h"), t0+30*minute, ih(0, 2, []uint64{2}, nil, 2)).
		h(2, metric("h"), t0+20*minute, ih(0, 1, []uint64{1}, nil, 1)).
		fh(2, metric("fh"), t0+30*minute, fl(ih(0, 2, []uint64{2}, nil, 2))).
		h(2, metric("h"), t0-time30(), ih(0, 1, []uint64{1}, nil, 1)).
		commit(2).
		dump().reopenDump())
	// Start timestamps through AppenderV2.
	for _, store := range []bool{false, true} {
		o := d
		o.StoreST = store
		o.OOOWindow = hour
		add(scenario(fmt.Sprintf("start_timestamps_store_st_%v", store), o).
			appender(1).
			fst(1, a, t0-minute, t0, 1).
			fst(1, a, t0-minute, t0+second, 2).
			fst(1, a, 0, t0+2*second, 3).
			fst(1, a, t0+3*second, t0+3*second, 4).
			fst(1, a, t0+5*second, t0+4*second, 5).
			fst(1, a, -5, t0+5*second, 6).
			hst(1, metric("h"), t0-minute, t0, ih(0, 1, []uint64{1}, nil, 1)).
			hst(1, metric("h"), t0-minute, t0+second, ih(0, 2, []uint64{2}, nil, 2)).
			fhst(1, metric("fh"), t0-minute, t0, fl(ih(0, 1, []uint64{1}, nil, 1))).
			fhst(1, metric("fh"), t0, t0+second, fl(ih(0, 2, []uint64{2}, nil, 2))).
			commit(1).
			appender(2).fst(2, a, t0-hour, t0-30*minute, 7).fst(2, a, t0-hour, t0+10*second, 8).commit(2).
			appender(3).f(3, a, t0+11*second, 9).commit(3).
			appender(4).fst(4, a, t0+11*second, t0+11*second, 9).fst(4, a, t0+20*second, t0+11*second, 9).commit(4).
			dump().reopenDump())
	}
	// Exemplars.
	ex := d
	ex.MaxExemplars = 100
	add(scenario("exemplars", ex).
		appender(1).
		f(1, a, t0, 1).
		exemplar(1, a, t0, 1, lbl("trace_id", "a")).
		exemplar(1, a, t0+second, 2, lbl("trace_id", "b")).
		exemplar(1, a, t0+second, 2, lbl("trace_id", "b")).
		exemplar(1, a, t0+second, 3, lbl("trace_id", "c")).
		exemplar(1, a, t0-second, 4, lbl("trace_id", "d")).
		exemplar(1, a, t0+2*second, 5, lbl("trace_id", strings.Repeat("x", 121))).
		exemplar(1, a, t0+2*second, 5, lbl("trace_id", strings.Repeat("x", 120))).
		exemplar(1, a, t0+3*second, 6, lbl()).
		exemplar(1, a, t0+4*second, 7, lbl("trace_id", "e", "empty", "")).
		exemplar(1, bb, t0, 8, lbl("trace_id", "f")).
		commit(1).
		dump().
		appender(2).
		exemplar(2, a, t0+second, 2, lbl("trace_id", "b")).
		exemplar(2, a, t0+5*second, 9, lbl("trace_id", "g")).
		exemplar(2, a, t0+5*second, 10, lbl("trace_id", "h")).
		rollback(2).
		appender(3).
		exemplar(3, a, t0+5*second, 9, lbl("trace_id", "g")).
		exemplar(3, a, t0+4*second, 9, lbl("trace_id", "i")).
		commit(3).
		dump().reopenDump())
	add(scenario("exemplars_disabled", d).
		appender(1).f(1, a, t0, 1).exemplar(1, a, t0, 1, lbl("trace_id", "a")).commit(1).
		dump().reopenDump())
	// Metadata.
	add(scenario("metadata", d).
		appender(1).
		f(1, a, t0, 1).
		metadata(1, a, "counter", "seconds", "help text").
		metadata(1, a, "gauge", "", "").
		metadata(1, bb, "counter", "", "").
		commit(1).
		appender(2).metadata(2, a, "gauge", "", "").commit(2).
		reopenDump().
		appender(3).metadata(3, a, "histogram", "bytes", "after reopen").f(3, a, t0+second, 2).commit(3).
		reopenDump())
	// Label validation.
	add(scenario("invalid_labels", d).
		appender(1).
		f(1, lbl(), t0, 1).
		f(1, lbl("a", ""), t0, 1).
		f(1, lbl("a", "1", "a", "2"), t0, 1).
		f(1, lbl("b", "1", "a", "2", "b", "1"), t0, 1).
		f(1, lbl("z", "1", "a", "2", "empty", ""), t0, 1).
		h(1, lbl(), t0, ih(0, 1, []uint64{1}, nil, 1)).
		commit(1).
		dump().reopenDump())
	// Histogram validation.
	{
		bad := ih(0, 1, []uint64{1}, nil, 1)
		bad.Count = 1
		neg := ih(0, 1, []uint64{1, 0}, nil, 1)
		neg.PositiveBuckets = []int64{1, -2}
		badCB := cb([]uint64{1, 2}, []float64{1}, 1)
		badCB.CustomValues = nil
		add(scenario("invalid_histograms", d).
			appender(1).
			h(1, metric("h"), t0, bad).
			h(1, metric("h"), t0, neg).
			h(1, metric("h"), t0, badCB).
			fh(1, metric("fh"), t0, fl(bad)).
			h(1, metric("h"), t0+second, ih(0, 1, []uint64{1}, nil, 1)).
			commit(1).dump())
	}
	// Pseudo-random mixes.
	add(randomScenario(1, 0, 32, 500))
	add(randomScenario(2, 30*minute, 32, 500))
	add(randomScenario(3, hour, 3, 500))
	add(randomScenario(4, 2*hour, 1, 500))
	add(randomScenario(5, 30*minute, 8, 600))
	return out
}

func time30() int64 { return 30 * minute }

// Process checks.

func checkEnvironment() {
	if runtime.Version() != pinnedGo {
		panic("requires " + pinnedGo + ", have " + runtime.Version())
	}
	commit := ""
	if rev, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
		commit = strings.TrimSpace(string(rev))
	} else if b, err := os.ReadFile(".prometheus-commit"); err == nil {
		commit = strings.TrimSpace(string(b))
	}
	if commit != pinnedCommit {
		panic("run from Prometheus " + pinnedCommit + " (git checkout or archive export with .prometheus-commit), got " + strconv.Quote(commit))
	}
}

// marshalLines writes a JSON array with one compact scenario per line.
func marshalLines(scs []Scenario) []byte {
	var buf bytes.Buffer
	buf.WriteString("[\n")
	for i, sc := range scs {
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		must(enc.Encode(sc))
		if i+1 < len(scs) {
			buf.Truncate(buf.Len() - 1)
			buf.WriteString(",\n")
		}
	}
	buf.WriteString("]\n")
	return buf.Bytes()
}

func marshal(v any) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", " ")
	must(enc.Encode(v))
	return buf.Bytes()
}

func generate(out string) {
	must(os.Mkdir(out, 0o755))
	built, ops := runAll(scenarios())
	compactions, compactionOps := runAll(compactionScenarios())
	data := marshalLines(built)
	must(os.WriteFile(filepath.Join(out, "scenarios.json"), data, 0o644))
	compactionData := marshalLines(compactions)
	must(os.WriteFile(filepath.Join(out, "compaction.json"), compactionData, 0o644))
	deletions, deletionOps := runAll(deletionScenarios())
	deletionData := marshalLines(deletions)
	must(os.WriteFile(filepath.Join(out, "deletion.json"), deletionData, 0o644))
	_, self, _, _ := runtime.Caller(0)
	src, err := os.ReadFile(self)
	must(err)
	sum := func(b []byte) string { s := sha256.Sum256(b); return hex.EncodeToString(s[:]) }
	prov := object{
		"prometheus_commit":    pinnedCommit,
		"go_version":           runtime.Version() + " " + runtime.GOOS + "/" + runtime.GOARCH,
		"scenarios":            len(built),
		"ops":                  ops,
		"compaction_scenarios": len(compactions),
		"compaction_ops":       compactionOps,
		"deletion_scenarios":   len(deletions),
		"deletion_ops":         deletionOps,
		"sha256": object{
			"tools/generate-write-api-fixtures.go":     sum(src),
			"testdata/tsdb/write-api/scenarios.json":  sum(data),
			"testdata/tsdb/write-api/compaction.json": sum(compactionData),
			"testdata/tsdb/write-api/deletion.json":   sum(deletionData),
		},
	}
	must(os.WriteFile(filepath.Join(out, "provenance.json"), marshal(prov), 0o644))
}

// runAll runs each script in a fresh directory and records its results.
func runAll(builders []*builder) ([]Scenario, int) {
	built := []Scenario{}
	ops := 0
	for _, b := range builders {
		// Run the script as decoded from JSON so the fixture is exactly what ran.
		var sc Scenario
		strictUnmarshal(marshal(b.sc), &sc)
		dir, err := os.MkdirTemp("", "tsdb-write-api-")
		must(err)
		run(dir, &sc)
		sc.Files = fileDigests(dir)
		// WRITE_API_KEEP keeps each closed data directory for inspection.
		if keep := os.Getenv("WRITE_API_KEEP"); keep != "" {
			must(os.MkdirAll(keep, 0o755))
			must(os.Rename(dir, filepath.Join(keep, sc.Name)))
		} else {
			must(os.RemoveAll(dir))
		}
		ops += len(sc.Ops)
		built = append(built, sc)
	}
	seen := map[string]bool{}
	for _, sc := range built {
		if seen[sc.Name] {
			panic("duplicate scenario " + sc.Name)
		}
		seen[sc.Name] = true
	}
	return built, ops
}

func copyTree(from, to string) {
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
		if rel == "lock" {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("unsupported file type at %s", path)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0o644)
	}))
}

func readMode(dir, optsArg string) {
	optsJSON := []byte(optsArg)
	if !strings.HasPrefix(strings.TrimSpace(optsArg), "{") {
		b, err := os.ReadFile(optsArg)
		must(err)
		optsJSON = b
	}
	o := defaultOptions()
	strictUnmarshal(optsJSON, &o)
	tmp, err := os.MkdirTemp("", "tsdb-write-api-read-")
	must(err)
	defer os.RemoveAll(tmp)
	copyTree(dir, tmp)
	db := openDB(tmp, o)
	d := fullDump(db, o)
	must(db.Close())
	_, err = os.Stdout.Write(marshal(d))
	must(err)
}

func main() {
	// Keep Go's WAL replay goroutines deterministic: even with
	// WALReplayConcurrency=1, the WAL reader and subset processor share a
	// buffered channel while inserting into h.series.
	runtime.GOMAXPROCS(1)
	checkEnvironment()
	switch {
	case len(os.Args) == 3 && os.Args[1] == "generate":
		generate(os.Args[2])
	case len(os.Args) == 4 && os.Args[1] == "read":
		readMode(os.Args[2], os.Args[3])
	default:
		fmt.Fprintln(os.Stderr, "usage: generate-write-api-fixtures generate NEW_OUTPUT_DIRECTORY | read DATA_DIRECTORY OPTIONS_JSON")
		os.Exit(2)
	}
}

// compactionScenarios exercise head, out-of-order and leveled compaction,
// WAL checkpoints and truncation, and retention.
func compactionScenarios() []*builder {
	var out []*builder
	add := func(b *builder) { out = append(out, b) }
	opts := func(change func(*Options)) Options {
		o := defaultOptions()
		o.Compaction = true
		change(&o)
		return o
	}
	fa := metric("cpu", "core", "0")
	fb := metric("cpu", "core", "1")
	hs := metric("latency")
	app := 0
	scrapes := func(b *builder, from, to, step int64, series ...[][2]string) {
		scrapeSeries(b, &app, from, to, step, series...)
	}
	{
		b := scenario("head_compaction", opts(func(*Options) {}))
		b.compact().dump()
		scrapes(b, t0, t0+7*hour, minute, fa, fb, hs)
		b.compact().dump().reopenDump()
		scrapes(b, t0+7*hour, t0+9*hour, minute, fa, fb, hs)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		b := scenario("head_compaction_small_wal_segments", opts(func(o *Options) { o.WALSegmentSize = 32 * 1024 }))
		scrapes(b, t0, t0+9*hour, 30*second, fa, fb, hs)
		b.compact().dump()
		scrapes(b, t0+9*hour, t0+12*hour, 30*second, fa, fb, hs)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		b := scenario("out_of_order_compaction", opts(func(o *Options) { o.OOOWindow = 3 * hour }))
		scrapes(b, t0, t0+5*hour, minute, fa, hs)
		app++
		b.appender(app)
		for t := t0 + 2*hour + 30*second; t < t0+4*hour; t += 5 * minute {
			b.f(app, fa, t, -1)
			b.f(app, fb, t, -2)
		}
		b.commit(app)
		b.dump().compact().dump().reopenDump()
		scrapes(b, t0+5*hour, t0+6*hour, minute, fa, hs)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		b := scenario("leveled_compaction", opts(func(o *Options) { o.MaxBlockMs = 6 * hour }))
		scrapes(b, t0, t0+15*hour, 2*minute, fa, fb)
		b.compact().dump().reopenDump()
		scrapes(b, t0+15*hour, t0+21*hour, 2*minute, fa, fb)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		r := 4 * hour
		b := scenario("time_retention", opts(func(o *Options) { o.RetentionMs = &r }))
		scrapes(b, t0, t0+13*hour, 2*minute, fa)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		b := scenario("size_retention", opts(func(o *Options) { o.MaxBytes = 60 * 1024 }))
		scrapes(b, t0, t0+13*hour, 2*minute, fa, fb)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		b := scenario("series_churn", opts(func(*Options) {}))
		scrapes(b, t0, t0+4*hour, minute, fa)
		scrapes(b, t0+4*hour, t0+9*hour, minute, fb)
		b.compact().dump().reopenDump()
		add(b)
	}
	// An appender left open across DB.Compact is not scripted: Go's head
	// compaction waits for overlapping appenders, which a sequential script
	// never commits. tests/compaction.rs covers it for Rust.
	{
		// The periodic m-mapping of DB.run (ForceHeadMMap): completed
		// in-order chunks reach chunks_head while the head keeps appending,
		// and closing writes the rest after them.
		b := scenario("periodic_head_chunk_mmap", opts(func(*Options) {}))
		scrapes(b, t0, t0+3*hour, minute, fa, fb, hs)
		b.mmap().dump()
		scrapes(b, t0+3*hour, t0+5*hour+30*minute, minute, fa, fb, hs)
		b.mmap().mmap().dump().reopenDump()
		scrapes(b, t0+5*hour+30*minute, t0+6*hour, minute, fa, fb, hs)
		b.mmap().dump()
		add(b)
	}
	{
		// More series than Go's 16384 stripes: closing m-maps head chunks
		// stripe by stripe (ref % 16384), not by ref. Go visits a stripe's
		// series in map order, so only one series per stripe gets a second
		// chunk: refs 17 to 16400 (i="16" to i="16399").
		b := scenario("head_chunks_stripe_order", opts(func(*Options) {}))
		app++
		b.appender(app).bulk(app, metric("wide"), 0, 16400, t0, 1).commit(app)
		app++
		b.appender(app).bulk(app, metric("wide"), 16, 16400, t0+2*hour+minute, 2).commit(app)
		add(b)
	}
	{
		// Enough WAL data for checkpoints, from short-lived series with large
		// labels: each head compaction checkpoints the lower two thirds of
		// the segments, dropping the series it garbage collected.
		b := scenario("wal_checkpoints", opts(func(o *Options) { o.WALSegmentSize = 32 * 1024 }))
		pad := strings.Repeat("x", 900)
		for i := 0; i < 300; i++ {
			app++
			t := t0 + int64(i)*(4*hour/300)
			b.appender(app).f(app, metric("job", "pod", fmt.Sprintf("%03d-%s", i, pad)), t, float64(i)).commit(app)
		}
		scrapes(b, t0, t0+7*hour, 5*minute, fa, fb)
		b.compact().dump()
		scrapes(b, t0+7*hour, t0+11*hour, 5*minute, fa, fb)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		// A series that stops being scraped is garbage collected by the head
		// compaction that moves its last samples; later blocks leave its labels
		// out of their symbols.
		b := scenario("compaction_drops_churned_series_symbols", opts(func(*Options) {}))
		gone := metric("gone", "pod", "a")
		scrapes(b, t0, t0+3*hour, minute, fa, gone)
		scrapes(b, t0+3*hour, t0+5*hour, minute, fa)
		b.compact().dump()
		scrapes(b, t0+5*hour, t0+7*hour, minute, fa)
		b.compact().dump()
		scrapes(b, t0+7*hour, t0+9*hour, minute, fa)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		// An appender opened while the head was small keeps a low minimum
		// valid time; Go's head compaction waits for it, so its late commit
		// lands in the block instead of being dropped.
		b := scenario("compaction_waits_for_overlapping_appender", opts(func(*Options) {}))
		late := metric("late")
		app++
		early := app
		b.appender(early).f(early, late, t0+20*minute, 1)
		scrapes(b, t0, t0+5*hour, minute, fa)
		b.compactStart()
		b.f(early, late, t0+40*minute, 2).commit(early)
		b.compactWait().dump().reopenDump()
		add(b)
	}
	{
		// The m-mapping that commits trigger once the m-map interval has
		// elapsed: with mmap_on_commit, Go m-maps after every commit and
		// Rust's interval is zero, so completed chunks reach chunks_head in
		// the order commits complete them, before closing writes the rest.
		// The reopen checks that commits keep m-mapping after a replay.
		// After the earlier scenarios, so that their appender ids do not change.
		b := scenario("commit_head_chunk_mmap", opts(func(o *Options) { o.MmapOnCommit = true }))
		scrapes(b, t0, t0+3*hour, minute, fa, fb, hs)
		b.dump()
		scrapes(b, t0+3*hour, t0+5*hour+30*minute, minute, fa, fb, hs)
		b.dump().reopenDump()
		scrapes(b, t0+5*hour+30*minute, t0+8*hour, minute, fa, fb, hs)
		b.dump()
		add(b)
	}
	{
		// Head GC keeps a series whose samples are all in a block while its
		// last exemplar is at or after the new head minimum. AppendExemplar
		// records that timestamp, so a rolled back exemplar protects it too.
		// With small WAL segments and the early reopen, the third
		// compaction checkpoints while only an exemplar keeps ex.
		// After the earlier scenarios, so that their appender ids do not change.
		b := scenario("compaction_keeps_series_with_newer_exemplars", opts(func(o *Options) {
			o.MaxExemplars = 100
			o.WALSegmentSize = 32 * 1024
		}))
		ex := metric("ex")
		trace := lbl("trace_id", "a")
		scrapes(b, t0, t0+30*minute, minute, ex)
		scrapes(b, t0, t0+4*hour, 30*second, fa, fb, hs)
		app++
		b.appender(app).exemplar(app, ex, t0+3*hour, 1, trace).commit(app).reopenDump()
		// Block [0h, 2h): the exemplar at 3h keeps ex.
		b.compact().dump()
		app++
		b.appender(app).exemplar(app, ex, t0+3*hour+minute, 2, trace).commit(app).dump()
		app++
		b.appender(app).exemplar(app, ex, t0+5*hour, 3, trace).rollback(app)
		scrapes(b, t0+4*hour, t0+7*hour, 30*second, fa, fb, hs)
		// Block [2h, 4h): only the rolled back exemplar at 5h keeps ex.
		b.compact().dump()
		app++
		b.appender(app).exemplar(app, ex, t0+6*hour+30*minute, 4, trace).commit(app).dump()
		scrapes(b, t0+7*hour, t0+9*hour, 30*second, fa, fb, hs)
		// Block [4h, 6h) and a checkpoint, which must keep ex for its
		// exemplar at 6h30.
		b.compact().dump().reopenDump()
		scrapes(b, t0+9*hour, t0+11*hour, 30*second, fa, fb, hs)
		// Block [6h, 8h): the last exemplar at 6h30 no longer keeps ex.
		b.compact().dump()
		app++
		b.appender(app).exemplar(app, ex, t0+11*hour, 5, trace).commit(app).dump().reopenDump()
		add(b)
	}
	// checkpointRecords puts series, sample, histogram, exemplar and
	// metadata records through two checkpoints; custom-bucket float
	// histograms and tombstones are not scripted. Each round appends
	// short-lived series with large labels, one hour of floats and integer,
	// custom-bucket and float histograms with metadata and, in the second
	// round, exemplars, and more short-lived series, then compacts one head
	// block. The series that this compaction
	// garbage collects stay in the checkpoint that follows (Go walExpiries),
	// and the next checkpoint, which folds in the previous one, drops them.
	// The second checkpoint is part of the closed directory, and the reopen
	// reads it back. No dumps: the closed directory carries the evidence, and
	// dumps of the large labels would grow the fixture.
	checkpointRecords := func(name string, st bool, walCompression string, gone int) {
		b := scenario(name, opts(func(o *Options) {
			o.WALSegmentSize = 32 * 1024
			o.StoreST = st
			o.MaxExemplars = 100
			o.WALCompression = walCompression
		}))
		// The short-lived series fill WAL segments; Snappy compresses their
		// repeated labels, so its scenario needs more of them.
		pad := strings.Repeat("z", 900)
		kinds := []string{"f", "h", "c", "fh"}
		round := func(r int, goneT, from int64) {
			app++
			b.appender(app).bulk(app, metric(fmt.Sprintf("gone%d", r), "pad", pad), 0, gone, goneT, 1).commit(app)
			for m := int64(0); m <= 6; m++ {
				app++
				b.appender(app)
				t := from + m*10*minute
				stv := int64(0)
				if st {
					stv = t - 30*second
				}
				n := uint64(r*10) + uint64(m)
				for i, kind := range kinds {
					ls := metric(kind, "kind", kind)
					switch kind {
					case "f":
						b.fst(app, ls, stv, t, float64(n))
					case "h":
						b.hst(app, ls, stv, t, ih(0, n%3, []uint64{n, 2}, nil, float64(n)))
					case "c":
						b.hst(app, ls, stv, t, cb([]uint64{n, 1}, []float64{1, 5}, float64(n)))
					case "fh":
						b.fhst(app, ls, stv, t, fl(ih(1, 1, []uint64{1, n}, []uint64{n}, 0.5+float64(n))))
					}
					// Exemplar storage keeps exemplars that the checkpoint
					// drops, so only those that the last checkpoint keeps
					// survive the reopen.
					if r == 2 {
						b.exemplar(app, ls, t, float64(i), lbl("trace_id", fmt.Sprintf("%d-%d", m, i)))
					}
				}
				b.commit(app)
			}
			// Metadata needs a V1 appender, which cannot carry start
			// timestamps. Only one series has metadata: Go writes the
			// checkpoint's metadata in map order.
			app++
			b.appender(app).metadata(app, metric("h", "kind", "h"), "histogram", "u", fmt.Sprintf("round %d", r)).commit(app)
			// A record that does not fit starts a new segment, which grows
			// to hold it, so the WAL needs several commits after the
			// samples for the checkpoint to reach them.
			for j := 0; j < 6; j++ {
				app++
				b.appender(app).bulk(app, metric(fmt.Sprintf("fill%d", r), "pad", pad), j*gone/2, (j+1)*gone/2, from+hour+minute, 1).commit(app)
			}
			b.compact()
		}
		// The first compaction writes [t0, t0+2h) and checkpoints at t0+2h,
		// the second writes [t0+2h, t0+4h) and checkpoints at t0+4h.
		round(1, t0, t0+2*hour)
		round(2, t0+3*hour+2*minute, t0+4*hour)
		b.reopen()
		add(b)
	}
	// After the earlier scenarios, so that their appender ids do not change.
	checkpointRecords("checkpoint_record_types", false, "", 40)
	checkpointRecords("checkpoint_record_types_st", true, "", 40)
	checkpointRecords("checkpoint_record_types_snappy", false, "snappy", 600)
	{
		// Size retention in the reloadBlocks that follows a leveled
		// compaction: the compacted parents are still on disk, so Go counts
		// their bytes next to the child's and deletes the oldest level-1
		// block, which the bytes left afterwards would allow. Rust matches it.
		// Last, so that appender ids of earlier scenarios do not change.
		b := scenario("leveled_size_retention", opts(func(o *Options) { o.MaxBlockMs = 6 * hour; o.MaxBytes = 36 * 1024 }))
		scrapes(b, t0, t0+15*hour, 2*minute, fa, fb)
		b.compact().dump().reopenDump()
		scrapes(b, t0+15*hour, t0+21*hour, 2*minute, fa, fb)
		b.compact().dump().reopenDump()
		add(b)
	}
	return out
}

// scrapeSeries appends one sample per series every step in [from, to), one
// appender per ten minutes of data. Series named latency get integer
// histograms, the others floats. app numbers the appenders.
func scrapeSeries(b *builder, app *int, from, to, step int64, series ...[][2]string) {
	open := false
	for t := from; t < to; t += step {
		if !open {
			*app++
			b.appender(*app)
			open = true
		}
		for i, s := range series {
			if s[0][1] == "latency" {
				n := uint64((t - t0) / step)
				b.h(*app, s, t, ih(0, n%5, []uint64{n % 7, n % 3}, nil, float64(n)))
				continue
			}
			b.f(*app, s, t, float64((t-t0)/step+int64(i)))
		}
		if (t-from)%(10*minute) == 10*minute-step {
			b.commit(*app)
			open = false
		}
	}
	if open {
		b.commit(*app)
	}
}

// deletionScenarios exercise DB.Delete on blocks and the head, and
// DB.CleanTombstones.
func deletionScenarios() []*builder {
	var out []*builder
	add := func(b *builder) { out = append(out, b) }
	opts := func(change func(*Options)) Options {
		o := defaultOptions()
		o.Compaction = true
		change(&o)
		return o
	}
	eq := func(name, value string) [3]string { return [3]string{"=", name, value} }
	re := func(name, value string) [3]string { return [3]string{"=~", name, value} }
	fa := metric("cpu", "core", "0")
	fb := metric("cpu", "core", "1")
	hs := metric("latency")
	cpu := eq("__name__", "cpu")
	app := 0
	scrapes := func(b *builder, from, to, step int64, series ...[][2]string) {
		scrapeSeries(b, &app, from, to, step, series...)
	}
	{
		// Head deletions: one WAL tombstone record per call, clamped to the
		// head and each series. A querier opened before sees later head
		// deletions in Go.
		b := scenario("delete_head", opts(func(*Options) {}))
		scrapes(b, t0, t0+50*minute, minute, fa, fb, hs)
		late := metric("late")
		app++
		b.appender(app).f(app, late, t0+40*minute, 1).f(app, late, t0+45*minute, 2).commit(app)
		b.querier(1)
		b.del(t0+10*minute, t0+20*minute, cpu, eq("core", "0"))
		b.read(1).dump()
		// No matchers delete nothing, but Go still logs an empty record.
		b.del(t0, t0+hour)
		// late starts after the range: Go logs a reversed interval for it.
		b.del(t0+5*minute, t0+15*minute, re("__name__", "late|latency"))
		// Adjacent and overlapping ranges merge.
		b.del(t0+21*minute, t0+25*minute, cpu, eq("core", "0"))
		b.del(t0+24*minute, t0+30*minute, cpu)
		// Beyond the head on both sides: clamped to each series.
		b.del(math.MinInt64, t0+2*minute, re("core", ".+"))
		b.del(t0+48*minute, math.MaxInt64, eq("__name__", "latency"))
		b.dump().reopenDump()
		scrapes(b, t0+50*minute, t0+4*hour, minute, fa, fb, hs)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		// An empty head overlaps only the full range; Go then logs an empty
		// tombstone record.
		b := scenario("delete_empty_head", opts(func(*Options) {}))
		b.del(math.MinInt64, math.MaxInt64, cpu)
		b.del(t0, t0+hour, cpu)
		b.dump().reopenDump()
		add(b)
	}
	{
		// Block deletions rewrite tombstones and meta.json; repeated calls
		// merge with existing tombstones; CleanTombstones rewrites blocks.
		b := scenario("delete_blocks", opts(func(*Options) {}))
		scrapes(b, t0, t0+7*hour, minute, fa, fb, hs)
		b.compact()
		b.querier(1)
		// One series in two blocks and not in the head.
		b.del(t0+hour+30*minute, t0+2*hour+30*minute, cpu, eq("core", "0"))
		b.read(1).dump()
		// Adjacent to the previous interval, and a second series.
		b.del(t0+2*hour+30*minute+1, t0+3*hour, cpu)
		// Matches nothing in the range: blocks are still rewritten.
		b.del(t0+hour, t0+2*hour, eq("__name__", "missing"))
		// Partly into a histogram chunk.
		b.del(t0+4*hour+7*minute, t0+4*hour+33*minute, eq("__name__", "latency"))
		b.dump().reopenDump()
		b.cleanTombstones().dump().reopenDump()
		// Nothing left to clean.
		b.cleanTombstones().dump()
		add(b)
	}
	{
		// Deleting every sample of a block: CleanTombstones drops it
		// without a replacement.
		b := scenario("clean_tombstones_empties_block", opts(func(*Options) {}))
		scrapes(b, t0, t0+5*hour, minute, fa)
		b.compact()
		b.del(t0, t0+2*hour-1, cpu)
		b.dump().cleanTombstones().dump().reopenDump()
		add(b)
	}
	{
		// Leveled compaction applies block tombstones; head compaction
		// applies head tombstones.
		b := scenario("delete_then_compact", opts(func(o *Options) { o.MaxBlockMs = 6 * hour }))
		scrapes(b, t0, t0+5*hour, 2*minute, fa, fb)
		b.compact()
		b.del(t0+30*minute, t0+90*minute, cpu, eq("core", "1"))
		b.del(t0+3*hour, t0+3*hour+20*minute, cpu)
		b.dump()
		scrapes(b, t0+5*hour, t0+15*hour, 2*minute, fa, fb)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		// Out-of-order samples: Go clamps head deletions to the in-order
		// chunks, so out-of-order samples outside the in-order range stay, and
		// only_ooo, whose in-order sample is after the range, gets a reversed
		// interval that deletes nothing.
		b := scenario("delete_out_of_order", opts(func(o *Options) { o.OOOWindow = 3 * hour }))
		only := metric("only_ooo")
		scrapes(b, t0+2*hour, t0+3*hour, minute, fa)
		app++
		b.appender(app)
		for t := t0 + 30*minute; t < t0+2*hour+30*minute; t += 10 * minute {
			b.f(app, fa, t, -1)
		}
		b.commit(app)
		app++
		b.appender(app).f(app, only, t0+3*hour, 1).commit(app)
		app++
		b.appender(app).f(app, only, t0+2*hour, 2).commit(app)
		b.del(t0, t0+2*hour+20*minute, re("__name__", "cpu|only_ooo"))
		b.dump().reopenDump()
		scrapes(b, t0+3*hour, t0+5*hour, minute, fa)
		b.compact().dump().reopenDump()
		add(b)
	}
	{
		// CleanTombstones keeps the out-of-order hint of the block it
		// rewrites, as LeveledCompactor.Write does.
		b := scenario("clean_tombstones_keeps_hints", opts(func(o *Options) { o.OOOWindow = 3 * hour }))
		scrapes(b, t0+2*hour, t0+3*hour, minute, fa)
		app++
		b.appender(app)
		for t := t0 + 30*minute; t < t0+2*hour; t += 10 * minute {
			b.f(app, fa, t, -1)
		}
		b.commit(app)
		scrapes(b, t0+3*hour, t0+6*hour, minute, fa)
		b.compact().dump()
		b.del(t0, t0+hour, cpu)
		b.dump().cleanTombstones().dump().reopenDump()
		add(b)
	}
	return out
}
