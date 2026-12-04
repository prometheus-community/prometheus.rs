// Export Go DB.Open WAL/WBL repair and DBReadOnly replay of damaged logs.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11,
// either a git checkout or an archive export holding .prometheus-commit.
package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// Repair is the corruption Go DB.Open logged before repairing.
type Repair struct {
	WBL     bool  `json:"wbl"`
	Segment int64 `json:"segment"`
	Offset  int64 `json:"offset"`
}

// capture records the repair log lines of DB.Open.
type capture struct {
	mu     *sync.Mutex
	repair *Repair
	wbl    *bool
}

func (c capture) Enabled(context.Context, slog.Level) bool { return true }

func (c capture) Handle(_ context.Context, r slog.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch r.Message {
	case "Encountered WBL read error, attempting repair":
		*c.wbl = true
	case "Starting corruption repair":
		if c.repair.Segment != -1 {
			panic("repeated repair")
		}
		r.Attrs(func(a slog.Attr) bool {
			switch a.Key {
			case "segment":
				c.repair.Segment = a.Value.Int64()
			case "offset":
				c.repair.Offset = a.Value.Int64()
			}
			return true
		})
	}
	return nil
}

func (c capture) WithAttrs([]slog.Attr) slog.Handler { return c }
func (c capture) WithGroup(string) slog.Handler      { return c }

type Entry struct {
	Path   string `json:"path"`
	Type   string `json:"type"`
	Blob   string `json:"blob,omitempty"`
	Target string `json:"target,omitempty"`
	// Hex holds file contents in DB.Open results, which use no blobs.
	Hex string `json:"hex,omitempty"`
}

type Status struct {
	Min     int `json:"min"`
	Max     int `json:"max"`
	Current int `json:"current"`
}

type HeadSeries struct {
	Ref    uint64      `json:"ref"`
	Labels [][2]string `json:"labels"`
}

type Head struct {
	Series    []HeadSeries `json:"series"`
	NumSeries uint64       `json:"num_series"`
	MinTime   int64        `json:"min_time"`
	MaxTime   int64        `json:"max_time"`
	MinOOO    int64        `json:"min_ooo_time"`
	MaxOOO    int64        `json:"max_ooo_time"`
}

type Chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}

type Series struct {
	Labels [][2]string `json:"labels"`
	Points [][2]any    `json:"points,omitempty"`
	Chunks []Chunk     `json:"chunks,omitempty"`
}

type Query struct {
	Start      int64    `json:"start"`
	End        int64    `json:"end"`
	Error      string   `json:"error"`
	Series     []Series `json:"series"`
	ChunkError string   `json:"chunk_error"`
	Chunks     []Series `json:"chunks"`
}

type Policy struct {
	Error   string  `json:"error"`
	Status  *Status `json:"status,omitempty"`
	Repair  *Repair `json:"repair,omitempty"`
	Head    *Head   `json:"head,omitempty"`
	Queries []Query `json:"queries"`
	// After lists the directory once DB.Open returned, without chunks_head.
	After []Entry `json:"after,omitempty"`
	// ReopenedQueries are the queries after appending one sample of the
	// series {job="after-repair"} at 10000, closing and opening again;
	// Reopened holds that series' timestamps then.
	ReopenedQueries []Query `json:"reopened_queries,omitempty"`
	Reopened        []int64 `json:"reopened,omitempty"`
}

type Case struct {
	Name     string  `json:"name"`
	Entries  []Entry `json:"entries"`
	DB       Policy  `json:"db"`
	ReadOnly Policy  `json:"read_only"`
}

type Fixture struct {
	Blobs map[string]string `json:"blobs"`
	Cases []Case            `json:"cases"`
}

// segment returns one Go-written segment holding the records.
func segment(codec compression.Type, recs ...[]byte) []byte {
	dir, err := os.MkdirTemp("", "wal-repair-blob-")
	must(err)
	defer os.RemoveAll(dir)
	w, err := wlog.NewSize(quiet, nil, dir, 1024*1024, codec)
	must(err)
	for _, r := range recs {
		must(w.Log(r))
	}
	must(w.Close())
	b, err := os.ReadFile(filepath.Join(dir, "00000000"))
	must(err)
	return b
}

// ends returns the reader offset after each record of a segment.
func ends(b []byte) []int {
	out := []int{}
	r := wlog.NewReader(bytes.NewReader(b))
	for r.Next() {
		out = append(out, int(r.Offset()))
	}
	must(r.Err())
	return out
}

func flip(b []byte, at int) []byte {
	c := slices.Clone(b)
	c[at] ^= 0x40
	return c
}

func blobs() map[string][]byte {
	enc := record.Encoder{}
	series := func(refs ...int) []byte {
		names := map[int]labels.Labels{
			1: labels.FromStrings("__name__", "a"),
			2: labels.FromStrings("__name__", "b", "job", "x"),
			3: labels.FromStrings("__name__", "c"),
			4: labels.FromStrings("__name__", "d"),
		}
		out := []record.RefSeries{}
		for _, r := range refs {
			out = append(out, record.RefSeries{Ref: chunks.HeadSeriesRef(r), Labels: names[r]})
		}
		return enc.Series(out, nil)
	}
	samples := func(t int64, refs ...int) []byte {
		out := []record.RefSample{}
		for _, r := range refs {
			out = append(out, record.RefSample{Ref: chunks.HeadSeriesRef(r), T: t + int64(r), V: float64(t)*10 + float64(r) + 0.5})
		}
		return enc.Samples(out, nil)
	}
	s0 := [][]byte{series(1, 2, 3), samples(100, 1, 2, 3), samples(110, 1, 2, 3)}
	s1 := [][]byte{samples(200, 1, 2, 3), samples(210, 1, 2, 3), series(4), samples(220, 1, 4)}
	s2 := [][]byte{samples(300, 1, 2, 3, 4)}
	cp := [][]byte{enc.MinValidTime(80, nil), series(1, 2, 3), samples(70, 1, 2), samples(90, 1, 2, 3)}
	wbl0 := [][]byte{samples(150, 1, 2), samples(160, 1)}
	wbl1 := [][]byte{samples(170, 2, 3), samples(180, 1, 3)}
	out := map[string][]byte{
		"s0":     segment(compression.None, s0...),
		"s1":     segment(compression.None, s1...),
		"s2":     segment(compression.None, s2...),
		"cp":     segment(compression.None, cp...),
		"cp_old": segment(compression.None, series(1, 2, 3), samples(60, 1, 2, 3)),
		"cp_bad": segment(compression.None, append(enc.MinValidTime(80, nil), 0), series(1, 2, 3), samples(90, 1, 2, 3)),
		"wbl0":   segment(compression.None, wbl0...),
		"wbl1":   segment(compression.None, wbl1...),
		"snappy": segment(compression.Snappy, s1...),
		// Malformed bodies inside valid framing.
		"s1_decode":  segment(compression.None, s1[0], []byte{byte(record.Samples), 1}, s1[1]),
		"s1_series":  segment(compression.None, s1[0], []byte{byte(record.Series), 0xff}, s1[1]),
		"s1_ignored": segment(compression.None, s1[0], []byte{200, 1, 2}, []byte{byte(record.MmapMarkers), 1}, []byte{byte(record.MinValidTime), 1}, s1[1]),
		"wbl_decode": segment(compression.None, wbl0[0], []byte{byte(record.Samples), 1}, wbl0[1]),
		"empty":      {},
	}
	e1 := ends(out["s1"])
	out["s1_crc"] = flip(out["s1"], e1[0]+9)
	out["s1_crc_first"] = flip(out["s1"], 9)
	out["s0_crc"] = flip(out["s0"], ends(out["s0"])[1]+9)
	out["s1_cut"] = slices.Clone(out["s1"][:e1[1]+12])
	out["s1_pad"] = slices.Clone(out["s1"][:e1[len(e1)-1]+100])
	out["snappy_crc"] = flip(out["snappy"], ends(out["snappy"])[0]+9)
	out["cp_crc"] = flip(out["cp"], ends(out["cp"])[1]+9)
	out["wbl1_crc"] = flip(out["wbl1"], ends(out["wbl1"])[0]+9)
	out["wbl0_crc"] = flip(out["wbl0"], 9)
	// The first page of a record spanning pages, without its continuation.
	big := make([]byte, 50000)
	for i := range big {
		big[i] = byte(i*7) | 1
	}
	big[0] = 200
	out["s1_torn"] = segment(compression.None, append(slices.Clone(s1[:2]), big)...)[:32768]
	return out
}

func f(path, blob string) Entry   { return Entry{Path: path, Type: "file", Blob: blob} }
func d(path string) Entry         { return Entry{Path: path, Type: "dir"} }
func l(path, target string) Entry { return Entry{Path: path, Type: "symlink", Target: target} }

func layouts() []Case {
	wal := func(names ...string) []Entry {
		out := []Entry{}
		for i, n := range names {
			out = append(out, f(fmt.Sprintf("wal/%08d", i), n))
		}
		return out
	}
	with := func(base []Entry, more ...Entry) []Entry { return append(base, more...) }
	return []Case{
		// Healthy references.
		{Name: "clean", Entries: wal("s0", "s1", "s2")},
		{Name: "clean-wbl", Entries: with(wal("s0", "s1", "s2"), f("wbl/00000000", "wbl0"), f("wbl/00000001", "wbl1"))},
		{Name: "clean-checkpoint", Entries: []Entry{f("wal/checkpoint.00000002/00000000", "cp"), f("wal/00000003", "s1"), f("wal/00000004", "s2")}},
		// WAL corruption that DB.Open repairs.
		{Name: "crc", Entries: wal("s0", "s1_crc", "s2")},
		{Name: "crc-first-record", Entries: wal("s0", "s1_crc_first", "s2")},
		{Name: "crc-segment-zero", Entries: wal("s0_crc", "s1")},
		{Name: "torn-last", Entries: wal("s0", "s1_torn")},
		{Name: "torn-middle", Entries: wal("s0", "s1_torn", "s2")},
		{Name: "cut-record", Entries: wal("s0", "s1_cut", "s2")},
		{Name: "cut-padding", Entries: wal("s0", "s1_pad", "s2")},
		{Name: "decode-samples", Entries: wal("s0", "s1_decode", "s2")},
		{Name: "decode-series", Entries: wal("s0", "s1_series", "s2")},
		{Name: "ignored-records", Entries: wal("s0", "s1_ignored", "s2")},
		{Name: "snappy-crc", Entries: wal("s0", "snappy_crc", "s2")},
		{Name: "empty-segment", Entries: wal("s0", "empty", "s1")},
		{Name: "dir-segment", Entries: with(wal("s0", "s1"), d("wal/00000002"))},
		{Name: "symlink-crc", Entries: []Entry{f("data/x", "s1_crc"), f("wal/00000000", "s0"), l("wal/00000001", "../data/x"), f("wal/00000002", "s2")}},
		{Name: "later-dangling-symlink", Entries: with(wal("s0", "s1_crc"), l("wal/00000002", "../missing"))},
		{Name: "repair-file-exists", Entries: with(wal("s0", "s1_crc", "s2"), f("wal/00000001.repair", "s2"))},
		{Name: "crc-with-wbl", Entries: with(wal("s0", "s1_crc", "s2"), f("wbl/00000000", "wbl0"))},
		{Name: "checkpoint-crc-stale-wal", Entries: with(wal("s0", "s1", "s2"), f("wal/checkpoint.00000001/00000000", "cp_crc"))},
		{Name: "checkpoint-only-crc", Entries: []Entry{f("wal/checkpoint.00000002/00000000", "cp_crc")}},
		{Name: "checkpoint-second-segment-crc", Entries: []Entry{f("wal/checkpoint.00000002/00000000", "cp_old"), f("wal/checkpoint.00000002/00000001", "cp_crc"), f("wal/00000001", "s0"), f("wal/00000002", "s1"), f("wal/00000003", "s2")}},
		// WBL corruption that DB.Open repairs.
		{Name: "wbl-crc", Entries: with(wal("s0", "s1", "s2"), f("wbl/00000000", "wbl0"), f("wbl/00000001", "wbl1_crc"))},
		{Name: "wbl-crc-first-segment", Entries: with(wal("s0", "s1", "s2"), f("wbl/00000000", "wbl0_crc"), f("wbl/00000001", "wbl1"))},
		{Name: "wbl-decode", Entries: with(wal("s0", "s1", "s2"), f("wbl/00000000", "wbl_decode"))},
		{Name: "wbl-dir-segment", Entries: with(wal("s0", "s1", "s2"), f("wbl/00000000", "wbl0"), d("wbl/00000001"))},
		// Corruption whose repair fails, so DB.Open fails.
		{Name: "later-nonempty-dir", Entries: with(wal("s0", "s1_crc"), f("wal/00000002/x", "s2"))},
		{Name: "corrupt-nonempty-dir", Entries: with(wal("s0", "s1"), f("wal/00000002/x", "s2"))},
		{Name: "repair-dir-exists", Entries: with(wal("s0", "s1_crc", "s2"), f("wal/00000001.repair/x", "s2"))},
		{Name: "checkpoint-crc", Entries: []Entry{f("wal/checkpoint.00000002/00000000", "cp_crc"), f("wal/00000003", "s1"), f("wal/00000004", "s2")}},
		{Name: "wbl-nonempty-dir", Entries: with(wal("s0", "s1", "s2"), f("wbl/00000000", "wbl0"), f("wbl/00000001/x", "wbl1"))},
		// Layouts Go accepts without repair.
		{Name: "symlink-segment", Entries: []Entry{f("data/one", "s1"), f("wal/00000000", "s0"), l("wal/00000001", "../data/one"), f("wal/00000002", "s2")}},
		{Name: "checkpoint-empty", Entries: []Entry{d("wal/checkpoint.00000001"), f("wal/00000002", "s1")}},
		{Name: "noise", Entries: with(wal("s0", "s1"), f("wal/foo", "s2"), f("wal/00000002.tmp", "s2"), d("wal/checkpoint.x"), f("wal/99999999999999999999", "s2"), f("wal/-", "s2"), f("wal/1_0", "s2"), f("wal/ 2", "s2"), d("wal/sub"))},
		{Name: "checkpoint-bad-min-valid-time", Entries: []Entry{f("wal/checkpoint.00000001/00000000", "cp_bad"), f("wal/00000002", "s1")}},
		{Name: "checkpoint-negative", Entries: []Entry{f("wal/checkpoint.-1/00000000", "cp"), f("wal/00000000", "s1")}},
		{Name: "checkpoint-unpadded-segments", Entries: []Entry{f("wal/checkpoint.00000002/0", "cp_old"), f("wal/checkpoint.00000002/+1", "cp"), f("wal/00000003", "s1")}},
		{Name: "checkpoint-aliases", Entries: []Entry{f("wal/checkpoint.01/00000000", "cp_old"), f("wal/checkpoint.1/00000000", "cp"), f("wal/00000002", "s1")}},
		{Name: "negative-segment", Entries: []Entry{f("wal/-1", "s2"), f("wal/00000000", "s0"), f("wal/00000001", "s1")}},
		{Name: "symlink-wbl", Entries: with(wal("s0", "s1", "s2"), f("data/w", "wbl0"), l("wbl/00000000", "../data/w"))},
	}
}

func materialize(root string, entries []Entry, blobs map[string][]byte) {
	must(os.MkdirAll(root, 0o755))
	for _, e := range entries {
		p := filepath.Join(root, e.Path)
		must(os.MkdirAll(filepath.Dir(p), 0o755))
		switch e.Type {
		case "file":
			must(os.WriteFile(p, blobs[e.Blob], 0o644))
		case "dir":
			must(os.MkdirAll(p, 0o755))
		case "symlink":
			must(os.Symlink(e.Target, p))
		default:
			panic(e.Type)
		}
	}
}

// listing returns every entry below root except chunks_head, in path order.
func listing(root string) []Entry {
	out := []Entry{}
	must(filepath.WalkDir(root, func(p string, de fs.DirEntry, err error) error {
		must(err)
		rel, err := filepath.Rel(root, p)
		must(err)
		if rel == "." {
			return nil
		}
		if rel == "chunks_head" {
			return filepath.SkipDir
		}
		switch {
		case de.Type()&fs.ModeSymlink != 0:
			target, err := os.Readlink(p)
			must(err)
			out = append(out, Entry{Path: rel, Type: "symlink", Target: target})
		case de.IsDir():
			out = append(out, Entry{Path: rel, Type: "dir"})
		default:
			b, err := os.ReadFile(p)
			must(err)
			out = append(out, Entry{Path: rel, Type: "file", Hex: hex.EncodeToString(b)})
		}
		return nil
	}))
	return out
}

func labelPairs(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{l.Name, l.Value}) })
	return out
}

var windows = [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 206}, {206, 1000}, {150, 181}}

type queryable interface {
	Querier(mint, maxt int64) (storage.Querier, error)
	ChunkQuerier(mint, maxt int64) (storage.ChunkQuerier, error)
}

func clean(base string, err error) string {
	return strings.ReplaceAll(err.Error(), base, "$ROOT")
}

func queries(base string, db queryable) []Query {
	matcher := labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")
	ctx := context.Background()
	out := []Query{}
	for _, w := range windows {
		q := Query{Start: w[0], End: w[1], Series: []Series{}, Chunks: []Series{}}
		qr, err := db.Querier(w[0], w[1]-1)
		if err != nil {
			q.Error = clean(base, err)
		} else {
			set := qr.Select(ctx, true, &storage.SelectHints{Start: w[0], End: w[1] - 1}, matcher)
			for set.Next() {
				s := Series{Labels: labelPairs(set.At().Labels()), Points: [][2]any{}}
				it := set.At().Iterator(nil)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					if typ != chunkenc.ValFloat {
						panic("unexpected value type")
					}
					t, v := it.At()
					s.Points = append(s.Points, [2]any{t, fmt.Sprintf("%016x", math.Float64bits(v))})
				}
				must(it.Err())
				q.Series = append(q.Series, s)
			}
			if err := set.Err(); err != nil {
				q.Error = clean(base, err)
			}
			must(qr.Close())
		}
		cq, err := db.ChunkQuerier(w[0], w[1]-1)
		if err != nil {
			q.ChunkError = clean(base, err)
		} else {
			set := cq.Select(ctx, true, &storage.SelectHints{Start: w[0], End: w[1] - 1}, matcher)
			for set.Next() {
				s := Series{Labels: labelPairs(set.At().Labels()), Chunks: []Chunk{}}
				it := set.At().Iterator(nil)
				for it.Next() {
					m := it.At()
					s.Chunks = append(s.Chunks, Chunk{m.MinTime, m.MaxTime, uint8(m.Chunk.Encoding()), hex.EncodeToString(m.Chunk.Bytes())})
				}
				must(it.Err())
				q.Chunks = append(q.Chunks, s)
			}
			if err := set.Err(); err != nil {
				q.ChunkError = clean(base, err)
			}
			must(cq.Close())
		}
		out = append(out, q)
	}
	return out
}

func openDB(base string, c Case, blobs map[string][]byte) Policy {
	root := filepath.Join(base, "db-"+c.Name)
	materialize(root, c.Entries, blobs)
	p := Policy{Queries: []Query{}}
	var mu sync.Mutex
	repair := &Repair{Segment: -1}
	wbl := false
	logger := slog.New(capture{mu: &mu, repair: repair, wbl: &wbl})
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	stats := tsdb.NewDBStats()
	db, err := tsdb.Open(root, logger, nil, opts, stats)
	// Go's repair also changes the directory before failing.
	p.After = listing(root)
	if err != nil {
		p.Error = clean(base, err)
		return p
	}
	db.DisableCompactions()
	mu.Lock()
	if repair.Segment != -1 {
		repair.WBL = wbl
		p.Repair = repair
	}
	mu.Unlock()
	s := stats.Head.WALReplayStatus.GetWALReplayStatus()
	p.Status = &Status{Min: s.Min, Max: s.Max, Current: s.Current}
	head := db.Head()
	h := &Head{Series: []HeadSeries{}, NumSeries: head.NumSeries(), MinTime: head.MinTime(), MaxTime: head.MaxTime(), MinOOO: head.MinOOOTime(), MaxOOO: head.MaxOOOTime()}
	ir, err := head.Index()
	must(err)
	k, v := index.AllPostingsKey()
	postings, err := ir.Postings(context.Background(), k, v)
	must(err)
	var builder labels.ScratchBuilder
	for postings.Next() {
		must(ir.Series(postings.At(), &builder, nil))
		h.Series = append(h.Series, HeadSeries{Ref: uint64(postings.At()), Labels: labelPairs(builder.Labels())})
	}
	must(postings.Err())
	must(ir.Close())
	slices.SortFunc(h.Series, func(a, b HeadSeries) int { return int(a.Ref) - int(b.Ref) })
	p.Head = h
	p.Queries = queries(base, db)
	// Append a series without a metric name, which the queries do not select,
	// then reopen.
	extra := labels.FromStrings("job", "after-repair")
	app := db.Appender(context.Background())
	_, err = app.Append(0, extra, 10000, 1)
	must(err)
	must(app.Commit())
	must(db.Close())
	db, err = tsdb.Open(root, quiet, nil, opts, nil)
	must(err)
	defer db.Close()
	db.DisableCompactions()
	p.ReopenedQueries = queries(base, db)
	q, err := db.Querier(math.MinInt64, math.MaxInt64)
	must(err)
	set := q.Select(context.Background(), false, nil, labels.MustNewMatcher(labels.MatchEqual, "job", "after-repair"))
	p.Reopened = []int64{}
	for set.Next() {
		it := set.At().Iterator(nil)
		for it.Next() != chunkenc.ValNone {
			t, _ := it.At()
			p.Reopened = append(p.Reopened, t)
		}
		must(it.Err())
	}
	must(set.Err())
	must(q.Close())
	return p
}

func openReadOnly(base string, c Case, blobs map[string][]byte) Policy {
	root := filepath.Join(base, "read-only-"+c.Name)
	materialize(root, c.Entries, blobs)
	p := Policy{Queries: []Query{}}
	db, err := tsdb.OpenDBReadOnly(root, "", quiet)
	if err != nil {
		p.Error = clean(base, err)
		return p
	}
	defer db.Close()
	// DBReadOnly replays the head again for each querier.
	if q, err := db.Querier(math.MinInt64, math.MaxInt64); err != nil {
		p.Error = clean(base, err)
		return p
	} else {
		must(q.Close())
	}
	p.Queries = queries(base, db)
	return p
}

func main() {
	if runtime.Version() != "go1.26.11" {
		panic("requires go1.26.11")
	}
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	commit := ""
	if rev, err := exec.Command("git", "rev-parse", "HEAD").Output(); err == nil {
		commit = strings.TrimSpace(string(rev))
	} else if b, err := os.ReadFile(".prometheus-commit"); err == nil {
		commit = strings.TrimSpace(string(b))
	}
	if commit != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	out := os.Args[2]
	must(os.Mkdir(out, 0o755))
	b := blobs()
	fx := Fixture{Blobs: map[string]string{}, Cases: layouts()}
	for k, v := range b {
		fx.Blobs[k] = hex.EncodeToString(v)
	}
	base, err := os.MkdirTemp("", "wal-repair-")
	must(err)
	defer os.RemoveAll(base)
	repairs, failures := 0, 0
	for i := range fx.Cases {
		c := &fx.Cases[i]
		c.DB = openDB(base, *c, b)
		c.ReadOnly = openReadOnly(base, *c, b)
		if c.DB.Repair != nil {
			repairs++
		}
		if c.DB.Error != "" {
			failures++
		}
	}
	file, err := os.Create(filepath.Join(out, "cases.json"))
	must(err)
	enc := json.NewEncoder(file)
	must(enc.Encode(fx))
	must(file.Close())
	fmt.Println("cases", len(fx.Cases), "repairs", repairs, "db failures", failures)
}
