// Export Go wlog directory discovery, checkpoint, range-reader and replay-status results.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.11.
package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

// Entry is a file ("blob" content), directory or symlink below the layout root.
type Entry struct {
	Path   string `json:"path"`
	Type   string `json:"type"`
	Blob   string `json:"blob,omitempty"`
	Target string `json:"target,omitempty"`
}

type Range struct {
	Dir   string `json:"dir"`
	First int    `json:"first"`
	Last  int    `json:"last"`
}

type Record struct {
	Segment int    `json:"segment"`
	Offset  int64  `json:"offset"`
	Length  int    `json:"length"`
	Hash    uint64 `json:"hash"`
}

type RangeResult struct {
	Ranges       []Range  `json:"ranges"`
	OpenError    string   `json:"open_error"`
	Records      []Record `json:"records"`
	ReadError    string   `json:"read_error"`
	ErrorSegment int      `json:"error_segment"`
	RawLength    int      `json:"raw_length"`
	RawHash      uint64   `json:"raw_hash"`
	RawError     string   `json:"raw_error"`
}

type Status struct {
	Min     int `json:"min"`
	Max     int `json:"max"`
	Current int `json:"current"`
}

type Result struct {
	Layout          string         `json:"layout"`
	Segments        *[2]int        `json:"segments"`
	SegmentsError   string         `json:"segments_error"`
	Checkpoint      *Checkpoint    `json:"checkpoint"`
	CheckpointError string         `json:"checkpoint_error"`
	MinValidTime    *int64         `json:"min_valid_time"`
	MinValidError   string         `json:"min_valid_error"`
	Ranges          []RangeResult  `json:"ranges"`
	OpenSegments    []OpenSegment  `json:"open_segments"`
	Status          *Status        `json:"status"`
	StatusError     string         `json:"status_error"`
	ReadOnlyError   string         `json:"read_only_error"`
	WBLSegments     *[2]int        `json:"wbl_segments"`
	WBLSegmentsErr  string         `json:"wbl_segments_error"`
	Extra           map[string]any `json:"extra,omitempty"`
}

type Checkpoint struct {
	Name  string `json:"name"`
	Index int    `json:"index"`
}

type OpenSegment struct {
	Path  string `json:"path"`
	Index *int   `json:"index"`
	Error string `json:"error"`
}

type Layout struct {
	Name    string  `json:"name"`
	Entries []Entry `json:"entries"`
}

type Fixture struct {
	Blobs   map[string]string `json:"blobs"`
	Layouts []Layout          `json:"layouts"`
	Results []Result          `json:"results"`
}

func segmentBytes(codec compression.Type, segmentSize int, recs ...[]byte) []byte {
	dir, err := os.MkdirTemp("", "wal-tooling-blob-")
	must(err)
	defer os.RemoveAll(dir)
	w, err := wlog.NewSize(logger, nil, dir, segmentSize, codec)
	must(err)
	must(w.Log(recs...))
	must(w.Close())
	b, err := os.ReadFile(filepath.Join(dir, "00000000"))
	must(err)
	return b
}

func blobs() map[string][]byte {
	enc := record.Encoder{}
	series := enc.Series([]record.RefSeries{
		{Ref: 1, Labels: labels.FromStrings("__name__", "a")},
		{Ref: 2, Labels: labels.FromStrings("__name__", "b", "job", "x")},
		{Ref: 3, Labels: labels.FromStrings("__name__", "c")},
	}, nil)
	samples := func(t int64) []byte {
		return enc.Samples([]record.RefSample{{Ref: 1, T: t, V: 1}, {Ref: 2, T: t, V: 2}, {Ref: 3, T: t, V: 3}}, nil)
	}
	const size = 1024 * 1024
	out := map[string][]byte{
		"s0":     segmentBytes(compression.None, size, series, samples(100)),
		"s1":     segmentBytes(compression.None, size, samples(200), samples(210)),
		"s2":     segmentBytes(compression.None, size, samples(300)),
		"cp":     segmentBytes(compression.None, size, enc.MinValidTime(150, nil), series, samples(90)),
		"cp_old": segmentBytes(compression.None, size, series, samples(90)),
		"cp_bad": segmentBytes(compression.None, size, append(enc.MinValidTime(150, nil), 0)),
		"snappy": segmentBytes(compression.Snappy, size, series, samples(100)),
		"zstd":   segmentBytes(compression.Zstd, size, samples(200)),
		"empty":  {},
	}
	big := make([]byte, 100000)
	for i := range big {
		big[i] = byte(i * 7)
	}
	big[0] = 255
	out["fragmented"] = segmentBytes(compression.None, size, series, big, samples(100))
	// A partially flushed segment ends right after its last record.
	reader := wlog.NewReader(bytes.NewReader(out["s1"]))
	for reader.Next() {
	}
	must(reader.Err())
	end := 0
	reader = wlog.NewReader(bytes.NewReader(out["s1"]))
	for reader.Next() {
		end = int(reader.Offset())
	}
	out["short"] = slices.Clone(out["s1"][:end])
	crc := slices.Clone(out["s1"])
	crc[10] ^= 1
	out["crc"] = crc
	// The first page of a fragmented record without its continuation.
	out["torn"] = slices.Clone(out["fragmented"][:32768])
	return out
}

func f(path, blob string) Entry   { return Entry{Path: path, Type: "file", Blob: blob} }
func d(path string) Entry         { return Entry{Path: path, Type: "dir"} }
func l(path, target string) Entry { return Entry{Path: path, Type: "symlink", Target: target} }

func layouts() []Layout {
	return []Layout{
		{"no-wal", nil},
		{"empty-wal", []Entry{d("wal")}},
		{"one", []Entry{f("wal/00000000", "s0")}},
		{"three", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "s1"), f("wal/00000002", "s2")}},
		{"start-five", []Entry{f("wal/00000005", "s0"), f("wal/00000006", "s1")}},
		{"gap", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "s1"), f("wal/00000003", "s2")}},
		{"noise", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "s1"), f("wal/foo", "s2"), f("wal/00000002.tmp", "s2"), d("wal/checkpoint.x"), f("wal/99999999999999999999", "s2"), f("wal/-", "s2"), f("wal/1_0", "s2"), f("wal/ 2", "s2"), d("wal/sub")}},
		{"signed", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "s1"), f("wal/+2", "s2")}},
		{"negative", []Entry{f("wal/-1", "s0"), f("wal/00000000", "s1")}},
		{"duplicate", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "s1"), f("wal/1", "s1")}},
		{"unpadded", []Entry{f("wal/0", "s0"), f("wal/1", "s1")}},
		{"dir-segment", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "s1"), d("wal/00000002")}},
		{"symlink-segment", []Entry{f("data/one", "s1"), f("wal/00000000", "s0"), l("wal/00000001", "../data/one")}},
		{"checkpoint", []Entry{f("wal/checkpoint.00000002/00000000", "cp"), f("wal/00000003", "s1"), f("wal/00000004", "s2")}},
		{"checkpoint-old", []Entry{f("wal/checkpoint.00000002/00000000", "cp_old"), f("wal/00000003", "s1")}},
		{"checkpoint-only", []Entry{f("wal/checkpoint.00000002/00000000", "cp")}},
		{"checkpoint-covers-wal", []Entry{f("wal/checkpoint.00000002/00000000", "cp"), f("wal/00000001", "s1"), f("wal/00000002", "s2")}},
		{"checkpoint-empty", []Entry{d("wal/checkpoint.00000001"), f("wal/00000002", "s1")}},
		{"checkpoint-gap", []Entry{f("wal/checkpoint.00000001/00000000", "cp"), f("wal/00000003", "s1")}},
		{"checkpoints-multi", []Entry{f("wal/checkpoint.00000001/00000000", "cp_old"), f("wal/checkpoint.00000003/00000000", "cp"), d("wal/checkpoint.00000004.tmp"), f("wal/00000004", "s1")}},
		{"checkpoint-file", []Entry{f("wal/checkpoint.00000001", "s0"), f("wal/00000002", "s1")}},
		{"checkpoint-tmp-file", []Entry{f("wal/checkpoint.tmp", "s0"), f("wal/00000000", "s0")}},
		{"checkpoint-negative", []Entry{f("wal/checkpoint.-1/00000000", "cp"), f("wal/00000000", "s0")}},
		{"checkpoint-unpadded", []Entry{f("wal/checkpoint.2/00000000", "cp"), f("wal/00000003", "s1")}},
		{"checkpoint-segment-gap", []Entry{f("wal/checkpoint.00000002/00000000", "cp"), f("wal/checkpoint.00000002/00000002", "cp_old"), f("wal/00000003", "s1")}},
		{"checkpoint-two-segments", []Entry{f("wal/checkpoint.00000002/00000000", "cp_old"), f("wal/checkpoint.00000002/00000001", "cp"), f("wal/00000003", "s1")}},
		{"checkpoint-torn", []Entry{f("wal/checkpoint.00000001/00000000", "torn"), f("wal/00000002", "s1")}},
		{"checkpoint-bad-record", []Entry{f("wal/checkpoint.00000001/00000000", "cp_bad"), f("wal/00000002", "s1")}},
		{"checkpoint-symlink", []Entry{f("data/cp/00000000", "cp"), l("wal/checkpoint.00000001", "../data/cp"), f("wal/00000002", "s1")}},
		{"short-segments", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "short"), f("wal/00000002", "short")}},
		{"torn-last", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "torn")}},
		{"crc", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "crc")}},
		{"empty-file", []Entry{f("wal/00000000", "s0"), f("wal/00000001", "empty"), f("wal/00000002", "s1")}},
		{"fragmented", []Entry{f("wal/00000000", "fragmented")}},
		{"compressed", []Entry{f("wal/00000000", "snappy"), f("wal/00000001", "zstd")}},
		{"wbl", []Entry{f("wal/00000000", "s0"), f("wbl/00000000", "s1"), f("wbl/00000001", "s2")}},
		{"wbl-start-three", []Entry{f("wal/00000000", "s0"), f("wbl/00000003", "s1")}},
		{"wbl-empty-file", []Entry{f("wal/00000000", "s0"), f("wbl/00000000", "empty")}},
		{"wbl-dir-only", []Entry{f("wal/00000000", "s0"), d("wbl")}},
		{"wbl-noise", []Entry{f("wal/00000000", "s0"), f("wbl/notes", "s2")}},
		{"wbl-gap", []Entry{f("wal/00000000", "s0"), f("wbl/00000000", "s1"), f("wbl/00000002", "s2")}},
		{"checkpoint-wbl", []Entry{f("wal/checkpoint.00000002/00000000", "cp"), f("wal/00000003", "s1"), f("wbl/00000004", "s2")}},
	}
}

func materialize(root string, layout Layout, blobs map[string][]byte) {
	must(os.MkdirAll(root, 0o755))
	for _, e := range layout.Entries {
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

func fnvHash(b []byte) uint64 {
	h := fnv.New64a()
	h.Write(b)
	return h.Sum64()
}

func readRange(base, root string, ranges []Range) RangeResult {
	srs := []wlog.SegmentRange{}
	for _, r := range ranges {
		srs = append(srs, wlog.SegmentRange{Dir: filepath.Join(root, r.Dir), First: r.First, Last: r.Last})
	}
	out := RangeResult{Ranges: ranges, Records: []Record{}, ErrorSegment: -1}
	sr, err := wlog.NewSegmentsRangeReader(srs...)
	if err != nil {
		out.OpenError = clean(base, err)
		return out
	}
	r := wlog.NewReader(sr)
	for r.Next() {
		rec := r.Record()
		out.Records = append(out.Records, Record{Segment: r.Segment(), Offset: r.Offset(), Length: len(rec), Hash: fnvHash(rec)})
	}
	if err := r.Err(); err != nil {
		out.ReadError = clean(base, err)
		var c *wlog.CorruptionErr
		if errors.As(err, &c) {
			out.ErrorSegment = c.Segment
		}
	}
	must(sr.Close())
	sr, err = wlog.NewSegmentsRangeReader(srs...)
	must(err)
	raw, err := io.ReadAll(sr)
	out.RawLength = len(raw)
	out.RawHash = fnvHash(raw)
	if err != nil {
		out.RawError = clean(base, err)
	}
	must(sr.Close())
	return out
}

// clean removes temporary directory names from Go error messages.
func clean(base string, err error) string {
	return strings.ReplaceAll(err.Error(), base, "$ROOT")
}

func probe(base string, layout Layout, blobs map[string][]byte) Result {
	root := filepath.Join(base, layout.Name)
	materialize(root, layout, blobs)
	wal := filepath.Join(root, "wal")
	res := Result{Layout: layout.Name, Ranges: []RangeResult{}, OpenSegments: []OpenSegment{}}
	first, last, err := wlog.Segments(wal)
	if err != nil {
		res.SegmentsError = clean(base, err)
	} else {
		res.Segments = &[2]int{first, last}
	}
	first, last, err = wlog.Segments(filepath.Join(root, "wbl"))
	if err != nil {
		res.WBLSegmentsErr = clean(base, err)
	} else {
		res.WBLSegments = &[2]int{first, last}
	}
	name, index, err := wlog.LastCheckpoint(wal)
	switch {
	case errors.Is(err, record.ErrNotFound):
	case err != nil:
		res.CheckpointError = clean(base, err)
	default:
		rel, err := filepath.Rel(wal, name)
		must(err)
		res.Checkpoint = &Checkpoint{Name: rel, Index: index}
	}
	mint, ok, err := wlog.ReadMinValidTime(wal)
	if err != nil {
		res.MinValidError = clean(base, err)
	} else if ok {
		res.MinValidTime = &mint
	}
	ranges := [][]Range{
		{{"wal", -1, -1}}, {{"wal", 1, -1}}, {{"wal", -1, 1}}, {{"wal", 1, 1}},
		{{"wal", 0, 0}}, {{"wal", 5, 3}}, {{"wal", 100, -1}}, {{"wal", 3, 6}},
		{{"wal", -1, -1}, {"wal", 1, 1}}, {{"wbl", -1, -1}}, {{"missing", -1, -1}},
	}
	if res.Checkpoint != nil {
		cp := filepath.Join("wal", res.Checkpoint.Name)
		ranges = append(ranges, []Range{{cp, -1, -1}}, []Range{{cp, -1, -1}, {"wal", res.Checkpoint.Index + 1, -1}})
	}
	for _, r := range ranges {
		res.Ranges = append(res.Ranges, readRange(base, root, r))
	}
	entries, err := os.ReadDir(wal)
	if err == nil {
		paths := []string{}
		for _, e := range entries {
			paths = append(paths, filepath.Join("wal", e.Name()))
		}
		for _, p := range append(paths, "wal/00000099", "wal/missing") {
			o := OpenSegment{Path: p}
			s, err := wlog.OpenReadSegment(filepath.Join(root, p))
			if err != nil {
				o.Error = clean(base, err)
			} else {
				i := s.Index()
				o.Index = &i
				must(s.Close())
			}
			res.OpenSegments = append(res.OpenSegments, o)
		}
	}
	// Open a private copy because DB.Open creates segments and may repair.
	copyRoot := filepath.Join(base, "open-"+layout.Name)
	materialize(copyRoot, layout, blobs)
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	stats := tsdb.NewDBStats()
	db, err := tsdb.Open(copyRoot, logger, nil, opts, stats)
	if err != nil {
		res.StatusError = clean(base, err)
	} else {
		s := stats.Head.WALReplayStatus.GetWALReplayStatus()
		res.Status = &Status{Min: s.Min, Max: s.Max, Current: s.Current}
		must(db.Close())
	}
	// DBReadOnly replays the head on its first querier.
	readOnlyRoot := filepath.Join(base, "read-only-"+layout.Name)
	materialize(readOnlyRoot, layout, blobs)
	ro, err := tsdb.OpenDBReadOnly(readOnlyRoot, "", logger)
	if err == nil {
		var q storage.Querier
		q, err = ro.Querier(math.MinInt64, math.MaxInt64)
		if err == nil {
			must(q.Close())
		}
		must(ro.Close())
	}
	if err != nil {
		res.ReadOnlyError = clean(base, err)
	}
	return res
}

func main() {
	if runtime.Version() != "go1.26.11" {
		panic("requires go1.26.11")
	}
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus commit")
	}
	out := os.Args[2]
	must(os.Mkdir(out, 0o755))
	b := blobs()
	fx := Fixture{Blobs: map[string]string{}, Layouts: layouts()}
	for k, v := range b {
		fx.Blobs[k] = hex.EncodeToString(v)
	}
	base, err := os.MkdirTemp("", "wal-tooling-")
	must(err)
	defer os.RemoveAll(base)
	ranges := 0
	for _, layout := range fx.Layouts {
		r := probe(base, layout, b)
		ranges += len(r.Ranges)
		fx.Results = append(fx.Results, r)
	}
	file, err := os.Create(filepath.Join(out, "expected.json"))
	must(err)
	enc := json.NewEncoder(file)
	must(enc.Encode(fx))
	must(file.Close())
	fmt.Println("layouts", len(fx.Layouts), "ranges", ranges)
}
