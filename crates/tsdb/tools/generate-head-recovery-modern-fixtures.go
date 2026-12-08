// Export native-histogram and ST recovery from damaged real persisted head chunks.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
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
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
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
		dst := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dst, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dst, data, 0644)
	}))
}

func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func floatBits(v []float64) []string {
	out := make([]string, 0, len(v))
	for _, x := range v {
		out = append(out, bits(x))
	}
	return out
}
func spans(v []histogram.Span) []map[string]any {
	out := make([]map[string]any, 0, len(v))
	for _, x := range v {
		out = append(out, map[string]any{"offset": x.Offset, "length": x.Length})
	}
	return out
}
func writeEncodingJSON(path string, value any) {
	b, err := json.MarshalIndent(value, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0o644))
}

func histogramFields(hint histogram.CounterResetHint, schema int32, threshold, sum float64, positive, negative []histogram.Span, custom []float64) map[string]any {
	return map[string]any{
		"counter_reset_hint": int(hint), "schema": schema, "zero_threshold_bits": bits(threshold), "sum_bits": bits(sum),
		"positive_spans": spans(positive), "negative_spans": spans(negative), "custom_values_bits": floatBits(custom),
	}
}

func readPoint(it chunkenc.Iterator, kind chunkenc.ValueType) map[string]any {
	p := map[string]any{"timestamp": it.AtT(), "start_timestamp": nil}
	if st := it.AtST(); st != 0 {
		p["start_timestamp"] = st
	}
	switch kind {
	case chunkenc.ValFloat:
		_, v := it.At()
		p["kind"] = "float"
		p["value_bits"] = bits(v)
	case chunkenc.ValHistogram:
		_, h := it.AtHistogram(nil)
		v := histogramFields(h.CounterResetHint, h.Schema, h.ZeroThreshold, h.Sum, h.PositiveSpans, h.NegativeSpans, h.CustomValues)
		v["count"] = h.Count
		v["zero_count"] = h.ZeroCount
		v["positive_buckets"] = append([]int64{}, h.PositiveBuckets...)
		v["negative_buckets"] = append([]int64{}, h.NegativeBuckets...)
		p["kind"] = "histogram"
		p["histogram"] = v
	case chunkenc.ValFloatHistogram:
		_, h := it.AtFloatHistogram(nil)
		v := histogramFields(h.CounterResetHint, h.Schema, h.ZeroThreshold, h.Sum, h.PositiveSpans, h.NegativeSpans, h.CustomValues)
		v["count_bits"] = bits(h.Count)
		v["zero_count_bits"] = bits(h.ZeroCount)
		v["positive_buckets_bits"] = floatBits(h.PositiveBuckets)
		v["negative_buckets_bits"] = floatBits(h.NegativeBuckets)
		p["kind"] = "float_histogram"
		p["histogram"] = v
	default:
		panic("unexpected sample kind")
	}
	return p
}

type chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Count    int    `json:"count"`
	Hex      string `json:"hex"`
}
type series struct {
	Labels  [][2]string `json:"labels"`
	Chunks  []int       `json:"chunks"`
	Samples []int       `json:"samples"`
	Error   bool        `json:"error"`
}
type query struct {
	Range       [2]int64 `json:"range"`
	Selection   [2]int64 `json:"selection"`
	Untrimmed   bool     `json:"untrimmed"`
	Mode        int      `json:"mode"`
	SelectError bool     `json:"select_error"`
	QueryError  bool     `json:"query_error"`
	Series      []series `json:"series"`
	Samples     []series `json:"samples"`
}
type config struct {
	ReadOnly        bool             `json:"read_only"`
	DamageFile      string           `json:"damage_file"`
	DamageOffset    int              `json:"damage_offset"`
	DamagedEncoding uint8            `json:"damaged_encoding"`
	Points          []map[string]any `json:"points"`
	Input           string           `json:"input"`
	Chunks          []chunk          `json:"chunks"`
	Queries         []query          `json:"queries"`
}

type opened struct {
	storage.SampleAndChunkQueryable
	close func() error
}

func (o *opened) Close() error { return o.close() }
func openFixture(root string, c config) (*opened, error) {
	dir, e := os.MkdirTemp("", "head-recovery-modern-")
	must(e)
	copyDir(filepath.Join(root, "testdata/tsdb", c.Input), dir)
	path := filepath.Join(dir, c.DamageFile)
	b, e := os.ReadFile(path)
	must(e)
	b[c.DamageOffset] ^= 1
	must(os.WriteFile(path, b, 0644))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var db storage.SampleAndChunkQueryable
	var close func() error
	if c.ReadOnly {
		r, e := tsdb.OpenDBReadOnly(dir, "", logger)
		if e != nil {
			os.RemoveAll(dir)
			return nil, e
		}
		db = r
		close = r.Close
	} else {
		opts := tsdb.DefaultOptions()
		opts.NoLockfile = true
		opts.WALSegmentSize = 32768
		opts.WALReplayConcurrency = 1
		opts.HeadChunksWriteQueueSize = 0
		opts.FloatChunkEncoding = chunkenc.EncXOR
		opts.EnableSTStorage = false
		opts.EnableHistogramSTEncoding = false
		r, e := tsdb.Open(dir, logger, nil, opts, nil)
		if e != nil {
			os.RemoveAll(dir)
			return nil, e
		}
		r.DisableCompactions()
		db = r
		close = r.Close
	}
	return &opened{db, func() error { err := close(); must(os.RemoveAll(dir)); return err }}, nil
}
func run(root string, c config) config {
	pool := map[chunk]int{}
	pointPool := map[string]int{}
	c.Points = []map[string]any{}
	c.Chunks = []chunk{}
	c.Queries = []query{}
	windows := [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 1}, {150, 201}}
	for _, window := range windows {
		for _, selection := range [][2]int64{window} {
			for _, untrimmed := range []bool{false, true} {
				for mode := 0; mode < 1; mode++ {
					q := query{Range: window, Selection: selection, Untrimmed: untrimmed, Mode: mode, Series: []series{}, Samples: []series{}}
					hints := &storage.SelectHints{Start: selection[0], End: selection[1] - 1, DisableTrimming: untrimmed}
					ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "", "")}
					if mode == 1 {
						ms = []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", "scalar.*|.*hist.*|float.*|integer.*|mixed.*")}
						hints.Func = "series"
						hints.Limit = 1
					}
					if mode == 2 || mode == 3 {
						hints.ShardCount = 3
						hints.ShardIndex = uint64((mode - 2) * 2)
					}
					if mode == 4 {
						hints.Func = "series"
					}
					if mode == 5 {
						hints.Limit = 3
					}
					// Every sample/chunk query starts from a fresh damaged private copy.
					db, err := openFixture(root, c)
					must(err)
					qr, err := db.ChunkQuerier(window[0], window[1]-1)
					q.QueryError = err != nil
					if err == nil {
						set := qr.Select(context.Background(), true, hints, ms...)
						for set.Next() {
							ss := set.At()
							out := series{Labels: [][2]string{}, Chunks: []int{}}
							ss.Labels().Range(func(l labels.Label) {
								out.Labels = append(out.Labels, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)})
							})
							it := ss.Iterator(nil)
							for it.Next() {
								m := it.At()
								ch := chunk{Min: m.MinTime, Max: m.MaxTime, Encoding: uint8(m.Chunk.Encoding()), Count: m.Chunk.NumSamples(), Hex: hex.EncodeToString(m.Chunk.Bytes())}
								id, ok := pool[ch]
								if !ok {
									id = len(c.Chunks)
									pool[ch] = id
									c.Chunks = append(c.Chunks, ch)
								}
								out.Chunks = append(out.Chunks, id)
							}
							out.Error = it.Err() != nil
							q.Series = append(q.Series, out)
						}
						q.SelectError = set.Err() != nil
						must(qr.Close())
					}
					must(db.Close())
					db, err = openFixture(root, c)
					must(err)
					sq, err := db.Querier(window[0], window[1]-1)
					if (err != nil) != q.QueryError {
						panic("sample/chunk query error differs")
					}
					if err == nil {
						set := sq.Select(context.Background(), true, hints, ms...)
						for set.Next() {
							ss := set.At()
							out := series{Labels: [][2]string{}, Samples: []int{}}
							ss.Labels().Range(func(l labels.Label) {
								out.Labels = append(out.Labels, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)})
							})
							it := ss.Iterator(nil)
							for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
								point := readPoint(it, typ)
								raw, err := json.Marshal(point)
								must(err)
								id, ok := pointPool[string(raw)]
								if !ok {
									id = len(c.Points)
									pointPool[string(raw)] = id
									c.Points = append(c.Points, point)
								}
								out.Samples = append(out.Samples, id)
							}
							out.Error = it.Err() != nil
							q.Samples = append(q.Samples, out)
						}
						if (set.Err() != nil) != q.SelectError {
							panic("sample/chunk select error differs")
						}
						must(sq.Close())
					}
					must(db.Close())
					c.Queries = append(c.Queries, q)
				}
			}
		}
	}
	return c
}
func main() {
	if len(os.Args) != 3 || runtime.Version() != "go1.26.10" {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL; Go 1.26.10 required")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	f, err := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(err)
	defer f.Close()
	enc := json.NewEncoder(f)

	count := 0
	for _, input := range []string{"tsdb/st", "tsdb/legacy", "mixed-head/input", "tsdb/counter-hints"} {
		dir := filepath.Join(os.Args[1], "testdata/tsdb", input, "chunks_head")
		entries, e := os.ReadDir(dir)
		must(e)
		seen := map[uint8]bool{}
		for _, entry := range entries {
			if _, e := strconv.ParseUint(entry.Name(), 10, 64); e != nil || entry.IsDir() {
				continue
			}
			data, e := os.ReadFile(filepath.Join(dir, entry.Name()))
			must(e)
			for offset := 8; offset+34 <= len(data); {
				if binary.BigEndian.Uint64(data[offset:]) == 0 && binary.BigEndian.Uint64(data[offset+8:]) == 0 && binary.BigEndian.Uint64(data[offset+16:]) == 0 {
					break
				}
				tag := data[offset+24] & 127
				n, k := binary.Uvarint(data[offset+25:])
				if k <= 0 {
					panic("bad source varint")
				}
				crc := offset + 25 + k + int(n)
				if crc+4 > len(data) {
					panic("bad source frame")
				}
				if !seen[tag] {
					seen[tag] = true
					for _, ro := range []bool{false, true} {
						must(enc.Encode(run(os.Args[1], config{Input: input, ReadOnly: ro, DamageFile: filepath.Join("chunks_head", entry.Name()), DamageOffset: crc, DamagedEncoding: tag})))
						count++
					}
				}
				offset = crc + 4
			}
		}
	}
	fmt.Println("modern recovery configurations", count)
}
