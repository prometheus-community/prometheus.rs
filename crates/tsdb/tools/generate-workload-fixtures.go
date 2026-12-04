// generate-workload-fixtures writes a deterministic full Prometheus data directory
// for realistic replay and query benchmarks, plus a Go query oracle.
// Run it from the pinned Prometheus checkout documented in testdata/tsdb/README.md:
//
//	go run /path/to/prometheus.rs/crates/tsdb/tools/generate-workload-fixtures.go OUTPUT_DIRECTORY
//
// OUTPUT_DIRECTORY/data is the TSDB directory and OUTPUT_DIRECTORY/workload.json
// describes parameters, file hashes, queries and Go-observed result counts.
// The output is large; write it below $TMPDIR and do not commit it.
package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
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

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"github.com/prometheus/prometheus/util/compression"
)

const (
	workloadCommit = "bd517f6636ce1b6263dada9dfecb3fe92c84d96f"
	// Block-aligned start, so every generated block covers one full 2h range.
	workloadStart int64 = 1699999200000
	blockRange    int64 = 2 * 3600 * 1000
	minute        int64 = 60 * 1000
)

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type params struct {
	Series         int    `json:"series"`
	Metrics        int    `json:"metrics"`
	Blocks         int    `json:"blocks"`
	IntervalMs     int64  `json:"interval_ms"`
	HeadMinutes    int64  `json:"head_minutes"`
	OOOEvery       int    `json:"ooo_every_nth_series"`
	OOOSamples     int    `json:"ooo_samples_per_series"`
	HistogramEvery int    `json:"histogram_every_nth_metric"`
	WALSegmentSize int    `json:"wal_segment_size"`
	WALCompression string `json:"wal_compression"`
	StartMs        int64  `json:"start_ms"`
}

// Matcher is one label matcher in a workload query.
type Matcher struct {
	Type  string `json:"type"`
	Name  string `json:"name"`
	Value string `json:"value"`
}

// Query is a named selection with a half-open millisecond range.
type Query struct {
	Name     string    `json:"name"`
	Range    string    `json:"range"`
	Start    int64     `json:"start"`
	End      int64     `json:"end"`
	Matchers []Matcher `json:"matchers"`
	// GoSeries counts series returned by Go's DB.Querier, including empty ones.
	GoSeries int `json:"go_series"`
	// GoNonEmptySeries counts Go series with at least one sample.
	GoNonEmptySeries int `json:"go_nonempty_series"`
	// GoSamples counts all samples of every type.
	GoSamples int `json:"go_samples"`
}

type file struct {
	Path   string `json:"path"`
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256,omitempty"`
	// CanonicalSHA256 hashes sorted tombstone intervals; Go writes them in map order.
	CanonicalSHA256 string `json:"canonical_sha256,omitempty"`
}

type manifest struct {
	Generator  string  `json:"generator"`
	Prometheus string  `json:"prometheus_commit"`
	Go         string  `json:"go"`
	Params     params  `json:"params"`
	Tombstones []any   `json:"tombstones"`
	Queries    []Query `json:"queries"`
	Files      []file  `json:"files"`
}

// seriesLabels returns deterministic labels; instance and metric make each series unique.
func seriesLabels(p params, i int) labels.Labels {
	metric := i % p.Metrics
	instance := i / p.Metrics
	kind := "float"
	if p.HistogramEvery > 0 && metric%p.HistogramEvery == p.HistogramEvery-1 {
		kind = "histogram"
		if metric%(2*p.HistogramEvery) == 2*p.HistogramEvery-1 {
			kind = "float_histogram"
		}
	}
	return labels.FromStrings(
		"__name__", fmt.Sprintf("metric_%03d", metric),
		"instance", fmt.Sprintf("host-%05d", instance),
		"job", fmt.Sprintf("job-%d", instance%10),
		"region", fmt.Sprintf("region-%d", instance%4),
		"type", kind,
	)
}

// histogramAt builds an exponential counter histogram with two spans.
func histogramAt(i int, step int64) *histogram.Histogram {
	n := uint64(step) + uint64(i%7)
	absolute := []int64{int64(n), int64(2 * n), int64(3 * n), int64(n), int64(n / 2), int64(n / 3), 1, int64(n % 5)}
	deltas := make([]int64, len(absolute))
	var previous, count int64
	for j, v := range absolute {
		deltas[j] = v - previous
		previous = v
		count += v
	}
	zero := n / 4
	return &histogram.Histogram{
		CounterResetHint: histogram.UnknownCounterReset,
		Schema:           3,
		ZeroThreshold:    1e-128,
		ZeroCount:        zero,
		Count:            uint64(count) + zero,
		Sum:              float64(count) * 0.75,
		PositiveSpans:    []histogram.Span{{Offset: 0, Length: 4}, {Offset: 2, Length: 4}},
		PositiveBuckets:  deltas,
	}
}

func appendSample(app storage.AppenderV2, ref storage.SeriesRef, ls labels.Labels, i int, t, step int64) storage.SeriesRef {
	var (
		v  float64
		h  *histogram.Histogram
		fh *histogram.FloatHistogram
	)
	switch ls.Get("type") {
	case "histogram":
		h = histogramAt(i, step)
	case "float_histogram":
		fh = histogramAt(i, step).ToFloat(nil)
	default:
		v = float64(i%1000) + float64(step)*(1+float64(i%13)/8)
	}
	ref, err := app.Append(ref, ls, 0, t, v, h, fh, storage.AppendV2Options{})
	must(err)
	return ref
}

// appendRange appends in-order samples for every series, committing per scrape.
func appendRange(db *tsdb.DB, p params, refs []storage.SeriesRef, lsets []labels.Labels, from, to int64) {
	for t := from; t < to; t += p.IntervalMs {
		app := db.AppenderV2(context.Background())
		step := (t - p.StartMs) / p.IntervalMs
		for i := range refs {
			refs[i] = appendSample(app, refs[i], lsets[i], i, t, step)
		}
		must(app.Commit())
	}
}

func options(p params) *tsdb.Options {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	opts.WALSegmentSize = p.WALSegmentSize
	opts.WALCompression = compression.Snappy
	opts.HeadChunksWriteQueueSize = 0
	opts.OutOfOrderTimeWindow = 4 * 3600 * 1000
	return opts
}

func main() {
	p := params{IntervalMs: minute, StartMs: workloadStart, WALCompression: "snappy"}
	flag.IntVar(&p.Series, "series", 100000, "number of series")
	flag.IntVar(&p.Metrics, "metrics", 100, "number of metric names")
	flag.IntVar(&p.Blocks, "blocks", 4, "number of persisted 2h blocks")
	flag.Int64Var(&p.HeadMinutes, "head-minutes", 150, "in-order head duration in minutes")
	flag.IntVar(&p.OOOEvery, "ooo-every", 10, "write out-of-order head samples for every nth series")
	flag.IntVar(&p.OOOSamples, "ooo-samples", 90, "out-of-order samples per selected series")
	flag.IntVar(&p.HistogramEvery, "histogram-every", 10, "every nth metric name is a native histogram")
	flag.IntVar(&p.WALSegmentSize, "wal-segment-size", 8<<20, "WAL segment size in bytes")
	flag.Parse()
	if flag.NArg() != 1 || p.Series < p.Metrics || p.Metrics < 10 || p.Blocks < 1 || p.HeadMinutes < 60 {
		panic("usage: go run generate-workload-fixtures.go [-series 100000] [-blocks 4] OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != workloadCommit {
		panic("run from pinned Prometheus checkout")
	}
	out := flag.Arg(0)
	must(os.Mkdir(out, 0o755))
	root := filepath.Join(out, "data")
	db, err := tsdb.Open(root, logger, nil, options(p), nil)
	must(err)
	db.DisableCompactions()

	lsets := make([]labels.Labels, p.Series)
	for i := range lsets {
		lsets[i] = seriesLabels(p, i)
	}
	refs := make([]storage.SeriesRef, p.Series)
	for b := 0; b < p.Blocks; b++ {
		from := p.StartMs + int64(b)*blockRange
		appendRange(db, p, refs, lsets, from, from+blockRange)
		must(db.CompactHead(tsdb.NewRangeHead(db.Head(), from, from+blockRange-1)))
	}
	headStart := p.StartMs + int64(p.Blocks)*blockRange
	headEnd := headStart + p.HeadMinutes*minute
	appendRange(db, p, refs, lsets, headStart, headEnd)

	// Out-of-order samples land between in-order scrapes and are written to the WBL.
	for k := 0; k < p.OOOSamples; k++ {
		t := headStart + int64(k)*p.IntervalMs + p.IntervalMs/2
		app := db.AppenderV2(context.Background())
		for i := 0; i < p.Series; i += p.OOOEvery {
			if lsets[i].Get("type") != "float" {
				continue
			}
			_, err := app.Append(refs[i], lsets[i], 0, t, -float64(k), nil, nil, storage.AppendV2Options{})
			must(err)
		}
		must(app.Commit())
	}

	// Heavy tombstones: wide windows for 20% of series in every block and the head,
	// many one-minute windows for another 10%, and one fully deleted metric.
	var stones []any
	del := func(mint, maxt int64, ms ...*labels.Matcher) {
		must(db.Delete(context.Background(), mint, maxt, ms...))
		desc := []string{}
		for _, m := range ms {
			desc = append(desc, m.String())
		}
		stones = append(stones, map[string]any{"mint": mint, "maxt": maxt, "matchers": desc})
	}
	wide := labels.MustNewMatcher(labels.MatchRegexp, "job", "job-[01]")
	narrow := labels.MustNewMatcher(labels.MatchEqual, "job", "job-2")
	for b := 0; b <= p.Blocks; b++ {
		from := p.StartMs + int64(b)*blockRange
		del(from+30*minute, from+60*minute-1, wide)
		for k := int64(0); k < 6; k++ {
			start := from + 70*minute + k*7*minute
			del(start, start+minute-1, narrow)
		}
	}
	del(math.MinInt64, math.MaxInt64, labels.MustNewMatcher(labels.MatchEqual, "__name__", "metric_000"))
	must(db.Close())
	normalizeBlockIDs(root)

	end := headEnd
	recent := headEnd - 60*minute
	middle := p.StartMs + int64(p.Blocks/2)*blockRange
	queries := []Query{}
	type shape struct {
		name     string
		matchers []Matcher
	}
	shapes := []shape{
		{"exact", []Matcher{{"=", "__name__", "metric_042"}, {"=", "instance", "host-00421"}}},
		{"metric", []Matcher{{"=", "__name__", "metric_042"}}},
		{"regex-prefix", []Matcher{{"=", "__name__", "metric_042"}, {"=~", "instance", "host-000.*"}}},
		{"regex-alternation", []Matcher{{"=~", "__name__", "metric_00[0-4]"}}},
		{"regex-suffix", []Matcher{{"=~", "instance", ".*7"}}},
		{"negative", []Matcher{{"=", "__name__", "metric_042"}, {"!=", "job", "job-3"}}},
		{"histogram", []Matcher{{"=", "type", "histogram"}, {"=", "region", "region-1"}}},
		{"broad", []Matcher{{"=~", "__name__", ".+"}}},
	}
	ranges := []struct {
		name       string
		start, end int64
	}{
		{"full", math.MinInt64, math.MaxInt64},
		{"block", middle, middle + blockRange},
		{"recent", recent, end},
	}
	for _, s := range shapes {
		for _, r := range ranges {
			queries = append(queries, Query{Name: s.name, Range: r.name, Start: r.start, End: r.end, Matchers: s.matchers})
		}
	}
	oracle(root, p, queries)

	m := manifest{
		Generator:  "tools/generate-workload-fixtures.go",
		Prometheus: workloadCommit,
		Go:         runtime.Version(),
		Params:     p,
		Tombstones: stones,
		Queries:    queries,
		Files:      hashFiles(root),
	}
	data, err := json.MarshalIndent(m, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(out, "workload.json"), append(data, '\n'), 0o644))
}

// normalizeBlockIDs renames blocks to time-ordered deterministic ULIDs.
func normalizeBlockIDs(root string) {
	entries, err := os.ReadDir(root)
	must(err)
	type block struct {
		name string
		min  int64
	}
	var blocks []block
	for _, entry := range entries {
		if !entry.IsDir() || len(entry.Name()) != 26 {
			continue
		}
		data, err := os.ReadFile(filepath.Join(root, entry.Name(), "meta.json"))
		must(err)
		var meta struct {
			MinTime int64 `json:"minTime"`
		}
		must(json.Unmarshal(data, &meta))
		blocks = append(blocks, block{entry.Name(), meta.MinTime})
	}
	slices.SortFunc(blocks, func(a, b block) int { return cmp.Compare(a.min, b.min) })
	for n, b := range blocks {
		id := fmt.Sprintf("%026d", n+1)
		path := filepath.Join(root, b.name, "meta.json")
		data, err := os.ReadFile(path)
		must(err)
		var meta map[string]any
		must(json.Unmarshal(data, &meta))
		meta["ulid"] = id
		if compaction, ok := meta["compaction"].(map[string]any); ok {
			compaction["sources"] = []string{id}
		}
		data, err = json.MarshalIndent(meta, "", "\t")
		must(err)
		must(os.WriteFile(path, data, 0o644))
		must(os.Rename(filepath.Join(root, b.name), filepath.Join(root, id)))
	}
}

func toMatchers(ms []Matcher) []*labels.Matcher {
	out := make([]*labels.Matcher, 0, len(ms))
	types := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}
	for _, m := range ms {
		out = append(out, labels.MustNewMatcher(types[m.Type], m.Name, m.Value))
	}
	return out
}

// oracle reopens a copy with Go TSDB and counts each query's output.
func oracle(root string, p params, queries []Query) {
	temp, err := os.MkdirTemp(filepath.Dir(root), "oracle-")
	must(err)
	defer os.RemoveAll(temp)
	// Hard-linked WAL segments would be appended to by Go, so the head data is copied.
	must(filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		must(err)
		dest := filepath.Join(temp, rel)
		if d.IsDir() {
			return os.MkdirAll(dest, 0o755)
		}
		top := strings.Split(rel, string(filepath.Separator))[0]
		if len(top) == 26 {
			return os.Link(path, dest)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0o644)
	}))
	opts := options(p)
	db, err := tsdb.Open(temp, logger, nil, opts, nil)
	must(err)
	db.DisableCompactions()
	for i := range queries {
		q := &queries[i]
		maxt := q.End
		if maxt != math.MaxInt64 {
			maxt--
		} else {
			maxt = math.MaxInt64 - 1
		}
		querier, err := db.Querier(q.Start, maxt)
		must(err)
		set := querier.Select(context.Background(), true, nil, toMatchers(q.Matchers)...)
		var it chunkenc.Iterator
		for set.Next() {
			it = set.At().Iterator(it)
			n := 0
			for kind := it.Next(); kind != chunkenc.ValNone; kind = it.Next() {
				n++
			}
			must(it.Err())
			q.GoSeries++
			if n > 0 {
				q.GoNonEmptySeries++
			}
			q.GoSamples += n
		}
		must(set.Err())
		must(querier.Close())
	}
	must(db.Close())
}

func hashFiles(root string) []file {
	var files []file
	must(filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		h := sha256.New()
		size, err := io.Copy(h, f)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		entry := file{Path: filepath.ToSlash(rel), Size: size, SHA256: hex.EncodeToString(h.Sum(nil))}
		if d.Name() == "tombstones" {
			entry.SHA256 = ""
			entry.CanonicalSHA256 = canonicalTombstones(filepath.Dir(path))
		}
		if strings.HasPrefix(entry.Path, "chunks_head/") {
			entry.SHA256 = ""
			entry.CanonicalSHA256 = canonicalHeadChunks(path)
		}
		files = append(files, entry)
		return nil
	}))
	return files
}

// canonicalHeadChunks hashes the sorted chunk records of a head chunk file.
// Go's periodic head-chunk mapping makes the record order timing dependent.
func canonicalHeadChunks(path string) string {
	data, err := os.ReadFile(path)
	must(err)
	const header = 8
	records := [][]byte{}
	for offset := header; offset < len(data); {
		start := offset
		offset += 8 + 8 + 8 + 1
		length, n := binary.Uvarint(data[offset:])
		if n <= 0 {
			panic("invalid head chunk length")
		}
		offset += n + int(length) + 4
		if offset > len(data) {
			panic("truncated head chunk record")
		}
		records = append(records, data[start:offset])
	}
	slices.SortFunc(records, bytes.Compare)
	h := sha256.New()
	h.Write(data[:header])
	for _, record := range records {
		h.Write(record)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// canonicalTombstones hashes a block's tombstones sorted by series reference.
func canonicalTombstones(dir string) string {
	reader, _, err := tombstones.ReadTombstones(dir)
	must(err)
	type stone struct {
		ref       storage.SeriesRef
		intervals tombstones.Intervals
	}
	var stones []stone
	must(reader.Iter(func(ref storage.SeriesRef, intervals tombstones.Intervals) error {
		stones = append(stones, stone{ref, intervals})
		return nil
	}))
	slices.SortFunc(stones, func(a, b stone) int { return cmp.Compare(a.ref, b.ref) })
	h := sha256.New()
	for _, s := range stones {
		for _, interval := range s.intervals {
			fmt.Fprintf(h, "%d %d %d\n", s.ref, interval.Mint, interval.Maxt)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}
