// Command bench-workload-go times Go Prometheus TSDB on a generated workload.
//
// It reads the output directory of generate-workload-fixtures.go and runs the
// same operations as benches/workloads.rs: DB.Open of a fresh copy, read-only
// open with first query, series and sample queries, and label discovery. Output
// uses the Go benchmark format with backend=go, so benchstat can compare it with
// the Rust bench. Every query result is checked against the recorded Go counts.
//
// Run from a Prometheus checkout at the pinned commit:
//
//	go run /path/to/prometheus.rs/crates/tsdb/tools/bench-workload-go.go -workload DIR -benchtime 500ms -count 5
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strings"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/util/compression"
)

type matcherSpec struct {
	Type  string `json:"type"`
	Name  string `json:"name"`
	Value string `json:"value"`
}

type query struct {
	Name     string        `json:"name"`
	Range    string        `json:"range"`
	Start    int64         `json:"start"`
	End      int64         `json:"end"`
	Matchers []matcherSpec `json:"matchers"`
	Series   uint64        `json:"go_series"`
	Samples  uint64        `json:"go_samples"`
}

type workload struct {
	Params struct {
		WALSegmentSize int `json:"wal_segment_size"`
	} `json:"params"`
	Queries []query `json:"queries"`
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}

// options mirrors generate-workload-fixtures.go, which wrote the data.
func options(w workload) *tsdb.Options {
	opts := tsdb.DefaultOptions()
	opts.NoLockfile = true
	if w.Params.WALSegmentSize > 0 {
		opts.WALSegmentSize = w.Params.WALSegmentSize
	}
	opts.WALCompression = compression.Snappy
	opts.HeadChunksWriteQueueSize = 0
	opts.OutOfOrderTimeWindow = 4 * 3600 * 1000
	return opts
}

func toMatchers(specs []matcherSpec) []*labels.Matcher {
	types := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}
	out := make([]*labels.Matcher, 0, len(specs))
	for _, s := range specs {
		t, ok := types[s.Type]
		if !ok {
			panic("unknown matcher type " + s.Type)
		}
		out = append(out, labels.MustNewMatcher(t, s.Name, s.Value))
	}
	return out
}

// copyTree copies src into dst; Go DB.Open writes, so each open gets a copy.
func copyTree(src, dst string) {
	must(filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o755)
		}
		in, err := os.Open(path)
		if err != nil {
			return err
		}
		defer in.Close()
		out, err := os.Create(target)
		if err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			out.Close()
			return err
		}
		return out.Close()
	}))
}

type recorder struct {
	durations []time.Duration
	bytes     uint64
	allocs    uint64
	metrics   map[string]float64
}

// measure runs op until benchtime elapses (at least once), with setup untimed.
func measure(benchtime time.Duration, setup func(), op func() map[string]float64) recorder {
	r := recorder{metrics: map[string]float64{}}
	var total time.Duration
	// Collect once per benchmark: a full GC per iteration over a multi-GB heap
	// would dominate fast queries.
	runtime.GC()
	for len(r.durations) == 0 || total < benchtime {
		if setup != nil {
			setup()
		}
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		m := op()
		d := time.Since(start)
		runtime.ReadMemStats(&after)
		r.durations = append(r.durations, d)
		r.bytes += after.TotalAlloc - before.TotalAlloc
		r.allocs += after.Mallocs - before.Mallocs
		total += d
		for k, v := range m {
			r.metrics[k] += v
		}
	}
	return r
}

func (r recorder) print(name string) {
	n := len(r.durations)
	var sum time.Duration
	for _, d := range r.durations {
		sum += d
	}
	sorted := slices.Clone(r.durations)
	slices.Sort(sorted)
	pct := func(p float64) int64 {
		i := int(math.Ceil(p*float64(n))) - 1
		if i < 0 {
			i = 0
		}
		return sorted[i].Nanoseconds()
	}
	line := fmt.Sprintf("Benchmark%s\t%d\t%d ns/op\t%d B/op\t%d allocs/op\t%d max-ns/op\t%d p50-ns/op\t%d p90-ns/op\t%d p99-ns/op",
		name, n, sum.Nanoseconds()/int64(n), r.bytes/uint64(n), r.allocs/uint64(n),
		sorted[n-1].Nanoseconds(), pct(0.5), pct(0.9), pct(0.99))
	keys := make([]string, 0, len(r.metrics))
	for k := range r.metrics {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		line += fmt.Sprintf("\t%.3f %s", r.metrics[k]/float64(n), k)
	}
	fmt.Println(line)
}

func runQuery(db *tsdb.DB, q query, mode string) (series, samples uint64) {
	maxt := q.End
	if maxt != math.MaxInt64 {
		maxt--
	} else {
		maxt = math.MaxInt64 - 1
	}
	querier, err := db.Querier(q.Start, maxt)
	must(err)
	defer querier.Close()
	var hints *storage.SelectHints
	if mode == "series" {
		hints = &storage.SelectHints{Start: q.Start, End: maxt, Func: "series"}
	}
	set := querier.Select(context.Background(), true, hints, toMatchers(q.Matchers)...)
	var it chunkenc.Iterator
	for set.Next() {
		series++
		if mode == "samples" {
			it = set.At().Iterator(it)
			for kind := it.Next(); kind != chunkenc.ValNone; kind = it.Next() {
				samples++
			}
			must(it.Err())
		}
	}
	must(set.Err())
	return series, samples
}

func main() {
	root := flag.String("workload", "", "output directory of generate-workload-fixtures.go")
	benchtime := flag.Duration("benchtime", 500*time.Millisecond, "minimum time per benchmark")
	count := flag.Int("count", 1, "repetitions of every benchmark")
	filter := flag.String("run", "", "only run benchmarks whose name contains this")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the query benchmarks to this file")
	flag.Parse()
	if *root == "" {
		panic("missing -workload")
	}
	var w workload
	raw, err := os.ReadFile(filepath.Join(*root, "workload.json"))
	must(err)
	must(json.Unmarshal(raw, &w))
	data := filepath.Join(*root, "data")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	scratch, err := os.MkdirTemp("", "bench-workload-go-")
	must(err)
	defer os.RemoveAll(scratch)

	fmt.Printf("goos: %s\ngoarch: %s\npkg: prometheus-tsdb/workloads\ncache: warm\nimplementation: go %s\n", runtime.GOOS, runtime.GOARCH, runtime.Version())
	want := func(name string) bool { return strings.Contains(name, *filter) }

	for range *count {
		if name := "Open/backend=go"; want(name) {
			dir := filepath.Join(scratch, "open")
			r := measure(*benchtime, func() {
				must(os.RemoveAll(dir))
				copyTree(data, dir)
			}, func() map[string]float64 {
				db, err := tsdb.Open(dir, logger, nil, options(w), nil)
				must(err)
				series := float64(db.Head().NumSeries())
				must(db.Close())
				return map[string]float64{"head-series/op": series}
			})
			must(os.RemoveAll(dir))
			r.print(name)
		}
		if name := "OpenReadOnly/backend=go"; want(name) {
			// DBReadOnly replays the WAL on the first querier reaching the head.
			r := measure(*benchtime, nil, func() map[string]float64 {
				db, err := tsdb.OpenDBReadOnly(data, scratch, logger)
				must(err)
				q, err := db.Querier(math.MinInt64, math.MaxInt64-1)
				must(err)
				must(q.Close())
				must(db.Close())
				return nil
			})
			r.print(name)
		}

		dir := filepath.Join(scratch, "query")
		must(os.RemoveAll(dir))
		copyTree(data, dir)
		db, err := tsdb.Open(dir, logger, nil, options(w), nil)
		must(err)
		db.DisableCompactions()
		// The profile covers the query benchmarks only, not the opens before them.
		if *cpuProfile != "" {
			f, err := os.Create(*cpuProfile)
			must(err)
			must(pprof.StartCPUProfile(f))
		}
		for _, q := range w.Queries {
			for _, mode := range []string{"series", "samples"} {
				name := fmt.Sprintf("Query/query=%s/range=%s/mode=%s/backend=go", q.Name, q.Range, mode)
				if !want(name) {
					continue
				}
				r := measure(*benchtime, nil, func() map[string]float64 {
					series, samples := runQuery(db, q, mode)
					if series != q.Series {
						panic(fmt.Sprintf("%s: %d series, want %d", name, series, q.Series))
					}
					m := map[string]float64{"series/op": float64(series)}
					if mode == "samples" {
						if samples != q.Samples {
							panic(fmt.Sprintf("%s: %d samples, want %d", name, samples, q.Samples))
						}
						m["samples/op"] = float64(samples)
					}
					return m
				})
				r.print(name)
			}
		}
		if *cpuProfile != "" {
			pprof.StopCPUProfile()
		}
		if name := "LabelNames/backend=go"; want(name) {
			r := measure(*benchtime, nil, func() map[string]float64 {
				q, err := db.Querier(math.MinInt64, math.MaxInt64-1)
				must(err)
				names, _, err := q.LabelNames(context.Background(), nil)
				must(err)
				must(q.Close())
				return map[string]float64{"names/op": float64(len(names))}
			})
			r.print(name)
		}
		if name := "LabelValues/name=instance/backend=go"; want(name) {
			r := measure(*benchtime, nil, func() map[string]float64 {
				q, err := db.Querier(math.MinInt64, math.MaxInt64-1)
				must(err)
				values, _, err := q.LabelValues(context.Background(), "instance", nil)
				must(err)
				must(q.Close())
				return map[string]float64{"values/op": float64(len(values))}
			})
			r.print(name)
		}
		must(db.Close())
		must(os.RemoveAll(dir))
	}
}
