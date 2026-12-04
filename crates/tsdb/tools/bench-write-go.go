// bench-write-go runs benches/append.rs workloads against Go tsdb.Open.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f:
// go run /path/to/prometheus.rs/crates/tsdb/tools/bench-write-go.go [series]
// Output uses the Go benchmark format, comparable with benchstat.
package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

type head struct {
	db     *tsdb.DB
	labels []labels.Labels
	refs   []storage.SeriesRef
	scrape int64
}

func newHead(b *testing.B, series int) *head {
	db, err := tsdb.Open(b.TempDir(), nil, nil, tsdb.DefaultOptions(), nil)
	if err != nil {
		b.Fatal(err)
	}
	db.DisableCompactions()
	h := &head{db: db, labels: make([]labels.Labels, series), refs: make([]storage.SeriesRef, series)}
	for i := range h.labels {
		h.labels[i] = labels.FromStrings("__name__", "metric", "instance", "host-"+strconv.Itoa(i), "job", "bench")
	}
	h.run(b)
	return h
}

func (h *head) run(b *testing.B) {
	t := 1_700_000_000_000 + h.scrape*15_000
	app := h.db.Appender(context.Background())
	var err error
	for i, l := range h.labels {
		if h.refs[i], err = app.Append(h.refs[i], l, t, math.Sin(float64(h.scrape))); err != nil {
			b.Fatal(err)
		}
	}
	if err := app.Commit(); err != nil {
		b.Fatal(err)
	}
	h.scrape++
}

func querier(b *testing.B, db *tsdb.DB) {
	q, err := db.Querier(math.MinInt64, math.MaxInt64)
	if err != nil {
		b.Fatal(err)
	}
	q.Close()
}

// read selects every series and reads its samples of the last minute, five
// per series, as ScrapeAndRead in benches/append.rs.
func read(b *testing.B, h *head) int {
	t := 1_700_000_000_000 + (h.scrape-1)*15_000
	q, err := h.db.Querier(t-60_000, t)
	if err != nil {
		b.Fatal(err)
	}
	defer q.Close()
	ss := q.Select(context.Background(), false, nil, labels.MustNewMatcher(labels.MatchEqual, "job", "bench"))
	n := 0
	var it chunkenc.Iterator
	for ss.Next() {
		it = ss.At().Iterator(it)
		for it.Next() != chunkenc.ValNone {
			n++
		}
	}
	if err := ss.Err(); err != nil {
		b.Fatal(err)
	}
	return n
}

func main() {
	series := 10000
	if len(os.Args) > 1 {
		series, _ = strconv.Atoi(os.Args[1])
	}
	cases := []struct {
		name string
		fn   func(*testing.B)
	}{
		{"Scrape", func(b *testing.B) {
			h := newHead(b, series)
			defer h.db.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h.run(b)
			}
			b.ReportMetric(float64(series), "samples/op")
		}},
		{"ScrapeAndView", func(b *testing.B) {
			h := newHead(b, series)
			defer h.db.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h.run(b)
				querier(b, h.db)
			}
			b.ReportMetric(float64(series), "samples/op")
		}},
		{"ScrapeAndRead", func(b *testing.B) {
			h := newHead(b, series)
			defer h.db.Close()
			for range 5 {
				h.run(b)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				h.run(b)
				if n := read(b, h); n != 5*series {
					b.Fatalf("read %d samples", n)
				}
			}
			b.ReportMetric(float64(series), "samples/op")
		}},
		{"View/changed=none", func(b *testing.B) {
			h := newHead(b, series)
			defer h.db.Close()
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				querier(b, h.db)
			}
		}},
	}
	// Compact fills a head with just over three hours at 15s per sample,
	// then times one DB.Compact and a reopen, as benches/compaction.rs does.
	{
		dir, err := os.MkdirTemp("", "go-compact")
		if err != nil {
			panic(err)
		}
		defer os.RemoveAll(dir)
		opts := tsdb.DefaultOptions()
		db, err := tsdb.Open(dir, nil, nil, opts, nil)
		if err != nil {
			panic(err)
		}
		db.DisableCompactions()
		lbls := make([]labels.Labels, series)
		for i := range lbls {
			lbls[i] = labels.FromStrings("__name__", "metric", "instance", "host-"+strconv.Itoa(i), "job", "bench")
		}
		refs := make([]storage.SeriesRef, series)
		for s := int64(0); s < (3*3600+300)/15; s++ {
			app := db.Appender(context.Background())
			for i := range lbls {
				refs[i], err = app.Append(refs[i], lbls[i], 1_700_000_000_000+s*15_000, math.Sin(float64(s)))
				if err != nil {
					panic(err)
				}
			}
			if err := app.Commit(); err != nil {
				panic(err)
			}
		}
		start := time.Now()
		if err := db.Compact(context.Background()); err != nil {
			panic(err)
		}
		compact := time.Since(start)
		blocks := len(db.Blocks())
		if err := db.Close(); err != nil {
			panic(err)
		}
		start = time.Now()
		db, err = tsdb.Open(dir, nil, nil, opts, nil)
		if err != nil {
			panic(err)
		}
		reopen := time.Since(start)
		db.Close()
		fmt.Printf("go series %d: compact %v blocks %d reopen %v\n", series, compact, blocks, reopen)
	}
	for _, c := range cases {
		result := testing.Benchmark(c.fn)
		fmt.Printf("Benchmark%s/series=%d\t%s\t%s\n", c.name, series, result.String(), result.MemString())
	}
}
