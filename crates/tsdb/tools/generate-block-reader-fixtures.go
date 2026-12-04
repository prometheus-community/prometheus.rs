// generate-block-reader-fixtures records the public Go block reader's metadata and deletions.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func writeJSON(path string, v any) {
	b, err := json.MarshalIndent(v, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0644))
}
func copyFile(from, to string) {
	b, err := os.ReadFile(from)
	must(err)
	must(os.WriteFile(to, b, 0644))
}

type stone struct {
	Ref       storage.SeriesRef    `json:"reference"`
	Intervals tombstones.Intervals `json:"intervals"`
}
type orderedStones []stone

func (s orderedStones) Get(ref storage.SeriesRef) (tombstones.Intervals, error) {
	for _, v := range s {
		if v.Ref == ref {
			return v.Intervals, nil
		}
	}
	return nil, nil
}
func (s orderedStones) Iter(f func(storage.SeriesRef, tombstones.Intervals) error) error {
	for _, v := range s {
		if err := f(v.Ref, v.Intervals); err != nil {
			return err
		}
	}
	return nil
}
func (s orderedStones) Total() uint64 {
	var n uint64
	for _, v := range s {
		n += uint64(len(v.Intervals))
	}
	return n
}
func (orderedStones) Close() error { return nil }

type series struct {
	Name   string     `json:"name"`
	Points [][]string `json:"points"`
}
type result struct {
	Name      string         `json:"name"`
	Meta      tsdb.BlockMeta `json:"meta"`
	Size      int64          `json:"size"`
	IndexSize int64          `json:"index_size"`
	Total     uint64         `json:"total"`
	Stones    []stone        `json:"stones"`
	Flags     []bool         `json:"flags"`
	Series    []series       `json:"series"`
}

func bits(v float64) string { return fmt.Sprintf("%016x", math.Float64bits(v)) }
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator EXISTING_ENCODINGS_FIXTURE OUTPUT_DIRECTORY")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if string(head) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f\n" {
		panic("unexpected Prometheus commit")
	}
	input, root := os.Args[1], os.Args[2]
	must(os.Mkdir(root, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	var results []result
	for _, name := range []string{"rich", "omitted", "null", "empty", "absent", "renamed"} {
		dir := filepath.Join(root, name)
		must(os.Mkdir(dir, 0755))
		must(os.Mkdir(filepath.Join(dir, "chunks"), 0755))
		copyFile(filepath.Join(input, "index"), filepath.Join(dir, "index"))
		files, err := os.ReadDir(filepath.Join(input, "chunks"))
		must(err)
		renamed := []string{"0", "000000000000000001", "02", "1", "10", "100", "11", "18446744073709551615", "2", "20", "3"}
		if len(files) != len(renamed) {
			panic("expected eleven encoding fixture segments")
		}
		for i, f := range files {
			target := f.Name()
			if name == "renamed" {
				target = renamed[i]
			}
			copyFile(filepath.Join(input, "chunks", f.Name()), filepath.Join(dir, "chunks", target))
		}
		must(os.WriteFile(filepath.Join(dir, "ignored"), make([]byte, 273), 0644))
		for _, n := range []string{"+1", "-1", "18446744073709551616", "000001.tmp", "unused"} {
			must(os.WriteFile(filepath.Join(dir, "chunks", n), []byte("ignored"), 0644))
		}
		must(os.Mkdir(filepath.Join(dir, "chunks", "temporary"), 0755))
		meta := map[string]any{"ulid": "00000000000000000000000001", "version": 1, "minTime": int64(math.MinInt64), "maxTime": int64(math.MaxInt64)}
		if name == "rich" || name == "renamed" {
			meta["stats"] = map[string]uint64{"numSamples": math.MaxUint64, "numFloatSamples": 12, "numHistogramSamples": 34, "numSeries": 13, "numChunks": 24, "numTombstones": 999}
			meta["compaction"] = map[string]any{"level": int64(1 << 40), "sources": []string{"00000000000000000000000003", "00000000000000000000000002"}, "parents": []map[string]any{{"ulid": "00000000000000000000000004", "minTime": int64(math.MinInt64), "maxTime": int64(math.MaxInt64)}}, "deletable": true, "failed": true, "hints": []string{"unknown", "from-selected-series", "from-out-of-order", "from-stale-series", "unknown"}}
			meta["extension"] = map[string]any{"labels": map[string]string{"tenant": "test"}}
		} else if name == "null" {
			meta["stats"] = nil
			meta["compaction"] = map[string]any{"sources": nil, "parents": nil, "hints": nil}
		} else if name == "empty" {
			meta["stats"] = map[string]any{}
			meta["compaction"] = nil
		}
		writeJSON(filepath.Join(dir, "meta.json"), meta)
		ir, err := index.NewFileReader(filepath.Join(dir, "index"), index.DecodePostingsRaw)
		must(err)
		key, value := index.AllPostingsKey()
		post, err := ir.Postings(context.Background(), key, value)
		must(err)
		if !post.Next() {
			panic("empty index")
		}
		first := post.At()
		must(post.Err())
		indexSize := ir.Size()
		must(ir.Close())
		stones := orderedStones{
			{first, tombstones.Intervals{{Mint: 10, Maxt: 20}, {Mint: -10, Maxt: -5}, {Mint: 21, Maxt: 22}}},
			{storage.SeriesRef(math.MaxUint64), tombstones.Intervals{{Mint: math.MinInt64, Maxt: math.MinInt64}, {Mint: math.MinInt64 + 1, Maxt: -100}, {Mint: math.MaxInt64, Maxt: math.MaxInt64}}},
			{first, tombstones.Intervals{{Mint: 15, Maxt: 25}, {Mint: 10, Maxt: 20}, {Mint: 100, Maxt: 100}}},
			{0, tombstones.Intervals{{Mint: -1, Maxt: 1}}},
		}
		if name != "absent" {
			if name == "empty" {
				stones = nil
			}
			_, err = tombstones.WriteFile(logger, dir, stones)
			must(err)
		}
		b, err := tsdb.OpenBlock(logger, dir, nil, nil)
		must(err)
		r := result{Name: name, Meta: b.Meta(), Size: b.Size(), IndexSize: indexSize}
		r.Flags = []bool{r.Meta.Compaction.FromOutOfOrder(), r.Meta.Compaction.FromStaleSeries(), r.Meta.Compaction.FromSelectedSeries()}
		tr, err := b.Tombstones()
		must(err)
		r.Total = tr.Total()
		must(tr.Iter(func(ref storage.SeriesRef, iv tombstones.Intervals) error {
			got, err := tr.Get(ref)
			must(err)
			r.Stones = append(r.Stones, stone{ref, got})
			return nil
		}))
		must(tr.Close())
		slices.SortFunc(r.Stones, func(a, b stone) int {
			if a.Ref < b.Ref {
				return -1
			}
			if a.Ref > b.Ref {
				return 1
			}
			return 0
		})
		q, err := tsdb.NewBlockQuerier(b, math.MinInt64, math.MaxInt64-1)
		must(err)
		matcher := labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".+")
		set := q.Select(context.Background(), true, nil, matcher)
		for set.Next() {
			s := set.At()
			out := series{Name: s.Labels().Get("__name__")}
			it := s.Iterator(nil)
			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				p := []string{fmt.Sprint(it.AtT()), fmt.Sprint(it.AtST()), fmt.Sprint(int(typ))}
				switch typ {
				case chunkenc.ValFloat:
					_, v := it.At()
					p = append(p, bits(v))
				case chunkenc.ValHistogram:
					_, h := it.AtHistogram(nil)
					p = append(p, fmt.Sprint(h.Count), bits(h.Sum), fmt.Sprint(h.Schema))
				case chunkenc.ValFloatHistogram:
					_, h := it.AtFloatHistogram(nil)
					p = append(p, bits(h.Count), bits(h.Sum), fmt.Sprint(h.Schema))
				}
				out.Points = append(out.Points, p)
			}
			must(it.Err())
			r.Series = append(r.Series, out)
		}
		must(set.Err())
		must(q.Close())
		must(b.Close())
		results = append(results, r)
	}
	writeJSON(filepath.Join(root, "expected.json"), results)
}
