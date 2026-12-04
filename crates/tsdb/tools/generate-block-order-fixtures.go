// Export Go block ordering and its observable duplicate sample choices.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"cmp"
	"context"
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

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func write(path string, v any) {
	b, err := json.Marshal(v)
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0644))
}
func patterns(n int) [][]int64 {
	result := make([][]int64, 10)
	for k := range result {
		result[k] = make([]int64, n)
	}
	random := uint64(n + 1)
	for i := 0; i < n; i++ {
		result[0][i] = 0
		result[1][i] = int64(i / 3)
		result[2][i] = int64((n - i) / 3)
		result[3][i] = int64(i * 7 % 5)
		random ^= random << 13
		random ^= random >> 7
		random ^= random << 17
		result[4][i] = int64(random % 13)
		result[5][i] = int64(min(i, n-i))
		result[6][i] = int64(i % 2)
		result[7][i] = int64(i)
		result[8][i] = int64(n - i)
		result[9][i] = int64(i / 2)
	}
	if n > 5 {
		result[9][1], result[9][n-2] = result[9][n-2], result[9][1]
	}
	return result
}

type orderCase struct {
	Pattern int     `json:"pattern"`
	Minima  []int64 `json:"minima"`
	Order   []int   `json:"order"`
}
type series struct {
	Name   string      `json:"name"`
	Points [][3]int64  `json:"points"`
	Seek   []*[3]int64 `json:"seek"`
}
type query struct {
	Range     [2]int64  `json:"range"`
	Selection *[2]int64 `json:"selection"`
	Matcher   string    `json:"matcher"`
	Targets   []int64   `json:"targets"`
	Series    []series  `json:"series"`
}
type databaseCase struct {
	Maxima     []int64 `json:"maxima"`
	MaxPattern int     `json:"max_pattern"`
	Pattern    int     `json:"pattern"`
	Minima     []int64 `json:"minima"`
	Order      []int   `json:"order"`
	Queries    []query `json:"queries"`
}

func main() {
	if len(os.Args) != 2 {
		panic("usage: generator OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" || runtime.Version() != "go1.26.10" {
		panic("unexpected Go/Prometheus version")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	must(os.Mkdir(filepath.Join(root, "blocks"), 0755))
	sorts := []orderCase{}
	lengths := []int{0, 1, 2, 3, 7, 8, 11, 12, 13, 14, 16, 24, 32, 49, 50, 51, 64, 99, 100, 127, 128, 255, 256, 511, 512, 1023, 1024, 4096, 16384}
	for _, n := range lengths {
		for pattern, minima := range patterns(n) {
			order := make([]int, n)
			for i := range order {
				order[i] = i
			}
			slices.SortFunc(order, func(a, b int) int { return cmp.Compare(minima[a], minima[b]) })
			sorts = append(sorts, orderCase{pattern, minima, order})
		}
	}
	write(filepath.Join(root, "sort.json"), sorts)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for id := 1; id <= 64; id++ {
		dir := filepath.Join(root, "blocks", fmt.Sprintf("%026d", id))
		must(os.Mkdir(dir, 0755))
		iw, err := index.NewWriter(context.Background(), filepath.Join(dir, "index"))
		must(err)
		cw, err := chunks.NewWriter(filepath.Join(dir, "chunks"))
		must(err)
		for _, s := range []string{"__name__", "a", "b", "c"} {
			must(iw.AddSymbol(s))
		}
		total := 0
		for n, name := range []string{"a", "b", "c"} {
			if n > 0 && id%(n+2) == 0 {
				continue
			}
			c := chunkenc.NewXOR2Chunk()
			app, err := c.Appender()
			must(err)
			for _, t := range []int64{100, 110, 120} {
				app.Append(-int64(id), t, float64(id*1000+n*100)+float64(t))
			}
			metas := []chunks.Meta{{MinTime: 100, MaxTime: 120, Chunk: c}}
			must(cw.WriteChunks(metas...))
			must(iw.AddSeries(storage.SeriesRef(n), labels.FromStrings("__name__", name), metas...))
			total++
		}
		must(iw.Close())
		must(cw.Close())
		write(filepath.Join(dir, "meta.json"), map[string]any{"version": 1, "ulid": fmt.Sprintf("%026d", id), "minTime": -100, "maxTime": 121, "stats": map[string]int{"numSeries": total, "numChunks": total, "numSamples": total * 3}})
	}
	cases := []databaseCase{}
	for _, n := range []int{1, 2, 12, 13, 16, 32, 64} {
		for pattern, keys := range patterns(n) {
			for maxPattern := 0; maxPattern < 3; maxPattern++ {
				maxima := make([]int64, n)
				for i := range maxima {
					maxima[i] = 121
					if maxPattern == 1 {
						maxima[i] += int64(i * 7 % 5)
					}
					if maxPattern == 2 {
						maxima[i] += patterns(n)[4][i]
					}
				}
				minima := make([]int64, n)
				for i, k := range keys {
					minima[i] = k - 100
				}
				temp, err := os.MkdirTemp("", "block-order-go-")
				must(err)
				for i, mint := range minima {
					name := fmt.Sprintf("%026d", i+1)
					dir := filepath.Join(temp, name)
					must(os.MkdirAll(filepath.Join(dir, "chunks"), 0755))
					for _, f := range []string{"index", "chunks/000001", "meta.json"} {
						b, err := os.ReadFile(filepath.Join(root, "blocks", name, f))
						must(err)
						if f == "meta.json" {
							var meta map[string]any
							must(json.Unmarshal(b, &meta))
							meta["minTime"] = mint
							meta["maxTime"] = maxima[i]
							b, err = json.Marshal(meta)
							must(err)
						}
						must(os.WriteFile(filepath.Join(dir, f), b, 0644))
					}
				}
				opts := tsdb.DefaultOptions()
				opts.NoLockfile = true
				opts.WALSegmentSize = 32768
				db, err := tsdb.Open(temp, logger, nil, opts, nil)
				must(err)
				db.DisableCompactions()
				c := databaseCase{MaxPattern: maxPattern, Maxima: maxima, Pattern: pattern, Minima: minima, Order: []int{}, Queries: []query{}}
				for _, b := range db.Blocks() {
					id, err := strconv.Atoi(b.Meta().ULID.String())
					must(err)
					c.Order = append(c.Order, id-1)
				}
				for _, bounds := range [][2]int64{{-200, 200}, {105, 121}, {-100, -97}, {-90, -80}} {
					for _, selection := range []*[2]int64{nil, {-200, 200}} {
						for _, matcher := range []string{".*", "b", "a|c"} {
							q := query{Range: bounds, Selection: selection, Matcher: matcher, Targets: []int64{math.MinInt64, 105, 105, 100, 120, math.MaxInt64}, Series: []series{}}
							reader, err := db.Querier(bounds[0], bounds[1]-1)
							must(err)
							hints := &storage.SelectHints{Start: bounds[0], End: bounds[1] - 1}
							if selection != nil {
								hints.Start = selection[0]
								hints.End = selection[1] - 1
							}
							set := reader.Select(context.Background(), true, hints, labels.MustNewMatcher(labels.MatchRegexp, "__name__", matcher))
							point := func(it chunkenc.Iterator) [3]int64 { t, v := it.At(); return [3]int64{t, it.AtST(), int64(v)} }
							for set.Next() {
								s := series{Name: set.At().Labels().Get("__name__"), Points: [][3]int64{}, Seek: []*[3]int64{}}
								it := set.At().Iterator(nil)
								for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
									s.Points = append(s.Points, point(it))
								}
								must(it.Err())
								it = set.At().Iterator(nil)
								for _, target := range q.Targets {
									typ := it.Next()
									if typ != chunkenc.ValNone {
										typ = it.Seek(target)
									}
									if typ == chunkenc.ValNone {
										s.Seek = append(s.Seek, nil)
									} else {
										p := point(it)
										s.Seek = append(s.Seek, &p)
									}
									must(it.Err())
								}
								q.Series = append(q.Series, s)
							}
							must(set.Err())
							must(reader.Close())
							c.Queries = append(c.Queries, q)
						}
					}
				}
				must(db.Close())
				must(os.RemoveAll(temp))
				cases = append(cases, c)
			}
		}
	}
	write(filepath.Join(root, "expected.json"), cases)
}
