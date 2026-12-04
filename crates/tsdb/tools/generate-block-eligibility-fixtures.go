// Export default Go DB block eligibility, recovery and query results.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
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
	"regexp"
	"runtime"
	"sort"
	"strconv"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func write(path string, value any) {
	b, err := json.Marshal(value)
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0644))
}
func copyFile(src, dst string) {
	b, err := os.ReadFile(src)
	must(err)
	must(os.MkdirAll(filepath.Dir(dst), 0755))
	must(os.WriteFile(dst, b, 0644))
}

type block struct {
	Min       int64  `json:"min"`
	Max       int64  `json:"max"`
	Parents   []int  `json:"parents"`
	Sources   []int  `json:"sources"`
	Deletable bool   `json:"deletable"`
	Failed    bool   `json:"failed"`
	Damage    string `json:"damage"`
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
type testCase struct {
	Name    string  `json:"name"`
	Blocks  []block `json:"blocks"`
	Head    bool    `json:"head"`
	Errors  []int   `json:"errors"`
	Order   []int   `json:"order"`
	Queries []query `json:"queries"`
}

func base(name string, n int) testCase {
	c := testCase{Name: name, Blocks: make([]block, n), Errors: []int{}, Order: []int{}, Queries: []query{}}
	for i := range c.Blocks {
		c.Blocks[i] = block{Min: -100, Max: 121, Parents: []int{}, Sources: []int{}}
	}
	return c
}
func cases() []testCase {
	out := []testCase{}
	for _, n := range []int{2, 12, 13, 16, 32} {
		for pattern := 0; pattern < 4; pattern++ {
			for deletion := 0; deletion < 5; deletion++ {
				c := base(fmt.Sprintf("layout-%d-%d-%d", n, pattern, deletion), n)
				for i := range c.Blocks {
					b := &c.Blocks[i]
					if pattern == 1 {
						b.Min += int64((n - i) / 3)
					}
					if pattern == 2 {
						b.Max += int64(i * 7 % 5)
					}
					if pattern == 3 {
						b.Min += int64(i * 7 % 5)
						b.Max += int64((n - i) / 3)
					}
					switch deletion {
					case 1:
						b.Deletable = i%3 == 0
					case 2:
						if i%3 == 1 {
							b.Parents = []int{i}
						}
					case 3:
						if i > 0 {
							b.Parents = []int{i}
						}
					case 4:
						b.Deletable = true
					}
				}
				out = append(out, c)
			}
		}
	}
	for _, name := range []string{"parent", "sources-only", "failed-parent", "deletable-child", "self-parent", "cycle", "missing-parent", "chain", "corrupt-parent", "corrupt-child", "corrupt-both", "corrupt-deletable", "corrupt-deletable-child", "corrupt-self", "missing-index-parent", "bad-meta-parent", "bad-meta-child", "missing-meta-child", "version-child", "missing-meta-only", "bad-meta-only", "version-only", "two-corrupt", "unrelated-corrupt", "duplicate-parents", "legacy-index", "unsupported-version", "unsupported-version-child", "legacy-missing-index", "legacy-missing-parent-index"} {
		c := base(name, 3)
		c.Blocks[1].Parents = []int{1}
		switch name {
		case "sources-only":
			c.Blocks[1].Parents = []int{}
			c.Blocks[1].Sources = []int{1}
		case "failed-parent":
			c.Blocks[1].Failed = true
		case "deletable-child":
			c.Blocks[1].Deletable = true
		case "self-parent":
			c.Blocks[0].Parents = []int{1}
			c.Blocks[1].Parents = []int{}
		case "cycle":
			c.Blocks[0].Parents = []int{2}
		case "missing-parent":
			c.Blocks[1].Parents = []int{99}
		case "chain":
			c.Blocks[2].Parents = []int{2}
		case "corrupt-parent":
			c.Blocks[0].Damage = "index"
		case "corrupt-child":
			c.Blocks[1].Damage = "index"
		case "corrupt-both":
			c.Blocks[0].Damage = "index"
			c.Blocks[1].Damage = "index"
		case "corrupt-deletable":
			c.Blocks[0].Damage = "index"
			c.Blocks[0].Deletable = true
			c.Blocks[1].Parents = []int{}
		case "corrupt-deletable-child":
			c.Blocks[0].Damage = "index"
			c.Blocks[1].Deletable = true
		case "corrupt-self":
			c.Blocks[0].Damage = "index"
			c.Blocks[0].Parents = []int{1}
			c.Blocks[1].Parents = []int{}
		case "missing-index-parent":
			c.Blocks[0].Damage = "missing-index"
		case "bad-meta-parent":
			c.Blocks[0].Damage = "meta"
		case "bad-meta-child":
			c.Blocks[1].Damage = "meta"
		case "missing-meta-child":
			c.Blocks[1].Damage = "missing-meta"
		case "version-child":
			c.Blocks[1].Damage = "version"
		case "missing-meta-only":
			c.Blocks = c.Blocks[:1]
			c.Blocks[0].Damage = "missing-meta"
		case "bad-meta-only":
			c.Blocks = c.Blocks[:1]
			c.Blocks[0].Damage = "meta"
		case "version-only":
			c.Blocks = c.Blocks[:1]
			c.Blocks[0].Damage = "version"
		case "two-corrupt":
			c.Blocks[0].Damage = "index"
			c.Blocks[2].Damage = "index"
			c.Blocks[1].Parents = []int{}
		case "unrelated-corrupt":
			c.Blocks[0].Damage = "index"
			c.Blocks[2].Damage = "index"
		case "legacy-missing-index":
			c.Blocks[1].Damage = "legacy-missing-index"
		case "legacy-missing-parent-index":
			c.Blocks[0].Damage = "legacy-missing-index"
		case "legacy-index":
			c.Blocks[1].Damage = "legacy-index"
		case "unsupported-version":
			c.Blocks = c.Blocks[:1]
			c.Blocks[0].Damage = "unsupported-version"
		case "unsupported-version-child":
			c.Blocks[1].Damage = "unsupported-version"
		case "duplicate-parents":
			c.Blocks[1].Parents = []int{1, 1, 99}
		}
		out = append(out, c)
	}
	for _, damage := range []string{"chunk-magic", "chunk-version", "chunk-short", "missing-chunks", "tombstone"} {
		for _, id := range []int{0, 1} {
			c := base(fmt.Sprintf("%s-block-%d", damage, id+1), 3)
			c.Blocks[1].Parents = []int{1}
			c.Blocks[id].Damage = damage
			out = append(out, c)
		}
	}
	padding := base("segment-padding", 2)
	padding.Blocks[0].Damage = "chunk-padding"
	out = append(out, padding)
	for _, name := range []string{"head-parent", "head-deletable", "head-sources", "head-corrupt-parent", "head-meta-parent", "head-deletable-child"} {
		c := base(name, 2)
		c.Head = true
		c.Blocks[0].Max = 1000
		c.Blocks[1].Parents = []int{1}
		switch name {
		case "head-deletable":
			c.Blocks[1].Parents = []int{}
			c.Blocks[0].Deletable = true
		case "head-sources":
			c.Blocks[1].Parents = []int{}
			c.Blocks[1].Sources = []int{1}
		case "head-corrupt-parent":
			c.Blocks[0].Damage = "index"
		case "head-meta-parent":
			c.Blocks[0].Damage = "meta"
		case "head-deletable-child":
			c.Blocks[1].Deletable = true
		}
		out = append(out, c)
	}
	return out
}
func build(root, templates, wal string, c testCase) {
	for i, b := range c.Blocks {
		name := fmt.Sprintf("%026d", i+1)
		dir := filepath.Join(root, name)
		for _, f := range []string{"index", "chunks/000001", "meta.json"} {
			copyFile(filepath.Join(templates, name, f), filepath.Join(dir, f))
		}
		raw, err := os.ReadFile(filepath.Join(dir, "meta.json"))
		must(err)
		var meta map[string]any
		must(json.Unmarshal(raw, &meta))
		meta["minTime"] = b.Min
		meta["maxTime"] = b.Max
		parents := []map[string]any{}
		for _, id := range b.Parents {
			parents = append(parents, map[string]any{"ulid": fmt.Sprintf("%026d", id), "minTime": -100, "maxTime": 121})
		}
		sources := []string{}
		for _, id := range b.Sources {
			sources = append(sources, fmt.Sprintf("%026d", id))
		}
		meta["compaction"] = map[string]any{"parents": parents, "sources": sources, "deletable": b.Deletable, "failed": b.Failed, "level": 2}
		if b.Damage == "version" || strings.HasPrefix(b.Damage, "legacy-") {
			meta["version"] = 2
		}
		if b.Damage == "unsupported-version" {
			meta["version"] = 3
		}
		write(filepath.Join(dir, "meta.json"), meta)
		switch b.Damage {
		case "chunk-magic", "chunk-version", "chunk-short", "chunk-padding":
			file := filepath.Join(dir, "chunks", "000001")
			data, err := os.ReadFile(file)
			must(err)
			switch b.Damage {
			case "chunk-magic":
				data[0] ^= 1
			case "chunk-version":
				data[4] = 2
			case "chunk-short":
				data = data[:7]
			case "chunk-padding":
				data[5] = 17
				data[6] = 42
				data[7] = 255
			}
			must(os.WriteFile(file, data, 0644))
		case "missing-chunks":
			must(os.RemoveAll(filepath.Join(dir, "chunks")))
		case "tombstone":
			must(os.WriteFile(filepath.Join(dir, "tombstones"), []byte("broken"), 0644))
		case "legacy-index":
			index, err := os.ReadFile(filepath.Join(dir, "index"))
			must(err)
			index[4] = 1
			must(os.WriteFile(filepath.Join(dir, "index"), index, 0644))
		case "index":
			must(os.WriteFile(filepath.Join(dir, "index"), []byte("broken"), 0644))
		case "missing-index", "legacy-missing-index":
			must(os.Remove(filepath.Join(dir, "index")))
		case "meta":
			must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte("{"), 0644))
		case "missing-meta":
			must(os.Remove(filepath.Join(dir, "meta.json")))
		}
	}
	if c.Head {
		copyFile(wal, filepath.Join(root, "wal", "00000000"))
	}
}
func queryDB(db *tsdb.DB) []query {
	result := []query{}
	for _, bounds := range [][2]int64{{-200, 1001}, {105, 121}, {121, 201}, {-100, -97}} {
		for _, selection := range []*[2]int64{nil, {-200, 1001}} {
			for _, matcher := range []string{".*", "b", "a|c"} {
				q := query{Range: bounds, Selection: selection, Matcher: matcher, Targets: []int64{math.MinInt64, 105, 105, 100, 125, math.MaxInt64}, Series: []series{}}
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
				result = append(result, q)
			}
		}
	}
	return result
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator OUTPUT_DIRECTORY BLOCK_ORDER_TEMPLATES")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" || runtime.Version() != "go1.26.10" {
		panic("unexpected Go/Prometheus version")
	}
	root := os.Args[1]
	must(os.Mkdir(root, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	wal, err := wlog.NewSize(logger, nil, filepath.Join(root, "wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{}
	must(wal.Log(enc.Series([]record.RefSeries{{Ref: 99999, Labels: labels.FromStrings("__name__", "tail")}}, nil)))
	must(wal.Log(enc.Samples([]record.RefSample{{Ref: 99999, T: 125, V: 125}, {Ref: 99999, T: 150, V: 150}, {Ref: 99999, T: 200, V: 200}}, nil)))
	must(wal.Close())
	result := cases()
	errorID := regexp.MustCompile(`corrupted block ([0-9]{26}):`)
	for i := range result {
		c := &result[i]
		temp, err := os.MkdirTemp("", "block-eligibility-go-")
		must(err)
		build(temp, os.Args[2], filepath.Join(root, "wal", "00000000"), *c)
		opts := tsdb.DefaultOptions()
		opts.NoLockfile = true
		opts.WALSegmentSize = 32768
		db, err := tsdb.Open(temp, logger, nil, opts, nil)
		if err != nil {
			for _, match := range errorID.FindAllStringSubmatch(err.Error(), -1) {
				id, e := strconv.Atoi(match[1])
				must(e)
				c.Errors = append(c.Errors, id)
			}
			if len(c.Errors) == 0 && strings.Contains(err.Error(), "open broken index for block dir:") {
				matches := regexp.MustCompile(`/([0-9]{26})`).FindStringSubmatch(err.Error())
				if len(matches) == 2 {
					id, e := strconv.Atoi(matches[1])
					must(e)
					c.Errors = append(c.Errors, id)
				}
			}
			if len(c.Errors) == 0 {
				panic(fmt.Sprintf("%s: %v", c.Name, err))
			}
			sort.Ints(c.Errors)
		} else {
			db.DisableCompactions()
			for _, b := range db.Blocks() {
				id, e := strconv.Atoi(b.Meta().ULID.String())
				must(e)
				c.Order = append(c.Order, id)
			}
			c.Queries = queryDB(db)
			must(db.Close())
		}
		must(os.RemoveAll(temp))
	}
	write(filepath.Join(root, "expected.json"), result)
}
