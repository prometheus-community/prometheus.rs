// Export real Go DB discovery with noncanonical directory and metadata identities.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"bytes"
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
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}

type spec struct {
	Dir      string `json:"dir"`
	Meta     string `json:"meta"`
	Damage   string `json:"damage"`
	Template int    `json:"template"`
}
type series struct {
	Labels [][2]string `json:"labels"`
	Points [][3]string `json:"points"`
}
type query struct {
	Range  [2]int64 `json:"range"`
	Series []series `json:"series"`
}
type testCase struct {
	Head      bool     `json:"head"`
	Name      string   `json:"name"`
	Blocks    []spec   `json:"blocks"`
	Error     bool     `json:"error"`
	Corrupted []string `json:"corrupted"`
	Order     []string `json:"order"`
	IDs       []string `json:"ids"`
	Queries   []query  `json:"queries"`
}

func id(n int) string { return fmt.Sprintf("%026d", n) }
func meta(uid string, extra string) string {
	return fmt.Sprintf(`{"version":1,"ulid":%q,"minTime":0,"maxTime":150%s}`, uid, extra)
}
func main() {
	if len(os.Args) != 3 || runtime.Version() != "go1.26.10" {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL; requires Go 1.26.10")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	cases := []testCase{}
	upper := "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	lower := strings.ToLower(upper)
	for _, d := range []string{upper, lower, "01aRZ3NDEKTSv4RRFFQ69G5FaV", "0000000000000000000000000I", "80000000000000000000000000", "000000000000000000000000é"} {
		for _, m := range []string{upper, lower, id(1), "0000000000000000000000000I", "80000000000000000000000000"} {
			cases = append(cases, testCase{Name: "identity", Blocks: []spec{{d, meta(m, ""), "", 1}}})
		}
	}
	for _, raw := range []string{`{"version":1,"minTime":0,"maxTime":150}`, `{"version":1,"ulid":null,"minTime":0,"maxTime":150}`, `{"version":1,"minTime":150,"maxTime":0}`, `{"version":1,"minTime":150,"maxTime":150}`, `{"VERSION":1,"ULID":"00000000000000000000000001","MinTime":0,"MaxTime":150}`, `{"version":1,"version":null,"minTime":0,"maxTime":150}`, `{"version":1,"stats":3}`, `{"version":-1}`, `{"version":256}`, `{"version":1,"compaction":{"hints":["\ud800"]}}`} {
		cases = append(cases, testCase{Name: "metadata", Blocks: []spec{{upper, raw, "", 1}}})
	}
	for _, n := range []int{2, 12, 13, 16, 32} {
		for mode := 0; mode < 6; mode++ {
			c := testCase{Name: fmt.Sprintf("layout-%d-%d", n, mode)}
			for i := 0; i < n; i++ {
				uid := id(n - i)
				extra := ""
				if mode > 0 {
					uid = id(i%3 + 1)
				}
				if mode == 2 && i == n-1 {
					extra = `,"compaction":{"deletable":true}`
				}
				if mode == 3 && i == n-1 {
					extra = `,"compaction":{"parents":[{"ulid":"00000000000000000000000001"}]}`
				}
				if mode == 4 {
					extra = fmt.Sprintf(`,"maxTime":%d,"minTime":%d`, 140+i%5, i%3)
				}
				if mode == 5 && i == 0 {
					uid = lower
				}
				if mode == 5 && i == n-1 {
					extra = fmt.Sprintf(`,"compaction":{"parents":[{"ulid":%q}]}`, lower)
				}
				c.Blocks = append(c.Blocks, spec{id(i + 1), meta(uid, extra), "", i + 1})
			}
			cases = append(cases, c)
		}
	}
	cases = append(cases, testCase{Name: "same-directory-identity", Blocks: []spec{{upper, meta(upper, ""), "", 1}, {lower, meta(lower, ""), "", 2}}})
	for _, extra := range []string{
		``,
		`,"compaction":{"hints":["from-out-of-order"]}`,
		`,"compaction":{"hints":["from-stale-series"]},"compaction":null`,
		`,"COMPACTION":{"HINTS":["from-selected-series"]}`,
		`,"compaction":{"hints":["from-out-of-order"]},"compaction":{"hints":[]}`,
		`,"compaction":{"hints":["from-out-of-order","x"],"hints":["keep"],"hints":[null,null]}`,
		`,"compaction":{"hints":["x","from-out-of-order"],"hints":["keep"],"hints":[null,null]}`,
		`,"version":2`,
	} {
		cases = append(cases, testCase{Name: "head-cutoff", Head: true, Blocks: []spec{{lower, meta(id(1), extra), "", 1}}})
	}
	for _, replaced := range []bool{false, true} {
		for _, same := range []bool{false, true} {
			second := upper
			if !same {
				second = id(8)
			}
			c := testCase{Name: "corrupt-identities", Blocks: []spec{{id(1), meta(lower, ""), "index", 1}, {id(2), meta(second, ""), "chunks", 2}}}
			if replaced {
				c.Blocks = append(c.Blocks, spec{id(3), meta(id(9), fmt.Sprintf(`,"compaction":{"parents":[{"ulid":%q},{"ulid":%q}]}`, upper, second)), "", 3})
			}
			cases = append(cases, c)
		}
	}
	f, e := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(e)
	defer f.Close()
	enc := json.NewEncoder(f)
	re := regexp.MustCompile(`corrupted block ([0-9A-Z]{26}):`)
	for _, c := range cases {
		tmp, e := os.MkdirTemp("", "metadata-store-go-")
		must(e)
		for _, b := range c.Blocks {
			dir := filepath.Join(tmp, b.Dir)
			must(os.MkdirAll(filepath.Join(dir, "chunks"), 0755))
			for _, name := range []string{"index", "chunks/000001"} {
				data, e := os.ReadFile(filepath.Join(os.Args[1], "testdata/tsdb/block-order/blocks", id(b.Template), name))
				must(e)
				must(os.WriteFile(filepath.Join(dir, name), data, 0644))
			}
			must(os.WriteFile(filepath.Join(dir, "meta.json"), []byte(b.Meta), 0644))
			if b.Damage == "index" {
				must(os.WriteFile(filepath.Join(dir, "index"), []byte{0}, 0644))
			}
			if b.Damage == "chunks" {
				must(os.WriteFile(filepath.Join(dir, "chunks/000001"), []byte{0}, 0644))
			}
		}
		if c.Head {
			must(os.Mkdir(filepath.Join(tmp, "wal"), 0755))
			data, e := os.ReadFile(filepath.Join(os.Args[1], "testdata/tsdb/block-eligibility/wal/00000000"))
			must(e)
			must(os.WriteFile(filepath.Join(tmp, "wal/00000000"), data, 0644))
		}
		opts := tsdb.DefaultOptions()
		opts.NoLockfile = true
		opts.WALSegmentSize = 32768
		opts.WALReplayConcurrency = 1
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(io.MultiWriter(&logs, io.Discard), nil))
		db, e := tsdb.Open(tmp, logger, nil, opts, nil)
		c.Error = e != nil
		c.Corrupted = []string{}
		c.Order = []string{}
		c.IDs = []string{}
		c.Queries = []query{}
		if e != nil {
			for _, m := range re.FindAllStringSubmatch(e.Error(), -1) {
				c.Corrupted = append(c.Corrupted, m[1])
			}
			slices.Sort(c.Corrupted)
		} else {
			db.DisableCompactions()
			for _, b := range db.Blocks() {
				c.Order = append(c.Order, filepath.Base(b.Dir()))
				c.IDs = append(c.IDs, b.Meta().ULID.String())
			}
			for _, bounds := range [][2]int64{{math.MinInt64, math.MaxInt64}, {0, 150}, {100, 126}, {150, 151}} {
				qr, e := db.Querier(bounds[0], bounds[1]-1)
				must(e)
				q := query{Range: bounds, Series: []series{}}
				set := qr.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchEqual, "", ""))
				for set.Next() {
					s := set.At()
					out := series{Labels: [][2]string{}, Points: [][3]string{}}
					s.Labels().Range(func(l labels.Label) {
						out.Labels = append(out.Labels, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)})
					})
					it := s.Iterator(nil)
					for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
						if typ != chunkenc.ValFloat {
							panic("expected float")
						}
						t, v := it.At()
						out.Points = append(out.Points, [3]string{fmt.Sprint(t), fmt.Sprint(it.AtST()), fmt.Sprintf("%016x", math.Float64bits(v))})
					}
					must(it.Err())
					q.Series = append(q.Series, out)
				}
				must(set.Err())
				must(qr.Close())
				c.Queries = append(c.Queries, q)
			}
			must(db.Close())
		}
		must(os.RemoveAll(tmp))
		must(enc.Encode(c))
	}
	fmt.Println("layouts", len(cases))
}
