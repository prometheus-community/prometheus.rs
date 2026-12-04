// Export Go DBReadOnly ordering, identities, direct access and metadata discovery.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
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
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func id(i int) string { return fmt.Sprintf("%026d", i) }
func compressed(root, name string) []byte {
	b, e := exec.Command("zstd", "-dc", filepath.Join(root, "testdata/tsdb", name)).Output()
	must(e)
	return b
}
func read(path string) []byte { b, e := os.ReadFile(path); must(e); return b }
func write(path string, b []byte) {
	must(os.MkdirAll(filepath.Dir(path), 0755))
	must(os.WriteFile(path, b, 0644))
}
func marshal(v any) string { b, e := json.Marshal(v); must(e); return string(b) }

type spec struct {
	Dir      string `json:"dir"`
	Meta     string `json:"meta"`
	Damage   string `json:"damage"`
	Template int    `json:"template"`
}
type direct struct {
	Name    string `json:"name"`
	Error   bool   `json:"error"`
	ID      string `json:"id"`
	Version int    `json:"version"`
	Min     int64  `json:"min"`
	Max     int64  `json:"max"`
}
type point [3]string
type series struct {
	Labels [][2]string `json:"labels"`
	Points []point     `json:"points"`
	Seek   []*point    `json:"seek"`
	Chunks []chunk     `json:"chunks"`
}
type chunk struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type scored struct {
	Value string  `json:"value"`
	Score float64 `json:"score"`
}
type query struct {
	Range        [2]int64            `json:"range"`
	Selection    *[2]int64           `json:"selection"`
	Matcher      string              `json:"matcher"`
	Error        bool                `json:"error"`
	Series       []series            `json:"series"`
	Encoded      []series            `json:"encoded"`
	Limit        int                 `json:"limit"`
	Smallest     bool                `json:"smallest"`
	Names        []string            `json:"names"`
	Values       map[string][]string `json:"values"`
	Order        int                 `json:"order"`
	SearchNames  []scored            `json:"search_names"`
	SearchValues map[string][]scored `json:"search_values"`
}
type layout struct {
	Name       string   `json:"name"`
	Blocks     []spec   `json:"blocks"`
	Head       bool     `json:"head"`
	MissingWAL bool     `json:"missing_wal"`
	Error      bool     `json:"error"`
	Corrupted  []string `json:"corrupted"`
	Order      []string `json:"order"`
	IDs        []string `json:"ids"`
	Direct     []direct `json:"direct"`
	Queries    []query  `json:"queries"`
}

func layouts(root string) []layout {
	out := []layout{}
	var ordered []struct {
		Minima []int64 `json:"minima"`
		Maxima []int64 `json:"maxima"`
	}
	must(json.Unmarshal(compressed(root, "block-order/expected.json.zst"), &ordered))
	for i, c := range ordered {
		l := layout{Name: fmt.Sprintf("order-%d", i)}
		for j, min := range c.Minima {
			l.Blocks = append(l.Blocks, spec{Dir: id(j + 1), Template: j + 1, Meta: fmt.Sprintf(`{"version":1,"ulid":%q,"minTime":%d,"maxTime":%d}`, id(j+1), min, c.Maxima[j])})
		}
		out = append(out, l)
	}
	var eligible []struct {
		Name   string `json:"name"`
		Head   bool   `json:"head"`
		Blocks []struct {
			Min       int64  `json:"min"`
			Max       int64  `json:"max"`
			Parents   []int  `json:"parents"`
			Sources   []int  `json:"sources"`
			Deletable bool   `json:"deletable"`
			Failed    bool   `json:"failed"`
			Damage    string `json:"damage"`
		} `json:"blocks"`
	}
	must(json.Unmarshal(compressed(root, "block-eligibility/expected.json.zst"), &eligible))
	for _, c := range eligible {
		l := layout{Name: "eligibility-" + c.Name, Head: c.Head}
		for j, b := range c.Blocks {
			parents := []map[string]any{}
			for _, p := range b.Parents {
				parents = append(parents, map[string]any{"ulid": id(p), "minTime": -100, "maxTime": 121})
			}
			sources := []string{}
			for _, p := range b.Sources {
				sources = append(sources, id(p))
			}
			version := 1
			if b.Damage == "version" || strings.HasPrefix(b.Damage, "legacy-") {
				version = 2
			}
			if b.Damage == "unsupported-version" {
				version = 3
			}
			meta := map[string]any{"version": version, "ulid": id(j + 1), "minTime": b.Min, "maxTime": b.Max, "compaction": map[string]any{"parents": parents, "sources": sources, "deletable": b.Deletable, "failed": b.Failed, "level": 2}}
			l.Blocks = append(l.Blocks, spec{Dir: id(j + 1), Template: j + 1, Meta: marshal(meta), Damage: b.Damage})
		}
		out = append(out, l)
	}
	scanner := bufio.NewScanner(bytes.NewReader(compressed(root, "metadata-store.jsonl.zst")))
	for i := 0; scanner.Scan(); i++ {
		var l layout
		must(json.Unmarshal(scanner.Bytes(), &l))
		l.Name = fmt.Sprintf("metadata-%d-%s", i, l.Name)
		l.Direct = nil
		l.Queries = nil
		out = append(out, l)
	}
	must(scanner.Err())
	// Missing-WAL variants make last-block cutoffs observable, including equal minima.
	for _, n := range []int{1, 2, 12, 13, 16, 32, 64} {
		l := layout{Name: fmt.Sprintf("missing-wal-%d", n), MissingWAL: true}
		for j := 0; j < n; j++ {
			l.Blocks = append(l.Blocks, spec{Dir: id(j + 1), Template: j + 1, Meta: fmt.Sprintf(`{"version":1,"ulid":%q,"minTime":%d,"maxTime":%d}`, id(j+1), -100+(n-j)/3, 121+j*7%5)})
		}
		out = append(out, l)
	}
	out = append(out, layout{Name: "empty", Blocks: []spec{}}, layout{Name: "empty-missing-wal", Blocks: []spec{}, MissingWAL: true})
	return out
}
func build(root string, c layout) string {
	dir, e := os.MkdirTemp("", "read-only-layout-")
	must(e)
	for _, b := range c.Blocks {
		dst := filepath.Join(dir, b.Dir)
		src := filepath.Join(root, "testdata/tsdb/block-order/blocks", id(b.Template))
		for _, f := range []string{"index", "chunks/000001"} {
			write(filepath.Join(dst, f), read(filepath.Join(src, f)))
		}
		write(filepath.Join(dst, "meta.json"), []byte(b.Meta))
		switch b.Damage {
		case "index":
			write(filepath.Join(dst, "index"), []byte("broken"))
		case "chunks":
			write(filepath.Join(dst, "chunks/000001"), []byte{0})
		case "missing-index", "legacy-missing-index":
			must(os.Remove(filepath.Join(dst, "index")))
		case "meta":
			write(filepath.Join(dst, "meta.json"), []byte("{"))
		case "missing-meta":
			must(os.Remove(filepath.Join(dst, "meta.json")))
		case "missing-chunks":
			must(os.RemoveAll(filepath.Join(dst, "chunks")))
		case "tombstone":
			write(filepath.Join(dst, "tombstones"), []byte("broken"))
		case "legacy-index":
			p := filepath.Join(dst, "index")
			d := read(p)
			d[4] = 1
			write(p, d)
		case "chunk-magic", "chunk-version", "chunk-short", "chunk-padding":
			p := filepath.Join(dst, "chunks/000001")
			d := read(p)
			switch b.Damage {
			case "chunk-magic":
				d[0] ^= 1
			case "chunk-version":
				d[4] = 2
			case "chunk-short":
				d = d[:7]
			case "chunk-padding":
				copy(d[5:8], []byte{17, 42, 255})
			}
			write(p, d)
		case "", "version", "unsupported-version":
		default:
			panic(b.Damage)
		}
	}
	if !c.MissingWAL {
		var wal []byte
		if c.Head {
			wal = read(filepath.Join(root, "testdata/tsdb/block-eligibility/wal/00000000"))
		}
		write(filepath.Join(dir, "wal/00000000"), wal)
	}
	return dir
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))

func open(dir string) *tsdb.DBReadOnly {
	db, e := tsdb.OpenDBReadOnly(dir, "", logger)
	must(e)
	return db
}
func own(v []string) []string {
	out := make([]string, len(v))
	for i, s := range v {
		out[i] = strings.Clone(s)
	}
	return out
}
func labelSet(ls labels.Labels) [][2]string {
	out := [][2]string{}
	ls.Range(func(l labels.Label) { out = append(out, [2]string{strings.Clone(l.Name), strings.Clone(l.Value)}) })
	return out
}
func sample(it chunkenc.Iterator) point {
	t, v := it.At()
	return point{fmt.Sprint(t), fmt.Sprint(it.AtST()), fmt.Sprintf("%016x", math.Float64bits(v))}
}

var targets = []int64{math.MinInt64, 105, 105, 100, 125, math.MaxInt64}

type scoreFilter struct{}

func (scoreFilter) Accept(s string) (bool, float64) {
	sum := 0
	for _, b := range []byte(s) {
		sum = (sum + int(b)) % 17
	}
	return true, float64(sum) / 16
}
func search(set storage.SearchResultSet) []scored {
	defer func() { must(set.Close()) }()
	out := []scored{}
	for set.Next() {
		v := set.At()
		out = append(out, scored{strings.Clone(v.Value), v.Score})
	}
	must(set.Err())
	if len(set.Warnings()) > 0 {
		panic("search warnings")
	}
	return out
}
func runQuery(db *tsdb.DBReadOnly, q query) query {
	r, e := db.Querier(q.Range[0], q.Range[1]-1)
	if e != nil {
		q.Error = true
		return q
	}
	ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", q.Matcher)}
	hints := &storage.SelectHints{Start: q.Range[0], End: q.Range[1] - 1}
	if q.Selection != nil {
		hints.Start = q.Selection[0]
		hints.End = q.Selection[1] - 1
	}
	q.Series = []series{}
	set := r.Select(context.Background(), true, hints, ms...)
	for set.Next() {
		s := series{Labels: labelSet(set.At().Labels()), Points: []point{}, Seek: []*point{}}
		it := set.At().Iterator(nil)
		for it.Next() != chunkenc.ValNone {
			s.Points = append(s.Points, sample(it))
		}
		must(it.Err())
		it = set.At().Iterator(nil)
		for _, t := range targets {
			typ := it.Next()
			if typ != chunkenc.ValNone {
				typ = it.Seek(t)
			}
			if typ == chunkenc.ValNone {
				s.Seek = append(s.Seek, nil)
			} else {
				p := sample(it)
				s.Seek = append(s.Seek, &p)
			}
			must(it.Err())
		}
		q.Series = append(q.Series, s)
	}
	must(set.Err())
	if len(set.Warnings()) > 0 {
		panic("select warnings")
	}
	lh := &storage.LabelHints{Limit: q.Limit, LimitSmallest: q.Smallest}
	names, w, e := r.LabelNames(context.Background(), lh, ms...)
	must(e)
	if len(w) > 0 {
		panic("label warnings")
	}
	q.Names = own(names)
	q.Values = map[string][]string{}
	q.SearchValues = map[string][]scored{}
	sr := r.(storage.Searcher)
	sh := &storage.SearchHints{Limit: q.Limit, OrderBy: storage.Ordering(q.Order), Filter: scoreFilter{}}
	q.SearchNames = search(sr.SearchLabelNames(context.Background(), sh, ms...))
	for _, name := range []string{"__name__", "absent"} {
		v, w, e := r.LabelValues(context.Background(), name, lh, ms...)
		must(e)
		if len(w) > 0 {
			panic("value warnings")
		}
		q.Values[name] = own(v)
		q.SearchValues[name] = search(sr.SearchLabelValues(context.Background(), name, sh, ms...))
	}
	must(r.Close())
	cr, e := db.ChunkQuerier(q.Range[0], q.Range[1]-1)
	must(e)
	cs := cr.Select(context.Background(), true, hints, ms...)
	q.Encoded = []series{}
	for cs.Next() {
		s := series{Labels: labelSet(cs.At().Labels()), Chunks: []chunk{}}
		it := cs.At().Iterator(nil)
		for it.Next() {
			c := it.At()
			s.Chunks = append(s.Chunks, chunk{c.MinTime, c.MaxTime, uint8(c.Chunk.Encoding()), hex.EncodeToString(c.Chunk.Bytes())})
		}
		must(it.Err())
		q.Encoded = append(q.Encoded, s)
	}
	must(cs.Err())
	if len(cs.Warnings()) > 0 {
		panic("chunk warnings")
	}
	must(cr.Close())
	return q
}
func run(root string, c layout) layout {
	// Direct helpers use pristine handles independently of discovery failures.
	dir := build(root, c)
	db := open(dir)
	c.Direct = []direct{}
	names := []string{"missing"}
	for _, b := range c.Blocks {
		names = append(names, b.Dir)
	}
	for _, name := range names {
		d := direct{Name: name}
		b, e := db.Block(name, tsdb.DefaultPostingsDecoderFactory)
		d.Error = e != nil
		if e == nil {
			m := b.Meta()
			d.ID = m.ULID.String()
			d.Version = m.Version
			d.Min = m.MinTime
			d.Max = m.MaxTime
		}
		c.Direct = append(c.Direct, d)
	}
	must(db.Close())
	must(os.RemoveAll(dir))
	dir = build(root, c)
	defer os.RemoveAll(dir)
	db = open(dir)
	defer func() { must(db.Close()) }()
	blocks, e := db.Blocks()
	c.Error = e != nil
	c.Order = []string{}
	c.IDs = []string{}
	c.Corrupted = []string{}
	c.Queries = []query{}
	if e != nil {
		for _, m := range regexp.MustCompile(`corrupted block ([0-9A-Z]{26}):`).FindAllStringSubmatch(e.Error(), -1) {
			c.Corrupted = append(c.Corrupted, m[1])
		}
		slices.Sort(c.Corrupted)
	} else {
		for _, b := range blocks {
			bb := b.(*tsdb.Block)
			c.Order = append(c.Order, filepath.Base(bb.Dir()))
			c.IDs = append(c.IDs, b.Meta().ULID.String())
		}
	}
	windows := [][2]int64{{-200, 1001}, {105, 121}, {121, 201}, {-100, -97}, {149, 150}, {150, 151}}
	for wi, bounds := range windows {
		for mi, matcher := range []string{".*", "b", "a|c|tail"} {
			for si, sel := range []*[2]int64{nil, {-200, 1001}} {
				q := query{Range: bounds, Selection: sel, Matcher: matcher, Limit: (wi + mi) % 3, Smallest: si == 0, Order: (wi + mi + si) % 3}
				c.Queries = append(c.Queries, runQuery(db, q))
			}
		}
	}
	return c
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
	out, e := os.OpenFile(os.Args[2], os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(e)
	defer out.Close()
	enc := json.NewEncoder(out)
	for i, c := range layouts(os.Args[1]) {
		must(enc.Encode(run(os.Args[1], c)))
		if (i+1)%50 == 0 {
			fmt.Fprintln(os.Stderr, "layouts", i+1)
		}
	}
}
