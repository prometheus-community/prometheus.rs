// generate-matcher-fixtures exports Go postings and sample selections.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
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
	"strings"
)

type predicate struct {
	Kind  string `json:"kind"`
	Name  string `json:"name"`
	Value string `json:"value"`
}
type point struct {
	Timestamp int64  `json:"timestamp"`
	Bits      string `json:"bits"`
}
type selected struct {
	Labels  map[string]string `json:"labels"`
	Samples []point           `json:"samples"`
}
type query struct {
	Source   string      `json:"source"`
	Start    int64       `json:"start"`
	End      int64       `json:"end"`
	Matchers []predicate `json:"matchers"`
	Postings []uint64    `json:"postings"`
	Series   []selected  `json:"series"`
}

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
		dest := filepath.Join(to, rel)
		if d.IsDir() {
			return os.MkdirAll(dest, 0755)
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, data, 0644)
	}))
}
func main() {
	if len(os.Args) != 3 {
		panic("usage: go run generate-matcher-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	root := filepath.Join(os.Args[1], "testdata/tsdb")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	predicates := []predicate{}
	for _, name := range []string{"opt", "absent"} {
		for _, value := range []string{"", "prod", "東京"} {
			for _, kind := range []string{"=", "!="} {
				predicates = append(predicates, predicate{kind, name, value})
			}
		}
	}
	for _, value := range []string{"", ".*", ".+", "^.+$", "^.*$", "prod||東京", "line.*|東京", "x?", "x+", "(?s:.*)", "(?:)", "prod|東京"} {
		for _, kind := range []string{"=~", "!~"} {
			predicates = append(predicates, predicate{kind, "opt", value})
		}
	}
	cases := [][]predicate{{}}
	for _, p := range predicates {
		cases = append(cases, []predicate{p})
	}
	for _, a := range predicates {
		for _, b := range predicates {
			cases = append(cases, []predicate{a, b})
		}
	}
	// Include conjunctions where a third term changes the empty-label shortcut.
	for _, p := range []predicate{{"=", "opt", ""}, {"=~", "opt", ""}, {"!~", "opt", ".+"}} {
		base := []predicate{p, {"!=", "opt", ""}, {"!=", "opt", "prod"}}
		for _, order := range [][3]int{{0, 1, 2}, {0, 2, 1}, {1, 0, 2}, {1, 2, 0}, {2, 0, 1}, {2, 1, 0}} {
			cases = append(cases, []predicate{base[order[0]], base[order[1]], base[order[2]]})
		}
	}
	result := []query{}
	for _, source := range []string{"block/query", "store/query", "tsdb/discovery"} {
		var open func(int64, int64) (storage.Querier, error)
		var close func()
		var ix tsdb.IndexReader
		if source == "tsdb/discovery" {
			temp, err := os.MkdirTemp("", "tsdb-matcher-oracle-")
			must(err)
			copyDir(filepath.Join(root, source), temp)
			opts := tsdb.DefaultOptions()
			opts.NoLockfile = true
			opts.WALSegmentSize = 32768
			opts.WALReplayConcurrency = 1
			opts.OutOfOrderTimeWindow = 100000
			db, err := tsdb.Open(temp, logger, nil, opts, nil)
			must(err)
			db.DisableCompactions()
			open = db.Querier
			close = func() { must(db.Close()); must(os.RemoveAll(temp)) }
		} else {
			block, err := tsdb.OpenBlock(logger, filepath.Join(root, "query"), nil, nil)
			must(err)
			ix, err = block.Index()
			must(err)
			open = func(start, end int64) (storage.Querier, error) {
				if source == "store/query" && (end < block.Meta().MinTime || start >= block.Meta().MaxTime) {
					return storage.NoopQuerier(), nil
				}
				return tsdb.NewBlockQuerier(block, start, end)
			}
			close = func() { must(ix.Close()); must(block.Close()) }
		}
		for _, ps := range cases {
			ms := []*labels.Matcher{}
			for _, p := range ps {
				kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}[p.Kind]
				ms = append(ms, labels.MustNewMatcher(kind, p.Name, p.Value))
			}
			if len(ms) == 0 {
				ms = append(ms, labels.MustNewMatcher(labels.MatchEqual, "", ""))
			}
			q := query{Source: source, Start: math.MinInt64, End: math.MaxInt64, Matchers: ps, Series: []selected{}}
			if ix != nil {
				posts, err := tsdb.PostingsForMatchers(context.Background(), ix, ms...)
				must(err)
				q.Postings = []uint64{}
				for posts.Next() {
					q.Postings = append(q.Postings, uint64(posts.At()))
				}
				must(posts.Err())
			}
			reader, err := open(q.Start, q.End-1)
			must(err)
			set := reader.Select(context.Background(), true, nil, ms...)
			for set.Next() {
				s := set.At()
				r := selected{Labels: map[string]string{}, Samples: []point{}}
				s.Labels().Range(func(l labels.Label) { r.Labels[strings.Clone(l.Name)] = strings.Clone(l.Value) })
				it := s.Iterator(nil)
				for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
					if typ != chunkenc.ValFloat {
						panic("unexpected histogram")
					}
					t, v := it.At()
					r.Samples = append(r.Samples, point{t, fmt.Sprintf("%016x", math.Float64bits(v))})
				}
				must(it.Err())
				q.Series = append(q.Series, r)
			}
			must(set.Err())
			must(reader.Close())
			result = append(result, q)
		}
		close()
	}
	// Re-query the older range cases through Select instead of direct Matches.
	data, err := os.ReadFile(filepath.Join(root, "query/expected.json"))
	must(err)
	var historical []query
	must(json.Unmarshal(data, &historical))
	block, err := tsdb.OpenBlock(logger, filepath.Join(root, "query"), nil, nil)
	must(err)
	for _, old := range historical {
		old.Source = "block/query"
		old.Series = []selected{}
		ms := []*labels.Matcher{}
		for _, p := range old.Matchers {
			kind := map[string]labels.MatchType{"=": labels.MatchEqual, "!=": labels.MatchNotEqual, "=~": labels.MatchRegexp, "!~": labels.MatchNotRegexp}[p.Kind]
			ms = append(ms, labels.MustNewMatcher(kind, p.Name, p.Value))
		}
		if len(ms) == 0 {
			ms = append(ms, labels.MustNewMatcher(labels.MatchEqual, "", ""))
		}
		if old.Start < old.End {
			q, err := tsdb.NewBlockQuerier(block, old.Start, old.End-1)
			must(err)
			set := q.Select(context.Background(), true, nil, ms...)
			for set.Next() {
				s := set.At()
				r := selected{Labels: map[string]string{}, Samples: []point{}}
				s.Labels().Range(func(l labels.Label) { r.Labels[strings.Clone(l.Name)] = strings.Clone(l.Value) })
				it := s.Iterator(nil)
				for it.Next() != chunkenc.ValNone {
					t, v := it.At()
					r.Samples = append(r.Samples, point{t, fmt.Sprintf("%016x", math.Float64bits(v))})
				}
				must(it.Err())
				old.Series = append(old.Series, r)
			}
			must(set.Err())
			must(q.Close())
		}
		result = append(result, old)
	}
	must(block.Close())
	file, err := os.Create(os.Args[2])
	must(err)
	_, err = file.WriteString("[\n")
	must(err)
	for i, q := range result {
		data, err := json.Marshal(q)
		must(err)
		if i > 0 {
			_, err = file.WriteString(",\n")
			must(err)
		}
		_, err = file.Write(data)
		must(err)
	}
	_, err = file.WriteString("\n]\n")
	must(err)
	must(file.Close())
}
