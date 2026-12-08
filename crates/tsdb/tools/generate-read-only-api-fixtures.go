// Export DBReadOnly file-boundary and direct-helper cases from the pinned Go reader.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func copyFile(from, to string) { b, e := os.ReadFile(from); must(e); must(os.WriteFile(to, b, 0644)) }
func id(i int) string          { return fmt.Sprintf("%026d", i) }

type result struct {
	Case       string     `json:"case"`
	ReadOnly   bool       `json:"read_only"`
	End        int64      `json:"end_inclusive"`
	Blocks     []string   `json:"blocks"`
	QueryError bool       `json:"query_error"`
	Tail       [][2]int64 `json:"tail"`
}

func main() {
	if len(os.Args) != 3 || runtime.Version() != "go1.26.10" {
		panic("usage: probe RUST_REPOSITORY OUTPUT_JSON; Go 1.26.10 required")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	out := []result{}
	for _, name := range []string{"deletable-parent", "missing-wal", "wal-cutoff", "empty-wal", "bad-wal", "head-zero", "head-short", "head-zero-sequence", "head-magic", "head-version", "head-reserved", "head-gap", "head-last-zero", "head-alias", "head-alias-directory", "head-overflow"} {
		for _, readonly := range []bool{true} {
			for _, end := range []int64{149, 150, 201} {
				r := result{Case: name, ReadOnly: readonly, End: end, Blocks: []string{}, Tail: [][2]int64{}}
				dir, e := os.MkdirTemp("", "tsdb-readonly-probe-")
				must(e)
				for i := 1; i <= 2; i++ {
					dst := filepath.Join(dir, id(i))
					must(os.MkdirAll(filepath.Join(dst, "chunks"), 0755))
					src := filepath.Join(os.Args[1], "testdata/tsdb/block-order/blocks", id(i))
					for _, f := range []string{"index", "chunks/000001"} {
						copyFile(filepath.Join(src, f), filepath.Join(dst, f))
					}
					min, max := 0, 200
					if i == 2 {
						min, max = 20, 150
					}
					extra := ""
					if name == "deletable-parent" && i == 2 {
						extra = fmt.Sprintf(`,"compaction":{"deletable":true,"parents":[{"ulid":%q}]}`, id(1))
					}
					must(os.WriteFile(filepath.Join(dst, "meta.json"), []byte(fmt.Sprintf(`{"ulid":%q,"version":1,"minTime":%d,"maxTime":%d%s}`, id(i), min, max, extra)), 0644))
				}
				if name == "wal-cutoff" {
					must(os.Mkdir(filepath.Join(dir, "wal"), 0755))
					copyFile(filepath.Join(os.Args[1], "testdata/tsdb/block-eligibility/wal/00000000"), filepath.Join(dir, "wal/00000000"))
				}

				if name == "empty-wal" || name == "bad-wal" || strings.HasPrefix(name, "head-") {
					must(os.Mkdir(filepath.Join(dir, "wal"), 0755))
					if name == "bad-wal" {
						must(os.WriteFile(filepath.Join(dir, "wal/00000000"), []byte{255}, 0644))
					}
				}
				if strings.HasPrefix(name, "head-") {
					hd := filepath.Join(dir, "chunks_head")
					must(os.Mkdir(hd, 0755))
					header := []byte{1, 0x30, 0xbc, 0x91, 1, 0, 0, 0}
					put := func(name string, b []byte) { must(os.WriteFile(filepath.Join(hd, name), b, 0644)) }
					switch name {
					case "head-zero":
						put("000001", make([]byte, 8))
					case "head-short":
						put("000001", []byte{1, 2, 3})
					case "head-zero-sequence":
						put("000000", make([]byte, 8))
					case "head-magic":
						header[0] = 2
						put("000001", header)
					case "head-version":
						header[4] = 2
						put("000001", header)
					case "head-reserved":
						header[7] = 255
						put("000001", header)
					case "head-gap":
						put("000001", header)
						put("000003", header)
					case "head-last-zero":
						put("000001", header)
						put("000003", make([]byte, 8))
					case "head-alias":
						put("000001", []byte{255})
						put("1", header)
					case "head-alias-directory":
						must(os.Mkdir(filepath.Join(hd, "000001"), 0755))
						put("1", header)
					case "head-overflow":
						must(os.Mkdir(filepath.Join(hd, "18446744073709551616"), 0755))
					}
				}
				var open func(int64, int64) (storage.Querier, error)
				var close func() error
				if readonly {
					db, e := tsdb.OpenDBReadOnly(dir, "", logger)
					must(e)
					close = db.Close
					open = db.Querier
					blocks, e := db.Blocks()
					must(e)
					for _, b := range blocks {
						r.Blocks = append(r.Blocks, b.Meta().ULID.String())
					}
				} else {
					opts := tsdb.DefaultOptions()
					opts.NoLockfile = true
					opts.WALSegmentSize = 32768
					opts.WALReplayConcurrency = 1
					db, e := tsdb.Open(dir, logger, nil, opts, nil)
					must(e)
					db.DisableCompactions()
					close = db.Close
					open = db.Querier
					for _, b := range db.Blocks() {
						r.Blocks = append(r.Blocks, b.Meta().ULID.String())
					}
				}
				q, e := open(0, end)
				r.QueryError = e != nil
				if e == nil {
					set := q.Select(context.Background(), true, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", "tail"))
					for set.Next() {
						it := set.At().Iterator(nil)
						for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
							if typ != chunkenc.ValFloat {
								panic("unexpected sample type")
							}
							t, v := it.At()
							r.Tail = append(r.Tail, [2]int64{t, int64(v)})
						}
						must(it.Err())
					}
					must(set.Err())
					must(q.Close())
				}
				must(close())
				must(os.RemoveAll(dir))
				out = append(out, r)
			}
		}
	}

	type lastID struct {
		Entries []string `json:"entries"`
		ID      string   `json:"id"`
		Error   bool     `json:"error"`
	}
	ids := []lastID{}
	for _, entries := range [][]string{
		{}, {"00000000000000000000000001"},
		{"0000000001000000000000000a", "0000000001000000000000000b", "0000000000000000000000000z", "80000000000000000000000000", "000000000I0000000000000000"},
		{"7ZZZZZZZZZ0000000000000000", "00000000010000000000000000"},
		{"01arz3ndektsv4rrffq69g5fav", "01ARZ3NDEKTSV4RRFFQ69G5FAW"},
	} {
		dir, e := os.MkdirTemp("", "readonly-last-id-")
		must(e)
		for _, name := range entries {
			must(os.WriteFile(filepath.Join(dir, name), nil, 0644))
		}
		db, e := tsdb.OpenDBReadOnly(dir, "", logger)
		must(e)
		id, e := db.LastBlockID()
		ids = append(ids, lastID{Entries: entries, ID: id, Error: e != nil})
		must(db.Close())
		must(os.RemoveAll(dir))
	}
	b, e := json.MarshalIndent(struct {
		Queries []result `json:"queries"`
		LastIDs []lastID `json:"last_ids"`
	}{out, ids}, "", "  ")
	must(e)
	must(os.WriteFile(os.Args[2], append(b, '\n'), 0644))
}
