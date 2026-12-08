// generate-lazy-selection-fixtures exports Go metadata-error timing.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"github.com/prometheus/prometheus/tsdb/index"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
)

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

type query struct {
	Source  string   `json:"source"`
	Corrupt string   `json:"corrupt"`
	Offset  int      `json:"offset"`
	End     int64    `json:"end"`
	Limit   int      `json:"limit"`
	IDs     []string `json:"ids"`
	Error   bool     `json:"error"`
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: generate-lazy-selection-fixtures.go RUST_REPOSITORY OUTPUT_JSON")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	source := filepath.Join(os.Args[1], "testdata/tsdb/query")
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	results := []query{}
	for _, corrupt := range []string{"empty", "value"} {
		reader, err := index.NewFileReader(filepath.Join(source, "index"), index.DecodePostingsRaw)
		must(err)
		postings, err := reader.Postings(context.Background(), "id", corrupt)
		must(err)
		if !postings.Next() {
			panic("missing fixture series")
		}
		offset := int(postings.At()) * 16
		must(reader.Close())
		bytes, err := os.ReadFile(filepath.Join(source, "index"))
		must(err)
		size, n := binary.Uvarint(bytes[offset:])
		if n <= 0 {
			panic("bad record")
		}
		offset += n + int(size)
		bytes[offset] ^= 1
		for _, kind := range []string{"block", "store", "tsdb"} {
			for _, end := range []int64{21, 22} {
				for _, limit := range []int{0, 1, 4, 5} {
					temp, err := os.MkdirTemp("", "tsdb-lazy-oracle-")
					must(err)
					paths := []string{}
					for _, id := range []string{"00000000000000000000000003", "00000000000000000000000004"} {
						path := filepath.Join(temp, id)
						copyDir(source, path)
						metaBytes, err := os.ReadFile(filepath.Join(path, "meta.json"))
						must(err)
						var meta map[string]any
						must(json.Unmarshal(metaBytes, &meta))
						meta["ulid"] = id
						metaBytes, err = json.Marshal(meta)
						must(err)
						must(os.WriteFile(filepath.Join(path, "meta.json"), metaBytes, 0644))
						must(os.WriteFile(filepath.Join(path, "index"), bytes, 0644))
						paths = append(paths, path)
					}
					var q storage.Querier
					var close func()
					if kind == "tsdb" {
						opts := tsdb.DefaultOptions()
						opts.NoLockfile = true
						opts.WALSegmentSize = 32768
						db, err := tsdb.Open(temp, logger, nil, opts, nil)
						must(err)
						db.DisableCompactions()
						q, err = db.Querier(0, end-1)
						must(err)
						close = func() { must(db.Close()) }
					} else {
						blocks := []*tsdb.Block{}
						readers := []storage.Querier{}
						if kind == "block" {
							paths = paths[:1]
						}
						for _, path := range paths {
							block, err := tsdb.OpenBlock(logger, path, nil, nil)
							must(err)
							blocks = append(blocks, block)
							reader, err := tsdb.NewBlockQuerier(block, 0, end-1)
							must(err)
							readers = append(readers, reader)
						}
						q = storage.NewMergeQuerier(readers, nil, storage.ChainedSeriesMerge)
						close = func() {
							for _, b := range blocks {
								must(b.Close())
							}
						}
					}
					out := query{Source: kind, Corrupt: corrupt, Offset: offset, End: end, Limit: limit, IDs: []string{}}
					set := q.Select(context.Background(), true, &storage.SelectHints{Start: 0, End: end - 1, Limit: limit}, labels.MustNewMatcher(labels.MatchEqual, "", ""))
					for set.Next() {
						out.IDs = append(out.IDs, strings.Clone(set.At().Labels().Get("id")))
					}
					out.Error = set.Err() != nil
					if len(set.Warnings()) != 0 {
						panic("unexpected warning")
					}
					must(q.Close())
					close()
					must(os.RemoveAll(temp))
					results = append(results, out)
				}
			}
		}
	}
	data, err := json.MarshalIndent(results, "", "  ")
	must(err)
	must(os.WriteFile(os.Args[2], append(data, '\n'), 0644))
}
