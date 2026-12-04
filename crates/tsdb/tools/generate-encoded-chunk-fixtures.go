// generate-encoded-chunk-fixtures records exact Go ChunkReader payloads and counts.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}

type entry struct {
	Source    string `json:"source"`
	Reference uint64 `json:"reference"`
	Encoding  byte   `json:"encoding"`
	Hex       string `json:"hex"`
	Count     int    `json:"count"`
}

func main() {
	if len(os.Args) != 3 {
		panic("usage: generator FIXTURES_DIRECTORY OUTPUT_JSON")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if string(head) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f\n" {
		panic("unexpected Prometheus commit")
	}
	var out []entry
	for _, source := range []string{"xor", "encodings", "histogram-projection/block", "index-versions/v1", "index-versions/v3", "block-reader/renamed"} {
		path := filepath.Join(os.Args[1], source)
		ir, err := index.NewFileReader(filepath.Join(path, "index"), index.DecodePostingsRaw)
		must(err)
		cr, err := chunks.NewDirReader(filepath.Join(path, "chunks"), nil)
		must(err)
		k, v := index.AllPostingsKey()
		post, err := ir.Postings(context.Background(), k, v)
		must(err)
		builder := labels.NewScratchBuilder(0)
		for post.Next() {
			var metas []chunks.Meta
			must(ir.Series(post.At(), &builder, &metas))
			for _, meta := range metas {
				c, iter, err := cr.ChunkOrIterable(meta)
				must(err)
				if iter != nil {
					panic("immutable blocks must return encoded chunks")
				}
				// Immutable block readers ignore bounds supplied in the chunk metadata.
				changed := meta
				changed.MinTime = 123456789
				changed.MaxTime = -123456789
				other, iter, err := cr.ChunkOrIterable(changed)
				must(err)
				if iter != nil || hex.EncodeToString(other.Bytes()) != hex.EncodeToString(c.Bytes()) {
					panic("unexpected clipping")
				}
				out = append(out, entry{source, uint64(meta.Ref), byte(c.Encoding()), hex.EncodeToString(c.Bytes()), c.NumSamples()})
			}
		}
		must(post.Err())
		must(cr.Close())
		must(ir.Close())
	}
	// Header-only cases exercise empty chunks, count limits and histogram ST flags.
	for enc := byte(1); enc <= 6; enc++ {
		for _, header := range [][3]byte{{0, 0, 0}, {0, 1, 0}, {0x3f, 0xff, 0}, {0xc0, 0, 0}, {0xff, 0xff, 0xff}} {
			data := header[:]
			if enc == 1 {
				data = data[:2]
			}
			c, err := chunkenc.FromData(chunkenc.Encoding(enc), data)
			must(err)
			out = append(out, entry{"", 0, enc, hex.EncodeToString(data), c.NumSamples()})
		}
	}
	data, err := json.MarshalIndent(out, "", "  ")
	must(err)
	f, err := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(err)
	_, err = f.Write(append(data, '\n'))
	must(err)
	must(f.Close())
}
