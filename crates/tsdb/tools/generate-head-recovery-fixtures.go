// Export actual Go DB and DBReadOnly behavior for persisted-head damage.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}

var logger = slog.New(slog.NewTextHandler(io.Discard, nil))
var castagnoli = crc32.MakeTable(crc32.Castagnoli)
var header = []byte{1, 0x30, 0xbc, 0x91, 1, 0, 0, 0}

func frame(t int64, v float64, ooo bool) []byte {
	c := chunkenc.NewXORChunk()
	a, e := c.Appender()
	must(e)
	a.Append(0, t, v)
	a.Append(0, t+1, v+1)
	b := make([]byte, 25)
	binary.BigEndian.PutUint64(b, 1)
	binary.BigEndian.PutUint64(b[8:], uint64(t))
	binary.BigEndian.PutUint64(b[16:], uint64(t+1))
	b[24] = 1
	if ooo {
		b[24] |= 128
	}
	b = binary.AppendUvarint(b, uint64(len(c.Bytes())))
	b = append(b, c.Bytes()...)
	return binary.BigEndian.AppendUint32(b, crc32.Checksum(b, castagnoli))
}
func fixCRC(b []byte) {
	binary.BigEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], castagnoli))
}
func file(frames ...[]byte) []byte {
	b := append([]byte{}, header...)
	for _, f := range frames {
		b = append(b, f...)
	}
	return b
}
func wal(dir string, ooo, full bool) {
	w, e := wlog.NewSize(logger, nil, filepath.Join(dir, "wal"), 32768, compression.None)
	must(e)
	enc := record.Encoder{}
	must(w.Log(enc.Series([]record.RefSeries{{Ref: 1, Labels: labels.FromStrings("__name__", "recovery")}}, nil)))
	times := []int64{0, 1, 5, 6, 20, 21, 25, 26, 40, 41, 45, 46, 50, 60}
	ss := []record.RefSample{}
	if full {
		for _, t := range times {
			ss = append(ss, record.RefSample{Ref: 1, T: t, V: float64(t)})
		}
	}
	if ooo && full {
		ss = []record.RefSample{{Ref: 1, T: 60, V: 60}}
	}
	if len(ss) > 0 {
		must(w.Log(enc.Samples(ss, nil)))
	}
	must(w.Close())
	if ooo {
		w, e := wlog.NewSize(logger, nil, filepath.Join(dir, "wbl"), 32768, compression.None)
		must(e)
		for i := 0; i < 3; i++ {
			t := int64(i * 20)
			ss := []record.RefSample{}
			if full {
				for _, t := range []int64{t, t + 1, t + 5, t + 6} {
					ss = append(ss, record.RefSample{Ref: 1, T: t, V: float64(t)})
				}
			}
			if len(ss) > 0 {
				must(w.Log(enc.Samples(ss, nil)))
			}
			ref := uint64(i+1)<<32 | uint64(8+len(frame(t, 0, true)))
			must(w.Log(enc.MmapMarkers([]record.RefMmapMarker{{Ref: 1, MmapRef: chunks.ChunkDiskMapperRef(ref)}}, nil)))
		}
		if full {
			must(w.Log(enc.Samples([]record.RefSample{{Ref: 1, T: 50, V: 50}}, nil)))
		}
		must(w.Close())
	}
}

type point struct {
	T    int64  `json:"t"`
	Bits string `json:"bits"`
	ST   int64  `json:"st"`
}
type encoded struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type query struct {
	ReadOnly      bool      `json:"read_only"`
	Range         [2]int64  `json:"range"`
	Error         bool      `json:"error"`
	Panic         bool      `json:"panic"`
	Series        int       `json:"series"`
	Points        []point   `json:"points"`
	Chunks        []encoded `json:"chunks"`
	IteratorError bool      `json:"iterator_error"`
	ChunkError    bool      `json:"chunk_error"`
}
type testCase struct {
	Name    string            `json:"name"`
	Block   bool              `json:"block"`
	Files   map[string]string `json:"files"`
	Queries []query           `json:"queries"`
}

func populate(root, dir string, c testCase) {
	for name, data := range c.Files {
		path := filepath.Join(dir, name)
		must(os.MkdirAll(filepath.Dir(path), 0755))
		b, e := hex.DecodeString(data)
		must(e)
		must(os.WriteFile(path, b, 0644))
	}
	if c.Block {
		dst := filepath.Join(dir, "00000000000000000000000001")
		src := filepath.Join(root, "testdata/tsdb/block-order/blocks/00000000000000000000000001")
		must(os.MkdirAll(filepath.Join(dst, "chunks"), 0755))
		for _, name := range []string{"index", "chunks/000001"} {
			b, e := os.ReadFile(filepath.Join(src, name))
			must(e)
			must(os.WriteFile(filepath.Join(dst, name), b, 0644))
		}
		must(os.WriteFile(filepath.Join(dst, "meta.json"), []byte(`{"ulid":"00000000000000000000000001","version":1,"minTime":-10,"maxTime":15}`), 0644))
	}
}
func run(root string, c testCase, q query, chunksOnly bool) (out query) {
	out = q
	out.Points = []point{}
	out.Chunks = []encoded{}
	defer func() {
		if recover() != nil {
			out.Panic = true
		}
	}()
	dir, e := os.MkdirTemp("", "head-recovery-query-")
	must(e)
	defer os.RemoveAll(dir)
	populate(root, dir, c)
	var db storage.SampleAndChunkQueryable
	var close func() error
	if q.ReadOnly {
		r, e := tsdb.OpenDBReadOnly(dir, "", logger)
		if e != nil {
			out.Error = true
			return
		}
		db = r
		close = r.Close
	} else {
		opts := tsdb.DefaultOptions()
		opts.NoLockfile = true
		opts.WALSegmentSize = 32768
		opts.WALReplayConcurrency = 1
		opts.HeadChunksWriteQueueSize = 0
		opts.FloatChunkEncoding = chunkenc.EncXOR
		opts.EnableSTStorage = false
		opts.EnableHistogramSTEncoding = false
		r, e := tsdb.Open(dir, logger, nil, opts, nil)
		if e != nil {
			out.Error = true
			return
		}
		r.DisableCompactions()
		db = r
		close = r.Close
	}
	defer func() { must(close()) }()
	ms := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "recovery")}
	if chunksOnly {
		qr, e := db.ChunkQuerier(q.Range[0], q.Range[1]-1)
		if e != nil {
			out.Error = true
			return
		}
		defer qr.Close()
		set := qr.Select(context.Background(), true, nil, ms...)
		for set.Next() {
			out.Series++
			it := set.At().Iterator(nil)
			for it.Next() {
				c := it.At()
				out.Chunks = append(out.Chunks, encoded{c.MinTime, c.MaxTime, uint8(c.Chunk.Encoding()), hex.EncodeToString(c.Chunk.Bytes())})
			}
			out.ChunkError = it.Err() != nil
		}
		out.Error = set.Err() != nil
	} else {
		qr, e := db.Querier(q.Range[0], q.Range[1]-1)
		if e != nil {
			out.Error = true
			return
		}
		defer qr.Close()
		set := qr.Select(context.Background(), true, nil, ms...)
		for set.Next() {
			out.Series++
			it := set.At().Iterator(nil)
			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				if typ != chunkenc.ValFloat {
					panic("unexpected sample type")
				}
				t, v := it.At()
				out.Points = append(out.Points, point{t, fmt.Sprintf("%016x", math.Float64bits(v)), it.AtST()})
			}
			out.IteratorError = it.Err() != nil
		}
		out.Error = set.Err() != nil
	}
	return
}
func main() {
	if len(os.Args) != 3 || runtime.Version() != "go1.26.10" {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL; Go 1.26.10 required")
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
	count := 0
	for _, ooo := range []bool{false, true} {
		for _, full := range []bool{false, true} {
			dir, e := os.MkdirTemp("", "head-recovery-wal-")
			must(e)
			wal(dir, ooo, full)
			logs := map[string]string{}
			must(filepath.WalkDir(dir, func(p string, d os.DirEntry, e error) error {
				if e != nil {
					return e
				}
				if !d.IsDir() {
					b, e := os.ReadFile(p)
					must(e)
					r, e := filepath.Rel(dir, p)
					must(e)
					logs[r] = hex.EncodeToString(b)
				}
				return nil
			}))
			must(os.RemoveAll(dir))
			damages := []string{"healthy", "crc-first", "crc-middle", "crc-last", "short-first", "short-middle", "short-last", "short-frame", "short-payload", "zero-tail", "zero-long-tail", "zero-prefix-tag", "unknown-encoding", "unknown-encoding-short", "reversed-time", "overlap-same-file", "overlap-cross-file", "last-empty", "last-short", "header-short", "header-magic", "header-version", "file-gap", "numeric-alias", "numeric-overflow"}
			damages = append(damages, "crc-first-header-last", "length-unfinished", "length-overflow", "length-redundant", "length-large-valid")
			for _, n := range []int{0, 1, 24, 25, 26, 29, 30, 33, 34, 35, 38, 39, 40, 41} {
				damages = append(damages, fmt.Sprintf("truncate-%d", n), fmt.Sprintf("padding-%d", n))
			}
			for _, damage := range damages {
				for _, block := range []bool{false, true} {
					c := testCase{Name: fmt.Sprintf("%s-ooo-%t-wal-%t-block-%t", damage, ooo, full, block), Block: block, Files: map[string]string{}, Queries: []query{}}
					for n, b := range logs {
						c.Files[n] = b
					}
					frames := [][]byte{}
					files := [][]byte{}
					for i := 0; i < 3; i++ {
						t := int64(i * 20)
						f := frame(t, float64(i+1)*1000, ooo)
						g := frame(t+5, float64(i+1)*1000+5, ooo)
						frames = append(frames, g)
						files = append(files, file(f, g))
					}
					switch damage {
					case "crc-first":
						files[0][len(files[0])-1] ^= 1
					case "crc-middle":
						files[1][len(files[1])-1] ^= 1
					case "crc-last":
						files[2][len(files[2])-1] ^= 1
					case "short-first":
						files[0] = append(files[0], 1, 2, 3)
					case "short-middle":
						files[1] = append(files[1], 1, 2, 3)
					case "short-last":
						files[2] = append(files[2], 1, 2, 3)
					case "short-frame":
						files[1] = files[1][:8+len(frames[1])+25]
					case "short-payload":
						files[1] = files[1][:len(files[1])-5]
					case "zero-tail":
						files[1] = append(files[1], make([]byte, 25)...)
						files[1] = append(files[1], 1)
					case "zero-long-tail":
						files[1] = append(files[1], make([]byte, 60)...)
						files[1] = append(files[1], 1)
					case "zero-prefix-tag":
						files[1] = append(files[1], make([]byte, 24)...)
						files[1] = append(files[1], 1)
						files[1] = append(files[1], make([]byte, 30)...)
					case "unknown-encoding", "unknown-encoding-short":
						g := frames[1]
						g[24] = (g[24] & 128) | 7
						fixCRC(g)
						if damage == "unknown-encoding-short" {
							g = g[:26]
							g[25] = 0
							g = append(g, 0, 0, 0, 0)
							fixCRC(g)
							g = append(g, make([]byte, 20)...)
						}
						files[1] = file(frame(20, 2000, ooo), g)
					case "reversed-time":
						g := frames[1]
						binary.BigEndian.PutUint64(g[8:], 31)
						fixCRC(g)
						files[1] = file(frame(20, 2000, ooo), g)
					case "overlap-same-file":
						files[1] = file(frame(20, 2000, ooo), frame(20, 2005, ooo))
					case "overlap-cross-file":
						files[1] = file(frame(5, 2000, ooo), frames[1])
					case "last-empty":
						files[2] = nil
					case "last-short":
						files[2] = []byte{1, 2, 3}
					case "header-short":
						files[1] = header[:6]
					case "header-magic":
						files[1][0] ^= 1
					case "header-version":
						files[1][4] = 2
					}

					switch damage {
					case "length-unfinished", "length-overflow":
						g := append([]byte{}, frames[1][:25]...)
						byteValue := byte(128)
						if damage == "length-overflow" {
							byteValue = 255
						}
						for i := 0; i < 10; i++ {
							g = append(g, byteValue)
						}
						g = append(g, make([]byte, 64)...)
						files[1] = file(frame(20, 2000, ooo), g)
					case "length-redundant":
						g := append([]byte{}, frames[1][:25]...)
						length := frames[1][25]
						g = append(g, length|128, 128, 128, 128, 0)
						g = append(g, frames[1][26:]...)
						fixCRC(g)
						files[1] = file(frame(20, 2000, ooo), g)
					case "length-large-valid":
						g := append([]byte{}, frames[1][:25]...)
						g = binary.AppendUvarint(g, 1<<25)
						g = append(g, make([]byte, 64)...)
						files[1] = file(frame(20, 2000, ooo), g)
					}
					if damage == "crc-first-header-last" {
						files[0][len(files[0])-1] ^= 1
						files[2][0] ^= 1
					}
					if strings.HasPrefix(damage, "truncate-") {
						var n int
						_, e := fmt.Sscanf(damage, "truncate-%d", &n)
						must(e)
						files[1] = file(frame(20, 2000, ooo), frames[1][:min(n, len(frames[1]))])
					}
					if strings.HasPrefix(damage, "padding-") {
						var n int
						_, e := fmt.Sscanf(damage, "padding-%d", &n)
						must(e)
						files[1] = append(files[1], make([]byte, n)...)
						files[1] = append(files[1], 1)
					}
					for i, b := range files {
						c.Files[fmt.Sprintf("chunks_head/%06d", i+1)] = hex.EncodeToString(b)
					}
					if damage == "file-gap" {
						delete(c.Files, "chunks_head/000002")
					}
					if damage == "numeric-alias" {
						c.Files["chunks_head/2"] = c.Files["chunks_head/000002"]
						c.Files["chunks_head/000002"] = "ff"
					}
					if damage == "numeric-overflow" {
						c.Files["chunks_head/18446744073709551616"] = "ff"
					}
					for _, ro := range []bool{false, true} {
						for _, window := range [][2]int64{{0, 1}, {0, 61}, {24, 47}} {
							q := run(os.Args[1], c, query{ReadOnly: ro, Range: window}, false)
							ch := run(os.Args[1], c, query{ReadOnly: ro, Range: window}, true)
							if q.Panic != ch.Panic || q.Error != ch.Error || q.Series != ch.Series {
								panic(fmt.Sprintf("sample/chunk divergence %s %+v %+v", c.Name, q, ch))
							}
							q.Chunks = ch.Chunks
							q.ChunkError = ch.ChunkError
							c.Queries = append(c.Queries, q)
						}
					}
					must(enc.Encode(c))
					count++
				}
			}
		}
	}
	fmt.Println("recovery configurations", count)
}
