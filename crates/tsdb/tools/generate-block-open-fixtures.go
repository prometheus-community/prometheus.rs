// Export actual Go OpenBlock validation order and lazy chunk access.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}
func read(p string) []byte { b, e := os.ReadFile(p); must(e); return b }

type probe struct {
	Ref      uint64 `json:"ref"`
	Error    bool   `json:"error"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}
type testCase struct {
	Name   string            `json:"name"`
	Files  map[string]string `json:"files"`
	Dirs   []string          `json:"dirs"`
	Error  string            `json:"error"`
	Size   int64             `json:"size"`
	Chunks []probe           `json:"chunks"`
}

func classify(e error) string {
	if e == nil {
		return ""
	}
	s := e.Error()
	switch {
	case strings.Contains(s, "invalid character") || strings.Contains(s, "end of JSON input"):
		return "json"
	case strings.Contains(s, "unexpected meta file version"):
		return "metadata-version"
	case strings.Contains(s, "unknown index file version"):
		return "index-version"
	case strings.Contains(s, "invalid chunk format version"):
		return "segment-version"
	case strings.Contains(s, "invalid tombstone format"):
		return "tombstones-version"
	case strings.Contains(s, "invalid magic number 11000001"):
		return "segment-magic"
	case strings.Contains(s, "invalid magic number 22000001"):
		return "index-magic"
	case strings.Contains(s, "invalid magic number 33000001"):
		return "tombstones-magic"
	case strings.Contains(s, "checksum did not match"):
		return "checksum"
	case strings.Contains(s, "invalid size"):
		return "short"
	case strings.Contains(s, "mmap") || strings.Contains(s, "open ") || strings.Contains(s, "read "):
		return "io"
	default:
		return "unknown:" + s
	}
}
func run(c testCase) (out testCase) {
	out = c
	out.Chunks = []probe{}
	dir, e := os.MkdirTemp("", "block-open-go-")
	must(e)
	defer os.RemoveAll(dir)
	for _, d := range c.Dirs {
		must(os.MkdirAll(filepath.Join(dir, d), 0755))
	}
	for name, h := range c.Files {
		p := filepath.Join(dir, name)
		must(os.MkdirAll(filepath.Dir(p), 0755))
		b, e := hex.DecodeString(h)
		must(e)
		must(os.WriteFile(p, b, 0644))
	}
	defer func() {
		if recover() != nil {
			out.Error = "panic"
		}
	}()
	b, e := tsdb.OpenBlock(slog.New(slog.NewTextHandler(io.Discard, nil)), dir, nil, tsdb.DefaultPostingsDecoderFactory)
	out.Error = classify(e)
	if e != nil {
		return out
	}
	defer func() { must(b.Close()) }()
	out.Size = b.Size()
	cr, e := b.Chunks()
	must(e)
	defer func() { must(cr.Close()) }()
	for _, ref := range []uint64{8} {
		p := probe{Ref: ref}
		ch, _, e := cr.ChunkOrIterable(chunks.Meta{Ref: chunks.ChunkRef(ref)})
		p.Error = e != nil
		if e == nil {
			p.Encoding = uint8(ch.Encoding())
			p.Hex = hex.EncodeToString(ch.Bytes())
		}
		out.Chunks = append(out.Chunks, p)
	}
	return out
}
func main() {
	if len(os.Args) != 3 || runtime.Version() != "go1.26.10" {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL; requires Go 1.26.10")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong revision")
	}
	base := filepath.Join(os.Args[1], "testdata/tsdb/query")
	orig := map[string][]byte{}
	for _, n := range []string{"meta.json", "index", "chunks/000001", "tombstones"} {
		orig[n] = read(filepath.Join(base, n))
	}
	makeCase := func(name, meta, dir, seg, idx, tomb string) testCase {
		c := testCase{Name: name, Files: map[string]string{}, Dirs: []string{}}
		for path, mode := range map[string]string{"meta.json": meta, "index": idx, "tombstones": tomb} {
			b := append([]byte(nil), orig[path]...)
			switch mode {
			case "good":
			case "missing":
				continue
			case "directory":
				c.Dirs = append(c.Dirs, path)
				continue
			case "empty":
				b = nil
			case "json":
				b = []byte("{")
			case "version":
				if path == "meta.json" {
					b = []byte(`{"version":2}`)
				} else if path == "index" {
					b[4] = 255
				} else {
					b[4] = 8
				}
			case "magic":
				if path == "index" {
					copy(b[:4], []byte{0x22, 0, 0, 1})
				} else {
					copy(b[:4], []byte{0x33, 0, 0, 1})
				}
			case "crc":
				b[len(b)-1] ^= 1
			case "version-crc":
				b[4] = 8
				b[len(b)-1] ^= 1
			default:
				panic(mode)
			}
			c.Files[path] = hex.EncodeToString(b)
		}
		if dir == "missing" {
			return c
		}
		if dir == "file" {
			c.Files["chunks"] = "00"
			return c
		}
		c.Dirs = append(c.Dirs, "chunks")
		if dir == "empty" {
			return c
		}
		b := append([]byte(nil), orig["chunks/000001"]...)
		switch seg {
		case "good":
		case "empty":
			b = nil
		case "short":
			b = b[:7]
		case "magic":
			copy(b[:4], []byte{0x11, 0, 0, 1})
		case "version":
			b[4] = 9
		case "padding":
			copy(b[5:8], []byte{7, 8, 9})
		case "payload":
			b[12] ^= 1
		case "header-only":
			b = b[:8]
		default:
			panic(seg)
		}
		c.Files["chunks/000001"] = hex.EncodeToString(b)
		return c
	}
	cases := []testCase{}
	for _, m := range []string{"good", "json", "version", "missing"} {
		for _, s := range []string{"good", "empty", "short", "magic", "version", "padding", "payload", "header-only"} {
			for _, i := range []string{"good", "version", "missing", "magic"} {
				for _, t := range []string{"good", "version", "crc", "magic"} {
					cases = append(cases, makeCase(fmt.Sprintf("cross-%s-%s-%s-%s", m, s, i, t), m, "normal", s, i, t))
				}
			}
		}
	}
	for _, dir := range []string{"missing", "file", "empty"} {
		for _, i := range []string{"good", "version", "missing"} {
			for _, t := range []string{"good", "crc"} {
				cases = append(cases, makeCase(fmt.Sprintf("directory-%s-%s-%s", dir, i, t), "good", dir, "good", i, t))
			}
		}
	}
	for _, file := range []string{"meta.json", "index", "tombstones", "chunks/000001"} {
		for _, mode := range []string{"empty", "directory"} {
			c := makeCase(file+"-"+mode, "good", "normal", "good", "good", "good")
			delete(c.Files, file)
			if mode == "directory" {
				c.Dirs = append(c.Dirs, file)
			} else {
				c.Files[file] = ""
			}
			cases = append(cases, c)
		}
	}
	for _, first := range []string{"good", "magic", "short", "version"} {
		for _, later := range []string{"empty", "directory", "good", "magic", "short"} {
			c := makeCase("two-"+first+"-"+later, "good", "normal", first, "good", "good")
			if later == "directory" {
				c.Dirs = append(c.Dirs, "chunks/000002")
			} else {
				d := makeCase("", "good", "normal", later, "good", "good")
				c.Files["chunks/000002"] = d.Files["chunks/000001"]
			}
			cases = append(cases, c)
		}
	}
	for _, name := range []string{"0", "1", "02", "2", "10", "18446744073709551615", "18446744073709551616", "+1", "-1", "unused"} {
		c := makeCase("name-"+name, "good", "normal", "good", "good", "good")
		c.Files["chunks/"+name] = hex.EncodeToString(orig["chunks/000001"])
		cases = append(cases, c)
	}
	for _, file := range []string{"index", "chunks/000001"} {
		for n := 1; n <= 10; n++ {
			c := makeCase(fmt.Sprintf("truncate-%s-%d", file, n), "good", "normal", "good", "good", "good")
			c.Files[file] = hex.EncodeToString(orig[file][:n])
			cases = append(cases, c)
		}
	}
	for n := 4; n < 8; n++ {
		c := makeCase(fmt.Sprintf("short-bad-magic-%d", n), "good", "normal", "magic", "good", "good")
		c.Files["chunks/000001"] = c.Files["chunks/000001"][:n*2]
		cases = append(cases, c)
	}
	c := makeCase("tombstone-version-crc", "good", "normal", "good", "good", "version-crc")
	cases = append(cases, c)
	out, e := os.OpenFile(os.Args[2], os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(e)
	defer out.Close()
	enc := json.NewEncoder(out)
	for _, c := range cases {
		result := run(c)
		if strings.HasPrefix(result.Error, "unknown:") || result.Error == "panic" {
			panic(result.Name + ": " + result.Error)
		}
		must(enc.Encode(result))
	}
}
