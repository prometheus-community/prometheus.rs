// generate-wal-framing-fixtures writes deterministic records through Prometheus's WAL writer.
// Run from the pinned Prometheus checkout with an output directory argument.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

const commit = "bd517f6636ce1b6263dada9dfecb3fe92c84d96f"

func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-wal-framing-fixtures.go OUTPUT")
	}
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(head)) != commit {
		panic("Prometheus checkout does not match pinned commit " + commit)
	}
	out := os.Args[1]
	must(os.Mkdir(out, 0o755))
	noise := make([]byte, 70000)
	state := uint32(0x12345678)
	for i := range noise {
		state ^= state << 13
		state ^= state >> 17
		state ^= state << 5
		noise[i] = byte(state)
	}
	records := [][]byte{{}, []byte("hello"), bytes.Repeat([]byte("prometheus-tsdb\x00"), 8192), noise, []byte("tail")}
	manifest := map[string]any{"prometheus_commit": commit, "record_lengths": []int{}}
	lengths := make([]int, len(records))
	for i, record := range records {
		lengths[i] = len(record)
	}
	manifest["record_lengths"] = lengths
	hashes := map[string]string{}
	for _, codec := range []compression.Type{compression.None, compression.Snappy, compression.Zstd} {
		dir := filepath.Join(out, codec)
		writer, err := wlog.NewSize(slog.New(slog.NewTextHandler(io.Discard, nil)), nil, dir, 1024*1024, codec)
		must(err)
		must(writer.Log(records...))
		must(writer.Close())
		data, err := os.ReadFile(filepath.Join(dir, "00000000"))
		must(err)
		reader := wlog.NewReader(bytes.NewReader(data))
		for _, expected := range records {
			if !reader.Next() || !bytes.Equal(reader.Record(), expected) {
				panic("Go WAL roundtrip mismatch")
			}
		}
		if reader.Next() {
			panic("unexpected extra WAL record")
		}
		must(reader.Err())
		must(os.WriteFile(filepath.Join(out, codec+".wal"), data, 0o644))
		must(os.RemoveAll(dir))
		hashes[codec+".wal"] = fmt.Sprintf("%x", sha256.Sum256(data))
	}
	manifest["sha256"] = hashes
	data, err := json.MarshalIndent(manifest, "", "  ")
	must(err)
	must(os.WriteFile(filepath.Join(out, "manifest.json"), append(data, '\n'), 0o644))
}

func must(err error) {
	if err != nil {
		panic(err)
	}
}
