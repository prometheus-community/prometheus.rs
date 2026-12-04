// Export Go metadata decoding and OpenBlock acceptance without reproducing decoding.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/prometheus/prometheus/tsdb"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func quote(s string) string { b, e := json.Marshal(s); must(e); return string(b) }
func main() {
	if len(os.Args) != 3 {
		panic("usage: generator RUST_REPOSITORY OUTPUT_JSONL")
	}
	if runtime.Version() != "go1.26.10" {
		panic("requires go1.26.10")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}
	tmp, e := os.MkdirTemp("", "metadata-oracle-")
	must(e)
	defer os.RemoveAll(tmp)
	must(os.Mkdir(filepath.Join(tmp, "chunks"), 0755))
	for _, name := range []string{"index", "tombstones", "chunks/000001"} {
		b, e := os.ReadFile(filepath.Join(os.Args[1], "testdata/tsdb/query", name))
		must(e)
		must(os.WriteFile(filepath.Join(tmp, name), b, 0644))
	}
	f, e := os.OpenFile(os.Args[2], os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
	must(e)
	defer f.Close()
	enc := json.NewEncoder(f)
	count := 0
	emit := func(input string) {
		var meta tsdb.BlockMeta
		err := json.Unmarshal([]byte(input), &meta)
		var expected *tsdb.BlockMeta
		if err == nil {
			expected = &meta
		}
		must(os.WriteFile(filepath.Join(tmp, "meta.json"), []byte(input), 0644))
		b, openErr := tsdb.OpenBlock(nil, tmp, nil, nil)
		var size int64
		if b != nil {
			size = b.Size()
			must(b.Close())
		}
		must(enc.Encode(struct {
			Input     string          `json:"input"`
			Error     bool            `json:"error"`
			OpenError bool            `json:"open_error"`
			Meta      *tsdb.BlockMeta `json:"meta"`
			Size      int64           `json:"size"`
		}{hex.EncodeToString([]byte(input)), err != nil, openErr != nil, expected, size}))
		count++
	}
	for _, s := range []string{`{}`, `null`, `[]`, `true`, `0`, `"text"`, `{"version":1}`, `{"version":1,"minTime":20,"maxTime":-1}`, `{"version":1} {}`, `{"version":1,}`, `{"version":01}`, `{"version":+1}`, `{"version":1,"unknown":1e1000000}`} {
		emit(s)
	}
	values := []string{`null`, `true`, `false`, `0`, `-0`, `1`, `-1`, `1.0`, `-0.0`, `1e0`, `-0e0`, `9223372036854775807`, `-9223372036854775808`, `9223372036854775808`, `-9223372036854775809`, `18446744073709551615`, `18446744073709551616`, `1e1000`, `""`, `"1"`, `{}`, `[]`, `[null]`, `"00000000000000000000000000"`}
	fields := []string{"ulid", "minTime", "maxTime", "version", "stats", "compaction"}
	for _, key := range fields {
		for _, v := range values {
			for _, k := range []string{key, strings.ToUpper(key)} {
				emit(`{"version":1,` + quote(k) + `:` + v + `}`)
			}
		}
	}
	for _, key := range []string{"numSamples", "numFloatSamples", "numHistogramSamples", "numSeries", "numChunks", "numTombstones"} {
		for _, v := range values {
			emit(`{"version":1,"stats":{` + quote(key) + `:` + v + `}}`)
		}
	}
	for _, key := range []string{"level", "sources", "parents", "deletable", "failed", "hints"} {
		for _, v := range values {
			emit(`{"version":1,"compaction":{` + quote(key) + `:` + v + `}}`)
		}
	}
	for _, key := range []string{"ulid", "minTime", "maxTime"} {
		for _, v := range values {
			emit(`{"version":1,"compaction":{"parents":[{` + quote(key) + `:` + v + `}]}}`)
		}
	}
	for _, s := range []string{
		`"version":1,"version":null,"minTime":2,"MINTIME":null`,
		`"version":1,"stats":{"numSamples":9},"stats":{"numChunks":3},"stats":null`,
		`"version":1,"compaction":{"sources":["01arz3ndektsv4rrffq69g5fav"],"parents":[{"ulid":"01arz3ndektsv4rrffq69g5fav","minTime":5,"maxTime":10},{"minTime":99}],"hints":["x","y"]},"compaction":{"sources":[null],"parents":[{"maxTime":20},null],"hints":[null,"z"]}`,
		`"version":1,"compaction":{"parents":[{"minTime":1},{"minTime":2}],"parents":[{}],"parents":[{},{}]}`,
		`"version":1,"compaction":{"hints":["x","y"],"hints":["z"],"hints":[null,null]}`,
		`"version":1,"compaction":{"parents":[{"minTime":1},{"minTime":2}],"parents":[],"parents":[{},{}]}`,
		`"version":1,"compaction":{"hints":["x","y"],"hints":null,"hints":[null,null]}`,
		`"version":1,"ſtats":{"numſamples":23,"numChunKs":45}`,
		`"VERSION":1,"version":2,"Version":1`,
	} {
		emit(`{` + s + `}`)
	}
	for pos := 0; pos < 26; pos++ {
		for b := 0; b < 128; b++ {
			raw := []byte(strings.Repeat("0", 26))
			raw[pos] = byte(b)
			emit(`{"version":1,"ulid":` + quote(string(raw)) + `}`)
		}
	}
	for _, key := range []string{"ulid", "sources", "parents", "hints"} {
		for _, v := range []string{`"01arz3ndektsv4rrffq69g5fav"`, `"7zzzzzzzzzzzzzzzzzzzzzzzzz"`, `"80000000000000000000000000"`, `"0000000000000000000000000"`, `"000000000000000000000000é"`, `null`, `7`, `true`} {
			switch key {
			case "ulid":
				emit(`{"version":1,"ulid":` + v + `}`)
			case "parents":
				emit(`{"version":1,"compaction":{"parents":[{"ulid":` + v + `}]}}`)
			default:
				emit(`{"version":1,"compaction":{` + quote(key) + `:[` + v + `]}}`)
			}
		}
	}
	for _, s := range []string{`\ud800`, `\udc00`, `\ud800\udc00`, `\ud800\ud800`, `\ud800a`, `\udc00\ud800`, `\ud800\u1234`, `\uDFFF`, `\\ud800`, string([]byte{0xc0, 0x80}), string([]byte{0xe2, 0x82}), string([]byte{0xed, 0xa0, 0x80}), string([]byte{0xf4, 0x90, 0x80, 0x80})} {
		emit(`{"version":1,"compaction":{"hints":["` + s + `"]}}`)
		emit(`{"version":1,"` + s + `":null}`)
	}
	for _, n := range []int{127, 128, 129, 9998, 9999, 10000} {
		emit(`{"version":1,"unknown":` + strings.Repeat("[", n) + `0` + strings.Repeat("]", n) + `}`)
	}
	// Repeated arrays retain backing elements beyond their current length.
	for n := 1; n < 40; n++ {
		for cut := 0; cut <= n; cut++ {
			ps := make([]string, n)
			empty := make([]string, n)
			for i := range ps {
				ps[i] = fmt.Sprintf(`{"minTime":%d}`, i+1)
				empty[i] = `{}`
			}
			emit(`{"version":1,"compaction":{"parents":[` + strings.Join(ps, ",") + `],"parents":[` + strings.Join(empty[:cut], ",") + `],"parents":[` + strings.Join(empty, ",") + `]}}`)
		}
	}
	fmt.Println("cases", count)
}
