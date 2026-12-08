// generate-scalar-replay-fixtures exports scalar appender sizes and replay cuts.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/record"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"github.com/prometheus/prometheus/tsdb/wlog"
	"github.com/prometheus/prometheus/util/compression"
)

func must(err error) {
	if err != nil {
		panic(err)
	}
}
func write(path string, value any) {
	b, err := json.MarshalIndent(value, "", "  ")
	must(err)
	must(os.WriteFile(path, append(b, '\n'), 0644))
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
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(dest, b, 0644)
	}))
}

type point struct {
	Time  int64  `json:"time"`
	Start int64  `json:"start"`
	Bits  string `json:"bits"`
	Bytes int    `json:"bytes,omitempty"`
}
type sizeCase struct {
	Name     string  `json:"name"`
	Encoding uint8   `json:"encoding"`
	Points   []point `json:"points"`
}
type chunk struct {
	Min   int64 `json:"min"`
	Max   int64 `json:"max"`
	Count int   `json:"count"`
}
type query struct {
	Start     int64 `json:"start"`
	End       int64 `json:"end"`
	Untrimmed bool  `json:"untrimmed"`
	Present   bool  `json:"present"`
	Positions []int `json:"positions"`
}
type series struct {
	Name    string  `json:"name"`
	Chunks  []chunk `json:"chunks"`
	Queries []query `json:"queries"`
}
type replayCase struct {
	Encoding uint8    `json:"encoding"`
	Target   int      `json:"target"`
	Range    int64    `json:"range"`
	Series   []series `json:"series"`
}

func points(name string) []record.RefSample {
	result := []record.RefSample{}
	t := int64(10000)
	if name == "negative" {
		t = -3000
	}
	state := uint64(0x12345678)
	n := 600
	if name == "constant" {
		n = 9000
	}
	if name == "random" {
		n = 1200
	}
	for i := 0; i < n; i++ {
		state = state*6364136223846793005 + 1442695040888963407
		st := int64(0)
		v := math.Float64bits(float64(i % 17))
		switch name {
		case "constant":
			t++
			v = math.Float64bits(1)
		case "random":
			if i < 40 {
				t += 1000
			} else {
				t++
			}
			v = state
		case "jitter":
			t += []int64{1, 10, 500}[i%3]
			v = uint64(1) << uint(i%64)
		case "starts":
			t += 13
			st = t - int64((state>>32)%100000)
			if i%31 == 0 {
				st = 0
			}
		case "stale":
			t += 10
			v = []uint64{0x7ff0000000000002, 0x7ff0000000000002, 0x8000000000000000, 0x7ff8000000001234, 1}[i%5]
		default:
			t += 10
			st = 1
		}
		result = append(result, record.RefSample{T: t, ST: st, V: math.Float64frombits(v)})
	}
	return result
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: go run generate-scalar-replay-fixtures.go OUTPUT_DIRECTORY")
	}
	rev, err := exec.Command("git", "rev-parse", "HEAD").Output()
	must(err)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	out := os.Args[1]
	must(os.MkdirAll(out, 0755))
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	names := []string{"regular", "constant", "random", "jitter", "starts", "stale", "negative", "deleted"}
	sizes := []sizeCase{}
	for _, encoding := range []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2} {
		for _, name := range names {
			c, err := chunkenc.NewEmptyChunk(encoding)
			must(err)
			a, err := c.Appender()
			must(err)
			r := sizeCase{Name: name, Encoding: uint8(encoding), Points: []point{}}
			for _, p := range points(name) {
				a.Append(p.ST, p.T, p.V)
				r.Points = append(r.Points, point{Time: p.T, Start: p.ST, Bits: fmt.Sprintf("%016x", math.Float64bits(p.V)), Bytes: len(c.Bytes())})
			}
			sizes = append(sizes, r)
		}
	}
	write(filepath.Join(out, "sizes.json"), sizes)
	wal, err := wlog.NewSize(logger, nil, filepath.Join(out, "input/wal"), 32768, compression.None)
	must(err)
	enc := record.Encoder{EnableSTStorage: true}
	for i, name := range names {
		ref := chunks.HeadSeriesRef(i + 1)
		must(wal.Log(enc.Series([]record.RefSeries{{Ref: ref, Labels: labels.FromStrings("__name__", name)}}, nil)))
		ps := points(name)
		for j := range ps {
			ps[j].Ref = ref
		}
		must(wal.Log(enc.Samples(ps, nil)))
		if name == "deleted" {
			must(wal.Log(enc.Tombstones([]tombstones.Stone{{Ref: storage.SeriesRef(ref), Intervals: tombstones.Intervals{{Mint: ps[0].T, Maxt: ps[40].T}, {Mint: ps[350].T, Maxt: ps[len(ps)-1].T}}}}, nil)))
		}
	}
	must(wal.Close())
	results := []replayCase{}
	for _, encoding := range []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2} {
		for _, target := range []int{1, 4, 120, 10000} {
			for _, width := range []int64{500, 7200000} {
				temp, err := os.MkdirTemp("", "scalar-replay-go-")
				must(err)
				copyDir(filepath.Join(out, "input"), temp)
				opts := tsdb.DefaultOptions()
				opts.NoLockfile = true
				opts.WALSegmentSize = 32768
				opts.WALReplayConcurrency = 1
				opts.HeadChunksWriteQueueSize = 0
				opts.SamplesPerChunk = target
				opts.MinBlockDuration = width
				opts.MaxBlockDuration = width
				opts.FloatChunkEncoding = encoding
				opts.EnableSTStorage = encoding == chunkenc.EncXOR2
				db, err := tsdb.Open(temp, logger, nil, opts, nil)
				must(err)
				db.DisableCompactions()
				ir, err := db.Head().Index()
				must(err)
				cr, err := db.Head().Chunks()
				must(err)
				r := replayCase{Encoding: uint8(encoding), Target: target, Range: width, Series: []series{}}
				for _, name := range names {
					s := series{Name: name, Chunks: []chunk{}, Queries: []query{}}
					p, err := ir.Postings(context.Background(), "__name__", name)
					must(err)
					if !p.Next() {
						panic("missing series")
					}
					var b labels.ScratchBuilder
					var metas []chunks.Meta
					must(ir.Series(p.At(), &b, &metas))
					for _, m := range metas {
						c, it, err := cr.ChunkOrIterable(m)
						must(err)
						if it != nil {
							panic("unexpected iterable")
						}
						iter := c.Iterator(nil)
						ch := chunk{Min: math.MaxInt64, Max: math.MinInt64}
						for iter.Next() != chunkenc.ValNone {
							ch.Min = min(ch.Min, iter.AtT())
							ch.Max = max(ch.Max, iter.AtT())
							ch.Count++
						}
						must(iter.Err())
						s.Chunks = append(s.Chunks, ch)
					}
					must(p.Err())
					input := points(name)
					positions := map[int64]int{}
					for i, p := range input {
						positions[p.T] = i
					}
					first, last := input[0].T, input[len(input)-1].T
					middle := input[len(input)/2].T
					for _, bounds := range [][2]int64{{first, last + 1}, {first, first + 1}, {first + 1, first + 2}, {middle, middle + 1}, {last, last + 1}, {last + 1, last + 2}} {
						for _, untrimmed := range []bool{false, true} {
							q := query{Start: bounds[0], End: bounds[1], Untrimmed: untrimmed, Positions: []int{}}
							reader, err := db.Querier(q.Start, q.End-1)
							must(err)
							set := reader.Select(context.Background(), true, &storage.SelectHints{Start: q.Start, End: q.End - 1, DisableTrimming: untrimmed}, labels.MustNewMatcher(labels.MatchEqual, "__name__", name))
							for set.Next() {
								q.Present = true
								it := set.At().Iterator(nil)
								for it.Next() != chunkenc.ValNone {
									t, v := it.At()
									position, ok := positions[t]
									if !ok {
										panic("unknown timestamp")
									}
									expectedST := int64(0)
									if encoding == chunkenc.EncXOR2 {
										expectedST = input[position].ST
									}
									if math.Float64bits(v) != math.Float64bits(input[position].V) || it.AtST() != expectedST {
										panic(fmt.Sprintf("Go sample differs: encoding=%d target=%d range=%d name=%s time=%d position=%d gotST=%d expectedST=%d gotBits=%016x expectedBits=%016x", encoding, target, width, name, t, position, it.AtST(), expectedST, math.Float64bits(v), math.Float64bits(input[position].V)))
									}
									q.Positions = append(q.Positions, position)
								}
								must(it.Err())
							}
							must(set.Err())
							must(reader.Close())
							s.Queries = append(s.Queries, q)
						}
					}
					r.Series = append(r.Series, s)
				}
				must(ir.Close())
				must(cr.Close())
				must(db.Close())
				must(os.RemoveAll(temp))
				results = append(results, r)
			}
		}
	}
	write(filepath.Join(out, "expected.json"), results)
}
