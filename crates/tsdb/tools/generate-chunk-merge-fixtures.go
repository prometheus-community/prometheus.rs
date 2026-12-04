// Export direct compacting chunk-merger output and source failures.
// Run from Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
package main

import (
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func must(e error) {
	if e != nil {
		panic(e)
	}
}

type payload struct {
	Min      int64  `json:"min"`
	Max      int64  `json:"max"`
	Encoding uint8  `json:"encoding"`
	Hex      string `json:"hex"`
}

func pack(m chunks.Meta) payload {
	return payload{m.MinTime, m.MaxTime, uint8(m.Chunk.Encoding()), hex.EncodeToString(m.Chunk.Bytes())}
}
func unpack(p payload) chunks.Meta {
	b, e := hex.DecodeString(p.Hex)
	must(e)
	c, e := chunkenc.FromData(chunkenc.Encoding(p.Encoding), b)
	must(e)
	return chunks.Meta{MinTime: p.Min, MaxTime: p.Max, Chunk: c}
}

type source struct {
	Chunks []payload `json:"chunks"`
	Error  string    `json:"error"`
}
type iterator struct {
	source
	index int
}

func (i *iterator) Next() bool      { i.index++; return i.index < len(i.Chunks) }
func (i *iterator) At() chunks.Meta { return unpack(i.Chunks[i.index]) }
func (i *iterator) Err() error {
	if i.index >= len(i.Chunks) && i.Error != "" {
		return errors.New(i.Error)
	}
	return nil
}

type result struct {
	Name     string    `json:"name"`
	Encoding uint8     `json:"encoding"`
	Sources  []source  `json:"sources"`
	Chunks   []payload `json:"chunks"`
	Error    string    `json:"error"`
}

func run(name string, inputs []source, enc chunkenc.Encoding) result {
	out := result{Name: name, Encoding: uint8(enc), Sources: inputs, Chunks: []payload{}}
	ss := []storage.ChunkSeries{}
	for _, s := range inputs {
		ss = append(ss, &storage.ChunkSeriesEntry{Lset: labels.EmptyLabels(), ChunkIteratorFn: func(chunks.Iterator) chunks.Iterator { return &iterator{source: s, index: -1} }})
	}
	if len(ss) == 0 {
		return out
	}
	var series storage.ChunkSeries
	if len(ss) == 1 {
		series = ss[0]
	} else {
		series = storage.NewCompactingChunkSeriesMergerWithFloatEncoding(storage.ChainedSeriesMerge, func() chunkenc.Encoding { return enc })(ss...)
	}
	it := series.Iterator(nil)
	for it.Next() {
		out.Chunks = append(out.Chunks, pack(it.At()))
	}
	if e := it.Err(); e != nil {
		out.Error = e.Error()
	}
	return out
}
func makeChunk(encoding uint8, start int64, n int, step int64, value float64) payload {
	c, e := chunkenc.NewEmptyChunk(chunkenc.Encoding(encoding))
	must(e)
	a, e := c.Appender()
	must(e)
	for i := 0; i < n; i++ {
		t := start + int64(i)*step
		st := int64(0)
		if encoding >= 4 {
			st = t - 1
			if st == 0 {
				st = -1
			}
		}
		switch encoding {
		case 1, 4:
			a.Append(st, t, value+float64(i))
		case 2, 5:
			h := &histogram.Histogram{Schema: 1, Count: uint64(value) + uint64(i) + 1, Sum: value + float64(i), PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []int64{int64(value) + int64(i) + 1}}
			var nc chunkenc.Chunk
			nc, _, a, e = a.AppendHistogram(nil, st, t, h, false)
			must(e)
			if nc != nil {
				panic("unexpected input split")
			}
		case 3, 6:
			h := &histogram.FloatHistogram{Schema: 1, Count: value + float64(i) + 1, Sum: value + float64(i), PositiveSpans: []histogram.Span{{Offset: 0, Length: 1}}, PositiveBuckets: []float64{value + float64(i) + 1}}
			var nc chunkenc.Chunk
			nc, _, a, e = a.AppendFloatHistogram(nil, st, t, h, false)
			must(e)
			if nc != nil {
				panic("unexpected input split")
			}
		}
	}
	return pack(chunks.Meta{MinTime: start, MaxTime: start + int64(n-1)*step, Chunk: c})
}
func main() {
	if len(os.Args) != 2 {
		panic("usage: generator OUTPUT_JSONL")
	}
	rev, e := exec.Command("git", "rev-parse", "HEAD").Output()
	must(e)
	if strings.TrimSpace(string(rev)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong revision")
	}
	f, e := os.OpenFile(os.Args[1], os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0644)
	must(e)
	defer f.Close()
	j := json.NewEncoder(f)
	emit := func(name string, ss []source) {
		for _, enc := range []chunkenc.Encoding{chunkenc.EncXOR, chunkenc.EncXOR2} {
			must(j.Encode(run(name, ss, enc)))
		}
	}
	emit("empty", []source{})
	for enc := uint8(1); enc <= 6; enc++ {
		for sources := 1; sources <= 8; sources++ {
			for _, mode := range []string{"duplicates", "unequal-ties", "linked", "separate", "mixed"} {
				ss := []source{}
				for i := 0; i < sources; i++ {
					kind := enc
					if mode == "mixed" {
						kind = uint8(i%6 + 1)
					}
					start := int64(10)
					value := float64(i * 1000)
					if mode == "duplicates" {
						value = 0
					}
					if mode == "linked" {
						start += int64(i) * 200
					}
					if mode == "separate" {
						start += int64(i) * 2000
					}
					first := makeChunk(kind, start, 250, 2, value)
					second := makeChunk(kind, start+700, 150, 2, value+500)
					ss = append(ss, source{Chunks: []payload{first, second}})
				}
				emit(fmt.Sprintf("encoding=%d/sources=%d/%s", enc, sources, mode), ss)
			}
		}
	}
	good := makeChunk(1, 10, 400, 2, 1)
	early := makeChunk(1, -100, 1, 1, 1)
	bad := makeChunk(1, 700, 10, 1, 1)
	bad.Hex = bad.Hex[:len(bad.Hex)-2]
	for _, ss := range [][]source{
		{{Chunks: []payload{}, Error: "first"}, {Chunks: []payload{good}, Error: "second"}},
		{{Chunks: []payload{early}, Error: "first"}, {Chunks: []payload{good}}},
		{{Chunks: []payload{early, good}, Error: "first"}, {Chunks: []payload{bad}, Error: "second"}},
		{{Chunks: []payload{early, good}}, {Chunks: []payload{bad}}},
		{{Chunks: []payload{bad}}, {Chunks: []payload{makeChunk(1, 2000, 1, 1, 1)}}},
		{{Chunks: []payload{bad}}},
		{{Chunks: []payload{}, Error: "first"}, {Chunks: []payload{}, Error: "second"}},
	} {
		emit(fmt.Sprintf("errors/%d", len(ss[0].Chunks))+fmt.Sprint(len(ss[1:]), ss[0].Error, ss[len(ss)-1].Error), ss)
	}
	// Declared metadata ends before sample data, making encoded remainders overlap later source chunks.
	short := good
	short.Max = 20
	emit("reinsert-remainder", []source{{Chunks: []payload{short, makeChunk(1, 300, 40, 2, 9000)}}, {Chunks: []payload{makeChunk(1, 10, 6, 2, 100)}}})
	// Identical bytes and bounds deduplicate even when the encoding tags differ.
	empty := payload{Min: 10, Max: 10, Encoding: 2, Hex: "000000"}
	other := empty
	other.Encoding = 3
	emit("encoding-tag-not-compared", []source{{Chunks: []payload{empty}}, {Chunks: []payload{other}}})
	must(f.Sync())
}
