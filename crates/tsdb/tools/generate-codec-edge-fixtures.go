// generate-codec-edge-fixtures emits JSON scalar codec payloads and exact sample oracles.
// Run from Prometheus commit bd517f6636ce1b6263dada9dfecb3fe92c84d96f.
// go run /path/to/prometheus.rs/crates/tsdb/tools/generate-codec-edge-fixtures.go > codec-edges.json.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"

	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

type point struct {
	st, t int64
	v     float64
}
type sample struct {
	Timestamp int64  `json:"timestamp"`
	Start     int64  `json:"start"`
	Bits      string `json:"bits"`
}
type fixture struct {
	Name     string   `json:"name"`
	Upstream string   `json:"upstream"`
	Encoding string   `json:"encoding"`
	Hex      string   `json:"hex"`
	Samples  []sample `json:"samples"`
}

func main() {
	head, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil || strings.TrimSpace(string(head)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("unexpected Prometheus checkout")
	}
	var out []fixture
	add := func(name, upstream string, points []point, xor2 bool) {
		var c chunkenc.Chunk = chunkenc.NewXORChunk()
		encoding := "xor"
		if xor2 {
			c = chunkenc.NewXOR2Chunk()
			encoding = "xor2"
		}
		app, err := c.Appender()
		if err != nil {
			panic(err)
		}
		f := fixture{Name: name, Upstream: upstream, Encoding: encoding}
		for i, p := range points {
			if i%10 == 0 {
				app, err = c.Appender()
				if err != nil {
					panic(err)
				}
			}
			app.Append(p.st, p.t, p.v)
			st := p.st
			if !xor2 {
				st = 0
			}
			f.Samples = append(f.Samples, sample{p.t, st, fmt.Sprintf("%016x", math.Float64bits(p.v))})
		}
		it := c.Iterator(nil)
		for _, p := range f.Samples {
			if it.Next() != chunkenc.ValFloat {
				panic("missing reference sample")
			}
			t, v := it.At()
			if t != p.Timestamp || it.AtST() != p.Start || fmt.Sprintf("%016x", math.Float64bits(v)) != p.Bits {
				panic("reference sample differs")
			}
		}
		if it.Next() != chunkenc.ValNone || it.Err() != nil {
			panic("reference iteration failed")
		}
		f.Hex = hex.EncodeToString(c.Bytes())
		out = append(out, f)
	}
	cases := []struct {
		name, upstream string
		p              []point
	}{
		{"large_dod_active_st", "TestXOR2LargeDodWithActiveST", []point{{0, 0, 1}, {900, 1000, 2}, {1000, 2000, 3}, {1047576, 1050576, 4}}},
		{"active_st_width_boundaries", "TestXOR2ActiveSTFastPathBoundaries", []point{{0, 1000, 1}, {1990, 2000, 1}, {2986, 3000, 1}, {3954, 4000, 1}, {4698, 5000, 1}}},
		{"active_st_13bit_dod", "TestXOR2ActiveST13BitDodValueUnchangedSTDeltaBranches", []point{{0, 1000, 1}, {0, 2000, 1}, {1500, 3000, 1}, {2500, 4001, 1}, {3497, 5003, 1}, {4467, 6004, 1}, {5212, 7007, 1}, {5915, 8008, 1}}},
		{"joint_unchanged_then_changed", "TestXOR2EncodeJointValueUnchangedThenChanged", []point{{0, 1000, 1}, {0, 2000, 2}, {0, 7096, 2}, {0, 12192, 3}}},
		{"constant_st_irregular_timestamps", "TestXOR2ConstantNonZeroSTFastPath", []point{{500, 1000, 1}, {500, 2000, 2}, {500, 3000, 2}, {500, 4050, 2}, {500, 5100, 3}}},
		{"active_st_dod_zero_value_change", "TestXOR2ActiveSTDodZeroValueChange", []point{{0, 1000, 1}, {500, 2000, 2}, {500, 3000, 3}, {500, 4000, 4}}},
		{"active_st_zero_delta", "TestXOR2ActiveSTDodZeroValueUnchangedZeroSTDelta", []point{{0, 1000, 1}, {0, 2000, 1}, {1500, 3000, 1}, {2500, 4000, 1}, {3500, 5000, 1}}},
		{"active_st_value_change_widths", "TestXOR2ActiveSTValueChangeInlineSTDeltaBranches", []point{{0, 1000, 1}, {0, 2000, 2}, {1500, 3000, 3}, {2500, 4000, 4}, {3497, 5000, 5}, {4466, 6000, 6}, {5211, 7000, 7}}},
		{"stale_nonzero_dod", "TestXOR2StaleWithDodNonZero", []point{{0, 1000, 1}, {0, 2000, 2}, {0, 3050, math.Float64frombits(0x7ff0000000000002)}, {0, 4050, 4}, {0, 5050, 5}}},
	}
	for _, c := range cases {
		add(c.name, c.upstream, c.p, true)
	}
	for _, kind := range []string{"zero", "constant", "late"} {
		var p []point
		for i := 0; i < 130; i++ {
			st := int64(0)
			if kind == "constant" {
				st = -100
			}
			if kind == "late" && i == 129 {
				st = 1290
			}
			p = append(p, point{st, int64(i*10 + 1), float64(i) * 1.5})
		}
		add("after_127_"+kind, "TestXOR2Chunk_MoreThan127Samples", p, true)
	}
	stale := math.Float64frombits(0x7ff0000000000002)
	for _, xor2 := range []bool{false, true} {
		add("stale_runs_restore_baseline", "TestXOR2WithStaleness", []point{{0, 0, stale}, {0, 1, stale}, {0, 2, 0}, {0, 3, 1}, {0, 4, stale}, {0, 5, stale}, {0, 6, 1}, {0, 7, 2}}, xor2)
		add("duplicate_timestamps", "TestChunk", []point{{0, -1, 0}, {0, -1, 1}, {0, 0, 2}, {0, 0, 3}, {0, 1, 4}}, xor2)
		var windows []point
		for i, b := range []uint64{0, 1, 3, 7, 0x8000000000000007, 0x8000000100000007, 0x8000000000000007, 0x7ff8000000001234, 0x7ff8000000001234, 0xffffffffffffffff, 0} {
			windows = append(windows, point{0, int64(i), math.Float64frombits(b)})
		}
		add("value_windows", "TestXOR2WindowSelection", windows, xor2)
		state := uint64(0x5eedc0de)
		t := int64(-1000000000)
		var p []point
		for i := 0; i < 300; i++ {
			state = state*6364136223846793005 + 1442695040888963407
			t += int64((state>>32)%10000) + 1
			st := t - 100
			p = append(p, point{st, t, math.Float64frombits(state)})
		}
		add("deterministic_mixed_300", "TestChunk", p, xor2)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(out); err != nil {
		panic(err)
	}
}
