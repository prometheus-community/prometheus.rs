// Probe Go tombstone insertion order with valid and reversed interval endpoints.
// Run in Prometheus bd517f6636ce1b6263dada9dfecb3fe92c84d96f with Go 1.26.10.
package main

import (
	"encoding/json"
	"fmt"
	"github.com/prometheus/prometheus/tsdb/tombstones"
	"math"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
)

func main() {
	if runtime.Version() != "go1.26.10" {
		panic("requires Go 1.26.10")
	}
	revision, err := exec.Command("git", "rev-parse", "HEAD").Output()
	if err != nil {
		panic(err)
	}
	if strings.TrimSpace(string(revision)) != "bd517f6636ce1b6263dada9dfecb3fe92c84d96f" {
		panic("wrong Prometheus revision")
	}

	values := []int64{-2, -1, 0, 1, 2, math.MinInt64, math.MaxInt64}
	pool := []tombstones.Interval{}
	for _, a := range values {
		for _, b := range values {
			pool = append(pool, tombstones.Interval{Mint: a, Maxt: b})
		}
	}
	total, unsortedStarts, unsortedEnds, orderDependent := 0, 0, 0, 0
	validCases, validOrderDependent := 0, 0
	examples := []any{}
	for _, a := range pool {
		for _, b := range pool {
			for _, c := range pool {
				input := []tombstones.Interval{a, b, c}
				valid, small := true, true
				for _, x := range input {
					valid = valid && x.Mint <= x.Maxt
					small = small && x.Mint >= -2 && x.Mint <= 2 && x.Maxt >= -2 && x.Maxt <= 2
				}
				if valid {
					validCases++
				}
				var out, reverse tombstones.Intervals
				for _, x := range input {
					out = out.Add(x)
				}
				for i := len(input) - 1; i >= 0; i-- {
					reverse = reverse.Add(input[i])
				}
				total++
				if !slices.IsSortedFunc(out, func(a, b tombstones.Interval) int {
					if a.Mint < b.Mint {
						return -1
					}
					if a.Mint > b.Mint {
						return 1
					}
					return 0
				}) {
					unsortedStarts++
				}
				if !slices.IsSortedFunc(out, func(a, b tombstones.Interval) int {
					if a.Maxt < b.Maxt {
						return -1
					}
					if a.Maxt > b.Maxt {
						return 1
					}
					return 0
				}) {
					unsortedEnds++
				}
				if !slices.Equal(out, reverse) {
					orderDependent++
					if valid {
						validOrderDependent++
					}
					if small && len(examples) < 5 {
						examples = append(examples, map[string]any{"input": input, "forward": out, "reverse": reverse})
					}
				}
			}
		}
	}
	e := json.NewEncoder(os.Stdout)
	e.SetIndent("", "  ")
	if err := e.Encode(map[string]any{"cases": total, "unsorted_starts": unsortedStarts, "unsorted_ends": unsortedEnds, "order_dependent": orderDependent, "valid_cases": validCases, "valid_order_dependent": validOrderDependent, "examples": examples}); err != nil {
		panic(err)
	}
	fmt.Fprintln(os.Stderr, "complete")
}
