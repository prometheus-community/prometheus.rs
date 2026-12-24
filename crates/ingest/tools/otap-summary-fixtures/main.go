// Copyright The Prometheus Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Generates Go reference OTAP summary conversion fixtures by running Go Prometheus's
// `storage/remote/otlptranslator/prometheusremotewrite` (`addSummaryDataPoints`) over
// OTLP pmetric Summary payloads and emitting both the structured input points (with
// exact IEEE-754 bit patterns) and Go's exact appended series/samples.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"path/filepath"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/storage/remote/otlptranslator/prometheusremotewrite"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
)

type quantileInput struct {
	QuantileBits uint64 `json:"quantile_bits"`
	ValueBits    uint64 `json:"value_bits"`
}

type summaryPointInput struct {
	TimestampNs int64             `json:"timestamp_ns"`
	Count       uint64            `json:"count"`
	SumBits     uint64            `json:"sum_bits"`
	Flags       uint32            `json:"flags"`
	Attrs       map[string]string `json:"attrs,omitempty"`
	Quantiles   []quantileInput   `json:"quantiles"`
}

type summaryMetricInput struct {
	Name          string              `json:"name"`
	ResourceAttrs map[string]string   `json:"resource_attrs,omitempty"`
	ScopeName     string              `json:"scope_name,omitempty"`
	ScopeVersion  string              `json:"scope_version,omitempty"`
	ScopeSchema   string              `json:"scope_schema_url,omitempty"`
	ScopeAttrs    map[string]string   `json:"scope_attrs,omitempty"`
	DataPoints    []summaryPointInput `json:"data_points"`
}

type expectedRow struct {
	Name      string            `json:"name"`
	Timestamp int64             `json:"timestamp_ms"`
	ValueBits uint64            `json:"value_bits"`
	StaleNaN  bool              `json:"stale_nan"`
	Labels    map[string]string `json:"labels"`
}

type summaryFixture struct {
	PrometheusModule           string               `json:"prometheus_module"`
	PromoteResourceAttributes  []string             `json:"promote_resource_attributes"`
	PromoteScopeMetadata       bool                 `json:"promote_scope_metadata"`
	Metrics                    []summaryMetricInput `json:"metrics"`
	ExpectedRows               []expectedRow        `json:"expected_rows"`
}

type recordingAppender struct {
	rows []expectedRow
}

func (a *recordingAppender) Append(
	ref storage.SeriesRef,
	ls labels.Labels,
	_ int64,
	t int64,
	v float64,
	_ *histogram.Histogram,
	_ *histogram.FloatHistogram,
	_ storage.AppendV2Options,
) (storage.SeriesRef, error) {
	name := ls.Get(model.MetricNameLabel)
	lblMap := make(map[string]string, ls.Len())
	ls.Range(func(l labels.Label) {
		if l.Name != model.MetricNameLabel {
			lblMap[l.Name] = l.Value
		}
	})
	a.rows = append(a.rows, expectedRow{
		Name:      name,
		Timestamp: t,
		ValueBits: math.Float64bits(v),
		StaleNaN:  value.IsStaleNaN(v),
		Labels:    lblMap,
	})
	return ref, nil
}

func (a *recordingAppender) Commit() error   { return nil }
func (a *recordingAppender) Rollback() error { return nil }

func fbits(v float64) uint64 { return math.Float64bits(v) }

func buildInputs() []summaryMetricInput {
	negZero := math.Copysign(0, -1)
	return []summaryMetricInput{
		{
			Name: "rpc_duration_seconds",
			ResourceAttrs: map[string]string{
				"service.name":        "api",
				"service.namespace":   "prod",
				"service.instance.id": "pod-1",
				"env":                 "staging",
				"unpromoted":          "ignored",
			},
			DataPoints: []summaryPointInput{
				{
					// Zero quantiles with resource promotion and dp attrs.
					TimestampNs: 1_700_000_000_000_000_000,
					Count:       42,
					SumBits:     fbits(12.5),
					Flags:       0,
					Attrs:       map[string]string{"method": "GET"},
					Quantiles:   []quantileInput{},
				},
			},
		},
		{
			Name: "empty_summary",
			DataPoints: []summaryPointInput{
				{
					// Zero quantiles, zero count and sum, no attrs.
					TimestampNs: 1_700_000_001_000_000_000,
					Count:       0,
					SumBits:     fbits(0.0),
					Flags:       0,
					Quantiles:   []quantileInput{},
				},
			},
		},
		{
			Name: "http_request_duration_seconds",
			ResourceAttrs: map[string]string{
				"service.name": "gateway",
			},
			ScopeName:    "my.scope",
			ScopeVersion: "1.2.3",
			ScopeSchema:  "https://opentelemetry.io/schemas/1.26.0",
			ScopeAttrs:   map[string]string{"team": "core"},
			DataPoints: []summaryPointInput{
				{
					// Single quantile with scope metadata promotion and repeated attr pair (`route=/health`
					// reused on second timestamp below so quasi-delta exercises real delta runs).
					TimestampNs: 1_700_000_005_000_000_000,
					Count:       100,
					SumBits:     fbits(4.2),
					Flags:       0,
					Attrs:       map[string]string{"route": "/health"},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.5), ValueBits: fbits(0.042)},
					},
				},
				{
					// Second timestamp for the same summary series (verifies multi-timestamp coalescing
					// and quasi-delta repeated attribute runs).
					TimestampNs: 1_700_000_020_000_000_000,
					Count:       150,
					SumBits:     fbits(6.3),
					Flags:       0,
					Attrs:       map[string]string{"route": "/health"},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.5), ValueBits: fbits(0.055)},
					},
				},
			},
		},
		{
			Name: "query.latency.seconds",
			ResourceAttrs: map[string]string{
				"service.name": "querier",
			},
			DataPoints: []summaryPointInput{
				{
					// Several quantiles including FormatFloat edge cases (`1e-7`, `1/3`, `-0.0`)
					// and an existing `quantile` dp attr overwritten on quantile series.
					TimestampNs: 1_700_000_010_000_000_000,
					Count:       1000,
					SumBits:     fbits(123.456),
					Flags:       0,
					Attrs: map[string]string{
						"engine":   "promql",
						"quantile": "from_dp_attr",
					},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.0), ValueBits: fbits(0.001)},
						{QuantileBits: fbits(0.5), ValueBits: fbits(0.05)},
						{QuantileBits: fbits(0.9), ValueBits: fbits(0.12)},
						{QuantileBits: fbits(0.95), ValueBits: fbits(0.25)},
						{QuantileBits: fbits(0.99), ValueBits: fbits(0.5)},
						{QuantileBits: fbits(0.999), ValueBits: fbits(1.25)},
						{QuantileBits: fbits(1.0), ValueBits: fbits(2.5)},
						{QuantileBits: fbits(1e-7), ValueBits: fbits(0.0001)},
						{QuantileBits: fbits(1.0 / 3.0), ValueBits: fbits(0.03)},
						{QuantileBits: fbits(negZero), ValueBits: fbits(0.0)},
						// Exact shortest-decimal midpoints: Go strconv.FormatFloat breaks ties to even
						// (`0.5000076293945312`, `-0.5000076293945312`), whereas Rust Display rounds up.
						{QuantileBits: 0x3fe0001000000000, ValueBits: fbits(0.11)},
						{QuantileBits: 0xbfe0001000000000, ValueBits: fbits(0.12)},
					},
				},
			},
		},
		{
			Name:      "scope_clear_summary",
			ScopeName: "svc",
			// ScopeVersion and ScopeSchema intentionally omitted: Go clears colliding
			// `otel_scope_version` / `otel_scope_schema_url` dp attributes.
			DataPoints: []summaryPointInput{
				{
					TimestampNs: 1_700_000_012_000_000_000,
					Count:       2,
					SumBits:     fbits(1.5),
					Flags:       0,
					Attrs: map[string]string{
						"route":                 "/health",
						"otel_scope_version":    "dp_override",
						"otel_scope_schema_url": "dp_schema",
					},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.5), ValueBits: fbits(0.75)},
					},
				},
			},
		},
		{
			Name: "special_float_summary",
			DataPoints: []summaryPointInput{
				{
					// +Inf sum, large uint64 count (> 2^53), and special quantile values.
					TimestampNs: 1_700_000_015_000_000_000,
					Count:       (uint64(1) << 53) + 1,
					SumBits:     fbits(math.Inf(1)),
					Flags:       0,
					Attrs:       map[string]string{"case": "inf_and_nan_vals"},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.5), ValueBits: fbits(math.Inf(-1))},
						{QuantileBits: fbits(0.9), ValueBits: fbits(math.Inf(1))},
						{QuantileBits: fbits(0.99), ValueBits: fbits(math.NaN())},
						{QuantileBits: fbits(1.0), ValueBits: fbits(negZero)},
					},
				},
				{
					// -Inf sum and special quantile labels (`NaN`, `+Inf`, `-Inf`).
					TimestampNs: 1_700_000_020_000_000_000,
					Count:       7,
					SumBits:     fbits(math.Inf(-1)),
					Flags:       0,
					Attrs:       map[string]string{"case": "special_quantile_labels"},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(math.NaN()), ValueBits: fbits(1.5)},
						{QuantileBits: fbits(math.Inf(1)), ValueBits: fbits(2.5)},
						{QuantileBits: fbits(math.Inf(-1)), ValueBits: fbits(-3.5)},
					},
				},
				{
					// Regular quiet NaN sum and negative quantile value.
					TimestampNs: 1_700_000_025_000_000_000,
					Count:       3,
					SumBits:     fbits(math.NaN()),
					Flags:       0,
					Attrs:       map[string]string{"case": "nan_sum"},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.5), ValueBits: fbits(-12.5)},
					},
				},
				{
					// Negative zero sum with zero quantiles.
					TimestampNs: 1_700_000_030_000_000_000,
					Count:       0,
					SumBits:     fbits(negZero),
					Flags:       0,
					Attrs:       map[string]string{"case": "neg_zero_sum"},
					Quantiles:   []quantileInput{},
				},
			},
		},
		{
			Name: "stale_summary",
			ResourceAttrs: map[string]string{
				"service.name": "worker",
			},
			DataPoints: []summaryPointInput{
				{
					// NO_RECORDED_VALUE with 0 quantiles -> _sum and _count become StaleNaN.
					TimestampNs: 1_700_000_035_000_000_000,
					Count:       50,
					SumBits:     fbits(99.0),
					Flags:       uint32(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true)),
					Attrs:       map[string]string{"case": "stale_zero_quantiles"},
					Quantiles:   []quantileInput{},
				},
				{
					// NO_RECORDED_VALUE with several quantiles -> _sum, _count, and all quantiles become StaleNaN.
					TimestampNs: 1_700_000_040_000_000_000,
					Count:       10,
					SumBits:     fbits(123.0),
					Flags:       uint32(pmetric.DefaultDataPointFlags.WithNoRecordedValue(true)),
					Attrs:       map[string]string{"case": "stale_multi_quantiles"},
					Quantiles: []quantileInput{
						{QuantileBits: fbits(0.5), ValueBits: fbits(1.0)},
						{QuantileBits: fbits(0.9), ValueBits: fbits(2.0)},
						{QuantileBits: fbits(0.99), ValueBits: fbits(3.0)},
					},
				},
			},
		},
	}
}

func buildPmetric(inputs []summaryMetricInput) pmetric.Metrics {
	md := pmetric.NewMetrics()
	for _, m := range inputs {
		rm := md.ResourceMetrics().AppendEmpty()
		for k, v := range m.ResourceAttrs {
			rm.Resource().Attributes().PutStr(k, v)
		}
		sm := rm.ScopeMetrics().AppendEmpty()
		if m.ScopeName != "" {
			sm.Scope().SetName(m.ScopeName)
		}
		if m.ScopeVersion != "" {
			sm.Scope().SetVersion(m.ScopeVersion)
		}
		if m.ScopeSchema != "" {
			sm.SetSchemaUrl(m.ScopeSchema)
		}
		for k, v := range m.ScopeAttrs {
			sm.Scope().Attributes().PutStr(k, v)
		}

		metric := sm.Metrics().AppendEmpty()
		metric.SetName(m.Name)
		summary := metric.SetEmptySummary()
		for _, ptIn := range m.DataPoints {
			pt := summary.DataPoints().AppendEmpty()
			pt.SetTimestamp(pcommon.Timestamp(ptIn.TimestampNs))
			pt.SetCount(ptIn.Count)
			pt.SetSum(math.Float64frombits(ptIn.SumBits))
			pt.SetFlags(pmetric.DataPointFlags(ptIn.Flags))
			for k, v := range ptIn.Attrs {
				pt.Attributes().PutStr(k, v)
			}
			for _, qIn := range ptIn.Quantiles {
				qv := pt.QuantileValues().AppendEmpty()
				qv.SetQuantile(math.Float64frombits(qIn.QuantileBits))
				qv.SetValue(math.Float64frombits(qIn.ValueBits))
			}
		}
	}
	return md
}

func main() {
	outDir := flag.String("out", ".", "output directory for generated OTAP summary fixtures")
	flag.Parse()

	inputs := buildInputs()
	md := buildPmetric(inputs)

	app := &recordingAppender{}
	conv := prometheusremotewrite.NewPrometheusConverter(app)
	promote := []string{"env"}
	settings := prometheusremotewrite.Settings{
		AllowUTF8:                 true,
		AddMetricSuffixes:         false,
		DisableTargetInfo:         true,
		PromoteResourceAttributes: prometheusremotewrite.NewPromoteResourceAttributes(config.OTLPConfig{
			PromoteResourceAttributes: promote,
		}),
		PromoteScopeMetadata:      true,
	}

	if _, err := conv.FromMetrics(context.Background(), md, settings); err != nil {
		panic(fmt.Errorf("FromMetrics failed: %w", err))
	}

	fixture := summaryFixture{
		PrometheusModule:          "github.com/prometheus/prometheus@v0.317.0",
		PromoteResourceAttributes: promote,
		PromoteScopeMetadata:      true,
		Metrics:                   inputs,
		ExpectedRows:              app.rows,
	}

	data, err := json.MarshalIndent(fixture, "", "  ")
	if err != nil {
		panic(err)
	}
	data = append(data, '\n')

	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		panic(err)
	}
	outPath := filepath.Join(*outDir, "summaries.json")
	if err := os.WriteFile(outPath, data, 0o644); err != nil {
		panic(err)
	}
	fmt.Printf("wrote %s (%d metrics, %d expected rows)\n", outPath, len(inputs), len(app.rows))
}
