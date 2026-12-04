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

package harness_test

import (
	"bytes"
	"log/slog"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/common/promslog"
	"github.com/stretchr/testify/require"

	"github.com/prometheus/prometheus/model/rulefmt"
	"github.com/prometheus/prometheus/promql/parser"
)

// Tests that construct rulefmt.Error and rulefmt.WrappedError stay in
// prometheus/prometheus/model/rulefmt. Those fields are not exported, so the
// tests only compile inside that package.

var (
	testParser = parser.NewParser(parser.Options{})
	testLogger = promslog.NewNopLogger()
)

// testdata returns a fixture from the crate testdata directory.
//
// The Rust tests join CARGO_MANIFEST_DIR and "testdata". This joins the
// directory above the harness source, which is that same testdata directory.
func testdata(name string) string {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		panic("cannot locate go-harness source")
	}
	return filepath.Join(filepath.Dir(file), "..", "testdata", name)
}

func TestParseFileSuccess(t *testing.T) {
	_, errs := rulefmt.ParseFile(testdata("test.yaml"), false, model.UTF8Validation, testParser, testLogger)
	require.Empty(t, errs, "unexpected errors parsing file")

	_, errs = rulefmt.ParseFile(testdata("utf-8_lname.good.yaml"), false, model.UTF8Validation, testParser, testLogger)
	require.Empty(t, errs, "unexpected errors parsing file")
	_, errs = rulefmt.ParseFile(testdata("utf-8_annotation.good.yaml"), false, model.UTF8Validation, testParser, testLogger)
	require.Empty(t, errs, "unexpected errors parsing file")
	_, errs = rulefmt.ParseFile(testdata("legacy_validation_annotation.good.yaml"), false, model.LegacyValidation, testParser, testLogger)
	require.Empty(t, errs, "unexpected errors parsing file")
}

func TestParseFileSuccessWithAliases(t *testing.T) {
	exprString := `sum without(instance) (rate(errors_total[5m]))
/
sum without(instance) (rate(requests_total[5m]))
`
	rgs, errs := rulefmt.ParseFile(testdata("test_aliases.yaml"), false, model.UTF8Validation, testParser, testLogger)
	require.Empty(t, errs, "unexpected errors parsing file")
	for _, rg := range rgs.Groups {
		require.Equal(t, "HighAlert", rg.Rules[0].Alert)
		require.Equal(t, "critical", rg.Rules[0].Labels["severity"])
		require.Equal(t, "stuff's happening with {{ $.labels.service }}", rg.Rules[0].Annotations["description"])

		require.Equal(t, "new_metric", rg.Rules[1].Record)

		require.Equal(t, "HighAlert", rg.Rules[2].Alert)
		require.Equal(t, "critical", rg.Rules[2].Labels["severity"])
		require.Equal(t, "stuff's happening with {{ $.labels.service }}", rg.Rules[2].Annotations["description"])

		require.Equal(t, "HighAlert2", rg.Rules[3].Alert)
		require.Equal(t, "critical", rg.Rules[3].Labels["severity"])

		for _, rule := range rg.Rules {
			require.Equal(t, exprString, rule.Expr)
		}
	}
}

func TestParseFileFailure(t *testing.T) {
	for _, c := range []struct {
		filename             string
		errMsg               string
		nameValidationScheme model.ValidationScheme
	}{
		{
			filename: "duplicate_grp.bad.yaml",
			errMsg:   "groupname: \"yolo\" is repeated in the same file",
		},
		{
			filename: "bad_expr.bad.yaml",
			errMsg:   "parse error",
		},
		{
			filename: "record_and_alert.bad.yaml",
			errMsg:   "only one of 'record' and 'alert' must be set",
		},
		{
			filename: "no_rec_alert.bad.yaml",
			errMsg:   "one of 'record' or 'alert' must be set",
		},
		{
			filename: "noexpr.bad.yaml",
			errMsg:   "field 'expr' must be set in rule",
		},
		{
			filename: "invalid_record_name.bad.yaml",
			errMsg:   "braces present in the recording rule name; should it be in expr?: strawberry{flavor=\"sweet\"}",
		},
		{
			filename: "bad_field.bad.yaml",
			errMsg:   "field annotation not found",
		},
		{
			filename: "invalid_label_name.bad.yaml",
			errMsg:   "invalid label name",
		},
		{
			filename: "record_and_for.bad.yaml",
			errMsg:   "invalid field 'for' in recording rule",
		},
		{
			filename: "record_and_keep_firing_for.bad.yaml",
			errMsg:   "invalid field 'keep_firing_for' in recording rule",
		},
		{
			filename:             "legacy_validation_annotation.bad.yaml",
			nameValidationScheme: model.LegacyValidation,
			errMsg:               "invalid annotation name: ins-tance",
		},
	} {
		t.Run(c.filename, func(t *testing.T) {
			if c.nameValidationScheme == model.UnsetValidation {
				c.nameValidationScheme = model.UTF8Validation
			}
			_, errs := rulefmt.ParseFile(testdata(c.filename), false, c.nameValidationScheme, testParser, testLogger)
			require.NotEmpty(t, errs, "Expected error parsing %s but got none", c.filename)
			require.ErrorContainsf(t, errs[0], c.errMsg, "Expected error for %s.", c.filename)
		})
	}
}

func TestTemplateParsing(t *testing.T) {
	tests := []struct {
		ruleString string
		shouldPass bool
	}{
		{
			ruleString: `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
`,
			shouldPass: true,
		},
		{
			ruleString: `
groups:
- name: example
  labels:
    team: myteam
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
`,
			shouldPass: true,
		},
		{
			// `$label` instead of `$labels`.
			ruleString: `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $label.instance }} down"
`,
			shouldPass: false,
		},
		{
			// `$this_is_wrong`.
			ruleString: `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "{{$this_is_wrong}}"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
`,
			shouldPass: false,
		},
		{
			// `$labels.quantile * 100`.
			ruleString: `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
      description: "{{$labels.quantile * 100}}"
`,
			shouldPass: false,
		},
	}

	for _, tst := range tests {
		rgs, errs := rulefmt.Parse([]byte(tst.ruleString), false, model.UTF8Validation, testParser, testLogger)
		require.NotNil(t, rgs, "Rule parsing, rule=\n"+tst.ruleString)
		passed := (tst.shouldPass && len(errs) == 0) || (!tst.shouldPass && len(errs) > 0)
		require.True(t, passed, "Rule validation failed, rule=\n"+tst.ruleString)
	}
}

func TestUniqueErrorNodes(t *testing.T) {
	group := `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up ===== 0
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $labels.instance }} down"
  - alert: InstanceUp
    expr: up ===== 1
    for: 5m
    labels:
      severity: "page"
    annotations:
      summary: "Instance {{ $labels.instance }} up"
`
	_, errs := rulefmt.Parse([]byte(group), false, model.UTF8Validation, testParser, testLogger)
	require.Len(t, errs, 2, "Expected two errors")
	require.NotEqual(t, errs[0].Error(), errs[1].Error(), "errors should point at different rules")
}

func TestMultiDocParse(t *testing.T) {
	const (
		valid = `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
`
		multi = `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
---
groups:
- name: example2
  rules:
  - alert: InstanceDown2
    expr: up == 0
`
		multiEmpty = `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
---
`
		invalid = `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    labels: [
`
	)

	var buf bytes.Buffer
	bufLogger := slog.New(slog.NewTextHandler(&buf, nil))

	rgs, errs := rulefmt.Parse([]byte(valid), false, model.UTF8Validation, testParser, bufLogger)
	require.Empty(t, errs)
	require.NotNil(t, rgs)
	require.Len(t, rgs.Groups, 1)
	require.NotContains(t, buf.String(), "Multiple document yaml rules files are not supported")
	buf.Reset()

	rgs, errs = rulefmt.Parse([]byte(multi), false, model.UTF8Validation, testParser, bufLogger)
	require.Empty(t, errs)
	require.NotNil(t, rgs)
	require.Len(t, rgs.Groups, 1)
	require.Contains(t, buf.String(), "Multiple document yaml rules files are not supported")
	buf.Reset()

	rgs, errs = rulefmt.Parse([]byte(multiEmpty), false, model.UTF8Validation, testParser, bufLogger)
	require.Empty(t, errs)
	require.NotNil(t, rgs)
	require.Len(t, rgs.Groups, 1)
	require.Contains(t, buf.String(), "Multiple document yaml rules files are not supported")
	buf.Reset()

	// A syntax error in a single document must not be reported as a second document.
	rgs, errs = rulefmt.Parse([]byte(invalid), false, model.UTF8Validation, testParser, bufLogger)
	require.NotEmpty(t, errs)
	require.Nil(t, rgs)
	require.NotContains(t, buf.String(), "Multiple document yaml rules files are not supported")
}

func TestRecordingRuleMetadataFields(t *testing.T) {
	t.Run("valid recording rule metadata", func(t *testing.T) {
		for _, typ := range []model.MetricType{
			model.MetricTypeCounter,
			model.MetricTypeGauge,
			model.MetricTypeHistogram,
			model.MetricTypeGaugeHistogram,
			model.MetricTypeSummary,
			model.MetricTypeInfo,
			model.MetricTypeStateset,
			model.MetricTypeUnknown,
		} {
			t.Run("type="+string(typ), func(t *testing.T) {
				content := `
groups:
- name: example
  rules:
  - record: job:http_requests:rate5m
    expr: sum by (job) (rate(http_requests_total[5m]))
    metadata:
      help: Per-job HTTP request rate over 5 minutes.
      type: ` + string(typ) + `
      unit: requests_per_second
`
				rgs, errs := rulefmt.Parse([]byte(content), false, model.UTF8Validation, testParser, testLogger)
				require.Empty(t, errs)
				require.Len(t, rgs.Groups, 1)
				require.Len(t, rgs.Groups[0].Rules, 1)
				got := rgs.Groups[0].Rules[0]
				require.NotNil(t, got.Metadata)
				require.Equal(t, "Per-job HTTP request rate over 5 minutes.", got.Metadata.Help)
				require.Equal(t, typ, got.Metadata.Type)
				require.Equal(t, "requests_per_second", got.Metadata.Unit)
			})
		}
	})

	for _, tc := range []struct {
		name   string
		yaml   string
		errMsg string
	}{
		{
			name: "invalid metric type in recording rule",
			yaml: `
groups:
- name: example
  rules:
  - record: job:http_requests:rate5m
    expr: rate(http_requests_total[5m])
    metadata:
      type: untyped
`,
			errMsg: `8:13: group "example", rule 1, "job:http_requests:rate5m": invalid metric type "untyped" in recording rule`,
		},
		{
			name: "metadata in alerting rule",
			yaml: `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    metadata:
      help: Instance is down
`,
			errMsg: `8:7: group "example", rule 1, "InstanceDown": invalid field 'metadata' in alerting rule`,
		},
		{
			name: "empty metadata in alerting rule",
			yaml: `
groups:
- name: example
  rules:
  - alert: InstanceDown
    expr: up == 0
    metadata: {}
`,
			errMsg: `7:15: group "example", rule 1, "InstanceDown": invalid field 'metadata' in alerting rule`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, errs := rulefmt.Parse([]byte(tc.yaml), false, model.UTF8Validation, testParser, testLogger)
			require.Len(t, errs, 1)
			require.EqualError(t, errs[0], tc.errMsg)
		})
	}
}
