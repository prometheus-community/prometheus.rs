// Package harness runs the Prometheus rulefmt tests against this crate's fixtures.
//
// The tests call github.com/prometheus/prometheus/model/rulefmt. Fixture paths
// are resolved from this directory to ../testdata, which is the directory the
// Rust tests open through CARGO_MANIFEST_DIR/testdata.
package harness
