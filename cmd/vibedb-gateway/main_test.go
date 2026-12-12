package main

import (
	"testing"
)

func TestGatewayCLIObservabilityFlagsValidation(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want int
	}{
		{
			name: "negative_sample_ratio",
			args: []string{"vibedb-gateway", "serve", "--otel-sample-ratio=-0.5"},
			want: 2,
		},
		{
			name: "sample_ratio_above_one",
			args: []string{"vibedb-gateway", "serve", "--otel-sample-ratio=1.2"},
			want: 2,
		},
		{
			name: "negative_stat_statements_max",
			args: []string{"vibedb-gateway", "serve", "--stat-statements-max=-1"},
			want: 2,
		},
		{
			name: "valid_observability_flags_missing_catalog_returns_usage_exit_2",
			args: []string{
				"vibedb-gateway", "serve",
				"--otel-endpoint=http://127.0.0.1:4318/v1/traces",
				"--otel-service-name=vibedb-gw-cli",
				"--otel-sample-ratio=0.5",
				"--stat-statements-max=1024",
				"--peer-observability-endpoint=http://127.0.0.1:9101",
			},
			want: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := runProfiled(tc.args); got != tc.want {
				t.Fatalf("runProfiled(%v) = %d, want %d", tc.args, got, tc.want)
			}
		})
	}
}
