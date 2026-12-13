package main

import (
	"testing"
	"time"
)

func durations(ms ...int) []time.Duration {
	out := make([]time.Duration, len(ms))
	for i, m := range ms {
		out[i] = time.Duration(m) * time.Millisecond
	}
	return out
}

func TestPercentileNearestRank(t *testing.T) {
	s := durations(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
	cases := map[float64]time.Duration{
		0:   1 * time.Millisecond,
		10:  1 * time.Millisecond,
		11:  2 * time.Millisecond,
		50:  5 * time.Millisecond,
		95:  10 * time.Millisecond,
		99:  10 * time.Millisecond,
		100: 10 * time.Millisecond,
	}
	for p, want := range cases {
		if got := percentile(s, p); got != want {
			t.Errorf("p%v = %v, want %v", p, got, want)
		}
	}
	if got := percentile(nil, 50); got != 0 {
		t.Errorf("empty percentile = %v", got)
	}
	one := durations(7)
	for _, p := range []float64{1, 50, 99} {
		if got := percentile(one, p); got != 7*time.Millisecond {
			t.Errorf("single-sample p%v = %v", p, got)
		}
	}
}

func TestPercentileHundredSamples(t *testing.T) {
	s := make([]time.Duration, 100)
	for i := range s {
		s[i] = time.Duration(i+1) * time.Microsecond
	}
	for p, want := range map[float64]time.Duration{50: 50, 95: 95, 99: 99} {
		if got := percentile(s, p); got != want*time.Microsecond {
			t.Errorf("p%v = %v, want %v", p, got, want*time.Microsecond)
		}
	}
}

func TestSummarize(t *testing.T) {
	samples := durations(9, 1, 5, 3, 7)
	st := summarize(samples, 2, time.Second)
	if st.Ops != 5 || st.Errors != 2 {
		t.Fatalf("ops/errors = %d/%d", st.Ops, st.Errors)
	}
	if st.MinNS != int64(time.Millisecond) || st.MaxNS != int64(9*time.Millisecond) {
		t.Fatalf("min/max = %d/%d", st.MinNS, st.MaxNS)
	}
	if st.P50NS != int64(5*time.Millisecond) || st.MeanNS != int64(5*time.Millisecond) {
		t.Fatalf("p50/mean = %d/%d", st.P50NS, st.MeanNS)
	}
	if st.Throughput != 5 {
		t.Fatalf("throughput = %v", st.Throughput)
	}
	if empty := summarize(nil, 3, time.Second); empty.Ops != 0 || empty.P99NS != 0 || empty.Errors != 3 {
		t.Fatalf("empty summary = %+v", empty)
	}
}

func TestRatio(t *testing.T) {
	if got := ratio(300, 100); got != 3 {
		t.Fatalf("ratio = %v", got)
	}
	if ratio(0, 100) != 0 || ratio(100, 0) != 0 {
		t.Fatal("missing side must yield 0")
	}
}
