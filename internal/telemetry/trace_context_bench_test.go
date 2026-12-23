package telemetry

import "testing"

func TestParseTracestateZeroAllocsAndTrailingComma(t *testing.T) {
	got, err := ParseTracestate("a=1,")
	if err != nil || got != "a=1" {
		t.Fatalf("trailing comma: got=%q err=%v", got, err)
	}
	got, err = ParseTracestate("a=1,,b=2")
	if err != nil || got != "a=1,b=2" {
		t.Fatalf("empty middle member: got=%q err=%v", got, err)
	}
	if _, err := ParseTracestate("a=1,b=2,a=3"); err == nil {
		t.Fatal("expected duplicate key error")
	}
	const sample = "vendor1=foo,vendor2=bar,tenant@sys=baz,k4=v4,k5=v5,k6=v6"
	if allocs := testing.AllocsPerRun(500, func() {
		out, err := ParseTracestate(sample)
		if err != nil || out != sample {
			t.Fatalf("unexpected: out=%q err=%v", out, err)
		}
	}); allocs != 0 {
		t.Fatalf("ParseTracestate canonical allocated %.2f", allocs)
	}
}

func BenchmarkParseTracestate(b *testing.B) {
	const canonical = "vendor1=foo,vendor2=bar,tenant@sys=baz,k4=v4,k5=v5,k6=v6"
	const padded = "  vendor1=foo , vendor2=bar , tenant@sys=baz , k4=v4 , k5=v5 , k6=v6  "
	b.Run("canonical", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseTracestate(canonical); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("padded", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if _, err := ParseTracestate(padded); err != nil {
				b.Fatal(err)
			}
		}
	})
}
