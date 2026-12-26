package ext

import "testing"

func BenchmarkManagerIsEnabled(b *testing.B) {
	m := setupBenchManager(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if !m.IsEnabled("pg_stat_statements") {
			b.Fatal("expected enabled")
		}
	}
}

func BenchmarkManagerLookupScalarMixedCase(b *testing.B) {
	m := setupBenchManager(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, ok := m.LookupScalar("Cosine_Distance"); !ok {
			b.Fatal("missing")
		}
	}
}

func BenchmarkManagerRestore(b *testing.B) {
	src := setupBenchManager(b)
	img, err := src.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m := NewManager()
		if err := m.Restore(img); err != nil {
			b.Fatal(err)
		}
	}
}
