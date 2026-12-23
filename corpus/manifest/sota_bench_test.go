package manifest

import "testing"

func BenchmarkIsReservedControlName(b *testing.B) {
	names := []string{"segment-0001.bin", "CURRENT", "pins", "manifest-12.json", "foo.tmp", "delta_0007.vdt"}
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		sink = isReservedControlName(names[i%len(names)])
	}
	_ = sink
}

func BenchmarkIsWindowsReservedName(b *testing.B) {
	names := []string{"segment-0001.bin", "com1.txt", "lpt9", "nul", "delta_0007.vdt", "stats.vlxs"}
	b.ReportAllocs()
	b.ResetTimer()
	var sink bool
	for i := 0; i < b.N; i++ {
		sink = isWindowsReservedName(names[i%len(names)])
	}
	_ = sink
}

func BenchmarkParsePinFilename(b *testing.B) {
	name := "42-0123456789abcdef.pin"
	b.ReportAllocs()
	b.ResetTimer()
	var ok bool
	for i := 0; i < b.N; i++ {
		_, ok = parsePinFilename(name)
	}
	if !ok {
		b.Fatal("expected valid pin filename")
	}
}
