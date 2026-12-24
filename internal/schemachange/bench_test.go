package schemachange

import (
	"testing"
)

func BenchmarkCaptureHeaderAndSealCodec(b *testing.B) {
	cfg := CaptureConfig{
		Operation:        [32]byte{1},
		PlanDigest:       [32]byte{2},
		BindingDigest:    [32]byte{3},
		ManifestDigest:   [32]byte{4},
		SchemaGeneration: 1,
		MaxRecords:       16,
		MaxBytes:         headerBytes + entryBytes*4,
	}
	pub := Publication{
		Applied: 1, Term: 1, Ownership: 1, Routing: 1, Route: 1,
		EntryDigest: [32]byte{5}, DataDigest: [32]byte{6},
	}
	cursor := Cursor{Publication: pub, Digest: [32]byte{7}}
	buf := make([]byte, 0, headerBytes+entryBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		buf, err = appendHeader(buf[:0], cfg, pub)
		if err != nil {
			b.Fatal(err)
		}
		if _, _, _, err = openHeader(buf); err != nil {
			b.Fatal(err)
		}
		buf, err = appendSeal(buf[:0], cursor)
		if err != nil {
			b.Fatal(err)
		}
		if _, err = openSeal(buf, cursor); err != nil {
			b.Fatal(err)
		}
	}
}

func TestCaptureHeaderAndSealZeroAllocs(t *testing.T) {
	cfg := CaptureConfig{
		Operation:        [32]byte{1},
		PlanDigest:       [32]byte{2},
		BindingDigest:    [32]byte{3},
		ManifestDigest:   [32]byte{4},
		SchemaGeneration: 1,
		MaxRecords:       16,
		MaxBytes:         headerBytes + entryBytes*4,
	}
	pub := Publication{
		Applied: 1, Term: 1, Ownership: 1, Routing: 1, Route: 1,
		EntryDigest: [32]byte{5}, DataDigest: [32]byte{6},
	}
	cursor := Cursor{Publication: pub, Digest: [32]byte{7}}
	buf := make([]byte, 0, headerBytes+entryBytes)
	if allocs := testing.AllocsPerRun(200, func() {
		var err error
		buf, err = appendHeader(buf[:0], cfg, pub)
		if err != nil {
			t.Fatal(err)
		}
		if _, _, _, err = openHeader(buf); err != nil {
			t.Fatal(err)
		}
		buf, err = appendSeal(buf[:0], cursor)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = openSeal(buf, cursor); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("capture header+seal round-trip allocs = %.1f, want 0", allocs)
	}
}
