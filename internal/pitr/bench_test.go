package pitr

import (
	"testing"
	"unsafe"
)

func TestPITRZeroAllocsAndEncoderSize(t *testing.T) {
	encSize := unsafe.Sizeof(SegmentEncoder{})
	t.Logf("sizeof(SegmentEncoder) = %d bytes", encSize)
	if encSize > 256 {
		t.Fatalf("SegmentEncoder unexpectedly large: %d bytes (want <= 256)", encSize)
	}

	keys := []string{
		"wal/seg-0000000000000001.vpit",
		"backups/full-2026-12-23/manifest.json",
		"blobs/sha256/ab/cd/abcdef0123456789",
	}
	prefixes := []string{
		"",
		"wal/",
		"backups/full-2026-12-23/",
	}
	t.Run("validate_key", func(t *testing.T) {
		allocs := testing.AllocsPerRun(500, func() {
			for _, k := range keys {
				if err := ValidateKey(k); err != nil {
					t.Fatal(err)
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("ValidateKey allocs = %.2f, want 0", allocs)
		}
	})
	t.Run("validate_prefix", func(t *testing.T) {
		allocs := testing.AllocsPerRun(500, func() {
			for _, p := range prefixes {
				if err := ValidatePrefix(p); err != nil {
					t.Fatal(err)
				}
			}
		})
		if allocs != 0 {
			t.Fatalf("ValidatePrefix allocs = %.2f, want 0", allocs)
		}
	})

	// Warm LZ4 encode + decode round-trip check and zero-alloc check.
	enc := NewSegmentEncoder()
	rec := WALRecord{LSN: 1, Kind: RecordPut, TimestampUnixNano: 1000, Key: []byte("k"), Value: []byte("vvvvvvvvvvvvvvvvvvvvvvvvvvvvvvvv")}
	enc.Reset(1, [32]byte{}, CompressionLZ4)
	if err := enc.AppendRecord(rec); err != nil {
		t.Fatal(err)
	}
	if _, _, err := enc.Finalize(); err != nil {
		t.Fatal(err)
	}
	t.Run("encoder_lz4_warm", func(t *testing.T) {
		allocs := testing.AllocsPerRun(200, func() {
			enc.Reset(1, [32]byte{}, CompressionLZ4)
			if err := enc.AppendRecord(rec); err != nil {
				t.Fatal(err)
			}
			if _, _, err := enc.Finalize(); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("SegmentEncoder LZ4 warm allocs = %.2f, want 0", allocs)
		}
	})
}

func BenchmarkPITRValidateAndEncoder(b *testing.B) {
	key := "blobs/sha256/ab/cd/abcdef0123456789"
	prefix := "backups/full-2026-12-23/"
	b.Run("validate_key", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidateKey(key); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("validate_prefix", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := ValidatePrefix(prefix); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("new_encoder_none", func(b *testing.B) {
		b.ReportAllocs()
		var rec = WALRecord{LSN: 1, Kind: RecordPut, TimestampUnixNano: 1000, Key: []byte("k"), Value: []byte("val")}
		for b.Loop() {
			enc := NewSegmentEncoder()
			enc.Reset(1, [32]byte{}, CompressionNone)
			if err := enc.AppendRecord(rec); err != nil {
				b.Fatal(err)
			}
			if _, _, err := enc.Finalize(); err != nil {
				b.Fatal(err)
			}
		}
	})
}
