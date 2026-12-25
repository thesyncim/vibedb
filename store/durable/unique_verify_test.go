package durable

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
)

func TestUniqueIgnoredSetAndBulkUniqueZeroAlloc(t *testing.T) {
	var set uniqueIgnoredSet
	// Inline path (<= 16 distinct tiles).
	for i := range uint32(16) {
		set.add(i*7+1, uint64(1)<<(i&63))
	}
	set.add(8, uint64(1)<<40)
	if got := set.lookup(8); got != (uint64(1)<<1)|(uint64(1)<<40) {
		t.Fatalf("inline merge mismatch: got %x", got)
	}
	if got := set.lookup(9999); got != 0 {
		t.Fatalf("inline missing tile = %x, want 0", got)
	}

	// Spill path (> 16 distinct tiles) + resize.
	for i := uint32(16); i < 128; i++ {
		set.add(i*7+1, uint64(1)<<(i&63))
	}
	for i := range uint32(128) {
		want := uint64(1) << (i & 63)
		if i == 1 {
			want |= uint64(1) << 40
		}
		if got := set.lookup(i*7 + 1); got != want {
			t.Fatalf("spilled tile %d: got %x want %x", i*7+1, got, want)
		}
	}
	if got := set.lookup(1234567); got != 0 {
		t.Fatalf("spilled missing tile = %x, want 0", got)
	}

	allocs := alloctest.PerRun(50, func() {
		var s uniqueIgnoredSet
		for i := range uint32(16) {
			s.add(i, uint64(1)<<i)
		}
		for i := range uint32(16) {
			if s.lookup(i) != uint64(1)<<i {
				t.Fatal("mismatch")
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("uniqueIgnoredSet inline allocs = %v, want 0", allocs)
	}

	// validatePrimaryBulkUnique parity (unique + duplicate + NULL-exempt).
	opts, err := (Options{
		Indexes: []store.IndexDefinition{
			{Name: "u_email", Paths: []string{"/email"}, Unique: true},
		},
	}).normalized()
	if err != nil {
		t.Fatalf("options.normalized: %v", err)
	}
	uniqueRecs := make([]storeio.PrimaryGraphRecord, 64)
	for i := range uniqueRecs {
		val := fmt.Appendf(nil, `{"email":"user%04d@example.com"}`, i)
		if i%10 == 0 {
			val = []byte(`{"email":null}`)
		}
		uniqueRecs[i] = storeio.PrimaryGraphRecord{Value: byteview.String(val)}
	}
	if err := validatePrimaryBulkUnique(uniqueRecs, opts); err != nil {
		t.Fatalf("expected unique bulk set to pass, got %v", err)
	}
	dupRecs := append([]storeio.PrimaryGraphRecord(nil), uniqueRecs...)
	dupRecs[33] = storeio.PrimaryGraphRecord{Value: byteview.String([]byte(`{"email":"user0001@example.com"}`))}
	if err := validatePrimaryBulkUnique(dupRecs, opts); err == nil {
		t.Fatal("expected duplicate bulk set to fail")
	}
}

func BenchmarkUniqueIgnoredSetInline16(b *testing.B) {
	b.ReportAllocs()
	for range b.N {
		var s uniqueIgnoredSet
		for i := range uint32(16) {
			s.add(i*3, uint64(1)<<i)
		}
		for i := range uint32(16) {
			_ = s.lookup(i * 3)
		}
	}
}

func BenchmarkValidatePrimaryBulkUnique(b *testing.B) {
	opts, err := (Options{
		Indexes: []store.IndexDefinition{
			{Name: "u_email", Paths: []string{"/email"}, Unique: true},
		},
	}).normalized()
	if err != nil {
		b.Fatal(err)
	}
	for _, count := range []int{64, 1024} {
		recs := make([]storeio.PrimaryGraphRecord, count)
		for i := range recs {
			val := fmt.Appendf(nil, `{"email":"user%06d@example.com"}`, i)
			recs[i] = storeio.PrimaryGraphRecord{Value: byteview.String(val)}
		}
		b.Run(fmt.Sprintf("rows=%d", count), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if err := validatePrimaryBulkUnique(recs, opts); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
