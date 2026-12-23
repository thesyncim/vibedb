package compact

import (
	"path/filepath"
	"testing"
)

func makeBenchRemap(n int) *OrdinalRemap {
	entries := make([]RemapEntry, n)
	for i := 0; i < n; i++ {
		entries[i] = RemapEntry{
			Old:        uint32(i * 2),
			New:        uint32(i),
			ExternalID: uint64(i+1) * 17,
			OldInBase:  i%3 != 0,
		}
	}
	r, err := newOrdinalRemap(1, 2, entries, uint32(n*2+10))
	if err != nil {
		panic(err)
	}
	return r
}

func BenchmarkNewOrdinalRemap10K(b *testing.B) {
	const n = 10000
	entries := make([]RemapEntry, n)
	for i := 0; i < n; i++ {
		entries[i] = RemapEntry{
			Old:        uint32((n - 1 - i) * 2),
			New:        uint32(n - 1 - i),
			ExternalID: uint64(n-i) * 17,
			OldInBase:  true,
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := newOrdinalRemap(1, 2, entries, uint32(n*2+10))
		if err != nil || r.Len() != n {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadRemapFile10K(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "remap.vrec")
	r := makeBenchRemap(10000)
	if err := r.WriteFile(path); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := ReadRemapFile(path, 1, 2)
		if err != nil || got.Len() != 10000 {
			b.Fatal(err)
		}
	}
}

func BenchmarkReadGraveyardFile10K(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "grave.vrec")
	ids := make([]uint64, 10000)
	for i := range ids {
		ids[i] = uint64(i+1) * 31
	}
	if err := WriteGraveyardFile(path, ids); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		got, err := ReadGraveyardFile(path)
		if err != nil || len(got) != 10000 {
			b.Fatal(err)
		}
	}
}

func BenchmarkVerifyGraveyard10K(b *testing.B) {
	const n = 10000
	beforeLive := &liveSet{removed: make([]uint64, n/2)}
	afterLive := &liveSet{docs: make([]Doc, n)}
	grave := make([]uint64, n)
	prevGrave := make([]uint64, n/2)
	for i := 0; i < n; i++ {
		afterLive.docs[i].ExternalID = uint64(i*2 + 1)
		grave[i] = uint64(i*2 + 2)
		if i < n/2 {
			prevGrave[i] = uint64(i*2 + 2)
			beforeLive.removed[i] = uint64((i+n/2)*2 + 2)
		}
	}
	opts := VerifyOptions{Graveyard: grave, PreviousGraveyard: prevGrave}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var rep EquivalenceReport
		verifyGraveyard(&rep, beforeLive, afterLive, opts)
		if !rep.GraveyardPreserved {
			b.Fatal(rep.Failures)
		}
	}
}
