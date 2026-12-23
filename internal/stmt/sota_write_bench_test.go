package stmt

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/tableaccess"
)

func TestSOTAWriteEngineZeroAllocsAndHashSetGrow(t *testing.T) {
	// 1. Cold single-row Rows.fill allocates nothing (uses inline oneKey/oneFound).
	keys1 := []string{"k1"}
	var coldRows Rows
	if allocs := testing.AllocsPerRun(500, func() {
		coldRows = Rows{Keys: keys1, size: 1}
		coldRows.fill()
		if len(coldRows.keys) != 1 || len(coldRows.found) != 1 {
			panic("bad single-row fill")
		}
		coldRows.end()
	}); allocs != 0 {
		t.Fatalf("cold 1-row Rows.fill allocs = %.1f, want 0", allocs)
	}

	// 2. Cold hashSet up to 8 entries fits in inline[16] with zero allocations.
	small := []uint64{1, 2, 3, 4, 5, 6, 7, 8}
	var coldSet hashSet
	if allocs := testing.AllocsPerRun(500, func() {
		coldSet = hashSet{}
		coldSet.add(small)
		if !coldSet.has(small[:1]) || !coldSet.has(small[7:]) || coldSet.has([]uint64{99}) || coldSet.has([]uint64{0}) {
			panic("hashSet lookup mismatch")
		}
		if !coldSet.isInline() {
			panic("expected inline hashSet")
		}
		coldSet.reset()
	}); allocs != 0 {
		t.Fatalf("cold 8-entry hashSet allocs = %.1f, want 0", allocs)
	}

	// 3. hashSet growth past inline[16] preserves every entry across exact pow2 sizing.
	var s hashSet
	for i := uint64(1); i <= 40; i++ {
		s.add([]uint64{i * 0x9e3779b97f4a7c15})
	}
	if s.isInline() || len(s.slots) != 128 {
		t.Fatalf("grown hashSet: isInline=%v len=%d, want false and 128", s.isInline(), len(s.slots))
	}
	for i := uint64(1); i <= 40; i++ {
		if !s.has([]uint64{i * 0x9e3779b97f4a7c15}) {
			t.Fatalf("missing grown hashSet entry %d", i)
		}
	}
	s.reset()
	if s.has([]uint64{0x9e3779b97f4a7c15}) {
		t.Fatal("reset hashSet retained entry")
	}

	// 4. Warm Log.Changed + Replay allocates nothing (including >127-byte varint fields).
	ctx := context.Background()
	var batch tableaccess.Changes
	keyShort := []byte("pk:0001")
	docShort := []byte(`{"id":1,"name":"ana","score":42}`)
	docLong := make([]byte, 200)
	for i := range docLong {
		docLong[i] = byte('a' + (i % 26))
	}
	for range 16 {
		batch.Insert(keyShort, docShort)
		batch.Update(keyShort, docShort, keyShort, docLong)
		batch.Delete(keyShort, docLong)
	}
	var log Log
	defer log.Close()
	nopSink := func(context.Context, *tableaccess.Changes) error { return nil }
	if err := log.Changed(ctx, &batch); err != nil {
		t.Fatal(err)
	}
	if err := log.Replay(ctx, nopSink); err != nil {
		t.Fatal(err)
	}
	log.block = log.block[:0]
	if allocs := testing.AllocsPerRun(500, func() {
		log.block = log.block[:0]
		if err := log.Changed(ctx, &batch); err != nil {
			panic(err)
		}
		if err := log.Replay(ctx, nopSink); err != nil {
			panic(err)
		}
	}); allocs != 0 {
		t.Fatalf("warm Log.Changed+Replay allocs = %.1f, want 0", allocs)
	}
}

func BenchmarkLogChangedReplay(b *testing.B) {
	ctx := context.Background()
	var batch tableaccess.Changes
	key := []byte("pk:0001")
	doc := []byte(`{"id":1,"name":"ana","score":42}`)
	for range 64 {
		batch.Update(key, doc, key, doc)
	}
	var log Log
	defer log.Close()
	nop := func(context.Context, *tableaccess.Changes) error { return nil }
	_ = log.Changed(ctx, &batch)
	_ = log.Replay(ctx, nop)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		log.block = log.block[:0]
		if err := log.Changed(ctx, &batch); err != nil {
			b.Fatal(err)
		}
		if err := log.Replay(ctx, nop); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRowsFillBatch(b *testing.B) {
	keys := make([]string, 256)
	for i := range keys {
		keys[i] = "pk:000000000001"
	}
	var r Rows
	r.Keys = keys
	r.size = 64
	r.fill()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		r.at = 0
		r.size = 64
		r.fill()
	}
}

func BenchmarkUpsertHashSet(b *testing.B) {
	hashes := []uint64{11, 22, 33, 44, 55, 66, 77, 88}
	var s hashSet
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		s.reset()
		s.add(hashes)
		if !s.has(hashes[4:5]) {
			b.Fatal("missing")
		}
	}
}
