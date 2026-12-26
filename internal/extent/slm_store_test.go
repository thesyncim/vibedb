package extent

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"
)

func TestSLM1Parity50kOpsZeroBloatAndFileTruncate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "slm1.bin")
	store, err := NewSlottedExtentStore(SLMConfig{
		ExtentSlots:     64,
		InitialCapacity: 12_000,
		ValBitWidth:     64,
		BackingPath:     path,
	})
	if err != nil {
		t.Fatalf("NewSlottedExtentStore: %v", err)
	}
	defer store.Close()

	ref := make(map[uint64]uint64, 12_000)
	rng := rand.New(rand.NewPCG(0x51A1C0DE, 0xBADC0FFE))

	// Phase 1: 50,000 mixed Put / Update / Delete / Get ops against Go map oracle.
	const keySpace = 12_000
	for step := range 50_000 {
		key := uint64(rng.IntN(keySpace))
		op := rng.IntN(100)
		switch {
		case op < 35: // Put / Upsert
			val := rng.Uint64()
			if err := store.Put(key, val); err != nil {
				t.Fatalf("step %d Put: %v", step, err)
			}
			ref[key] = val
		case op < 65: // Update in-place
			val := rng.Uint64()
			updated, err := store.Update(key, val)
			_, exists := ref[key]
			if exists && (err != nil || !updated) {
				t.Fatalf("step %d Update existing %d: updated=%v err=%v", step, key, updated, err)
			}
			if !exists && !errors.Is(err, ErrSLMNotFound) {
				t.Fatalf("step %d Update missing %d: updated=%v err=%v", step, key, updated, err)
			}
			if exists {
				ref[key] = val
			}
		case op < 80: // Delete + instant tail reclaim
			deleted, err := store.Delete(key)
			if err != nil {
				t.Fatalf("step %d Delete: %v", step, err)
			}
			_, exists := ref[key]
			if deleted != exists {
				t.Fatalf("step %d Delete %d: got %v want %v", step, key, deleted, exists)
			}
			delete(ref, key)
		default: // Get
			got, ok := store.Get(key)
			want, exists := ref[key]
			if ok != exists || (ok && got != want) {
				t.Fatalf("step %d Get %d: got (%d,%v) want (%d,%v)", step, key, got, ok, want, exists)
			}
		}
		if step%5000 == 4999 {
			if err := store.Seal(); err != nil {
				t.Fatalf("step %d Seal: %v", step, err)
			}
			if err := store.Verify(); err != nil {
				t.Fatalf("step %d Verify: %v", step, err)
			}
			if st := store.Stats(); st.BloatPct != 0 || st.DeadSlots != 0 {
				t.Fatalf("step %d bloat detected: %.4f%% dead=%d", step, st.BloatPct, st.DeadSlots)
			}
		}
	}

	// Exact full-map verification.
	if store.Len() != len(ref) {
		t.Fatalf("len=%d want %d", store.Len(), len(ref))
	}
	for k, want := range ref {
		got, ok := store.Get(k)
		if !ok || got != want {
			t.Fatalf("final Get(%d): got (%d,%v) want (%d,true)", k, got, ok, want)
		}
	}

	// Phase 2: Seal + serialize + reopen SLM1 + CTR1 archive round-trip.
	if err := store.Seal(); err != nil {
		t.Fatal(err)
	}
	rawSLM, err := store.SerializeInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSLM1(rawSLM)
	if err != nil {
		t.Fatalf("OpenSLM1: %v", err)
	}
	if reopened.Len() != len(ref) {
		t.Fatalf("reopened len=%d want %d", reopened.Len(), len(ref))
	}
	for k, want := range ref {
		got, ok := reopened.Get(k)
		if !ok || got != want {
			t.Fatalf("reopened Get(%d): got (%d,%v) want (%d,true)", k, got, ok, want)
		}
	}
	if err := reopened.Verify(); err != nil {
		t.Fatalf("reopened Verify: %v", err)
	}

	// Phase 3: CTR1 archive lossless round-trip.
	archive, arcStats, err := store.CompactArchiveInto(nil)
	if err != nil {
		t.Fatalf("CompactArchiveInto: %v", err)
	}
	t.Logf("CTR1 archive: rows=%d raw=%d B enc=%d B (%.2fx)",
		arcStats.RowCount, arcStats.RawBytes, len(archive),
		float64(arcStats.RawBytes)/float64(max(len(archive), 1)))
	restored, err := OpenArchive(archive)
	if err != nil {
		t.Fatalf("OpenArchive: %v", err)
	}
	if restored.Len() != len(ref) {
		t.Fatalf("restored len=%d want %d", restored.Len(), len(ref))
	}
	for k, want := range ref {
		got, ok := restored.Get(k)
		if !ok || got != want {
			t.Fatalf("restored Get(%d): got (%d,%v) want (%d,true)", k, got, ok, want)
		}
	}

	// Phase 4: Real 90% delete shrink via synchronous tail ftruncate (zero background tasks).
	var allKeys []uint64
	for k := range ref {
		allKeys = append(allKeys, k)
	}
	beforeInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	beforeBytes := beforeInfo.Size()
	toDelete := (len(allKeys) * 9) / 10
	for i := range toDelete {
		k := allKeys[i]
		ok, err := store.Delete(k)
		if err != nil || !ok {
			t.Fatalf("shrink Delete(%d): ok=%v err=%v", k, ok, err)
		}
		delete(ref, k)
	}
	afterInfo, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	afterBytes := afterInfo.Size()
	shrinkPct := 100.0 * float64(beforeBytes-afterBytes) / float64(beforeBytes)
	st := store.Stats()
	t.Logf("90%% delete shrink: file %d -> %d B (%.2f%% reclaimed), dead=%d, bloat=%.4f%%, extentsTruncated=%d",
		beforeBytes, afterBytes, shrinkPct, st.DeadSlots, st.BloatPct, st.ExtentsTruncated)
	if st.DeadSlots != 0 || st.BloatPct != 0 {
		t.Fatalf("expected 0 dead slots / 0%% bloat, got dead=%d bloat=%.4f%%", st.DeadSlots, st.BloatPct)
	}
	if shrinkPct < 88.0 {
		t.Fatalf("expected >=88%% real file shrink after 90%% deletes, got %.2f%%", shrinkPct)
	}
	if err := store.Verify(); err != nil {
		t.Fatalf("post-shrink Verify: %v", err)
	}
	for k, want := range ref {
		got, ok := store.Get(k)
		if !ok || got != want {
			t.Fatalf("post-shrink Get(%d): got (%d,%v) want (%d,true)", k, got, ok, want)
		}
	}
}

func TestSLM1OpenRejectsCorruptMetadata(t *testing.T) {
	store, err := NewSlottedExtentStore(SLMConfig{ExtentSlots: 16, InitialCapacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 32 {
		if err := store.Put(uint64(i*5+1), uint64(i*10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Seal(); err != nil {
		t.Fatal(err)
	}
	raw, err := store.SerializeInto(nil)
	if err != nil {
		t.Fatal(err)
	}

	resign := func(img []byte) []byte {
		cp := append([]byte(nil), img...)
		metaEnd := slmHeaderBytes + 2*slmExtMetaBytes
		bffLen := int(binary.LittleEndian.Uint32(cp[20:24]))
		lciLen := int(binary.LittleEndian.Uint32(cp[24:28]))
		hdrEnd := metaEnd + bffLen + lciLen
		binary.LittleEndian.PutUint32(cp[36:40], 0)
		hdrCRC := crc32.Checksum(cp[:hdrEnd], slmCRCTable)
		binary.LittleEndian.PutUint32(cp[36:40], hdrCRC)
		bodyEnd := len(cp) - slmCRCLen
		binary.LittleEndian.PutUint32(cp[bodyEnd:], crc32.Checksum(cp[:bodyEnd], slmCRCTable))
		return cp
	}

	// Inverted minKey > maxKey on extent 0.
	badMinMax := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint64(badMinMax[slmHeaderBytes+8:slmHeaderBytes+16], 999999)
	if _, err := OpenSLM1(resign(badMinMax)); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("minK>maxK err=%v, want ErrSLMCorrupt", err)
	}

	// Non-monotonic fences on sealed extent 1 (minKey <= ext0.maxKey).
	badFence := append([]byte(nil), raw...)
	m1 := slmHeaderBytes + slmExtMetaBytes
	binary.LittleEndian.PutUint64(badFence[m1+8:m1+16], 1)
	if _, err := OpenSLM1(resign(badFence)); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("non-monotonic fence err=%v, want ErrSLMCorrupt", err)
	}

	// Extent minKey greater than actual first key in IPM1 leaf.
	badMinActual := append([]byte(nil), raw...)
	binary.LittleEndian.PutUint64(badMinActual[slmHeaderBytes+8:slmHeaderBytes+16], 2)
	if _, err := OpenSLM1(resign(badMinActual)); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("extent minKey > actual key err=%v, want ErrSLMCorrupt", err)
	}
}

func TestSLM1FailClosedCorruption(t *testing.T) {
	store, err := NewSlottedExtentStore(SLMConfig{ExtentSlots: 16, InitialCapacity: 64})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 64 {
		if err := store.Put(uint64(i*7+1), uint64(i*100)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Seal(); err != nil {
		t.Fatal(err)
	}
	raw, err := store.SerializeInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenSLM1(raw[:len(raw)-1]); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("truncated SLM1 err=%v", err)
	}
	flip := append([]byte(nil), raw...)
	flip[len(flip)/2] ^= 0x40
	if _, err := OpenSLM1(flip); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("bit-flip SLM1 err=%v", err)
	}
	arc, _, err := store.CompactArchiveInto(nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenArchive(arc[:len(arc)-2]); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("truncated SLA1 err=%v", err)
	}
	arcFlip := append([]byte(nil), arc...)
	arcFlip[len(arcFlip)-1] ^= 1
	if _, err := OpenArchive(arcFlip); !errors.Is(err, ErrSLMCorrupt) {
		t.Fatalf("bit-flip SLA1 err=%v", err)
	}
}

func TestSLM1WarmZeroAllocs(t *testing.T) {
	const n = 2048
	store, err := NewSlottedExtentStore(SLMConfig{ExtentSlots: 64, InitialCapacity: n * 2})
	if err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if err := store.Put(uint64(i*3), uint64(i+10)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Seal(); err != nil {
		t.Fatal(err)
	}

	getAllocs := testing.AllocsPerRun(500, func() {
		v, ok := store.Get(uint64(512 * 3))
		if !ok || v != 522 {
			t.Fatalf("warm Get failed: %d %v", v, ok)
		}
	})
	if getAllocs != 0 {
		t.Fatalf("warm Get allocs = %.2f, want 0", getAllocs)
	}

	missAllocs := testing.AllocsPerRun(500, func() {
		if _, ok := store.Get(uint64(512*3 + 1)); ok {
			t.Fatalf("unexpected hit")
		}
	})
	if missAllocs != 0 {
		t.Fatalf("warm Get(miss) allocs = %.2f, want 0", missAllocs)
	}

	updAllocs := testing.AllocsPerRun(500, func() {
		ok, uErr := store.Update(uint64(100*3), 999_999)
		if uErr != nil || !ok {
			t.Fatalf("warm Update failed: %v %v", ok, uErr)
		}
	})
	if updAllocs != 0 {
		t.Fatalf("warm Update allocs = %.2f, want 0", updAllocs)
	}

	// Re-insert + Delete warm zero-alloc check.
	delKey := uint64((n - 1) * 3)
	var delToggle uint64
	delAllocs := testing.AllocsPerRun(500, func() {
		delToggle++
		if delToggle&1 == 1 {
			if _, dErr := store.Delete(delKey); dErr != nil {
				t.Fatalf("warm Delete failed: %v", dErr)
			}
		} else {
			if pErr := store.Put(delKey, delToggle); pErr != nil {
				t.Fatalf("warm Put failed: %v", pErr)
			}
		}
	})
	if delAllocs != 0 {
		t.Fatalf("warm Delete/Put allocs = %.2f, want 0", delAllocs)
	}

	// Warm CompactArchiveInto zero-alloc check.
	var arcBuf []byte
	var aErr error
	arcBuf, _, aErr = store.CompactArchiveInto(arcBuf[:0])
	if aErr != nil {
		t.Fatalf("warm CompactArchiveInto setup: %v", aErr)
	}
	arcAllocs := testing.AllocsPerRun(20, func() {
		arcBuf, _, aErr = store.CompactArchiveInto(arcBuf[:0])
		if aErr != nil {
			t.Fatalf("warm CompactArchiveInto failed: %v", aErr)
		}
	})
	if arcAllocs != 0 {
		t.Fatalf("warm CompactArchiveInto allocs = %.2f, want 0", arcAllocs)
	}
}

func makeSLM1BenchStore(tb testing.TB, n int) *SlottedExtentStore {
	tb.Helper()
	store, err := NewSlottedExtentStore(SLMConfig{ExtentSlots: 64, InitialCapacity: n * 2})
	if err != nil {
		tb.Fatal(err)
	}
	for i := range n {
		// Low-entropy structured values typical of OLTP/analytics tables.
		if err := store.Put(uint64(i*4), uint64((i%16)*100+i/64)); err != nil {
			tb.Fatal(err)
		}
	}
	if err := store.Seal(); err != nil {
		tb.Fatal(err)
	}
	return store
}

func BenchmarkSLM1GetHit(b *testing.B) {
	const n = 16_384
	store := makeSLM1BenchStore(b, n)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		k := uint64((i & (n - 1)) * 4)
		if _, ok := store.Get(k); !ok {
			b.Fatal("miss", k)
		}
	}
}

func BenchmarkSLM1GetMissBFF1(b *testing.B) {
	const n = 16_384
	store := makeSLM1BenchStore(b, n)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		k := uint64((i&(n-1))*4 + 1)
		if _, ok := store.Get(k); ok {
			b.Fatal("hit", k)
		}
	}
}

func BenchmarkSLM1UpdateInPlace(b *testing.B) {
	const n = 16_384
	store := makeSLM1BenchStore(b, n)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		k := uint64((i & (n - 1)) * 4)
		if ok, err := store.Update(k, uint64(i+1)); err != nil || !ok {
			b.Fatal(ok, err)
		}
	}
	b.StopTimer()
	st := store.Stats()
	if st.LogicalWritten > 0 {
		b.ReportMetric(float64(st.BytesWritten)/float64(st.LogicalWritten), "WA")
	}
	b.ReportMetric(st.BloatPct, "bloat%")
}

func BenchmarkSLM1DeleteAndShrink(b *testing.B) {
	const n = 16_384
	store := makeSLM1BenchStore(b, n)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		k := uint64(((i & (n - 1)) * 4))
		if _, err := store.Delete(k); err != nil {
			b.Fatal(err)
		}
		if err := store.Put(k, uint64(i)); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	st := store.Stats()
	b.ReportMetric(st.BloatPct, "bloat%")
}

func BenchmarkSLM1ArchiveCTR1(b *testing.B) {
	const n = 16_384
	store := makeSLM1BenchStore(b, n)
	b.ReportAllocs()
	var buf []byte
	b.ResetTimer()
	var ratio float64
	for range b.N {
		out, cst, err := store.CompactArchiveInto(buf[:0])
		if err != nil {
			b.Fatal(err)
		}
		buf = out
		ratio = float64(cst.RawBytes) / float64(max(len(out), 1))
	}
	b.StopTimer()
	b.ReportMetric(ratio, "x_ratio")
}
