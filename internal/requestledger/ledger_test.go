package requestledger

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestLedgerCollisionAndEvictionOrder(t *testing.T) {
	// All keys hash to the final bucket, forcing a wrapped probe chain
	// across index growth, backward-shift deletion and slot reuse.
	const capacity = 12
	ledger := NewLedger(LedgerConfig{
		MaxEntries: capacity, MaxBytes: capacity * LedgerEntryOverheadBytes,
		InFlightTTL: 5, CompletedTTL: 100, MaxEvictSteps: 1,
	})
	key := func(id byte) Digest { return Digest{8: 0xff, 16: id} }
	request := Digest{1}
	begin := func(id byte, now int64) {
		t.Helper()
		if result, _, err := ledger.Begin(key(id), request, now); err != nil || result.Duplicate {
			t.Fatalf("begin %d duplicate=%t err=%v", id, result.Duplicate, err)
		}
	}
	begin(0, 1)
	waiter, _, err := ledger.Begin(key(0), request, 1)
	if err != nil || waiter.Done == nil {
		t.Fatalf("missing in-flight waiter, err=%v", err)
	}
	for id := byte(1); id < capacity; id++ {
		begin(id, 2)
		if err := ledger.Commit(key(id), request, OutcomeCommitted, int64(id), nil, 2); err != nil {
			t.Fatal(err)
		}
	}
	if !ledger.Ack(key(7), 3) || !ledger.LookupView(key(1), 3, nil) {
		t.Fatal("failed to acknowledge 7 or touch 1")
	}
	if _, _, ok := ledger.LookupInto(nil, key(3), 3); !ok {
		t.Fatal("missing 3")
	}
	if result, _, err := ledger.Begin(key(2), request, 3); err != nil || !result.Duplicate {
		t.Fatalf("missing duplicate 2, err=%v", err)
	}
	for i, victim := range [...]byte{0, 7, 4, 5} {
		begin(capacity+byte(i), 6)
		if ledger.LookupView(key(victim), 6, nil) {
			t.Fatalf("admission %d did not evict %d", i, victim)
		}
	}
	select {
	case <-waiter.Done:
	default:
		t.Fatal("expiry failed to release the duplicate waiter")
	}
	for _, id := range [...]byte{1, 2, 3, 6, 8, 9, 10, 11} {
		if snap, _, ok := ledger.LookupInto(nil, key(id), 6); !ok || snap.AffectedRows != int64(id) {
			t.Fatalf("lost surviving key %d", id)
		}
	}
	if stats := ledger.Stats(); stats.Entries != capacity || stats.Expirations != 1 || stats.Evictions != 3 {
		t.Fatalf("unexpected accounting %+v", stats)
	}
}

func TestLedgerZeroAllocsWarm(t *testing.T) {
	ledger := NewLedger(LedgerConfig{
		MaxEntries:   256,
		MaxBytes:     256 << 10,
		InFlightTTL:  time.Minute,
		CompletedTTL: time.Minute,
	})
	now := int64(time.Second)
	payload := bytes.Repeat([]byte("z"), 96)
	var dst [256]byte

	// Warm LookupInto / LookupView.
	kd0 := makeLedgerDigest('L', 1)
	rd0 := makeLedgerDigest('R', 1)
	if _, _, err := ledger.BeginInto(dst[:0], kd0, rd0, now); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Commit(kd0, rd0, OutcomeCommitted, 1, payload, now); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if _, _, ok := ledger.LookupInto(dst[:0], kd0, now); !ok {
			t.Fatal("expected hit")
		}
	}); allocs != 0 {
		t.Fatalf("LookupInto allocated %.2f", allocs)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		if !ledger.LookupView(kd0, now, func(_ EntrySnapshot, b []byte) {
			if len(b) != len(payload) {
				t.Fatalf("payload len=%d", len(b))
			}
		}) {
			t.Fatal("expected hit")
		}
	}); allocs != 0 {
		t.Fatalf("LookupView allocated %.2f", allocs)
	}

	// Warm BeginInto + Commit + Ack against a single full shard so evicted slab
	// slots and retained result buffers are recycled continuously.
	bounded := NewLedger(LedgerConfig{
		MaxEntries:   64,
		MaxBytes:     64 * (LedgerEntryOverheadBytes + 128),
		InFlightTTL:  time.Minute,
		CompletedTTL: time.Minute,
	})
	seq := uint64(1)
	makeSameShard := func(id uint64) Digest {
		d := makeLedgerDigest('S', id)
		d[0] = 7 // pin to shard 7
		return d
	}
	// Pre-fill shard 7 so steady-state recycles slab entries & payload buffers.
	for range 128 {
		kd := makeSameShard(seq)
		rd := makeLedgerDigest('Q', seq)
		seq++
		if _, _, err := bounded.BeginInto(dst[:0], kd, rd, now); err != nil {
			t.Fatal(err)
		}
		if err := bounded.Commit(kd, rd, OutcomeCommitted, 1, payload, now); err != nil {
			t.Fatal(err)
		}
		bounded.Ack(kd, now)
	}
	if allocs := testing.AllocsPerRun(500, func() {
		kd := makeSameShard(seq)
		rd := makeLedgerDigest('Q', seq)
		seq++
		if _, _, err := bounded.BeginInto(dst[:0], kd, rd, now); err != nil {
			t.Fatal(err)
		}
		if err := bounded.Commit(kd, rd, OutcomeCommitted, 1, payload, now); err != nil {
			t.Fatal(err)
		}
		bounded.Ack(kd, now)
	}); allocs != 0 {
		t.Fatalf("BeginInto+Commit+Ack steady-state allocated %.2f", allocs)
	}
}

func TestLedgerQuotaExactBoundStress(t *testing.T) {
	const maxEntries = 100
	const maxBytes = maxEntries * (LedgerEntryOverheadBytes + 64)
	ledger := NewLedger(LedgerConfig{
		MaxEntries:   maxEntries,
		MaxBytes:     maxBytes,
		InFlightTTL:  time.Minute,
		CompletedTTL: time.Minute,
	})
	payload := bytes.Repeat([]byte("b"), 64)
	now := int64(time.Second)

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			var dst [128]byte
			for i := range 2000 {
				id := uint64(gid*100000 + i + 1)
				kd := makeLedgerDigest('K', id)
				rd := makeLedgerDigest('R', id)
				if gid < 4 {
					// Force cross-shard quota reclaim by concentrating 4 goroutines on shard 0.
					kd[0] = 0
				}
				if _, _, err := ledger.BeginInto(dst[:0], kd, rd, now); err != nil {
					if !errors.Is(err, ErrLedgerFull) {
						t.Errorf("BeginInto: %v", err)
						return
					}
					continue
				}
				if i%7 == 0 {
					ledger.Abort(kd, rd)
					continue
				}
				if err := ledger.Commit(kd, rd, OutcomeCommitted, 1, payload, now); err != nil {
					if !errors.Is(err, ErrLedgerFull) {
						t.Errorf("Commit: %v", err)
						return
					}
					ledger.Abort(kd, rd)
					continue
				}
				ledger.LookupInto(dst[:0], kd, now)
				if i%2 == 0 {
					ledger.Ack(kd, now)
				}
				if i%200 == 0 {
					// Stats() sums 64 shards without a global stop-the-world lock, so a
					// live transfer of quota from shard A -> B can appear in both during
					// a concurrent sweep; reservedEntries/reservedBytes are exact.
					if re := ledger.reservedEntries.Load(); re < 0 || re > maxEntries {
						t.Errorf("reservedEntries out of bounds: %d/%d", re, maxEntries)
						return
					}
					if rb := ledger.reservedBytes.Load(); rb < 0 || rb > maxBytes {
						t.Errorf("reservedBytes out of bounds: %d/%d", rb, maxBytes)
						return
					}
					_ = ledger.Stats()
				}
			}
		}(g)
	}
	wg.Wait()
	st := ledger.Stats()
	if st.Entries > maxEntries || st.Bytes > maxBytes {
		t.Fatalf("final bound violated: entries=%d/%d bytes=%d/%d", st.Entries, maxEntries, st.Bytes, maxBytes)
	}
	if st.InFlight != 0 {
		t.Fatalf("leaked inFlight=%d", st.InFlight)
	}
	if st.Entries != st.Committed+st.Acked {
		t.Fatalf("entry count mismatch: entries=%d committed=%d acked=%d", st.Entries, st.Committed, st.Acked)
	}
}

func TestLedgerReclaimsLocalSlackBeforeEvictingCompleted(t *testing.T) {
	const overhead = LedgerEntryOverheadBytes
	const payloadSize = int64(256)
	const maxBytes = 2*overhead + 2*payloadSize // room for 1 completed + 1 in-flight w/ payload
	ledger := NewLedger(LedgerConfig{
		MaxEntries:    8,
		MaxBytes:      maxBytes,
		InFlightTTL:   time.Minute,
		CompletedTTL:  time.Minute,
		MaxEvictSteps: 4,
	})
	now := int64(time.Second)
	var dst [512]byte

	makeShard0 := func(id uint64) Digest {
		d := makeLedgerDigest('Z', id)
		d[0] = 0
		return d
	}

	// Admit and commit one live completed entry on shard 0.
	kdLive := makeShard0(1)
	rdLive := makeLedgerDigest('R', 1)
	if _, _, err := ledger.BeginInto(dst[:0], kdLive, rdLive, now); err != nil {
		t.Fatal(err)
	}
	if err := ledger.Commit(kdLive, rdLive, OutcomeCommitted, 1, bytes.Repeat([]byte("a"), int(payloadSize)), now); err != nil {
		t.Fatal(err)
	}

	// Admit a second entry on shard 0 and pin global reservedBytes at maxBytes
	// with local unused quota slack sitting on shard 0 itself.
	kdWork := makeShard0(2)
	rdWork := makeLedgerDigest('R', 2)
	if _, _, err := ledger.BeginInto(dst[:0], kdWork, rdWork, now); err != nil {
		t.Fatal(err)
	}
	// Verify evictAcrossShardsAndReserve reclaims startShard's own unused quota
	// slack in pass 1 before evicting any live completed entry on startShard.
	s0 := &ledger.shards[0]
	s1 := &ledger.shards[1]
	s0.mu.Lock()
	liveUsed := s0.bytes.Load()
	s0.quotaB = liveUsed + 128
	s1.mu.Lock()
	s1.quotaB = maxBytes - s0.quotaB
	ledger.reservedBytes.Store(maxBytes)
	s1.mu.Unlock()
	s0.mu.Unlock()

	if !ledger.evictAcrossShardsAndReserve(0, now, 0, payloadSize) {
		t.Fatal("evictAcrossShardsAndReserve failed despite sufficient slack across shards 0 and 1")
	}
	if re := ledger.reservedBytes.Load(); re > maxBytes {
		t.Fatalf("reservedBytes = %d exceeds maxBytes = %d", re, maxBytes)
	}
	st := ledger.Stats()
	if st.Evictions != 0 {
		t.Fatalf("evicted %d live entries despite sufficient local+remote slack", st.Evictions)
	}
	if _, _, ok := ledger.LookupInto(dst[:0], kdLive, now); !ok {
		t.Fatal("live completed entry on shard 0 was unexpectedly evicted")
	}
	// Release our synthetic reservation back to shard 0 and commit cleanly.
	s0.mu.Lock()
	s0.quotaB += payloadSize
	s0.mu.Unlock()
	if err := ledger.Commit(kdWork, rdWork, OutcomeCommitted, 1, bytes.Repeat([]byte("b"), int(payloadSize)), now); err != nil {
		t.Fatalf("Commit failed: %v", err)
	}
}
