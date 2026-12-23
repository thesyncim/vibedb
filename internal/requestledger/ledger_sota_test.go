package requestledger

import (
	"bytes"
	"errors"
	"sync"
	"testing"
	"time"
)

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
