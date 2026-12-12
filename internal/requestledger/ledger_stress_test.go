package requestledger

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func makeLedgerDigest(prefix byte, id uint64) Digest {
	var buf [9]byte
	buf[0] = prefix
	binary.LittleEndian.PutUint64(buf[1:], id)
	return Digest(sha256.Sum256(buf[:]))
}

func TestLedgerBurstyLoadStrictMemoryAndEntryBoundsRace(t *testing.T) {
	const (
		maxEntries   = 256
		maxBytes     = int64(128 * 1024)
		inFlightTTL  = 25 * time.Millisecond
		completedTTL = 80 * time.Millisecond
	)
	ledger := NewLedger(LedgerConfig{
		MaxEntries:    maxEntries,
		MaxBytes:      maxBytes,
		InFlightTTL:   inFlightTTL,
		CompletedTTL:  completedTTL,
		MaxEvictSteps: 16,
	})

	var clock atomic.Int64
	clock.Store(int64(time.Second))

	var done atomic.Bool
	var watcherWG sync.WaitGroup
	// Continuous invariant monitor verifying bounds NEVER exceed limits at any instant.
	watcherWG.Add(1)
	go func() {
		defer watcherWG.Done()
		for !done.Load() {
			st := ledger.Stats()
			if st.Entries < 0 || st.Entries > maxEntries {
				t.Errorf("Entries bound violated: %d not in [0, %d]", st.Entries, maxEntries)
				return
			}
			if st.Bytes < 0 || st.Bytes > maxBytes {
				t.Errorf("Bytes bound violated: %d not in [0, %d]", st.Bytes, maxBytes)
				return
			}
			ledger.EvictExpired(clock.Load(), 8)
		}
	}()

	const (
		workers       = 48
		reqsPerWorker = 200
	)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			var scratch [4096]byte
			for i := 0; i < reqsPerWorker; i++ {
				now := clock.Add(int64(200 * time.Microsecond))
				// Mix unique burst keys and hot duplicate keys.
				var reqID uint64
				if i%4 == 0 {
					reqID = uint64(i%32 + 1)
				} else {
					reqID = uint64(workerID*100000 + i + 1000)
				}
				kd := makeLedgerDigest('K', reqID)
				rd := makeLedgerDigest('R', reqID)

				res, _, err := ledger.BeginInto(scratch[:0], kd, rd, now)
				if err != nil {
					if errors.Is(err, ErrLedgerFull) {
						continue
					}
					t.Errorf("worker %d BeginInto err: %v", workerID, err)
					return
				}
				if res.Duplicate {
					// Duplicate replay path.
					_, _, _ = ledger.LookupInto(scratch[:0], kd, now)
					continue
				}

				// Exercise abort/cancel, ack, and variable-size commit paths.
				switch i % 5 {
				case 0:
					// Canceled/aborted request must release 100% of resources.
					ledger.Abort(kd, rd)
				case 1:
					// Small commit + immediate Ack.
					payload := scratch[:64]
					if err := ledger.Commit(kd, rd, OutcomeCommitted, 1, payload, now); err != nil {
						if errors.Is(err, ErrLedgerFull) || errors.Is(err, ErrInvalidState) {
							ledger.Abort(kd, rd)
							continue
						}
						t.Errorf("worker %d Commit small err: %v", workerID, err)
						return
					}
					ledger.Ack(kd, now)
				default:
					// Variable payload up to 1 KiB.
					sz := ((workerID*31 + i*17) % 1024)
					payload := scratch[:sz]
					if err := ledger.Commit(kd, rd, OutcomeCommitted, int64(i), payload, now); err != nil {
						if errors.Is(err, ErrLedgerFull) || errors.Is(err, ErrInvalidState) {
							ledger.Abort(kd, rd)
							continue
						}
						t.Errorf("worker %d Commit err: %v", workerID, err)
						return
					}
				}
			}
		}(w)
	}
	wg.Wait()
	done.Store(true)
	watcherWG.Wait()

	// Final quiescent bounds and exact counter invariants.
	st := ledger.Stats()
	if st.Entries < 0 || st.Entries > maxEntries || st.Bytes < 0 || st.Bytes > maxBytes {
		t.Fatalf("post-burst bounds violated: %+v", st)
	}
	if st.InFlight+st.Committed+st.Acked != st.Entries {
		t.Fatalf("post-burst counter mismatch: %+v", st)
	}

	// Advance clock past all TTLs and sweep -> ZERO leaked entries or bytes!
	farFuture := clock.Load() + int64(time.Hour)
	for ledger.EvictExpired(farFuture, 64) > 0 {
	}
	final := ledger.Stats()
	if final.Entries != 0 || final.Bytes != 0 || final.InFlight != 0 || final.Committed != 0 || final.Acked != 0 {
		t.Fatalf("expected zero leaked resources after full expiration sweep, got %+v", final)
	}
}

func TestLedgerConcurrentIdempotentReplayAndInFlightCoalescingRace(t *testing.T) {
	ledger := NewLedger(LedgerConfig{
		MaxEntries:   1024,
		MaxBytes:     1 << 20,
		InFlightTTL:  50 * time.Millisecond,
		CompletedTTL: time.Minute,
	})

	key := makeLedgerDigest('H', 42)
	reqDigest := makeLedgerDigest('D', 42)
	wrongDigest := makeLedgerDigest('D', 999)
	wantPayload := []byte("idempotent-committed-response-payload")
	const now = int64(10 * time.Second)

	const waiters = 32
	var winners atomic.Int64
	var replayed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})

	for w := 0; w < waiters; w++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-start
			var buf [128]byte
			res, out, err := ledger.BeginInto(buf[:0], key, reqDigest, now)
			if err != nil {
				t.Errorf("worker %d BeginInto: %v", id, err)
				return
			}
			if !res.Duplicate {
				winners.Add(1)
				// Simulate execution work while other 31 goroutines coalesce on Done.
				time.Sleep(2 * time.Millisecond)
				if err := ledger.Commit(key, reqDigest, OutcomeCommitted, 7, wantPayload, now); err != nil {
					t.Errorf("winner Commit: %v", err)
					return
				}
				return
			}
			if res.Snapshot.Status == EntryInFlight {
				if res.Done == nil {
					t.Errorf("worker %d expected non-nil Done channel for in-flight duplicate", id)
					return
				}
				<-res.Done
				snap, replayBuf, ok := ledger.LookupInto(buf[:0], key, now)
				if !ok || snap.Status != EntryCommitted || snap.AffectedRows != 7 || !bytes.Equal(replayBuf, wantPayload) {
					t.Errorf("worker %d replay after Done mismatch: ok=%v snap=%+v payload=%q", id, ok, snap, replayBuf)
					return
				}
				replayed.Add(1)
				return
			}
			if res.Snapshot.Status != EntryCommitted || res.Snapshot.AffectedRows != 7 || !bytes.Equal(out, wantPayload) {
				t.Errorf("worker %d direct replay mismatch: snap=%+v payload=%q", id, res.Snapshot, out)
				return
			}
			replayed.Add(1)
		}(w)
	}
	close(start)
	wg.Wait()

	if winners.Load() != 1 {
		t.Fatalf("expected exactly 1 execution winner, got %d", winners.Load())
	}
	if replayed.Load() != waiters-1 {
		t.Fatalf("expected %d idempotent replays, got %d", waiters-1, replayed.Load())
	}

	// Conflicting digest for the same key must fail closed.
	if _, _, err := ledger.Begin(key, wrongDigest, now); !errors.Is(err, ErrRequestDigestConflict) {
		t.Fatalf("conflicting digest err = %v, want ErrRequestDigestConflict", err)
	}

	// Zero-copy LookupView observes exact payload.
	viewed := false
	ok := ledger.LookupView(key, now, func(snap EntrySnapshot, payload []byte) {
		viewed = snap.Status == EntryCommitted && bytes.Equal(payload, wantPayload)
	})
	if !ok || !viewed {
		t.Fatalf("LookupView failed: ok=%v viewed=%v", ok, viewed)
	}

	// Abandoned in-flight entry expires deterministically after InFlightTTL and
	// wakes waiters cleanly when aborted or expired.
	abandonedKey := makeLedgerDigest('A', 7)
	abandonedReq := makeLedgerDigest('R', 7)
	res1, _, err := ledger.Begin(abandonedKey, abandonedReq, now)
	if err != nil || res1.Duplicate {
		t.Fatalf("Begin abandoned: res=%+v err=%v", res1, err)
	}
	resDup, _, err := ledger.Begin(abandonedKey, abandonedReq, now+int64(10*time.Millisecond))
	if err != nil || !resDup.Duplicate || resDup.Done == nil {
		t.Fatalf("Begin dup abandoned: res=%+v err=%v", resDup, err)
	}
	// Advance past InFlightTTL -> new Begin takes over and closes old Done channel!
	resTakeover, _, err := ledger.Begin(abandonedKey, abandonedReq, now+int64(60*time.Millisecond))
	if err != nil || resTakeover.Duplicate {
		t.Fatalf("Begin takeover after TTL: res=%+v err=%v", resTakeover, err)
	}
	select {
	case <-resDup.Done:
	default:
		t.Fatal("expected expired in-flight Done channel to be closed on takeover")
	}
	ledger.Abort(abandonedKey, abandonedReq)
}

func TestLedgerZeroLeakOnCanceledAbortedOversizedAndHighwater(t *testing.T) {
	const maxEntries = 8
	const maxBytes = LedgerEntryOverheadBytes * maxEntries
	ledger := NewLedger(LedgerConfig{
		MaxEntries:   maxEntries,
		MaxBytes:     maxBytes,
		InFlightTTL:  time.Minute,
		CompletedTTL: time.Minute,
	})
	now := int64(time.Second)

	// 1. Admit & abort 1,000 requests -> zero leaked bytes or entries.
	for i := uint64(1); i <= 1000; i++ {
		kd := makeLedgerDigest('X', i)
		rd := makeLedgerDigest('Y', i)
		res, _, err := ledger.Begin(kd, rd, now)
		if err != nil || res.Duplicate {
			t.Fatalf("Begin %d: res=%+v err=%v", i, res, err)
		}
		if !ledger.Abort(kd, rd) {
			t.Fatalf("Abort %d returned false", i)
		}
	}
	if st := ledger.Stats(); st.Entries != 0 || st.Bytes != 0 || st.InFlight != 0 {
		t.Fatalf("leaked resources after 1000 aborts: %+v", st)
	}

	// 2. Oversized result exceeding MaxBytes cleans up in-flight entry and fails closed.
	bigKD := makeLedgerDigest('B', 1)
	bigRD := makeLedgerDigest('B', 2)
	if _, _, err := ledger.Begin(bigKD, bigRD, now); err != nil {
		t.Fatalf("Begin oversized: %v", err)
	}
	if err := ledger.Commit(bigKD, bigRD, OutcomeCommitted, 1, make([]byte, maxBytes), now); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("Commit oversized = %v, want ErrTooLarge", err)
	}
	if st := ledger.Stats(); st.Entries != 0 || st.Bytes != 0 || st.InFlight != 0 {
		t.Fatalf("leaked in-flight entry after oversized Commit: %+v", st)
	}

	// 3. Pin 100% of MaxEntries with live in-flight requests -> fails closed with ErrLedgerFull.
	for i := uint64(1); i <= maxEntries; i++ {
		if _, _, err := ledger.Begin(makeLedgerDigest('P', i), makeLedgerDigest('Q', i), now); err != nil {
			t.Fatalf("pin Begin %d: %v", i, err)
		}
	}
	if _, _, err := ledger.Begin(makeLedgerDigest('P', 99), makeLedgerDigest('Q', 99), now); !errors.Is(err, ErrLedgerFull) {
		t.Fatalf("expected ErrLedgerFull when pinned by live in-flight work, got %v", err)
	}
	// Abort all pinned requests -> capacity returns to 0.
	for i := uint64(1); i <= maxEntries; i++ {
		ledger.Abort(makeLedgerDigest('P', i), makeLedgerDigest('Q', i))
	}
	if st := ledger.Stats(); st.Entries != 0 || st.Bytes != 0 {
		t.Fatalf("expected clean state after releasing pinned requests: %+v", st)
	}

	// 4. Sequenced issuer highwater anti-resurrection fast path (zero retained per-request entry).
	seqKey := RequestKey{
		Scope:          ScopeAuthenticated,
		Principal:      PrincipalID{1, 2, 3},
		Request:        RequestID{4, 5, 6},
		TenantDigest:   makeLedgerDigest('T', 1),
		IssuerEpoch:    1,
		IssuerSequence: 5,
		IssuerLane:     IssuerLane{9},
	}
	ident, err := IssuerIdentityFor(seqKey)
	if err != nil {
		t.Fatalf("IssuerIdentityFor: %v", err)
	}
	if err := ledger.AdvanceHighwater(ident, 10); err != nil {
		t.Fatalf("AdvanceHighwater: %v", err)
	}
	res, _, err := ledger.BeginKey(nil, seqKey, makeLedgerDigest('R', 5), now)
	if err != nil || !res.Duplicate || res.Snapshot.Status != EntryRetiredByHighwater {
		t.Fatalf("BeginKey covered by highwater: res=%+v err=%v", res, err)
	}
	if st := ledger.Stats(); st.Entries != 0 || st.Bytes != 0 {
		t.Fatalf("highwater-retired request must not retain per-request entry: %+v", st)
	}
}

func TestHotCodecsAndLedgerPathsZeroAlloc(t *testing.T) {
	key := RequestKey{
		Scope:          ScopeAuthenticated,
		Principal:      PrincipalID{1},
		Request:        RequestID{2},
		TenantDigest:   makeLedgerDigest('T', 1),
		IssuerEpoch:    1,
		IssuerSequence: 1,
		IssuerLane:     IssuerLane{1},
	}
	plan, err := AppendPlan(nil, []byte("zero-alloc-inline-recipe"))
	if err != nil {
		t.Fatalf("AppendPlan: %v", err)
	}
	head, err := NewHead(key, plan)
	if err != nil {
		t.Fatalf("NewHead: %v", err)
	}
	headBuf := make([]byte, 0, MaxHeadRecordBytes)
	headRaw, err := AppendHead(headBuf[:0], head)
	if err != nil {
		t.Fatalf("AppendHead: %v", err)
	}
	home, _ := Home(key)
	cmd := Command{
		Operation:             OperationCreate,
		ExpectedRevision:      0,
		Revision:              1,
		KeyDigest:             head.KeyDigest,
		RequestDigest:         head.RequestDigest,
		PlanRoot:              head.PlanRoot,
		SubjectDigest:         head.TerminalContractDigest,
		ExpectedRangeIdentity: makeLedgerDigest('E', 1),
		Home:                  home,
		Payload:               headRaw,
	}
	cmdBuf := make([]byte, 0, len(headRaw)+commandHeaderBytes+checksumBytes)

	if allocs := testing.AllocsPerRun(200, func() {
		var aErr error
		headBuf, aErr = AppendHead(headBuf[:0], head)
		if aErr != nil {
			t.Fatal(aErr)
		}
	}); allocs != 0 {
		t.Fatalf("AppendHead pre-sized allocs = %.1f, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(200, func() {
		var aErr error
		cmdBuf, aErr = AppendCommand(cmdBuf[:0], cmd)
		if aErr != nil {
			t.Fatal(aErr)
		}
	}); allocs != 0 {
		t.Fatalf("AppendCommand pre-sized allocs = %.1f, want 0", allocs)
	}

	pinCmd := make([]byte, MaxExecutionPinCommandBytes)
	pinCmd[0] = 1
	if allocs := testing.AllocsPerRun(200, func() {
		_ = CreateAcquireDigest(head, pinCmd)
	}); allocs != 0 {
		t.Fatalf("CreateAcquireDigest allocs = %.1f, want 0", allocs)
	}

	// Verify Ledger hot duplicate lookup and BeginInto replay allocate 0 times.
	ledger := NewLedger(LedgerConfig{})
	now := int64(time.Second)
	kd := head.KeyDigest
	rd := head.RequestDigest
	if _, _, err := ledger.Begin(kd, rd, now); err != nil {
		t.Fatalf("Begin: %v", err)
	}
	if err := ledger.Commit(kd, rd, OutcomeCommitted, 3, []byte("cached-result"), now); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	var replayScratch [64]byte
	if allocs := testing.AllocsPerRun(200, func() {
		snap, out, ok := ledger.LookupInto(replayScratch[:0], kd, now)
		if !ok || snap.Status != EntryCommitted || len(out) != 13 {
			t.Fatalf("LookupInto failed")
		}
	}); allocs != 0 {
		t.Fatalf("Ledger.LookupInto allocs = %.1f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		ok := ledger.LookupView(kd, now, func(snap EntrySnapshot, payload []byte) {
			if snap.Status != EntryCommitted || len(payload) != 13 {
				t.Fatalf("LookupView mismatch")
			}
		})
		if !ok {
			t.Fatalf("LookupView miss")
		}
	}); allocs != 0 {
		t.Fatalf("Ledger.LookupView allocs = %.1f, want 0", allocs)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		res, out, bErr := ledger.BeginInto(replayScratch[:0], kd, rd, now)
		if bErr != nil || !res.Duplicate || len(out) != 13 {
			t.Fatalf("BeginInto replay failed: %v", bErr)
		}
	}); allocs != 0 {
		t.Fatalf("Ledger.BeginInto duplicate replay allocs = %.1f, want 0", allocs)
	}
}

func BenchmarkLedgerLookupIntoParallel(b *testing.B) {
	ledger := NewLedger(LedgerConfig{MaxEntries: 4096, MaxBytes: 16 << 20})
	now := int64(time.Second)
	const numKeys = 1024
	keys := make([]Digest, numKeys)
	payload := bytes.Repeat([]byte("r"), 128)
	for i := range keys {
		kd := makeLedgerDigest('L', uint64(i+1))
		rd := makeLedgerDigest('R', uint64(i+1))
		keys[i] = kd
		_, _, _ = ledger.Begin(kd, rd, now)
		_ = ledger.Commit(kd, rd, OutcomeCommitted, 1, payload, now)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var buf [256]byte
		idx := 0
		for pb.Next() {
			_, _, ok := ledger.LookupInto(buf[:0], keys[idx&(numKeys-1)], now)
			if !ok {
				b.Fatal("expected hit")
			}
			idx++
		}
	})
}

func BenchmarkLedgerLookupViewZeroCopyParallel(b *testing.B) {
	ledger := NewLedger(LedgerConfig{MaxEntries: 4096, MaxBytes: 16 << 20})
	now := int64(time.Second)
	const numKeys = 1024
	keys := make([]Digest, numKeys)
	payload := bytes.Repeat([]byte("r"), 128)
	for i := range keys {
		kd := makeLedgerDigest('V', uint64(i+1))
		rd := makeLedgerDigest('R', uint64(i+1))
		keys[i] = kd
		_, _, _ = ledger.Begin(kd, rd, now)
		_ = ledger.Commit(kd, rd, OutcomeCommitted, 1, payload, now)
	}

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		idx := 0
		var sum int
		for pb.Next() {
			if !ledger.LookupView(keys[idx&(numKeys-1)], now, func(_ EntrySnapshot, p []byte) {
				sum += len(p)
			}) {
				b.Fatal("expected hit")
			}
			idx++
		}
		_ = sum
	})
}

func BenchmarkLedgerBeginCommitAckBoundedParallel(b *testing.B) {
	ledger := NewLedger(LedgerConfig{
		MaxEntries:   4096,
		MaxBytes:     4 << 20,
		InFlightTTL:  time.Minute,
		CompletedTTL: time.Minute,
	})
	payload := bytes.Repeat([]byte("p"), 96)
	var seq atomic.Uint64
	now := int64(time.Second)

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		var buf [128]byte
		for pb.Next() {
			id := seq.Add(1)
			kd := makeLedgerDigest('C', id)
			rd := makeLedgerDigest('D', id)
			if _, _, err := ledger.BeginInto(buf[:0], kd, rd, now); err != nil {
				b.Fatal(err)
			}
			if err := ledger.Commit(kd, rd, OutcomeCommitted, 1, payload, now); err != nil {
				b.Fatal(err)
			}
			ledger.Ack(kd, now)
		}
	})
}

func BenchmarkAppendHeadAndCommandZeroAlloc(b *testing.B) {
	key := RequestKey{
		Scope:        ScopeAuthenticated,
		Principal:    PrincipalID{1},
		Request:      RequestID{2},
		TenantDigest: makeLedgerDigest('T', 1),
	}
	plan, _ := AppendPlan(nil, bytes.Repeat([]byte("x"), 256))
	head, _ := NewHead(key, plan)
	home, _ := Home(key)
	headBuf := make([]byte, 0, MaxHeadRecordBytes)
	cmdBuf := make([]byte, 0, MaxHeadRecordBytes+512)
	rangeID := makeLedgerDigest('E', 1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rawHead, err := AppendHead(headBuf[:0], head)
		if err != nil {
			b.Fatal(err)
		}
		_, err = AppendCommand(cmdBuf[:0], Command{
			Operation:             OperationCreate,
			Revision:              1,
			KeyDigest:             head.KeyDigest,
			RequestDigest:         head.RequestDigest,
			PlanRoot:              head.PlanRoot,
			SubjectDigest:         head.TerminalContractDigest,
			ExpectedRangeIdentity: rangeID,
			Home:                  home,
			Payload:               rawHead,
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
