package distributedtxn

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/histcheck"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// phantomRecorder records interactive transactions as a histcheck
// read-write history.
type phantomRecorder struct {
	mu  sync.Mutex
	h   histcheck.TxnHistory
	ids uint64
}

func (r *phantomRecorder) add(op histcheck.TxnOp) {
	r.mu.Lock()
	r.ids++
	op.ID = r.ids
	r.h.Txns = append(r.h.Txns, op)
	r.mu.Unlock()
}

func (r *phantomRecorder) check(t *testing.T) {
	t.Helper()
	res, err := histcheck.CheckSerializable(&r.h)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Errorf("%s", v)
	}
}

func scanObserved(ctx context.Context, tx *InteractiveTxn, group uint64, prefix string) (histcheck.Scan, error) {
	kvs, err := tx.ScanPrefix(ctx, group, []byte(prefix))
	sc := histcheck.Scan{Prefix: prefix}
	for _, kv := range kvs {
		sc.Observed = append(sc.Observed, histcheck.Observation{Key: string(kv.Key), Value: string(kv.Value)})
	}
	return sc, err
}

// TestInteractivePhantomWriteSkewIsSerializable runs the insert-into-
// scanned-range write skew. T1 scans a/ and inserts into b/; T2 scans b/
// and inserts into a/. Both scans run before either commits, so both see
// an empty range, and both committing has no serial order. The scanned
// range must conflict with the other's insert at commit. Same-group runs
// the one-phase commit; cross-group runs two-phase commit.
func TestInteractivePhantomWriteSkewIsSerializable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		ga, gb uint64
	}{{"same-group", 1, 1}, {"cross-group", 1, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
			var rec phantomRecorder
			t1, err := coord.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			t2, err := coord.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			s1, err := scanObserved(ctx, t1, tc.ga, "a/")
			if err != nil {
				t.Fatal(err)
			}
			s2, err := scanObserved(ctx, t2, tc.gb, "b/")
			if err != nil {
				t.Fatal(err)
			}
			if err := t1.Put(ctx, tc.gb, []byte("b/1"), []byte("t1")); err != nil {
				t.Fatal(err)
			}
			if err := t2.Put(ctx, tc.ga, []byte("a/2"), []byte("t2")); err != nil {
				t.Fatal(err)
			}
			for _, step := range []struct {
				tx   *InteractiveTxn
				scan histcheck.Scan
				w    histcheck.Mutation
			}{{t1, s1, histcheck.Mutation{Key: "b/1", Value: "t1"}}, {t2, s2, histcheck.Mutation{Key: "a/2", Value: "t2"}}} {
				op := histcheck.TxnOp{Scans: []histcheck.Scan{step.scan}, Writes: []histcheck.Mutation{step.w}, Outcome: histcheck.Fail}
				if ts, err := step.tx.Commit(ctx); err == nil {
					op.Outcome, op.TS = histcheck.OK, ts
				}
				rec.add(op)
			}
			rec.check(t)
		})
	}
}

// TestInteractivePhantomWriteSkewConcurrentHistory runs many concurrent
// guarded inserts over three ranges and three groups: each transaction
// scans one range and inserts a unique key into another only if the scanned range is below a
// bound. The recorded history must be serializable.
func TestInteractivePhantomWriteSkewConcurrentHistory(t *testing.T) {
	ctx := t.Context()
	coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	var rec phantomRecorder
	ranges := []string{"a/", "b/", "c/"}
	const workers, perWorker = 6, 25
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewPCG(uint64(w), 7))
			for i := range perWorker {
				from := rng.IntN(len(ranges))
				to := (from + 1 + rng.IntN(len(ranges)-1)) % len(ranges)
				tx, err := coord.Begin(ctx)
				if err != nil {
					t.Error(err)
					return
				}
				sc, err := scanObserved(ctx, tx, uint64(from+1), ranges[from])
				if err != nil {
					_ = tx.Rollback(ctx)
					continue
				}
				if len(sc.Observed) >= 8 {
					_ = tx.Rollback(ctx)
					continue
				}
				key := fmt.Sprintf("%s%d-%d", ranges[to], w, i)
				val := fmt.Sprintf("v%d-%d", w, i)
				if err := tx.Put(ctx, uint64(to+1), []byte(key), []byte(val)); err != nil {
					_ = tx.Rollback(ctx)
					continue
				}
				op := histcheck.TxnOp{Scans: []histcheck.Scan{sc}, Writes: []histcheck.Mutation{{Key: key, Value: val}}, Outcome: histcheck.Fail}
				if ts, err := tx.Commit(ctx); err == nil {
					op.Outcome, op.TS = histcheck.OK, ts
				}
				rec.add(op)
			}
		}()
	}
	wg.Wait()
	rec.check(t)
	committed := 0
	for _, op := range rec.h.Txns {
		if op.Outcome == histcheck.OK {
			committed++
		}
	}
	if committed == 0 {
		t.Fatal("no transaction committed")
	}
}

// TestInteractiveScanReadSetIsCompact checks that a full scan of many keys
// leaves one span and no per-key reads, that a scan of an empty range is
// still recorded, and that a read-only transaction records nothing.
func TestInteractiveScanReadSetIsCompact(t *testing.T) {
	ctx := t.Context()
	coord, _, part, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ts := clock.Now()
	for i := range 3000 {
		part.DirectPut(1, []byte(fmt.Sprintf("k/%05d", i)), []byte("v"), ts)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	kvs, err := tx.ScanPrefix(ctx, 1, []byte("k/"))
	if err != nil || len(kvs) != 3000 {
		t.Fatalf("scan: %d rows, %v", len(kvs), err)
	}
	if _, err := tx.ScanPrefix(ctx, 1, []byte("empty/")); err != nil {
		t.Fatal(err)
	}
	g := tx.ws.group(1)
	if g.reads.Len() != 0 || g.spans.Len() != 2 || tx.readKeys != 2 {
		t.Fatalf("reads=%d spans=%d readKeys=%d, want 0, 2, 2", g.reads.Len(), g.spans.Len(), tx.readKeys)
	}
	// A second scan of the same prefix merges into the first span.
	if _, err := tx.ScanPrefix(ctx, 1, []byte("k/")); err != nil {
		t.Fatal(err)
	}
	if g.spans.Len() != 2 {
		t.Fatalf("spans=%d after rescan, want 2", g.spans.Len())
	}

	ro, err := coord.BeginWithOptions(ctx, BeginOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer ro.Rollback(ctx)
	if _, err := ro.ScanPrefix(ctx, 1, []byte("k/")); err != nil {
		t.Fatal(err)
	}
	if ro.ws != nil && ro.ws.group(1) != nil && ro.ws.group(1).spans.Len() != 0 {
		t.Fatal("read-only transaction recorded a span")
	}
}

// TestInteractiveEmptyScanConflictsWithInsert: a scan that found nothing
// still conflicts with an insert into its range committed before the
// scanning transaction commits.
func TestInteractiveEmptyScanConflictsWithInsert(t *testing.T) {
	ctx := t.Context()
	coord, _, _, _ := newTestCoordinator(t, nil, 0, IsolationSerializable)
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if kvs, err := tx.ScanPrefix(ctx, 1, []byte("p/")); err != nil || len(kvs) != 0 {
		t.Fatalf("scan: %v %v", kvs, err)
	}
	other, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Put(ctx, 1, []byte("p/x"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := other.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 2, []byte("q/y"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Commit(ctx); !errors.Is(err, ErrSerializationFailure) {
		t.Fatalf("commit after phantom insert: %v, want serialization failure", err)
	}
}

// TestInteractivePhantomSkewAcrossSkewedClocks runs the phantom write skew
// from two coordinators sharing one participant, the scanner's clock far
// ahead of the inserter's. The insert commits below the scanner's read
// timestamp unless the scan left a range read mark, and validation, which
// looks only above the read timestamp, cannot catch it.
func TestInteractivePhantomSkewAcrossSkewedClocks(t *testing.T) {
	ctx := t.Context()
	part := NewMemoryParticipantStore()
	coord := func(wall int64) *InteractiveCoordinator {
		c, err := NewInteractiveCoordinator(InteractiveConfig{
			Clock:        hlc.NewClock(func() int64 { return wall }, 0),
			Decisions:    NewMemoryDecisionStore(),
			Participants: part,
			Isolation:    IsolationSerializable,
		})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	ahead, behind := coord(1_000_000), coord(1_000)
	behind.advanceNextTxnID(1 << 32)
	t1, err := ahead.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t2, err := behind.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	s1, err := scanObserved(ctx, t1, 1, "a/")
	if err != nil {
		t.Fatal(err)
	}
	s2, err := scanObserved(ctx, t2, 1, "b/")
	if err != nil {
		t.Fatal(err)
	}
	var rec phantomRecorder
	for _, step := range []struct {
		tx   *InteractiveTxn
		scan histcheck.Scan
		w    histcheck.Mutation
	}{{t2, s2, histcheck.Mutation{Key: "a/2", Value: "t2"}}, {t1, s1, histcheck.Mutation{Key: "b/1", Value: "t1"}}} {
		if err := step.tx.Put(ctx, 1, []byte(step.w.Key), []byte(step.w.Value)); err != nil {
			t.Fatal(err)
		}
		op := histcheck.TxnOp{Scans: []histcheck.Scan{step.scan}, Writes: []histcheck.Mutation{step.w}, Outcome: histcheck.Fail}
		if ts, err := step.tx.Commit(ctx); err == nil {
			op.Outcome, op.TS = histcheck.OK, ts
		}
		rec.add(op)
	}
	rec.check(t)
}
