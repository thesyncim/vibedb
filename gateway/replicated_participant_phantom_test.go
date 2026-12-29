package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibekit/histcheck"
)

// rf3PhantomRecorder records live RF3 interactive transactions as one
// histcheck read-write history. A key is named by its group so a scan of
// one shard's slice of the table is a prefix scan of its own keyspace, and
// every inserted row's value is its key, which is written once.
type rf3PhantomRecorder struct {
	mu  sync.Mutex
	h   histcheck.TxnHistory
	ids uint64
}

func (r *rf3PhantomRecorder) add(op histcheck.TxnOp) {
	r.mu.Lock()
	r.ids++
	op.ID = r.ids
	r.h.Txns = append(r.h.Txns, op)
	r.mu.Unlock()
}

func (r *rf3PhantomRecorder) check(t *testing.T) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	res, err := histcheck.CheckSerializable(&r.h)
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range res.Violations {
		t.Errorf("%s", v)
	}
}

func rf3HistKey(group uint64, pk string) string { return fmt.Sprintf("g%d/%s", group, pk) }

// rf3ScanObserved scans the messages rows of group and records every row
// it returns.
func rf3ScanObserved(ctx context.Context, tx *distributedtxn.InteractiveTxn, group uint64) (histcheck.Scan, error) {
	prefix := []byte("messages\x00")
	sc := histcheck.Scan{Prefix: fmt.Sprintf("g%d/", group)}
	var (
		c       distributedtxn.ScanCursor
		scratch distributedtxn.ScanScratch
	)
	for {
		keys, done, err := tx.ScanPrefixPage(ctx, group, prefix, &c, 64, &scratch)
		if err != nil {
			return sc, err
		}
		_, found, err := tx.ReadBatchInto(ctx, group, keys, &scratch)
		if err != nil {
			return sc, err
		}
		for i, key := range keys {
			if !found[i] {
				continue
			}
			_, pk, _ := DecodeDistributedKey(key)
			k := rf3HistKey(group, pk)
			sc.Observed = append(sc.Observed, histcheck.Observation{Key: k, Value: k})
		}
		if done {
			return sc, nil
		}
	}
}

func isRF3SerializationRefusal(err error) bool {
	return errors.Is(err, distributedtxn.ErrSerializationFailure) || errors.Is(err, distributedtxn.ErrWriteConflict)
}

// TestLiveRF3PhantomWriteSkewIsSerializable runs the insert-into-scanned-
// range write skew on live RF3 shards from two gateways, each with its own
// participant store. T1 scans range A and inserts into range B; T2 scans B
// and inserts into A. Both scans run before either commits, so both see the
// range without the other's row, and both committing has no serial order.
// A range is one shard's slice of the table. Cross-group puts A and B on
// different shards, so each commit is two-phase; same-group puts both on
// one shard, the guarded insert "insert if the range holds no new row",
// which commits in one phase. Sequential commits check that a committed
// insert into a scanned range fails the scanner; concurrent rounds check a
// pending one too.
func TestLiveRF3PhantomWriteSkewIsSerializable(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	_, coordB, _ := h.openGatewayStack(t)
	iso := distributedtxn.IsolationSerializable
	var rec rf3PhantomRecorder
	leftKeys := discoverShardKeys(t, h, "left", 24)
	rightKeys := discoverShardKeys(t, h, "right", 24)
	next := map[uint64]int{}
	newKey := func(group uint64) string {
		keys := leftKeys
		if group == h.rightGroup {
			keys = rightKeys
		}
		k := keys[next[group]]
		next[group]++
		return k
	}

	type side struct {
		coord      *distributedtxn.InteractiveCoordinator
		scan, into uint64
	}
	// round begins both transactions, scans, stages both inserts and then
	// commits them, in order or concurrently. It reports how many committed.
	round := func(t *testing.T, a, b side, concurrent bool) int {
		t.Helper()
		sides := []side{a, b}
		txs := make([]*distributedtxn.InteractiveTxn, 2)
		ops := make([]histcheck.TxnOp, 2)
		for i, s := range sides {
			tx, err := s.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
			if err != nil {
				t.Fatal(err)
			}
			txs[i] = tx
		}
		for i, s := range sides {
			sc, err := rf3ScanObserved(ctx, txs[i], s.scan)
			if err != nil {
				t.Fatalf("scan %d: %v", i, err)
			}
			ops[i].Scans = []histcheck.Scan{sc}
		}
		for i, s := range sides {
			pk := newKey(s.into)
			k := rf3HistKey(s.into, pk)
			doc := fmt.Sprintf(`{"id":%q,"n":%d}`, pk, i)
			if err := txs[i].Put(ctx, s.into, EncodeDistributedKey("messages", pk), []byte(doc)); err != nil {
				t.Fatalf("put %d: %v", i, err)
			}
			ops[i].Writes = []histcheck.Mutation{{Key: k, Value: k}}
			ops[i].Outcome = histcheck.Fail
		}
		errs := make([]error, 2)
		commit := func(i int) {
			ts, err := txs[i].Commit(ctx)
			errs[i] = err
			if err == nil {
				ops[i].Outcome, ops[i].TS = histcheck.OK, histcheck.Timestamp{WallTime: ts.WallTime, Logical: ts.Logical}
			}
		}
		if concurrent {
			var wg sync.WaitGroup
			for i := range txs {
				wg.Add(1)
				go func() { defer wg.Done(); commit(i) }()
			}
			wg.Wait()
		} else {
			commit(0)
			commit(1)
		}
		committed := 0
		for i, err := range errs {
			switch {
			case err == nil:
				committed++
			case !isRF3SerializationRefusal(err):
				t.Fatalf("commit %d: unexpected error %v", i, err)
			}
			rec.add(ops[i])
		}
		return committed
	}

	for _, tc := range []struct {
		name string
		a, b side
	}{
		{"cross-group", side{h.coord, h.leftGroup, h.rightGroup}, side{coordB, h.rightGroup, h.leftGroup}},
		{"same-group", side{h.coord, h.leftGroup, h.leftGroup}, side{coordB, h.leftGroup, h.leftGroup}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if n := round(t, tc.a, tc.b, false); n != 1 {
				// The first commit validates against an unchanged range and
				// must succeed; the second must fail.
				t.Errorf("sequential: %d of the phantom write-skew transactions committed, want 1", n)
			}
			for r := range 3 {
				if n := round(t, tc.a, tc.b, true); n > 1 {
					t.Errorf("concurrent round %d: both phantom write-skew transactions committed", r)
				}
			}
		})
	}
	// A transaction's own writes inside its scanned range, an update of a
	// listed row and an insert, are not conflicts: in one phase (one group)
	// and in two (a second group written too).
	for _, twoPhase := range []bool{false, true} {
		name := "one-phase"
		if twoPhase {
			name = "two-phase"
		}
		t.Run("own writes in scanned range/"+name, func(t *testing.T) {
			tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
			if err != nil {
				t.Fatal(err)
			}
			sc, err := rf3ScanObserved(ctx, tx, h.leftGroup)
			if err != nil {
				t.Fatal(err)
			}
			if len(sc.Observed) == 0 {
				t.Fatal("scan listed no rows")
			}
			op := histcheck.TxnOp{Scans: []histcheck.Scan{sc}, Outcome: histcheck.Fail}
			listed := strings.TrimPrefix(sc.Observed[0].Key, fmt.Sprintf("g%d/", h.leftGroup))
			writes := []struct {
				group uint64
				pk    string
			}{{h.leftGroup, listed}, {h.leftGroup, newKey(h.leftGroup)}}
			if twoPhase {
				writes = append(writes, struct {
					group uint64
					pk    string
				}{h.rightGroup, newKey(h.rightGroup)})
			}
			for _, w := range writes {
				doc := fmt.Sprintf(`{"id":%q,"n":99}`, w.pk)
				if err := tx.Put(ctx, w.group, EncodeDistributedKey("messages", w.pk), []byte(doc)); err != nil {
					t.Fatal(err)
				}
			}
			// The update rewrites a listed row with its own key as value, as
			// the history names values.
			for _, w := range writes[1:] {
				k := rf3HistKey(w.group, w.pk)
				op.Writes = append(op.Writes, histcheck.Mutation{Key: k, Value: k})
			}
			ts, err := tx.Commit(ctx)
			if err != nil {
				t.Fatalf("own writes in the scanned range refused: %v", err)
			}
			op.Outcome, op.TS = histcheck.OK, histcheck.Timestamp{WallTime: ts.WallTime, Logical: ts.Logical}
			rec.add(op)
		})
	}
	// A write in the same group but outside the scanned range is not a
	// conflict: validation covers the range the scan read, not the group.
	// A scan stopped after its first page covers only that page's range,
	// and the other row sorts after every row the earlier subtests wrote.
	t.Run("write past a partial scan in the same group", func(t *testing.T) {
		other := discoverRoutedKeys(t, h, "left", "zzz-unrelated", 1)[0]
		tx, err := h.coord.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		var (
			c       distributedtxn.ScanCursor
			scratch distributedtxn.ScanScratch
		)
		keys, done, err := tx.ScanPrefixPage(ctx, h.leftGroup, []byte("messages\x00"), &c, 2, &scratch)
		if err != nil {
			t.Fatal(err)
		}
		if done {
			t.Fatal("the first page ended the scan")
		}
		if _, _, err := tx.ReadBatchInto(ctx, h.leftGroup, keys, &scratch); err != nil {
			t.Fatal(err)
		}
		w, err := coordB.BeginWithOptions(ctx, distributedtxn.BeginOptions{Isolation: &iso})
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", other), []byte(fmt.Sprintf(`{"id":%q}`, other))); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Commit(ctx); err != nil {
			t.Fatal(err)
		}
		pk := newKey(h.leftGroup)
		if err := tx.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", pk), []byte(fmt.Sprintf(`{"id":%q}`, pk))); err != nil {
			t.Fatal(err)
		}
		if _, err := tx.Commit(ctx); err != nil {
			t.Fatalf("a write outside the scanned range refused the scanner: %v", err)
		}
	})
	rec.check(t)
}
