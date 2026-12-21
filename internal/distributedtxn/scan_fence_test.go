package distributedtxn

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// TestScanPrefixPageFenceHidesWritesStagedMidScan runs a statement that
// rewrites every row it scans, deletes some, inserts new keys in the group
// being scanned and in a later one, and overwrites a staged row before the
// scan reaches it. Every row must be visited exactly once, at the version
// it had when the scan began.
func TestScanPrefixPageFenceHidesWritesStagedMidScan(t *testing.T) {
	ctx := t.Context()
	coord, _, part, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ts := clock.Now()
	want := map[string]string{}
	for g := uint64(1); g <= 2; g++ {
		for i := range 7 {
			k := fmt.Sprintf("t/%d-%02d", g, i)
			part.DirectPut(g, []byte(k), []byte("committed"), ts)
			want[k] = "committed"
		}
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	// Earlier statements in the transaction: overwrite a committed row,
	// delete one, insert staged-only rows (one per group) and a row under
	// another prefix.
	stage := func(g uint64, k, v string) {
		t.Helper()
		var err error
		if v == "" {
			err = tx.Delete(ctx, g, []byte(k))
		} else {
			err = tx.Put(ctx, g, []byte(k), []byte(v))
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	stage(1, "t/1-03", "earlier")
	want["t/1-03"] = "earlier"
	stage(1, "t/1-05", "")
	delete(want, "t/1-05")
	stage(1, "t/1-own", "own")
	want["t/1-own"] = "own"
	stage(2, "t/2-own", "own")
	want["t/2-own"] = "own"
	stage(1, "u/other", "x")
	stage(1, "t/1-own", "own-twice") // overwritten in place before the scan
	want["t/1-own"] = "own-twice"

	// Statements run under a savepoint whose release drops the write log,
	// as the gateway's statement savepoint does.
	if err := tx.Savepoint(context.Background(), "earlier"); err != nil {
		t.Fatal(err)
	}
	if err := tx.ReleaseSavepoint(context.Background(), "earlier"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Savepoint(context.Background(), "statement"); err != nil {
		t.Fatal(err)
	}

	got := map[string]string{}
	var (
		c       ScanCursor
		scratch ScanScratch
		inserts int
	)
	for g := uint64(1); g <= 2; g++ {
		if g > 1 {
			c.NextGroup()
		}
		for pages := 0; ; pages++ {
			if pages > 64 {
				t.Fatal("scan did not end")
			}
			keys, done, err := tx.ScanPrefixPage(ctx, g, []byte("t/"), &c, 2, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			vals, found, err := tx.ReadBatchInto(ctx, g, keys, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			for i, k := range keys {
				if !found[i] {
					continue
				}
				key := string(k)
				if _, dup := got[key]; dup {
					t.Fatalf("visited %s twice", key)
				}
				got[key] = string(vals[i])
			}
			// The statement's own writes, staged between pages.
			for i, k := range keys {
				if !found[i] {
					continue
				}
				key := string(k)
				if key == "t/1-06" || key == "t/2-06" {
					stage(g, key, "")
				} else {
					stage(g, key, "updated")
				}
				inserts++
				stage(g, fmt.Sprintf("t/%d-new%02d", g, inserts), "inserted")
				stage(2, fmt.Sprintf("t/2-cross%02d", inserts), "inserted")
			}
			// Rewrite the staged-only rows before the scan reaches them.
			stage(1, "t/1-own", "rewritten")
			stage(2, "t/2-own", "rewritten")
			if done {
				break
			}
		}
	}
	if len(got) != len(want) {
		t.Fatalf("visited %d rows, want %d:\ngot  %v\nwant %v", len(got), len(want), got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("%s read %q, want %q (got %v)", k, got[k], v, got)
		}
	}

	if err := tx.ReleaseSavepoint(context.Background(), "statement"); err != nil {
		t.Fatal(err)
	}
	// A new scan fences afresh and sees the statement's writes.
	c.Reset()
	after := 0
	for g := uint64(1); g <= 2; g++ {
		if g > 1 {
			c.NextGroup()
		}
		for {
			keys, done, err := tx.ScanPrefixPage(ctx, g, []byte("t/"), &c, 4, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			_, found, err := tx.ReadBatchInto(ctx, g, keys, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range found {
				if f {
					after++
				}
			}
			if done {
				break
			}
		}
	}
	// 15 rows, 2 deleted by the statement, plus 2 inserts per visited row.
	if wantAfter := len(want) - 2 + 2*inserts; after != wantAfter {
		t.Fatalf("second scan saw %d rows, want %d", after, wantAfter)
	}
}

// A rollback below a scan's fence invalidates the scan instead of letting
// it read a write set that no longer contains what it fenced.
func TestScanPrefixPageFenceRollback(t *testing.T) {
	ctx := t.Context()
	coord, _, part, clock := newTestCoordinator(t, nil, 0, IsolationSerializable)
	ts := clock.Now()
	for i := range 4 {
		part.DirectPut(1, []byte(fmt.Sprintf("t/%d", i)), []byte("v"), ts)
	}
	tx, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(ctx)
	if err := tx.Savepoint(context.Background(), "before"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Put(ctx, 1, []byte("t/own"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	var c ScanCursor
	var scratch ScanScratch
	if _, _, err := tx.ScanPrefixPage(ctx, 1, []byte("t/"), &c, 1, &scratch); err != nil {
		t.Fatal(err)
	}
	if err := tx.RollbackTo(context.Background(), "before"); err != nil {
		t.Fatal(err)
	}
	// New writes regrow the log past the fence; their positions must not
	// pass for writes the fence saw.
	for i := range 3 {
		if err := tx.Put(ctx, 1, []byte(fmt.Sprintf("t/new%d", i)), []byte("v")); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := tx.ScanPrefixPage(ctx, 1, []byte("t/"), &c, 1, &scratch); !errors.Is(err, errScanFenceRolledBack) {
		t.Fatalf("scan after rollback below its fence: %v", err)
	}
}
