package gateway

import (
	"bytes"
	"context"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
)

func setDMLScanPageKeys(t *testing.T, n int) {
	t.Helper()
	old := dmlScanPageKeys
	dmlScanPageKeys = n
	t.Cleanup(func() { dmlScanPageKeys = old })
}

func insertMessages(t *testing.T, client sqlDiagnosticWireSession, prefix string, from, to, n int) {
	t.Helper()
	var sb strings.Builder
	sb.WriteString("INSERT INTO messages (id, n) VALUES ")
	for i := from; i < to; i++ {
		if i > from {
			sb.WriteByte(',')
		}
		fmt.Fprintf(&sb, "('%s%05d',%d)", prefix, i, n)
	}
	wireRequireOK(t, client.query(t, sb.String()), 'T')
}

// UPDATE and DELETE stage each row as they read it, a few rows per page.
// Every row, whether committed, rewritten earlier in the transaction or
// inserted by it, must be changed exactly once.
func TestDistributedTxStreamedUpdateDeleteTouchEachRowOnce(t *testing.T) {
	setDMLScanPageKeys(t, 3)
	h := newDistributedPGWireTestHarness(t)
	client := openSQLDiagnosticWireSession(t, h.server)

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	insertMessages(t, client, "c", 0, 20, 1)
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')

	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	// Earlier statements: rewrite committed rows, delete one, insert more.
	wireRequireOK(t, client.query(t, `UPDATE messages SET n = 2 WHERE id = 'c00003'`), 'T')
	wireRequireOK(t, client.query(t, `UPDATE messages SET n = 2 WHERE id = 'c00011'`), 'T')
	wireRequireOK(t, client.query(t, `DELETE FROM messages WHERE id = 'c00007'`), 'T')
	insertMessages(t, client, "t", 0, 8, 1)

	want := map[string]int{}
	for i := range 20 {
		want[fmt.Sprintf("%q", fmt.Sprintf("c%05d", i))] = 1
	}
	want[`"c00003"`], want[`"c00011"`] = 2, 2
	delete(want, `"c00007"`)
	for i := range 8 {
		want[fmt.Sprintf("%q", fmt.Sprintf("t%05d", i))] = 1
	}

	// Each row gains exactly 100: a revisited row would gain 200.
	rows := wireRows(t, client.query(t, `UPDATE messages SET n = n + 100 RETURNING id, n`))
	if len(rows) != len(want) {
		t.Fatalf("UPDATE returned %d rows, want %d: %v", len(rows), len(want), rows)
	}
	seen := map[string]bool{}
	for _, r := range rows {
		if seen[r[0]] {
			t.Fatalf("UPDATE returned %s twice", r[0])
		}
		seen[r[0]] = true
		if n, _ := strconv.Atoi(r[1]); n != want[r[0]]+100 {
			t.Fatalf("UPDATE set %s to %s, want %d", r[0], r[1], want[r[0]]+100)
		}
	}
	rows = wireRows(t, client.query(t, `SELECT id, n FROM messages WHERE n >= 100`))
	if len(rows) != len(want) {
		t.Fatalf("after UPDATE: %d rows updated, want %d", len(rows), len(want))
	}

	// A primary-key change is refused, and the statement leaves no writes.
	msgs := client.query(t, `UPDATE messages SET id = 'moved', n = n + 1 WHERE n >= 100`)
	if code := wireErrorSQLState(t, msgs); code == "" {
		t.Fatal("primary-key UPDATE succeeded")
	}
	wireRequireOK(t, client.query(t, `ROLLBACK`), 'I')
	wireRequireOK(t, client.query(t, `BEGIN`), 'T')
	insertMessages(t, client, "t", 0, 8, 1)
	rows = wireRows(t, client.query(t, `DELETE FROM messages WHERE n = 1 RETURNING id`))
	if len(rows) != 28 {
		t.Fatalf("DELETE returned %d rows, want 28: %v", len(rows), rows)
	}
	seen = map[string]bool{}
	for _, r := range rows {
		if seen[r[0]] {
			t.Fatalf("DELETE returned %s twice", r[0])
		}
		seen[r[0]] = true
	}
	if rows := wireRows(t, client.query(t, `SELECT COUNT(*) FROM messages`)); rows[0][0] != "0" {
		t.Fatalf("rows left after DELETE: %v", rows)
	}
	wireRequireOK(t, client.query(t, `COMMIT`), 'I')
}

// The read side of UPDATE and DELETE holds one page, not the table: the
// live heap while a statement that matches nothing scans the table must
// not grow with the table. The heap is sampled during the scan, from the
// participant's read path.
func TestDistributedTxStreamedDMLReadSideMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("inserts thousands of rows")
	}
	// Both tables span many pages, so the bound under test is the page.
	setDMLScanPageKeys(t, 64)
	pad := strings.Repeat("p", 400)
	peak := func(rows int) uint64 {
		h := newDistributedPGWireTestHarness(t)
		client := openSQLDiagnosticWireSession(t, h.server)
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		for from := 0; from < rows; from += 500 {
			insertMessages(t, client, pad, from, min(from+500, rows), 1)
		}
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')

		var (
			readMu sync.Mutex
			high   uint64
			reads  int
		)
		h.adapter.OnReadMVCC = func(context.Context, uint64, []byte, hlc.ReadCut, uint64) error {
			readMu.Lock()
			reads++
			sample := reads%128 == 0
			readMu.Unlock()
			if sample {
				runtime.GC()
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				readMu.Lock()
				high = max(high, ms.HeapAlloc)
				readMu.Unlock()
			}
			return nil
		}
		var base runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&base)
		wireRequireOK(t, client.query(t, `BEGIN`), 'T')
		wireRequireOK(t, client.query(t, `UPDATE messages SET n = 2 WHERE n < 0`), 'T')
		wireRequireOK(t, client.query(t, `DELETE FROM messages WHERE n < 0`), 'T')
		wireRequireOK(t, client.query(t, `COMMIT`), 'I')
		h.adapter.OnReadMVCC = nil
		if reads < rows {
			t.Fatalf("scan read %d keys of %d", reads, rows)
		}
		// The table itself stays resident in the participant; measure what
		// the scan held above the heap before and after it.
		var after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&after)
		floor := max(base.HeapAlloc, after.HeapAlloc)
		if high < floor {
			return 0
		}
		return high - floor
	}
	small, large := peak(400), peak(4000)
	// The large table holds 3600 more rows of ~850 bytes (key and
	// document): ~3 MB if the scan kept them. Allow a fifth of that: a sample
	// can meet buffers of ~160 KB in use, two of them at times.
	if grow := int64(large) - int64(small); grow > 600<<10 {
		t.Fatalf("read-side live heap grew %d bytes from 400 to 4000 rows (peak %d vs %d)", grow, small, large)
	}
	t.Logf("read-side peak live heap: 400 rows %d B, 4000 rows %d B", small, large)
}

// scanTxnPrefix reads every live row under prefix in group through the
// transaction's paged scan and returns their documents.
func scanTxnPrefix(ctx context.Context, tx *distributedtxn.InteractiveTxn, group uint64, prefix []byte) ([][]byte, error) {
	var (
		c       distributedtxn.ScanCursor
		scratch distributedtxn.ScanScratch
		docs    [][]byte
	)
	for {
		keys, done, err := tx.ScanPrefixPage(ctx, group, prefix, &c, scanPageKeys, &scratch)
		if err != nil {
			return nil, err
		}
		vals, found, err := tx.ReadBatchInto(ctx, group, keys, &scratch)
		if err != nil {
			return nil, err
		}
		for i := range keys {
			if found[i] {
				docs = append(docs, bytes.Clone(vals[i]))
			}
		}
		if done {
			return docs, nil
		}
	}
}
