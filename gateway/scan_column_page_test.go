package gateway

import (
	"bytes"
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

func TestStreamLiveColumns(t *testing.T) {
	for _, tc := range []struct {
		sql  string
		want []string
		ok   bool
	}{
		{`SELECT id, status FROM orders WHERE amount > 10`, []string{"id", "status", "amount"}, true},
		{`SELECT status, COUNT(*) FROM orders GROUP BY status ORDER BY status`, []string{"status"}, true},
		{`SELECT id FROM orders WHERE note IS MISSING`, nil, false},
		{`SELECT id FROM orders WHERE meta.tier = 'gold'`, nil, false},
		{`SELECT a.id FROM orders a JOIN items b ON a.id = b.order_id`, nil, false},
		{`WITH x AS (SELECT id FROM orders) SELECT id FROM x`, nil, false},
		{`SELECT id FROM a UNION ALL SELECT id FROM b`, nil, false},
	} {
		stmt, err := sqlast.Parse(tc.sql)
		if err != nil {
			t.Fatalf("%s: parse: %v", tc.sql, err)
		}
		got, ok := streamLiveColumns(stmt, 0)
		if ok != tc.ok {
			t.Errorf("%s: ok=%v, want %v (got=%v)", tc.sql, ok, tc.ok, got)
			continue
		}
		if len(got) != len(tc.want) {
			t.Errorf("%s: got %v, want %v", tc.sql, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("%s: col[%d]=%q, want %q", tc.sql, i, got[i], tc.want[i])
			}
		}
	}
}

func makeTestColumnRows(t testing.TB, count int) *colwire.Rows {
	t.Helper()
	rows := colwire.NewRows(2, count)
	okVal := []byte(`"ok"`)
	for i := range count {
		rows.AppendRow(query.Int64Cell(int64(i)), query.QuotedStringCell(okVal))
	}
	return &rows
}

func TestAppendColumnRowJSONZeroAllocs(t *testing.T) {
	rows := makeTestColumnRows(t, 16)
	pld := columnPagePayload{rows: rows}
	pld.prepareSQL("orders", []string{"id"}, []string{"id", "status"}, 16)
	dst := make([]byte, 0, 128)
	dst = appendColumnRowJSON(dst[:0], &pld, 3)
	if want := `{"id":3,"status":"ok"}`; string(dst) != want {
		t.Fatalf("got %q, want %q", dst, want)
	}
	allocs := testing.AllocsPerRun(100, func() {
		dst = appendColumnRowJSON(dst[:0], &pld, 3)
	})
	if allocs != 0 {
		t.Fatalf("appendColumnRowJSON warm allocs = %v, want 0", allocs)
	}
}

func TestBindParticipantColumnPageZeroAllocs(t *testing.T) {
	var pld columnPagePayload
	pld.prepareSQL("orders", []string{"id"}, []string{"id", "status", "amount"}, 1024)
	after, ok := orderedkey.AppendNumberString(nil, "42", orderedkey.Ascending)
	if !ok {
		t.Fatal("failed to encode after key")
	}
	if err := pld.bind(after, 1024); err != nil {
		t.Fatal(err)
	}
	wantSQL := `SELECT "id", "status", "amount" FROM "orders" WHERE ("id" > ?) ORDER BY "id" LIMIT 1024`
	if pld.req.SQL != wantSQL || len(pld.req.Params) != 1 {
		t.Fatalf("SQL=%q params=%d, want %q", pld.req.SQL, len(pld.req.Params), wantSQL)
	}
	allocs := testing.AllocsPerRun(100, func() {
		pld.prepareSQL("orders", []string{"id"}, []string{"id", "status", "amount"}, 1024)
		if err := pld.bind(after, 1024); err != nil {
			t.Fatal(err)
		}
	})
	if allocs != 0 {
		t.Fatalf("bindParticipantColumnPage warm allocs = %v, want 0", allocs)
	}
}

// colScanTestParticipant wraps MemoryParticipantStore to verify round trips,
// MVCC NeedsRead fallback, ErrColumnPageFallback, and staged-write shadowing.
type colScanTestParticipant struct {
	*distributedtxn.MemoryParticipantStore
	colRPCs   atomic.Int64
	keyRPCs   atomic.Int64
	batchRPCs atomic.Int64
	wireBytes atomic.Int64
	prefix    []byte
	rows      []struct {
		id     int64
		key    []byte
		status []byte
		doc    []byte
	}
	fallbackRow   int // -1 means none
	forceFallback atomic.Bool
}

func (p *colScanTestParticipant) ReadMVCCBatch(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64) ([]distributedtxn.ParticipantReadResult, error) {
	p.batchRPCs.Add(1)
	res, err := p.MemoryParticipantStore.ReadMVCCBatch(ctx, groupID, keys, cut, readerTxnID)
	for _, r := range res {
		p.wireBytes.Add(int64(len(r.Value)))
	}
	return res, err
}

func (p *colScanTestParticipant) ReadMVCCBatchInto(ctx context.Context, groupID uint64, keys [][]byte, cut hlc.ReadCut, readerTxnID uint64, s *distributedtxn.ScanScratch) ([]distributedtxn.ParticipantReadResult, error) {
	p.batchRPCs.Add(1)
	res, err := p.MemoryParticipantStore.ReadMVCCBatchInto(ctx, groupID, keys, cut, readerTxnID, s)
	for _, r := range res {
		p.wireBytes.Add(int64(len(r.Value)))
	}
	return res, err
}

func (p *colScanTestParticipant) ScanKeyPageInto(ctx context.Context, groupID uint64, prefix, after []byte, limit int, s *distributedtxn.ScanScratch) ([][]byte, []byte, error) {
	p.keyRPCs.Add(1)
	return p.MemoryParticipantStore.ScanKeyPageInto(ctx, groupID, prefix, after, limit, s)
}

func (p *colScanTestParticipant) ScanColumnPageInto(
	ctx context.Context,
	groupID uint64,
	prefix, after []byte,
	columns []string,
	cut hlc.ReadCut,
	readerTxnID uint64,
	limit int,
	dst *distributedtxn.ColumnPage,
) ([]byte, error) {
	if p.forceFallback.Load() {
		return nil, distributedtxn.ErrColumnPageFallback
	}
	p.colRPCs.Add(1)
	start := 0
	if len(after) > 0 {
		for start < len(p.rows) && bytes.Compare(p.rows[start].key[len(prefix):], after) <= 0 {
			start++
		}
	}
	end := min(len(p.rows), start+limit)
	n := end - start
	pld, _ := dst.Payload.(*columnPagePayload)
	if pld == nil {
		pld = &columnPagePayload{}
		dst.Payload = pld
	}
	pld.prepareSQL("orders", []string{"id"}, columns, limit)
	rows := colwire.NewRows(2, n)
	p.wireBytes.Add(0)
	dst.KeyArena = dst.KeyArena[:0]
	dst.Keys = dst.Keys[:0]
	dst.Skip = dst.Skip[:0]
	dst.NeedsRead = dst.NeedsRead[:0]
	dst.RowCount = n
	for i := start; i < end; i++ {
		rows.AppendRow(query.Int64Cell(p.rows[i].id), query.QuotedStringCell(p.rows[i].status))
		s := len(dst.KeyArena)
		dst.KeyArena = append(dst.KeyArena, p.rows[i].key...)
		dst.Keys = append(dst.Keys, dst.KeyArena[s:len(dst.KeyArena):len(dst.KeyArena)])
		dst.Skip = append(dst.Skip, false)
		dst.NeedsRead = append(dst.NeedsRead, i == p.fallbackRow)
	}
	pld.rows = &rows
	p.wireBytes.Add(int64(rows.PayloadBytes()))
	if end < len(p.rows) {
		return p.rows[end-1].key[len(prefix):], nil
	}
	return nil, nil
}

func newColScanFixture(t testing.TB, n int) (*colScanTestParticipant, *distributedtxn.InteractiveCoordinator) {
	t.Helper()
	mem := distributedtxn.NewMemoryParticipantStore()
	part := &colScanTestParticipant{
		MemoryParticipantStore: mem,
		prefix:                 []byte("orders\x00"),
		fallbackRow:            -1,
	}
	for i := range n {
		var order [16]byte
		copy(order[:], fmt.Sprintf("%016d", i))
		key := append(append([]byte(nil), part.prefix...), order[:]...)
		status := []byte(`"ok"`)
		if i%7 == 0 {
			status = []byte(`"pending"`)
		}
		doc := fmt.Appendf(nil,
			`{"id":%d,"status":%s,"c0":"%032d","c1":"%032d","c2":"%032d","c3":"%032d","c4":"%032d","c5":"%032d","c6":"%032d","c7":"%032d","c8":"%032d","c9":"%032d"}`,
			i, status, i, i, i, i, i, i, i, i, i, i,
		)
		mem.DirectPut(1, key, doc, hlc.Timestamp{WallTime: 1})
		part.rows = append(part.rows, struct {
			id     int64
			key    []byte
			status []byte
			doc    []byte
		}{id: int64(i), key: key, status: status, doc: doc})
	}
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: part,
		Isolation:    distributedtxn.IsolationSnapshot,
	})
	if err != nil {
		t.Fatal(err)
	}
	return part, coord
}

func TestScanColumnPageMVCCAndStagedWrites(t *testing.T) {
	part, coord := newColScanFixture(t, 200)
	ctx := t.Context()
	txn, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txn.Rollback(ctx) }()

	// Mark row 50 as needing ReadMVCC fallback, and shadow row 25 with a staged write.
	part.fallbackRow = 50
	if err := txn.Put(ctx, 1, part.rows[25].key, []byte(`{"id":25,"status":"staged"}`)); err != nil {
		t.Fatal(err)
	}
	var cur distributedtxn.ScanCursor
	var page distributedtxn.ColumnPage
	var scratch distributedtxn.ScanScratch
	var pld columnPagePayload
	page.Payload = &pld

	handled, done, err := txn.ScanColumnPage(ctx, 1, part.prefix, []string{"id", "status"}, &cur, 1024, &page, &scratch)
	if err != nil || !handled || done {
		t.Fatalf("ScanColumnPage: handled=%v done=%v err=%v", handled, done, err)
	}
	if part.colRPCs.Load() != 1 || part.keyRPCs.Load() != 0 {
		t.Fatalf("RPCs: col=%d key=%d", part.colRPCs.Load(), part.keyRPCs.Load())
	}
	if !page.Skip[25] {
		t.Fatal("staged row 25 was not skipped")
	}
	if len(page.FallbackKeys) != 1 || !bytes.Equal(page.FallbackKeys[0], part.rows[50].key) {
		t.Fatalf("FallbackKeys = %v, want only row 50", page.FallbackKeys)
	}
	// Resolve only row 50 via ReadBatchInto.
	vals, found, err := txn.ReadBatchInto(ctx, 1, page.FallbackKeys, &scratch)
	if err != nil || !found[0] || !bytes.Equal(vals[0], part.rows[50].doc) {
		t.Fatalf("fallback read row 50 failed: found=%v err=%v", found, err)
	}
	// Next step drains staged row 25 via ScanPrefixPage (no remote RPC).
	handled, _, err = txn.ScanColumnPage(ctx, 1, part.prefix, []string{"id", "status"}, &cur, 1024, &page, &scratch)
	if handled || err != nil {
		t.Fatalf("expected handled=false after remoteDone, got handled=%v err=%v", handled, err)
	}
	stagedKeys, drainDone, err := txn.ScanPrefixPage(ctx, 1, part.prefix, &cur, 1024, &scratch)
	if err != nil || !drainDone || len(stagedKeys) != 1 || !bytes.Equal(stagedKeys[0], part.rows[25].key) {
		t.Fatalf("staged drain: keys=%d done=%v err=%v", len(stagedKeys), drainDone, err)
	}
	// ErrColumnPageFallback leaves cursor untouched.
	part.forceFallback.Store(true)
	var cur2 distributedtxn.ScanCursor
	handled, _, err = txn.ScanColumnPage(ctx, 1, part.prefix, []string{"id", "status"}, &cur2, 1024, &page, &scratch)
	if handled || err != nil {
		t.Fatalf("ErrColumnPageFallback: handled=%v err=%v", handled, err)
	}
}

func TestScanColumnPageStagedUpdateSavepointRollbackTo(t *testing.T) {
	// Use EncodeDistributedTablePrefix / EncodeDistributedOrderedKey to match
	// live cluster key layout (table + "\x00\x00" + orderedKey).
	const table = "savepoints_items"
	prefix := EncodeDistributedTablePrefix(table)
	k0Order, ok := orderedkey.AppendStringString(nil, "item-000", orderedkey.Ascending)
	if !ok {
		t.Fatal("failed to encode item-000")
	}
	k1Order, ok := orderedkey.AppendStringString(nil, "item-004", orderedkey.Ascending)
	if !ok {
		t.Fatal("failed to encode item-004")
	}
	k2Order, ok := orderedkey.AppendStringString(nil, "item-005", orderedkey.Ascending)
	if !ok {
		t.Fatal("failed to encode item-005")
	}
	k0 := EncodeDistributedOrderedKey(table, k0Order)
	k1 := EncodeDistributedOrderedKey(table, k1Order)
	k2 := EncodeDistributedOrderedKey(table, k2Order)

	mem := distributedtxn.NewMemoryParticipantStore()
	mem.DirectPut(1, k0, []byte(`{"id":"item-000","grp":"a"}`), hlc.Timestamp{WallTime: 1})
	mem.DirectPut(1, k1, []byte(`{"id":"item-004","grp":"b"}`), hlc.Timestamp{WallTime: 1})

	part := &colScanTestParticipant{
		MemoryParticipantStore: mem,
		prefix:                 prefix,
		fallbackRow:            -1,
	}
	for _, row := range []struct {
		id  int64
		key []byte
		grp string
	}{
		{0, k0, `"a"`},
		{1, k1, `"b"`},
	} {
		part.rows = append(part.rows, struct {
			id     int64
			key    []byte
			status []byte
			doc    []byte
		}{id: row.id, key: row.key, status: []byte(row.grp), doc: []byte(row.grp)})
	}
	// Verify prefix + 0 + orderedKey matches EncodeDistributedOrderedKey byte-for-byte.
	rebuilt := append(append(append([]byte(nil), prefix...), 0), k0Order...)
	if !bytes.Equal(rebuilt, k0) {
		t.Fatalf("key encoding mismatch: got=%x want=%x", rebuilt, k0)
	}

	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock:        hlc.NewClock(nil, 0),
		Decisions:    distributedtxn.NewMemoryDecisionStore(),
		Participants: part,
		Isolation:    distributedtxn.IsolationSnapshot,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	txn, err := coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = txn.Rollback(ctx) }()

	// Stage UPDATE on item-000, SAVEPOINT sp1, UPDATE item-004, INSERT item-005.
	if err := txn.Put(ctx, 1, k0, []byte(`{"id":"item-000","grp":"sp1"}`)); err != nil {
		t.Fatal(err)
	}
	if err := txn.Savepoint(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put(ctx, 1, k1, []byte(`{"id":"item-004","grp":"sp2"}`)); err != nil {
		t.Fatal(err)
	}
	if err := txn.Put(ctx, 1, k2, []byte(`{"id":"item-005","grp":"sp2"}`)); err != nil {
		t.Fatal(err)
	}

	scanVisible := func() map[string]string {
		t.Helper()
		var cur distributedtxn.ScanCursor
		var page distributedtxn.ColumnPage
		var scratch distributedtxn.ScanScratch
		var pld columnPagePayload
		page.Payload = &pld
		out := map[string]string{}
		for {
			handled, done, err := txn.ScanColumnPage(ctx, 1, prefix, []string{"id", "grp"}, &cur, 16, &page, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			if handled {
				for i := range page.RowCount {
					if page.Skip[i] {
						continue
					}
					k := string(page.Keys[i])
					if _, dup := out[k]; dup {
						t.Fatalf("duplicate base row emitted for staged key %q", k)
					}
					out[k] = "base"
				}
				if done {
					return out
				}
				continue
			}
			keys, done, err := txn.ScanPrefixPage(ctx, 1, prefix, &cur, 16, &scratch)
			if err != nil {
				t.Fatal(err)
			}
			if len(keys) > 0 {
				vals, found, err := txn.ReadBatchInto(ctx, 1, keys, &scratch)
				if err != nil {
					t.Fatal(err)
				}
				for i, k := range keys {
					if !found[i] {
						continue
					}
					ks := string(k)
					if _, dup := out[ks]; dup {
						t.Fatalf("duplicate staged row emitted for key %q", ks)
					}
					out[ks] = string(vals[i])
				}
			}
			if done {
				return out
			}
		}
	}

	inside := scanVisible()
	if len(inside) != 3 ||
		inside[string(k0)] != `{"id":"item-000","grp":"sp1"}` ||
		inside[string(k1)] != `{"id":"item-004","grp":"sp2"}` ||
		inside[string(k2)] != `{"id":"item-005","grp":"sp2"}` {
		t.Fatalf("inside savepoint visible rows = %v", inside)
	}

	if err := txn.RollbackTo(ctx, "sp1"); err != nil {
		t.Fatal(err)
	}
	after := scanVisible()
	if len(after) != 2 ||
		after[string(k0)] != `{"id":"item-000","grp":"sp1"}` ||
		after[string(k1)] != "base" {
		t.Fatalf("after rollback to sp1 visible rows = %v", after)
	}
}

func BenchmarkScanColumnPageVsKeyBatch(b *testing.B) {
	const totalRows = 1024
	part, coord := newColScanFixture(b, totalRows)
	ctx := b.Context()
	cols := []string{"id", "status"}

	b.Run("before_key_plus_batch", func(b *testing.B) {
		part.wireBytes.Store(0)
		part.keyRPCs.Store(0)
		part.batchRPCs.Store(0)
		var scratch distributedtxn.ScanScratch
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			txn, err := coord.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			var cur distributedtxn.ScanCursor
			keys, done, err := txn.ScanPrefixPage(ctx, 1, part.prefix, &cur, totalRows, &scratch)
			if err != nil || !done || len(keys) != totalRows {
				b.Fatalf("scan: n=%d done=%v err=%v", len(keys), done, err)
			}
			vals, found, err := txn.ReadBatchInto(ctx, 1, keys, &scratch)
			if err != nil || len(vals) != totalRows || !found[0] {
				b.Fatalf("batch: n=%d err=%v", len(vals), err)
			}
			_ = txn.Rollback(ctx)
		}
		b.StopTimer()
		b.ReportMetric(float64(part.wireBytes.Load())/float64(b.N*totalRows), "wireB/row")
		b.ReportMetric(float64(part.keyRPCs.Load()+part.batchRPCs.Load())/float64(b.N), "rt/op")
	})

	b.Run("after_column_page", func(b *testing.B) {
		part.wireBytes.Store(0)
		part.colRPCs.Store(0)
		part.batchRPCs.Store(0)
		var scratch distributedtxn.ScanScratch
		var page distributedtxn.ColumnPage
		var pld columnPagePayload
		page.Payload = &pld
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			txn, err := coord.Begin(ctx)
			if err != nil {
				b.Fatal(err)
			}
			var cur distributedtxn.ScanCursor
			handled, done, err := txn.ScanColumnPage(ctx, 1, part.prefix, cols, &cur, totalRows, &page, &scratch)
			if err != nil || !handled || !done || page.RowCount != totalRows {
				b.Fatalf("colpage: handled=%v done=%v n=%d err=%v", handled, done, page.RowCount, err)
			}
			for i := range page.RowCount {
				pld.docBuf = appendColumnRowJSON(pld.docBuf[:0], &pld, i)
			}
			_ = txn.Rollback(ctx)
		}
		b.StopTimer()
		b.ReportMetric(float64(part.wireBytes.Load())/float64(b.N*totalRows), "wireB/row")
		b.ReportMetric(float64(part.colRPCs.Load()+part.batchRPCs.Load())/float64(b.N), "rt/op")
	})
}
