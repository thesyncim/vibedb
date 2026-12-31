package durable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"

	"github.com/thesyncim/vibecodec/columnbatch"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibekit/orderedkey"
)

func encodeComp2Key(dst []byte, a, b int64) []byte {
	dst = orderedkey.AppendInt64Ascending(dst[:0], a)
	return orderedkey.AppendInt64Ascending(dst, b)
}

func encodeComp3IntUUIDUUIDKey(dst []byte, tenant int64, u1, u2 string) []byte {
	dst = orderedkey.AppendInt64Ascending(dst[:0], tenant)
	dst, _ = orderedkey.AppendString(dst, []byte(u1), orderedkey.Ascending)
	dst, _ = orderedkey.AppendString(dst, []byte(u2), orderedkey.Ascending)
	return dst
}

func putTestColumnarRows(t *testing.T, tbl *Table, keys [][]byte, col0 []int64, col1 []string, col2 []int64) {
	t.Helper()
	n := len(keys)
	const chunk = 512
	for start := 0; start < n; start += chunk {
		end := min(start+chunk, n)
		m := end - start
		b := columnbatch.GetBatch()
		b.ResetSchema(
			columnbatch.ColSpec{Name: "a", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "b", Type: columnbatch.TypeBytes},
			columnbatch.ColSpec{Name: "c", Type: columnbatch.TypeInt64},
		)
		b.Cols[0].Rows = m
		b.Cols[0].I64 = append(b.Cols[0].I64[:0], col0[start:end]...)
		b.Cols[1].Rows = m
		b.Cols[1].Refs = b.Cols[1].Refs[:0]
		b.Cols[1].Arena = b.Cols[1].Arena[:0]
		for _, s := range col1[start:end] {
			off := len(b.Cols[1].Arena)
			b.Cols[1].Arena = append(b.Cols[1].Arena, s...)
			b.Cols[1].Refs = append(b.Cols[1].Refs, columnbatch.PackRef(off, len(s)))
		}
		b.Cols[2].Rows = m
		b.Cols[2].I64 = append(b.Cols[2].I64[:0], col2[start:end]...)
		b.Rows = m
		if err := tbl.PutColumnarBatch(keys[start:end], b); err != nil {
			columnbatch.PutBatch(b)
			t.Fatalf("PutColumnarBatch[%d:%d]: %v", start, end, err)
		}
		columnbatch.PutBatch(b)
	}
}

func collectRangeIDs(
	t *testing.T,
	tbl *Table,
	lower, upper []byte,
	lowerExclusive bool,
	cols []int,
	withKeys bool,
) ([]int64, [][]byte) {
	t.Helper()
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var keysArg *ColumnarKeys
	if withKeys {
		keysArg = &ColumnarKeys{}
	}
	var gotIDs []int64
	var gotKeys [][]byte
	err := tbl.ScanColumnarRangeInto(lower, upper, lowerExclusive, cols, dst, keysArg, func(b *columnbatch.Batch, startRow, endRow int) error {
		for r := startRow; r < endRow; r++ {
			gotIDs = append(gotIDs, b.Cols[0].I64[r])
			if withKeys {
				gotKeys = append(gotKeys, bytes.Clone(keysArg.Keys[r]))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ScanColumnarRangeInto: %v", err)
	}
	return gotIDs, gotKeys
}

func TestColumnarRangeSingleLeafAndBoundaries(t *testing.T) {
	f := openTestFile(t, filepath.Join(t.TempDir(), "single.vjc"))
	tbl, err := Create(f, Options{
		ColumnarCols: []columnbatch.ColSpec{
			{Name: "a", Type: columnbatch.TypeInt64},
			{Name: "b", Type: columnbatch.TypeBytes},
			{Name: "c", Type: columnbatch.TypeInt64},
		},
		Durability: DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	const n = 50
	keys := make([][]byte, n)
	col0 := make([]int64, n)
	col1 := make([]string, n)
	col2 := make([]int64, n)
	for i := range n {
		k := orderedkey.AppendInt64Ascending(nil, int64(i*2))
		keys[i] = k
		col0[i] = int64(i * 2)
		col1[i] = fmt.Sprintf("val-%03d", i)
		col2[i] = int64(i * 10)
	}
	putTestColumnarRows(t, tbl, keys, col0, col1, col2)

	cases := []struct {
		name     string
		lo, hi   int64
		hasLo    bool
		hasHi    bool
		loExcl   bool
		hiIncl   bool
		wantIDs  []int64
		withKeys bool
	}{
		{"all", 0, 0, false, false, false, false, col0, true},
		{"exact_hit_single", 20, 20, true, true, false, true, []int64{20}, true},
		{"exact_miss_odd", 21, 21, true, true, false, true, nil, false},
		{"exclusive_both", 10, 16, true, true, true, false, []int64{12, 14}, true},
		{"inclusive_both", 10, 16, true, true, false, true, []int64{10, 12, 14, 16}, true},
		{"empty_inverted", 40, 20, true, true, false, false, nil, false},
		{"empty_equal_excl", 20, 20, true, true, true, false, nil, false},
		{"before_first", -100, -10, true, true, false, true, nil, false},
		{"after_last", 200, 300, true, true, false, true, nil, false},
		{"open_upper", 94, 0, true, false, false, false, []int64{94, 96, 98}, true},
		{"open_lower", 0, 6, false, true, false, false, []int64{0, 2, 4}, true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var lo, hi []byte
			if tc.hasLo {
				lo = orderedkey.AppendInt64Ascending(nil, tc.lo)
			}
			if tc.hasHi {
				hi = orderedkey.AppendInt64Ascending(nil, tc.hi)
				if tc.hiIncl {
					hi = append(hi, 0x00)
				}
			}
			gotIDs, gotKeys := collectRangeIDs(t, tbl, lo, hi, tc.loExcl, []int{0}, tc.withKeys)
			if len(gotIDs) != len(tc.wantIDs) {
				t.Fatalf("got %v, want %v", gotIDs, tc.wantIDs)
			}
			for i := range gotIDs {
				if gotIDs[i] != tc.wantIDs[i] {
					t.Fatalf("idx %d: got %d, want %d", i, gotIDs[i], tc.wantIDs[i])
				}
				if tc.withKeys {
					wantKey := orderedkey.AppendInt64Ascending(nil, tc.wantIDs[i])
					if !bytes.Equal(gotKeys[i], wantKey) {
						t.Fatalf("idx %d: key mismatch", i)
					}
				}
			}
		})
	}

	// Early stop sentinel propagation.
	sentinel := errors.New("stop early sentinel")
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	calls := 0
	err = tbl.ScanColumnarRangeInto(nil, nil, false, []int{0}, dst, nil, func(_ *columnbatch.Batch, startRow, endRow int) error {
		calls++
		return sentinel
	})
	if !errors.Is(err, sentinel) || calls != 1 {
		t.Fatalf("sentinel err = %v (calls=%d), want sentinel (calls=1)", err, calls)
	}
}

func TestColumnarRangeMultiLeafCompositeAndAllocs(t *testing.T) {
	f := openTestFile(t, filepath.Join(t.TempDir(), "multi.vjc"))
	tbl, err := Create(f, Options{
		ColumnarCols: []columnbatch.ColSpec{
			{Name: "a", Type: columnbatch.TypeInt64},
			{Name: "b", Type: columnbatch.TypeBytes},
			{Name: "c", Type: columnbatch.TypeInt64},
		},
		Durability: DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	// Composite 3-col (INT, UUID, UUID) with enough rows to force multiple leaf splits.
	const tenants = 5
	const entitiesPerTenant = 40
	const membersPerEntity = 25
	total := tenants * entitiesPerTenant * membersPerEntity
	keys := make([][]byte, 0, total)
	col0 := make([]int64, 0, total)
	col1 := make([]string, 0, total)
	col2 := make([]int64, 0, total)
	for tid := int64(1); tid <= tenants; tid++ {
		for e := range entitiesPerTenant {
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012x", e)
			for m := range membersPerEntity {
				u2 := fmt.Sprintf("00000000-0000-4000-a000-%012x", m)
				k := encodeComp3IntUUIDUUIDKey(nil, tid, u1, u2)
				keys = append(keys, append([]byte(nil), k...))
				col0 = append(col0, tid*1_000_000+int64(e)*1000+int64(m))
				col1 = append(col1, fmt.Sprintf("payload-%d-%d-%d", tid, e, m))
				col2 = append(col2, int64(m))
			}
		}
	}
	putTestColumnarRows(t, tbl, keys, col0, col1, col2)

	// Confirm we actually have multiple leaves.
	if router := tbl.primaryRouter.Load(); router == nil || router.Len() < 2 {
		t.Fatalf("expected multi-leaf router, got %v", router)
	}

	targetTID := int64(3)
	targetEntity := fmt.Sprintf("00000000-0000-4000-8000-%012x", 19)
	prefix := orderedkey.AppendInt64Ascending(nil, targetTID)
	prefix, _ = orderedkey.AppendString(prefix, []byte(targetEntity), orderedkey.Ascending)
	upper := append(bytes.Clone(prefix), 0xff)

	gotIDs, gotKeys := collectRangeIDs(t, tbl, prefix, upper, false, []int{0, 2}, true)
	if len(gotIDs) != membersPerEntity {
		t.Fatalf("got %d rows, want %d", len(gotIDs), membersPerEntity)
	}
	for m := range membersPerEntity {
		want := targetTID*1_000_000 + 19*1000 + int64(m)
		if gotIDs[m] != want {
			t.Fatalf("row %d: got %d, want %d", m, gotIDs[m], want)
		}
		if !bytes.HasPrefix(gotKeys[m], prefix) {
			t.Fatalf("row %d: key missing prefix", m)
		}
	}

	// Range across 2-col prefix boundary spanning multiple leaves.
	lower2 := orderedkey.AppendInt64Ascending(nil, 2)
	upper2 := append(orderedkey.AppendInt64Ascending(nil, 3), 0xff)
	got2, _ := collectRangeIDs(t, tbl, lower2, upper2, false, []int{0}, false)
	want2 := 2 * entitiesPerTenant * membersPerEntity
	if len(got2) != want2 {
		t.Fatalf("2-tenant range got %d rows, want %d", len(got2), want2)
	}

	// Warm 0 allocs/op check on repeated prefix seek (non-race builds).
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	cols := []int{0, 2}
	var sum int64
	cb := func(b *columnbatch.Batch, startRow, endRow int) error {
		for r := startRow; r < endRow; r++ {
			sum += b.Cols[0].I64[r]
		}
		return nil
	}
	if err := tbl.ScanColumnarRangeInto(prefix, upper, false, cols, dst, nil, cb); err != nil {
		t.Fatal(err)
	}
	if !raceDetectorEnabled {
		allocs := testing.AllocsPerRun(200, func() {
			sum = 0
			if err := tbl.ScanColumnarRangeInto(prefix, upper, false, cols, dst, nil, cb); err != nil {
				t.Fatal(err)
			}
		})
		if allocs != 0 {
			t.Fatalf("warm ScanColumnarRangeInto allocs = %.2f, want 0", allocs)
		}
	}

	// Concurrent snapshot isolation check.
	var snap Snapshot
	if err := tbl.SnapshotInto(&snap); err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Append a new tenant after taking the snapshot.
	newKeys := make([][]byte, 10)
	n0 := make([]int64, 10)
	n1 := make([]string, 10)
	n2 := make([]int64, 10)
	for i := range 10 {
		newKeys[i] = append([]byte(nil), encodeComp3IntUUIDUUIDKey(nil, 99, "00000000-0000-4000-8000-000000000001", fmt.Sprintf("00000000-0000-4000-a000-%012x", i))...)
		n0[i] = 99_000_000 + int64(i)
		n1[i] = "new"
		n2[i] = int64(i)
	}
	putTestColumnarRows(t, tbl, newKeys, n0, n1, n2)

	var wg sync.WaitGroup
	errCh := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			lb := columnbatch.GetBatch()
			defer columnbatch.PutBatch(lb)
			count := 0
			p99 := orderedkey.AppendInt64Ascending(nil, 99)
			u99 := append(bytes.Clone(p99), 0xff)
			if err := snap.ScanColumnarRangeInto(p99, u99, false, []int{0}, lb, nil, func(_ *columnbatch.Batch, s, e int) error {
				count += e - s
				return nil
			}); err != nil {
				errCh <- err
				return
			}
			if count != 0 {
				errCh <- fmt.Errorf("old snapshot saw %d new rows", count)
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for e := range errCh {
		t.Fatal(e)
	}
}

func TestColumnarRangeWideLeafAndComp2(t *testing.T) {
	f := openTestFile(t, filepath.Join(t.TempDir(), "wide_range.vjc"))
	tbl, err := Create(f, Options{
		ColumnarCols: logColumnarSpecs(),
		Durability:   DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	// 12,000 rows (> MaxBatchRows 4096) with composite 2-col (tenant, seq) keys.
	const tenants = 12
	const perTenant = 1000
	rows := tenants * perTenant
	keys, wb := makeLogWideBatch(rows, 1_700_000_000_000, 5432, "needle-row")
	keyArena := make([]byte, 0, rows*24)
	for r := range rows {
		tid := int64(r / perTenant)
		seq := int64(r % perTenant)
		base := len(keyArena)
		keyArena = append(keyArena, encodeComp2Key(nil, tid, seq)...)
		keys[r] = keyArena[base:len(keyArena):len(keyArena)]
		wb.Cols[0].I64[r] = tid*10000 + seq
		wb.Cols[1].I64[r] = seq
	}
	if err := tbl.PutColumnarWideBatch(keys, wb, nil, []int{3, 4}); err != nil {
		t.Fatalf("PutColumnarWideBatch: %v", err)
	}

	// Query tenant 5, seq in [250, 350).
	lo := encodeComp2Key(nil, 5, 250)
	hi := encodeComp2Key(nil, 5, 350)
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	var kbuf ColumnarKeys
	var got []int64
	err = tbl.ScanColumnarRangeInto(lo, hi, false, []int{0, 1}, dst, &kbuf, func(b *columnbatch.Batch, startRow, endRow int) error {
		for r := startRow; r < endRow; r++ {
			got = append(got, b.Cols[0].I64[r])
			wantK := encodeComp2Key(nil, 5, b.Cols[1].I64[r])
			if !bytes.Equal(kbuf.Keys[r], wantK) {
				return fmt.Errorf("row %d: key mismatch", r)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("wide ScanColumnarRangeInto: %v", err)
	}
	if len(got) != 100 || got[0] != 50250 || got[99] != 50349 {
		t.Fatalf("got len=%d first=%v last=%v, want 100 [50250..50349]", len(got), got[:min(1, len(got))], got[max(0, len(got)-1):])
	}

	// Empty wide range returns 0 rows cleanly.
	var emptyCount int
	err = tbl.ScanColumnarRangeInto(encodeComp2Key(nil, 99, 0), encodeComp2Key(nil, 99, 100), false, []int{0}, dst, nil, func(_ *columnbatch.Batch, s, e int) error {
		emptyCount += e - s
		return nil
	})
	if err != nil || emptyCount != 0 {
		t.Fatalf("empty wide range: count=%d err=%v", emptyCount, err)
	}

	// Check single-row lowerExclusive boundary inside wide leaf.
	var exclGot []int64
	err = tbl.ScanColumnarRangeInto(encodeComp2Key(nil, 5, 250), encodeComp2Key(nil, 5, 253), true, []int{0}, dst, nil, func(b *columnbatch.Batch, s, e int) error {
		for r := s; r < e; r++ {
			exclGot = append(exclGot, b.Cols[0].I64[r])
		}
		return nil
	})
	if err != nil || len(exclGot) != 2 || exclGot[0] != 50251 || exclGot[1] != 50252 {
		t.Fatalf("wide lowerExclusive got %v err=%v, want [50251 50252]", exclGot, err)
	}
	_ = binary.BigEndian
}

func TestColumnarRangePendingOverlayMismatch(t *testing.T) {
	f := openTestFile(t, filepath.Join(t.TempDir(), "overlay.vjc"))
	tbl, err := Create(f, Options{
		ColumnarCols: []columnbatch.ColSpec{
			{Name: "a", Type: columnbatch.TypeInt64},
			{Name: "b", Type: columnbatch.TypeBytes},
			{Name: "c", Type: columnbatch.TypeInt64},
		},
		Durability: DurabilitySync,
	})
	if err != nil {
		f.Close()
		t.Fatal(err)
	}
	defer tbl.Close()

	k := orderedkey.AppendInt64Ascending(nil, 1)
	putTestColumnarRows(t, tbl, [][]byte{k}, []int64{1}, []string{"x"}, []int64{2})

	// Mark a pending overlay bucket and confirm ScanColumnarRangeInto fails closed.
	ov := tbl.overlay()
	if ov == nil {
		t.Fatal("expected initialized overlay")
	}
	ov.bucketCount.Store(1)
	defer ov.bucketCount.Store(0)
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	err = tbl.ScanColumnarRangeInto(nil, nil, false, []int{0}, dst, nil, func(_ *columnbatch.Batch, _, _ int) error { return nil })
	if !errors.Is(err, ErrColumnarLeafMismatch) {
		t.Fatalf("expected ErrColumnarLeafMismatch with pending overlay, got %v", err)
	}
	_ = storeio.ColumnarPrimaryLeafMaxPayload
}

func BenchmarkColumnarRangePrefix(b *testing.B) {
	f := openTestFile(&testing.T{}, filepath.Join(b.TempDir(), "bench.vjc"))
	tbl, err := Create(f, Options{
		ColumnarCols: []columnbatch.ColSpec{
			{Name: "a", Type: columnbatch.TypeInt64},
			{Name: "b", Type: columnbatch.TypeBytes},
			{Name: "c", Type: columnbatch.TypeInt64},
		},
		Durability: DurabilitySync,
	})
	if err != nil {
		f.Close()
		b.Fatal(err)
	}
	defer tbl.Close()

	const tenants = 10
	const entitiesPerTenant = 50
	const membersPerEntity = 25
	total := tenants * entitiesPerTenant * membersPerEntity
	keys := make([][]byte, 0, total)
	col0 := make([]int64, 0, total)
	col1 := make([]string, 0, total)
	col2 := make([]int64, 0, total)
	for tid := int64(1); tid <= tenants; tid++ {
		for e := range entitiesPerTenant {
			u1 := fmt.Sprintf("00000000-0000-4000-8000-%012x", e)
			for m := range membersPerEntity {
				u2 := fmt.Sprintf("00000000-0000-4000-a000-%012x", m)
				k := encodeComp3IntUUIDUUIDKey(nil, tid, u1, u2)
				keys = append(keys, append([]byte(nil), k...))
				col0 = append(col0, tid*1_000_000+int64(e)*1000+int64(m))
				col1 = append(col1, fmt.Sprintf("p-%d-%d-%d", tid, e, m))
				col2 = append(col2, int64(m))
			}
		}
	}
	const chunk = 512
	for start := 0; start < len(keys); start += chunk {
		end := min(start+chunk, len(keys))
		m := end - start
		batch := columnbatch.GetBatch()
		batch.ResetSchema(
			columnbatch.ColSpec{Name: "a", Type: columnbatch.TypeInt64},
			columnbatch.ColSpec{Name: "b", Type: columnbatch.TypeBytes},
			columnbatch.ColSpec{Name: "c", Type: columnbatch.TypeInt64},
		)
		batch.Cols[0].Rows = m
		batch.Cols[0].I64 = append(batch.Cols[0].I64[:0], col0[start:end]...)
		batch.Cols[1].Rows = m
		batch.Cols[1].Refs = batch.Cols[1].Refs[:0]
		batch.Cols[1].Arena = batch.Cols[1].Arena[:0]
		for _, s := range col1[start:end] {
			off := len(batch.Cols[1].Arena)
			batch.Cols[1].Arena = append(batch.Cols[1].Arena, s...)
			batch.Cols[1].Refs = append(batch.Cols[1].Refs, columnbatch.PackRef(off, len(s)))
		}
		batch.Cols[2].Rows = m
		batch.Cols[2].I64 = append(batch.Cols[2].I64[:0], col2[start:end]...)
		batch.Rows = m
		if err := tbl.PutColumnarBatch(keys[start:end], batch); err != nil {
			b.Fatal(err)
		}
		columnbatch.PutBatch(batch)
	}

	prefix := orderedkey.AppendInt64Ascending(nil, 5)
	prefix, _ = orderedkey.AppendString(prefix, []byte(fmt.Sprintf("00000000-0000-4000-8000-%012x", 25)), orderedkey.Ascending)
	upper := append(bytes.Clone(prefix), 0xff)
	dst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(dst)
	cols := []int{0, 2}
	var sum int64
	cb := func(bt *columnbatch.Batch, s, e int) error {
		for r := s; r < e; r++ {
			sum += bt.Cols[0].I64[r]
		}
		return nil
	}
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		sum = 0
		if err := tbl.ScanColumnarRangeInto(prefix, upper, false, cols, dst, nil, cb); err != nil {
			b.Fatal(err)
		}
	}
	_ = sum
}
