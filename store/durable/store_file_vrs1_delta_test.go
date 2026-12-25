package durable

import (
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func openDeltaTestTable(t *testing.T, baseRows int) (*Table, *TypedTupleSchema, *TableVRS1Index) {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "delta.vjc"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	tbl, err := Create(f, Options{
		Durability: DurabilityBufferedVisible,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tbl.Close() })

	var keyBuf [32]byte
	for i := 1; i <= baseRows; i++ {
		k := orderedkey.AppendInt64Ascending(keyBuf[:0], int64(i))
		doc := fmt.Sprintf(`{"id":%d,"grp":%d,"val":%d,"name":"item-%d"}`, i, i%8, i*10, i)
		if _, err := tbl.Put(k, []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
		{Name: "id", Kind: TypedColInt64},
		{Name: "grp", Kind: TypedColInt64},
		{Name: "val", Kind: TypedColInt64},
		{Name: "name", Kind: TypedColText},
	})
	if err != nil {
		t.Fatal(err)
	}
	snap, err := tbl.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	idx, err := BuildTableVRS1FromSnapshot(snap, schema, 0)
	_ = snap.Close()
	if err != nil {
		t.Fatal(err)
	}
	if idx.baseKeyKind != vrs1KeyOrderedInt64 {
		t.Fatalf("expected vrs1KeyOrderedInt64, got %d", idx.baseKeyKind)
	}
	tbl.AttachVRS1(idx)
	return tbl, schema, idx
}

// deltaRowOf returns the live overlay row of pk, -1 when there is none.
func deltaRowOf(d *VRS1DeltaOverlay, pk int64) int {
	for r, have := range d.PKVals {
		if have == pk && !d.RowDead(r) {
			return r
		}
	}
	return -1
}

func TestVRS1DeltaOverlayLifecycle(t *testing.T) {
	const baseRows = 256
	tbl, _, baseIdx := openDeltaTestTable(t, baseRows)

	// Clean base returns (baseIdx, nil, true) and AttachedVRS1Live() == baseIdx.
	if got, delta, ok := tbl.AttachedVRS1LiveWithDelta(); !ok || got != baseIdx || delta != nil {
		t.Fatalf("clean state: got=(%v,%v,%v), want (baseIdx,nil,true)", got, delta, ok)
	}
	if tbl.AttachedVRS1Live() != baseIdx {
		t.Fatalf("expected AttachedVRS1Live() == baseIdx on clean table")
	}

	var keyBuf [32]byte
	// 1. Update existing row twice, insert new row, insert+delete row, delete base row.
	k10 := orderedkey.AppendInt64Ascending(keyBuf[:0], 10)
	if _, err := tbl.Put(k10, []byte(`{"id":10,"grp":3,"val":999,"name":"upd1"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put(k10, []byte(`{"id":10,"grp":5,"val":1234,"name":"upd2"}`)); err != nil {
		t.Fatal(err)
	}
	kNew := orderedkey.AppendInt64Ascending(keyBuf[:0], 300)
	if _, err := tbl.Put(kNew, []byte(`{"id":300,"grp":7,"val":777,"name":"ins"}`)); err != nil {
		t.Fatal(err)
	}
	kEphemeral := orderedkey.AppendInt64Ascending(keyBuf[:0], 301)
	if _, err := tbl.Put(kEphemeral, []byte(`{"id":301,"grp":1,"val":1,"name":"tmp"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Delete(kEphemeral); err != nil {
		t.Fatal(err)
	}
	kDel := orderedkey.AppendInt64Ascending(keyBuf[:0], 20)
	if _, err := tbl.Delete(kDel); err != nil {
		t.Fatal(err)
	}

	// AttachedVRS1Live() stays strictly nil when writes are pending.
	if tbl.AttachedVRS1Live() != nil {
		t.Fatalf("expected strict AttachedVRS1Live() == nil with pending overlay")
	}

	// AttachedVRS1LiveWithDelta() serves the exact live delta without rebuilding base.
	got, delta, ok := tbl.AttachedVRS1LiveWithDelta()
	if !ok || got != baseIdx || delta == nil {
		t.Fatalf("expected live delta overlay, got=(%v,%v,%v)", got, delta, ok)
	}
	if delta.EffectiveRowCount != baseRows { // +1 insert (300), -1 delete (20)
		t.Fatalf("EffectiveRowCount=%d, want %d", delta.EffectiveRowCount, baseRows)
	}
	if live := delta.RowCount - delta.deadRows; live != 2 { // id=10 updated + id=300 inserted
		t.Fatalf("%d live overlay rows, want 2", live)
	}
	if dIdx := deltaRowOf(delta, 10); !delta.BaseDead(9) || dIdx < 0 || delta.Ints[2][dIdx] != 1234 || delta.Ints[1][dIdx] != 5 || string(delta.Texts[3][dIdx]) != "upd2" {
		t.Fatalf("row 9 (id=10) patch mismatch: dIdx=%d", dIdx)
	}
	if !delta.BaseDead(19) || deltaRowOf(delta, 20) >= 0 {
		t.Fatal("row 19 (id=20) expected deleted")
	}
	if dIdx := deltaRowOf(delta, 300); dIdx < 0 || delta.Ints[2][dIdx] != 777 || string(delta.Texts[3][dIdx]) != "ins" {
		t.Fatalf("inserted id=300 mismatch: dIdx=%d", dIdx)
	}
	if deltaRowOf(delta, 301) >= 0 {
		t.Fatalf("ephemeral insert+delete id=301 must not appear")
	}

	// Delete-then-reinsert an existing base row.
	k30 := orderedkey.AppendInt64Ascending(keyBuf[:0], 30)
	if _, err := tbl.Delete(k30); err != nil {
		t.Fatal(err)
	}
	if _, err := tbl.Put(k30, []byte(`{"id":30,"grp":2,"val":555,"name":"reins"}`)); err != nil {
		t.Fatal(err)
	}
	_, delta2, ok := tbl.AttachedVRS1LiveWithDelta()
	if !ok || delta2 == nil {
		t.Fatalf("expected delta2 ok")
	}
	if dIdx := deltaRowOf(delta2, 30); !delta2.BaseDead(29) || dIdx < 0 || delta2.Ints[2][dIdx] != 555 || string(delta2.Texts[3][dIdx]) != "reins" {
		t.Fatalf("row 29 (id=30) reinsert mismatch: dIdx=%d", dIdx)
	}
}

func TestVRS1DeltaOverlayOverflowFallsBack(t *testing.T) {
	tbl, _, baseIdx := openDeltaTestTable(t, 64)
	var keyBuf [32]byte
	for i := 1; i <= rowChangeMinLimit+10; i++ {
		k := orderedkey.AppendInt64Ascending(keyBuf[:0], int64(1000+i))
		doc := fmt.Sprintf(`{"id":%d,"grp":%d,"val":%d,"name":"x"}`, 1000+i, i%4, i)
		if _, err := tbl.Put(k, []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	if got, delta, ok := tbl.AttachedVRS1LiveWithDelta(); ok || got != nil || delta != nil {
		t.Fatalf("expected fallback after overflow, got=(%v,%v,%v) base=%v", got, delta, ok, baseIdx)
	}
}

func TestVRS1DeltaOverlayConcurrentRace(t *testing.T) {
	tbl, _, baseIdx := openDeltaTestTable(t, 256)
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		var keyBuf [32]byte
		for iter := 1; iter <= 200; iter++ {
			id := int64((iter % 200) + 1)
			k := orderedkey.AppendInt64Ascending(keyBuf[:0], id)
			doc := fmt.Sprintf(`{"id":%d,"grp":%d,"val":%d,"name":"w%d"}`, id, iter%8, iter, iter)
			if _, err := tbl.Put(k, []byte(doc)); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
		}
		stop.Store(true)
	}()

	for !stop.Load() {
		got, delta, ok := tbl.AttachedVRS1LiveWithDelta()
		if !ok {
			continue
		}
		if got != baseIdx {
			t.Errorf("unexpected base idx pointer")
			break
		}
		if delta != nil && delta.EffectiveRowCount != 256 {
			t.Errorf("unexpected effective row count during in-place updates: %d", delta.EffectiveRowCount)
			break
		}
	}
	wg.Wait()
}

// TestVRS1DeltaFollowsStorage changes rows through every write path while the
// storage folds, splits, merges and checkpoints, and compares the columns with
// a scan each time. One copy has to serve the whole run: a path that publishes
// rows without logging them ends it.
func TestVRS1DeltaFollowsStorage(t *testing.T) {
	for _, lane := range []struct {
		name    string
		options Options
	}{
		{"sync", Options{Durability: DurabilitySync, RecoveryJournal: true}},
		{"buffered", Options{Durability: DurabilityBufferedVisible}},
	} {
		t.Run(lane.name, func(t *testing.T) {
			f, err := os.Create(filepath.Join(t.TempDir(), "rows.vjc"))
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			table, err := Create(f, lane.options)
			if err != nil {
				t.Fatal(err)
			}
			defer table.Close()
			table.DeferSyncs()
			schema, err := CompileTypedTupleSchema([]TypedColumnSpec{
				{Name: "id", Kind: TypedColInt64},
				{Name: "val", Kind: TypedColInt64},
				{Name: "name", Kind: TypedColText},
			})
			if err != nil {
				t.Fatal(err)
			}
			rng := rand.New(rand.NewPCG(1, 2))
			key := func(id int) []byte { return orderedkey.AppendInt64Ascending(nil, int64(id)) }
			row := func(id int) []byte {
				name := `null`
				if rng.IntN(5) != 0 {
					name = fmt.Sprintf(`"%s\u00e9"`, strings.Repeat("n", rng.IntN(120)))
				}
				return fmt.Appendf(nil, `{"id":%d,"name":%s,"val":%d}`, id, name, rng.IntN(1000))
			}
			const ids = 24000
			for at := 0; at < ids; at += 100 {
				if err := table.Update(func(b *WriteBatch) error {
					for id := at; id < at+100; id += 2 {
						if err := b.Put(key(id), row(id)); err != nil {
							return err
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}
			base, _, err := table.BuildVRS1(schema, 0)
			if err != nil {
				t.Fatal(err)
			}
			for step := range 60 {
				switch rng.IntN(6) {
				case 0:
					for range 40 {
						id := rng.IntN(ids)
						if _, err := table.Put(key(id), row(id)); err != nil {
							t.Fatal(err)
						}
					}
				case 1:
					for range 40 {
						if _, err := table.Delete(key(rng.IntN(ids))); err != nil {
							t.Fatal(err)
						}
					}
				case 2:
					if err := table.Update(func(b *WriteBatch) error {
						for range 40 {
							id := rng.IntN(ids)
							if rng.IntN(4) == 0 {
								if err := b.Delete(key(id)); err != nil {
									return err
								}
							} else if err := b.Put(key(id), row(id)); err != nil {
								return err
							}
						}
						return nil
					}); err != nil {
						t.Fatal(err)
					}
				case 3: // empties leaves, so they are merged or reclaimed
					at := rng.IntN(ids - 300)
					for id := at; id < at+300; id++ {
						if _, err := table.Delete(key(id)); err != nil {
							t.Fatal(err)
						}
					}
				case 4: // fills one place, so its leaves split
					at := rng.IntN(ids - 200)
					for id := at; id < at+200; id++ {
						if _, err := table.PutIfAbsent(key(id), row(id)); err != nil {
							t.Fatal(err)
						}
					}
				case 5:
					if err := table.Flush(); err != nil {
						t.Fatal(err)
					}
				}
				idx, delta, ok := table.AttachedVRS1LiveWithDelta()
				if !ok || idx != base {
					t.Fatalf("step %d: the columns stopped following the table", step)
				}
				checkVRS1Rows(t, table, idx, delta)
			}
		})
	}
}

// checkVRS1Rows compares idx and delta with a scan of table.
func checkVRS1Rows(t *testing.T, table *Table, idx *TableVRS1Index, delta *VRS1DeltaOverlay) {
	t.Helper()
	have := map[int64]string{}
	var scratch storeio.VRT1StripeScratch
	vals, valNulls, err := idx.ProjectInt64ColumnInto(nil, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	_, names, nameNulls, err := idx.ProjectTextColumnInto(nil, nil, nil, 2, &scratch)
	if err != nil {
		t.Fatal(err)
	}
	null := func(nulls []byte, r int) bool { return len(nulls) != 0 && nulls[r>>3]&(1<<(r&7)) != 0 }
	show := func(val int64, valNull bool, name []byte, nameNull bool) string {
		return fmt.Sprint(val, valNull, string(name), nameNull)
	}
	for r, id := range idx.pkVals {
		if !delta.BaseDead(r) {
			have[id] = show(vals[r], null(valNulls, r), names[r], null(nameNulls, r))
		}
	}
	rows := idx.RowCount
	if delta != nil {
		rows = delta.EffectiveRowCount
		for r, id := range delta.PKVals {
			if delta.RowDead(r) {
				continue
			}
			if _, twice := have[id]; twice {
				t.Fatalf("row %d is there twice", id)
			}
			have[id] = show(delta.Ints[1][r], delta.IsNull(1, r), delta.Texts[2][r], delta.IsNull(2, r))
		}
	}
	snapshot, err := table.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snapshot.Close()
	scanned := 0
	if err := snapshot.RangeRaw(func(_, doc []byte) error {
		var row struct {
			ID   int64   `json:"id"`
			Val  int64   `json:"val"`
			Name *string `json:"name"`
		}
		if err := json.Unmarshal(doc, &row); err != nil {
			return err
		}
		name := ""
		if row.Name != nil {
			name = *row.Name
		}
		if want := show(row.Val, false, []byte(name), row.Name == nil); have[row.ID] != want {
			return fmt.Errorf("row %d: columns have %q, table has %q", row.ID, have[row.ID], want)
		}
		scanned++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if scanned != len(have) || scanned != rows {
		t.Fatalf("table has %d rows, columns %d and count %d", scanned, len(have), rows)
	}
}

// TestVRS1DeltaKeepsHotRows writes the same few rows far more often than the
// overlay can hold rows.
func TestVRS1DeltaKeepsHotRows(t *testing.T) {
	table, _, base := openDeltaTestTable(t, 256)
	var old *VRS1DeltaOverlay
	for i := range 3 * rowChangeMinLimit {
		id := i%7 + 1
		doc := fmt.Sprintf(`{"id":%d,"grp":1,"val":%d,"name":"v%d"}`, id, i, i)
		if _, err := table.Put(orderedkey.AppendInt64Ascending(nil, int64(id)), []byte(doc)); err != nil {
			t.Fatal(err)
		}
		if i%100 != 0 {
			continue
		}
		idx, delta, ok := table.AttachedVRS1LiveWithDelta()
		if !ok || idx != base {
			t.Fatalf("write %d: the columns stopped following the table", i)
		}
		if r := deltaRowOf(delta, int64(id)); r < 0 || delta.Ints[2][r] != int64(i) || string(delta.Texts[3][r]) != fmt.Sprintf("v%d", i) {
			t.Fatalf("write %d is not in the columns", i)
		}
		if i == 100 {
			old = delta
		}
	}
	// A reader keeps the overlay it started with.
	if r := deltaRowOf(old, 100%7+1); old.RowCount != 101 || old.Ints[2][r] != 100 {
		t.Fatalf("an old overlay changed: %d rows, value %d", old.RowCount, old.Ints[2][r])
	}
}
