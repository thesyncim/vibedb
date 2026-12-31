package durable

import (
	"encoding/binary"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
)

// This fixture starts with a compact leaf wider than the posting mask.
// Updates revisit keys in the same wave, and different keys necessarily
// share the low eight hash bits when more than 256 are on the same leaf.
func TestFieldDeltaWideBatch(t *testing.T) {
	setTestWALSyncFsync(t)
	path := filepath.Join(t.TempDir(), "wide.db")
	tbl, file := openTestSyncTable(t, path, true)
	defer func() {
		_ = tbl.Close()
		_ = file.Close()
	}()
	const rows = 1000
	var keys [rows][8]byte
	for i := range keys {
		binary.BigEndian.PutUint64(keys[i][:], uint64(i+1))
	}
	tbl.options.MaxBatchDocuments = rows
	if err := tbl.Update(func(b *WriteBatch) error {
		for i := range keys {
			if err := b.Put(keys[i][:], fmt.Appendf(nil, `{"id":%d,"val":100000}`, i+1)); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	if wide, _ := wideLeafCount(t, tbl); wide == 0 {
		t.Fatal("no wide stripe")
	}
	field := []byte(`"val":`)
	var want [rows]int
	for i := range want {
		want[i] = 100000
	}
	var ops [32]FieldDeltaBatchOp
	apply := func() {
		if err := tbl.UpdateJSONIntFieldDirectBatch(ops[:]); err != nil {
			t.Fatal(err)
		}
		for i, op := range ops {
			if !op.Handled || !op.Updated || op.Err != nil {
				t.Fatalf("declined op %d key %x: %+v", i, op.Key, op)
			}
			want[binary.BigEndian.Uint64(op.Key)-1] += int(op.Operand)
		}
	}
	for start := 0; start < rows; start += len(ops) - 1 {
		for i := range ops {
			row := (start + i%(len(ops)-1)) % rows
			ops[i] = FieldDeltaBatchOp{
				Key: keys[row][:], FieldKey: field, Op: FieldDeltaAddInt64, Operand: int64(i + 1),
			}
		}
		apply()
	}
	if n := alloctest.PerRun(5, apply); n != 0 {
		t.Fatalf("warm wide batch allocated %g", n)
	}
	check := func() {
		t.Helper()
		seen := 0
		err := tbl.RangeRawCurrent(func(k, v []byte) error {
			if seen >= rows || len(k) != 8 || binary.BigEndian.Uint64(k) != uint64(seen+1) {
				return fmt.Errorf("unexpected key %x at %d", k, seen)
			}
			expected := fmt.Sprintf(`{"id":%d,"val":%d}`, seen+1, want[seen])
			if string(v) != expected {
				return fmt.Errorf("row %d: %s, want %s", seen+1, v, expected)
			}
			seen++
			return nil
		})
		if err != nil || seen != rows {
			t.Fatalf("scan %d/%d: %v", seen, rows, err)
		}
	}
	check()

	// End the journal window with live changes. Both the single and batch
	// paths must checkpoint, re-resolve and apply their increments once.
	for i := range 2 {
		before := tbl.automaticCheckpoints.Load()
		tbl.writer.Lock()
		tbl.journal.EndWindow()
		tbl.writer.Unlock()
		tbl.HoldAcks()
		if i == 0 {
			handled, updated, err := tbl.UpdateJSONIntFieldDirect(keys[0][:], field, FieldDeltaAddInt64, 13)
			if !handled || !updated || err != nil {
				t.Fatalf("single retry: handled=%t updated=%t err=%v", handled, updated, err)
			}
			want[0] += 13
		} else {
			apply()
		}
		if err := tbl.TakeAck().Wait(); err != nil {
			t.Fatal(err)
		}
		if tbl.automaticCheckpoints.Load() != before+1 || tbl.journal.WindowEnded() {
			t.Fatal("write did not recycle the journal exactly once")
		}
		check()
	}
	if err := tbl.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := tbl.Close(); err != nil {
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	tbl, file = openTestSyncTable(t, path, false)
	check()
}

func TestFieldDeltaOversizedWave(t *testing.T) {
	tbl, pair := repeatedFieldDeltaBatch(t)
	ops := make([]FieldDeltaBatchOp, groupCommitMaxBatch+1)
	for i := range ops {
		ops[i] = pair[i%2]
		ops[i].Handled, ops[i].Updated = true, true
	}
	generation := tbl.Generation()
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
		t.Fatal(err)
	}
	for i, op := range ops {
		if op.Handled || op.Updated || op.Err != nil {
			t.Fatalf("stale result for %d", i)
		}
	}
	if tbl.Generation() != generation {
		t.Fatal("oversized wave published changes")
	}
}
