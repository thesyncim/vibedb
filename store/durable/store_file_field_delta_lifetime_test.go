package durable

import (
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"

	"github.com/thesyncim/vibekit/orderedkey"
)

func repeatedFieldDeltaBatch(t testing.TB) (*Table, []FieldDeltaBatchOp) {
	t.Helper()
	setTestWALSyncFsync(t)
	tbl, file := openTestSyncTable(t, filepath.Join(t.TempDir(), "delta.db"), true)
	t.Cleanup(func() {
		if err := tbl.Close(); err != nil {
			t.Error(err)
		}
		if err := file.Close(); err != nil {
			t.Error(err)
		}
	})
	keys := [][]byte{orderedkey.AppendInt64Ascending(nil, 2), orderedkey.AppendInt64Ascending(nil, 1)}
	for _, key := range keys {
		if _, err := tbl.Put(key, []byte(`{"val":100000}`)); err != nil {
			t.Fatal(err)
		}
	}
	ops := make([]FieldDeltaBatchOp, 8)
	for i := range ops {
		ops[i] = FieldDeltaBatchOp{Key: keys[i%2], FieldKey: []byte(`"val":`), Op: FieldDeltaAddInt64, Operand: 1}
	}
	return tbl, ops
}

// Exercise repeated keys in alternating order, including journal and publication.
func BenchmarkFieldDeltaRepeatedKeys(b *testing.B) {
	tbl, ops := repeatedFieldDeltaBatch(b)
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil || !ops[len(ops)-1].Updated {
			b.Fatalf("update=%v err=%v", ops[len(ops)-1], err)
		}
	}
}

func TestFieldDeltaRepeatedKeysZeroAlloc(t *testing.T) {
	tbl, ops := repeatedFieldDeltaBatch(t)
	runs := 0
	apply := func() {
		if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
			t.Fatal(err)
		}
		for _, op := range ops {
			if !op.Updated || !op.Handled || op.Err != nil {
				t.Fatalf("unexpected result %+v", op)
			}
		}
		runs++
	}
	apply()
	runtime.GC()
	runtime.GC()
	if got := alloctest.PerRun(1, func() {
		for range 8 {
			apply()
		}
	}); got != 0 {
		t.Fatalf("eight same-key batches allocated %g objects", got)
	}
	for i := 0; i < 2; i++ {
		got, found, err := tbl.AppendRaw(nil, ops[i].Key)
		want := fmt.Sprintf(`{"val":%d}`, 100000+4*runs)
		if !found || err != nil || string(got) != want {
			t.Fatalf("key %x got %q, want %s: %v", ops[i].Key, got, want, err)
		}
	}
	fc := tbl.fieldDeltas.Load()
	if fc == nil || len(fc.changed) != 0 || len(fc.staged) != 0 || len(fc.entries) != 0 {
		t.Fatal("combiner did not release its wave")
	}
	for i := range fc.mutationBuf {
		m, e := &fc.mutationBuf[i], &fc.entryBuf[i]
		if m.key != nil || m.value != nil || e.Key != nil || e.Value != nil {
			t.Fatalf("retained a borrowed key or value at %d", i)
		}
	}
	if tbl.overlay().prepareBatchBucketMap != nil {
		t.Fatal("small wave allocated a directory mirror")
	}
}

func TestFieldDeltaCombinerClose(t *testing.T) {
	tbl, ops := repeatedFieldDeltaBatch(t)
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil {
		t.Fatal(err)
	}
	fc := tbl.fieldDeltas.Load()
	var started, complete sync.WaitGroup
	const workers = 8
	started.Add(workers)
	for i := range workers {
		complete.Go(func() {
			local := append([]FieldDeltaBatchOp(nil), ops...)
			started.Done()
			for range 8 {
				var err error
				if i%2 == 0 {
					err = tbl.UpdateJSONIntFieldDirectBatch(local)
				} else {
					_, _, err = tbl.UpdateJSONIntFieldDirect(local[0].Key, local[0].FieldKey, FieldDeltaAddInt64, 1)
				}
				if err != nil {
					t.Errorf("update during close: %v", err)
					return
				}
			}
		})
	}
	started.Wait()
	err := tbl.Close()
	complete.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if fc == nil || !fc.stopped || fc.running || len(fc.queue) != 0 || tbl.fieldDeltas.Load() != stoppedFieldDeltas || tbl.getOrCreateFieldDeltaCombiner() != nil {
		t.Fatal("combiner survived close or was recreated")
	}
	if err := tbl.UpdateJSONIntFieldDirectBatch(ops); err != nil || ops[0].Handled || ops[0].Updated {
		t.Fatalf("closed batch retained a stale result: %+v %v", ops[0], err)
	}
}

func TestFieldDeltaScratchGrowthReleasesKeys(t *testing.T) {
	var fc fieldDeltaCombiner
	for _, count := range []int{4, 5, groupCommitMaxBatch + 1, 1} {
		fc.initScratch(count)
		fc.buckets = append(fc.buckets, fieldDeltaBucketState{})
		fc.arena = append(fc.arena, 1)
		for i := range count {
			fc.staged = append(fc.staged, fieldDeltaStaged{key: []byte{byte(i)}, docLen: 1})
		}
		fc.buildBatch(&primaryUnifiedOverlay{})
		if len(fc.entries) != count || len(fc.mutations) != count {
			t.Fatalf("wave %d lost records", count)
		}
		fc.resetScratch()
		for i := range fc.mutationBuf {
			m, e := &fc.mutationBuf[i], &fc.entryBuf[i]
			if m.key != nil || m.value != nil || e.Key != nil || e.Value != nil {
				t.Fatalf("wave %d retained inline key or value at %d", count, i)
			}
		}
		if count > groupCommitMaxBatch && (fc.mutations != nil || fc.entries != nil || fc.staged != nil) {
			t.Fatal("combiner retained oversized scratch")
		}
	}
}

func TestFieldDeltaLongKeyZeroAlloc(t *testing.T) {
	tbl, ops := repeatedFieldDeltaBatch(t)
	key := ops[0].Key
	field := []byte(`"` + strings.Repeat("z", 252) + `":`)
	if _, err := tbl.Put(key, []byte("{"+string(field)+"8000000000000000000}")); err != nil {
		t.Fatal(err)
	}
	if got := alloctest.PerRun(8, func() {
		handled, updated, err := tbl.UpdateJSONIntFieldDirect(key, field, FieldDeltaAddInt64, 1)
		if !handled || !updated || err != nil {
			t.Fatalf("long field key handled=%t updated=%t err=%v", handled, updated, err)
		}
	}); got != 0 {
		t.Fatalf("long field key allocated %g objects", got)
	}
}
