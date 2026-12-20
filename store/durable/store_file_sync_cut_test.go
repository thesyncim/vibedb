package durable

import (
	"encoding/binary"
	"os"
	"testing"
)

func syncCutTable(t testing.TB) (*Table, Options, string) {
	t.Helper()
	opts := testFileStoreOptions()
	opts.Table.Schema = testDurableStoreSchema(t)
	f, err := os.CreateTemp(t.TempDir(), "sync-cut-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { f.Close() })
	c, err := Create(f, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(); err != nil {
			t.Error(err)
		}
	})
	return c, opts, f.Name()
}

func BenchmarkSyncCutInsert(b *testing.B) {
	c, _, _ := syncCutTable(b)
	var key [8]byte
	doc := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	insert := func(i int) {
		binary.BigEndian.PutUint64(key[:], uint64(i))
		if ok, err := c.Put(key[:], doc); err != nil || !ok {
			b.Fatal(i, ok, err)
		}
	}
	insert(0)
	insert(1)
	b.ReportAllocs()
	i := 2
	for b.Loop() {
		insert(i)
		i++
	}
	if c.Len() != uint64(i) {
		b.Fatal(c.Len(), i)
	}
}

func TestSyncCutCountCrashAndSnapshot(t *testing.T) {
	c, opts, path := syncCutTable(t)
	doc := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	put := func(k string, created bool) {
		if got, err := c.Put([]byte(k), doc); err != nil || got != created {
			t.Fatal(k, got, err)
		}
	}
	put("a", true)
	put("b", true)
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	base := c.state.Load()
	check := func(step, count uint64) {
		t.Helper()
		if c.state.Load() != base || c.Len() != count || c.Generation() != base.root.Generation+step || snap.Len() != 2 {
			t.Fatalf("step %d count %d generation %d base %d folded %v", step, c.Len(), c.Generation(), base.root.Generation, c.state.Load() != base)
		}
	}
	del := func(k string) {
		if ok, err := c.Delete([]byte(k)); err != nil || !ok {
			t.Fatal(k, ok, err)
		}
	}
	del("a")
	check(1, 1)
	put("b", false)
	check(2, 1)
	put("c", true)
	check(3, 2)
	put("d", true)
	check(4, 3)
	if _, ok, err := snap.AppendRaw(nil, []byte("a")); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if _, ok, err := c.AppendRaw(nil, []byte("a")); err != nil || ok {
		t.Fatal(ok, err)
	}
	want := map[string]string{"b": string(doc), "c": string(doc), "d": string(doc)}
	if got := verifyJournalCrashImage(t, opts, captureJournalImage(t, path), []map[string]string{want}, "sync cut"); got != "recovered" {
		t.Fatal(got)
	}
	current, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer current.Close()
	if current.Len() != 3 || current.Generation() != base.root.Generation+4 || c.packedLogicalCutPending() {
		t.Fatal(current.Len(), current.Generation())
	}
}

func TestSyncCutConditionalStage(t *testing.T) {
	c, _, _ := syncCutTable(t)
	key := []byte("key")
	doc := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	for _, k := range [][]byte{key, []byte("second"), []byte("third")} {
		if ok, err := c.Put(k, doc); err != nil || !ok {
			t.Fatal(ok, err)
		}
	}
	before := c.Generation()
	c.writer.Lock()
	defer c.writer.Unlock()
	if !c.packedLogicalCutPending() {
		t.Fatal("missing point suffix")
	}
	batch := c.fileWriteBatch()
	defer c.releaseFileWriteBatch(batch)
	if err := batch.Put(key, []byte(`{"id":2,"profile":{"name":"Lin"}}`)); err != nil {
		t.Fatal(err)
	}
	staged, err := c.stagePrimaryBatchConditionalLocked(batch)
	if err != nil {
		t.Fatal(err)
	}
	defer c.unwindStagedPrimaryBatch(&staged)
	if !staged.live || staged.generation != before+1 || staged.state.root.DocumentCount != 3 || c.Generation() != before {
		t.Fatal(staged.live, staged.generation, before, c.Generation())
	}
}
