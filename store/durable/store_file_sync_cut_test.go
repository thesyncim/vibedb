package durable

import (
	"encoding/binary"
	"os"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/benchalloc"
)

func syncCutTable(t testing.TB) (*Table, Options, string) {
	t.Helper()
	return syncCutTableProfile(t, true)
}

func syncCutTableProfile(t testing.TB, schema bool) (*Table, Options, string) {
	t.Helper()
	opts := testFileStoreOptions()
	opts.MaxBatchDocuments = 2
	if schema {
		opts.Table.Schema = testDurableStoreSchema(t)
	}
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
	t.Run("schema", func(t *testing.T) { checkSyncCutCrash(t, true) })
	t.Run("schemaless", func(t *testing.T) { checkSyncCutCrash(t, false) })
}

func checkSyncCutCrash(t *testing.T, schema bool) {
	c, opts, path := syncCutTableProfile(t, schema)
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

func BenchmarkSyncCutBatch(b *testing.B) {
	c, _, _ := syncCutTable(b)
	a, z := []byte("a"), []byte("z")
	doc := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	write := func(batch *WriteBatch) error {
		if err := batch.Put(a, doc); err != nil {
			return err
		}
		return batch.Put(z, doc)
	}
	for range 4 {
		if err := c.updatePrimaryBatchPrivate(write); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := c.updatePrimaryBatchPrivate(write); err != nil {
			b.Fatal(err)
		}
	}
	if c.Len() != 2 {
		b.Fatal(c.Len())
	}
}

func TestSyncCutMixedBatchCrash(t *testing.T) {
	c, opts, path := syncCutTable(t)
	ada := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	lin := []byte(`{"id":2,"profile":{"name":"Lin"}}`)
	for _, k := range []string{"a", "b"} {
		if _, err := c.Put([]byte(k), ada); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	base := c.state.Load()
	if _, err := c.Put([]byte("c"), ada); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(func(b *WriteBatch) error {
		if err := b.Put([]byte("a"), lin); err != nil {
			return err
		}
		return b.Put([]byte("d"), lin)
	}); err != nil {
		t.Fatal(err)
	}
	if err := c.Update(func(b *WriteBatch) error { return b.Put([]byte("b"), lin) }); err != nil {
		t.Fatal(err)
	}
	if c.state.Load() != base || c.Generation() != snap.Generation()+3 || c.Len() != 4 {
		t.Fatalf("physical root changed=%v generation=%d want %d count=%d", c.state.Load() != base, c.Generation(), snap.Generation()+3, c.Len())
	}
	if got, ok, err := snap.AppendRaw(nil, []byte("a")); err != nil || !ok || string(got) != string(ada) || snap.Len() != 2 {
		t.Fatal(string(got), ok, err, snap.Len())
	}
	want := map[string]string{"a": string(lin), "b": string(lin), "c": string(ada), "d": string(lin)}
	if got := verifyJournalCrashImage(t, opts, captureJournalImage(t, path), []map[string]string{want}, "mixed batch"); got != "recovered" {
		t.Fatal(got)
	}
}

func TestSyncCutBatchFallback(t *testing.T) {
	c, opts, path := syncCutTable(t)
	doc := []byte(`{"id":1,"profile":{"name":"Ada"}}`)
	for _, key := range []string{"a", "b"} {
		if _, err := c.Put([]byte(key), doc); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Update(func(b *WriteBatch) error { return b.Delete([]byte("a")) }); err != nil {
		t.Fatal(err)
	}
	if c.Len() != 1 || !c.packedLogicalCutPending() {
		t.Fatal(c.Len(), c.Generation())
	}
	before := c.Generation()
	large := []byte(`{"id":2,"profile":{"name":"` + strings.Repeat("x", 1024) + `"}}`)
	if err := c.Update(func(b *WriteBatch) error { return b.Put([]byte("c"), large) }); err != nil {
		t.Fatal(err)
	}
	if c.Generation() <= before || c.Len() != 2 {
		t.Fatal(c.Generation(), before, c.Len())
	}
	want := map[string]string{"b": string(doc), "c": string(large)}
	if got := verifyJournalCrashImage(t, opts, captureJournalImage(t, path), []map[string]string{want}, "overflow after delete"); got != "recovered" {
		t.Fatal(got)
	}
}

func TestSchemalessSyncCutAllocs(t *testing.T) {
	c, _, _ := syncCutTableProfile(t, false)
	var key [32]byte
	var doc [128]byte
	var i int64 = 100
	insert := func() {
		k, v := benchWriterInput(key[:0], doc[:0], i)
		if created, err := c.Put(k, v); err != nil || !created {
			t.Fatal(i, created, err)
		}
		i++
	}
	for range 4 {
		insert()
	}
	base := c.state.Load()
	if n := alloctest.PerRun(32, insert); n != 0 {
		t.Fatalf("warm synchronous inserts allocated %g times per op", n)
	}
	if c.state.Load() != base || c.Len() != uint64(i-100) {
		t.Fatal("unexpected physical publication or count", c.Len())
	}
}

func BenchmarkSchemalessSyncCutInsert(b *testing.B) {
	c, _, _ := syncCutTableProfile(b, false)
	var key [32]byte
	var doc [128]byte
	var i int64 = 100
	benchalloc.Run(b, true, func() {
		k, v := benchWriterInput(key[:0], doc[:0], i)
		if created, err := c.Put(k, v); err != nil || !created {
			b.Fatal(i, created, err)
		}
		i++
	})
}
