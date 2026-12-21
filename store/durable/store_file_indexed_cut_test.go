package durable

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
	"github.com/thesyncim/vibedb/store"
)

func indexedCutOptions() Options {
	opts := benchWriteOptions()
	opts.Durability = DurabilitySync
	opts.Indexes = []store.IndexDefinition{{Name: "tag", Paths: []string{"/tag"}}}
	return opts
}

func BenchmarkIndexedSyncCutInsert(b *testing.B) {
	c, closeTable := openBenchTable(b, indexedCutOptions())
	defer closeTable()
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

// A rejected structural batch can leave the expanded publication in
// memory. Readers must still see the exact previously acknowledged rows.
func TestIndexedSyncCutExpansion(t *testing.T) {
	c, _ := openBatchTable(t, indexedCutOptions())
	put := func(k, v string) {
		if _, err := c.Put([]byte(k), []byte(v)); err != nil {
			t.Fatal(err)
		}
	}
	put("a", `{"tag":"old"}`)
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	base := c.state.Load()
	put("a", `{"tag":"new"}`)
	put("b", `{"tag":"new"}`)
	put("c", `{"tag":"other"}`)
	if deleted, err := c.Delete([]byte("c")); err != nil || !deleted {
		t.Fatal(deleted, err)
	}
	if !c.packedLogicalCutPending() || c.state.Load() != base {
		t.Fatal("expected pending indexed writes")
	}
	before := c.Stats()
	pos := c.ImagePosition()
	gen := c.Generation()
	c.writer.Lock()
	err = c.expandSyncCutLocked()
	c.writer.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	after := c.Stats()
	if c.Generation() != gen || c.Len() != 2 || c.packedLogicalCutPending() || c.ImagePosition() != pos ||
		after.DeviceRootSyncs != before.DeviceRootSyncs || after.DeviceDataBarrierSyncs != before.DeviceDataBarrierSyncs ||
		after.JournalRecordSyncs != before.JournalRecordSyncs || after.JournalHeaderSyncs != before.JournalHeaderSyncs {
		t.Fatal("metadata expansion changed generation, count or persistence")
	}
	if got, ok, err := snap.AppendRaw(nil, []byte("a")); err != nil || !ok || string(got) != `{"tag":"old"}` {
		t.Fatal("old snapshot", string(got), ok, err)
	}
	if keys := primaryExactTestKeys(t, c, "tag", primaryExactTestNeedle(t, `"new"`)); len(keys) != 2 || keys[0] != "a" || keys[1] != "b" {
		t.Fatal("new postings", keys)
	}
	if keys := primaryExactTestKeys(t, c, "tag", primaryExactTestNeedle(t, `"old"`)); len(keys) != 0 {
		t.Fatal("stale postings", keys)
	}
}
