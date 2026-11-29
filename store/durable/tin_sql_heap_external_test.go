package durable_test

import (
	"fmt"
	"runtime"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestSQLTinReopenHeapResident reports the Go heap a reopened collection
// gains across one ==> and one SCORE() statement on the streaming-benchmark
// corpus (BenchmarkTinSearchStreamingOnDiskVsFullHeap's 4000 documents):
// the sidecar opens as a reader, so the delta is build metadata (ordinal
// keys, slot map, resident directory), never postings.
func TestSQLTinReopenHeapResident(t *testing.T) {
	dir := t.TempDir()
	db, err := durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	docs, err := db.CreateCollection("docs", durable.Options{Indexes: []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}})
	if err != nil {
		t.Fatal(err)
	}
	const n = 4000
	for i := 0; i < n; i++ {
		var body string
		switch {
		case i < 20:
			body = fmt.Sprintf("zipf zipf zipf zipf zipf luxury timepiece common filler %04d", i)
		case i%13 == 0:
			body = fmt.Sprintf("zipf zipf luxury archive words common filler %04d", i)
		default:
			body = fmt.Sprintf("zipf ordinary filler padding words here more words common %04d", i)
		}
		key := fmt.Sprintf("doc-%05d", i)
		doc := `{"id":` + strconv.Quote(key) + `,"body":` + strconv.Quote(body) + `}`
		if _, err := docs.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := docs.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := docs.TinSearch(snap, "/body", "zipf", 10); err != nil {
		t.Fatal(err)
	}
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err = durable.OpenDatabase(dir, durable.DatabaseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	catalog, err := db.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer catalog.Close()
	run := func(src string) int {
		statement, err := query.PrepareStatement(src)
		if err != nil {
			t.Fatal(err)
		}
		defer statement.Release()
		exec := query.Exec{}
		defer exec.Release()
		cursor, err := statement.RunInto(&exec, query.FromFileDatabase(catalog, "docs"), nil)
		if err != nil {
			t.Fatal(err)
		}
		rows := 0
		for cursor.Next() {
			rows++
		}
		return rows
	}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	matched := run(`SELECT o.id FROM docs AS o WHERE o.body ==> 'luxury AND NOT timepiece'`)
	scored := run(`SELECT o.id, SCORE() FROM docs AS o WHERE o.body ==> 'zipf' ORDER BY SCORE() DESC LIMIT 10`)
	runtime.GC()
	runtime.ReadMemStats(&after)
	if matched == 0 || scored != 10 {
		t.Fatalf("matched=%d scored=%d", matched, scored)
	}
	t.Logf("reopen + ==> + SCORE(): heap delta %d bytes (%d docs)", int64(after.HeapAlloc)-int64(before.HeapAlloc), n)
	runtime.KeepAlive(catalog)
}
