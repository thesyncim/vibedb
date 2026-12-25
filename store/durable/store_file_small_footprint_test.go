package durable

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

func TestSmallStoreFootprintEmpty(t *testing.T) {
	const maxAllowedBytes = 32 << 10

	modes := []struct {
		name       string
		durability DurabilityMode
	}{
		{name: "sync", durability: DurabilitySync},
		{name: "async", durability: DurabilityAsyncVisible},
		{name: "buffered", durability: DurabilityBufferedVisible},
	}

	for _, tc := range modes {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "empty.vdb")
			f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			opts := testFileStoreOptions()
			opts.Durability = tc.durability

			col, err := Create(f, opts)
			if err != nil {
				f.Close()
				t.Fatalf("Create: %v", err)
			}
			root := col.state.Load().root
			if root.PrimaryRoot.Kind != storeio.PagePrimaryLeaf {
				t.Fatalf("empty PrimaryRoot.Kind = %v, want PagePrimaryLeaf", root.PrimaryRoot.Kind)
			}
			if err := col.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			info, err := f.Stat()
			if err != nil {
				t.Fatalf("Stat: %v", err)
			}
			size := info.Size()
			t.Logf("empty durable table (%s): %d bytes (%.1f KiB)", tc.name, size, float64(size)/1024)
			if size > maxAllowedBytes {
				t.Fatalf("empty durable table (%s) = %d bytes, want <= %d bytes", tc.name, size, maxAllowedBytes)
			}
			if size != 20<<10 {
				t.Fatalf("empty durable table (%s) = %d bytes, want exact 20480 bytes (16 KiB header/journal + 4 KiB direct leaf)", tc.name, size)
			}

			report, err := Verify(f)
			if err != nil {
				t.Fatalf("Verify: %v", err)
			}
			if !report.OK() {
				t.Fatalf("Verify findings: %+v", report.Findings)
			}
			f.Close()

			f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
			if err != nil {
				t.Fatal(err)
			}
			defer f2.Close()
			col2, err := Open(f2, opts)
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if col2.Len() != 0 {
				t.Fatalf("Len after reopen = %d, want 0", col2.Len())
			}
			if err := col2.Close(); err != nil {
				t.Fatalf("Close reopened: %v", err)
			}
		})
	}

	t.Run("indexed_with_schema", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "empty-indexed.vdb")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		opts := testFileStoreOptions()
		opts.Durability = DurabilitySync
		opts.Indexes = []store.IndexDefinition{{Name: "by_name", Paths: []string{"/name"}}}

		col, err := Create(f, opts)
		if err != nil {
			t.Fatalf("Create indexed: %v", err)
		}
		if col.state.Load().root.PrimaryRoot.Kind != storeio.PagePrimaryLeaf {
			t.Fatalf("empty indexed PrimaryRoot.Kind = %v, want PagePrimaryLeaf", col.state.Load().root.PrimaryRoot.Kind)
		}
		if err := col.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		info, err := f.Stat()
		if err != nil {
			t.Fatalf("Stat: %v", err)
		}
		t.Logf("empty indexed durable table: %d bytes (%.1f KiB)", info.Size(), float64(info.Size())/1024)
		if info.Size() > maxAllowedBytes {
			t.Fatalf("empty indexed table = %d bytes, want <= %d bytes", info.Size(), maxAllowedBytes)
		}
		report, err := Verify(f)
		if err != nil || !report.OK() {
			t.Fatalf("Verify indexed: err=%v findings=%+v", err, report.Findings)
		}
	})
}

func TestSmallStoreFootprintVCS1SmallAndGrowth(t *testing.T) {
	const maxSmallBytes = 32 << 10
	path := filepath.Join(t.TempDir(), "vcs1-small.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Durability: DurabilitySync}

	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const smallRows = 50
	for i := 0; i < smallRows; i++ {
		key := fmt.Sprintf("user:%04d", i)
		doc := fmt.Sprintf(`{"id":%d,"name":"user-%04d","active":true}`, i, i)
		if _, err := col.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatalf("Put %s: %v", key, err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
		t.Fatalf("50-row VCS1 PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	t.Logf("50-row VCS1 before CompactOnline: %d bytes (%.1f KiB)", info.Size(), float64(info.Size())/1024)
	if info.Size() > maxSmallBytes {
		t.Fatalf("50-row VCS1 = %d bytes, want <= %d bytes", info.Size(), maxSmallBytes)
	}

	// Verify CompactOnline preserves compact direct-leaf footprint on small VCS1 stores.
	if _, err := col.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline (small VCS1): %v", err)
	}
	if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
		t.Fatalf("50-row VCS1 after CompactOnline PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
	}

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	infoAfterCompact, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat after compact: %v", err)
	}
	t.Logf("50-row VCS1 after CompactOnline: %d bytes (%.1f KiB)", infoAfterCompact.Size(), float64(infoAfterCompact.Size())/1024)

	// Verify + Salvage on direct-leaf VCS1 store.
	if report, err := Verify(f); err != nil || !report.OK() {
		t.Fatalf("Verify small VCS1: err=%v findings=%+v", err, report.Findings)
	}
	salvagePath := filepath.Join(t.TempDir(), "vcs1-salvaged.vdb")
	sf, err := os.OpenFile(salvagePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	srep, err := Salvage(f, sf, opts)
	if err != nil {
		sf.Close()
		t.Fatalf("Salvage small VCS1: %v", err)
	}
	if srep.Documents != smallRows {
		sf.Close()
		t.Fatalf("Salvage recovered %d docs, want %d", srep.Documents, smallRows)
	}
	sf.Close()
	f.Close()

	// Reopen and grow past the small-store fast path into multi-leaf PagePrimaryCatalog.
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	col2, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("Open small VCS1: %v", err)
	}
	if col2.Len() != smallRows {
		t.Fatalf("reopened Len = %d, want %d", col2.Len(), smallRows)
	}

	const totalRows = 450
	for i := smallRows; i < totalRows; i++ {
		key := fmt.Sprintf("user:%04d", i)
		h := uint64(i) * 0x9e3779b97f4a7c15
		doc := fmt.Sprintf(
			`{"id":%d,"a":"%016x","b":"%016x","c":"%016x","d":"%016x"}`,
			i, h, h^0xdeadbeefcafebabe, h*31+7, h*131+17,
		)
		if _, err := col2.Put([]byte(key), []byte(doc)); err != nil {
			t.Fatalf("Put grow %s: %v", key, err)
		}
	}
	if err := col2.Flush(); err != nil {
		t.Fatalf("Flush after growth: %v", err)
	}
	if got := col2.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
		t.Fatalf("grown VCS1 PrimaryRoot.Kind = %v, want PagePrimaryCatalog", got)
	}
	if _, err := col2.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline (grown VCS1): %v", err)
	}
	if err := col2.Close(); err != nil {
		t.Fatalf("Close grown: %v", err)
	}

	if report, err := Verify(f2); err != nil || !report.OK() {
		t.Fatalf("Verify grown VCS1: err=%v findings=%+v", err, report.Findings)
	}
	col3, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("Open grown VCS1: %v", err)
	}
	defer col3.Close()
	if col3.Len() != totalRows {
		t.Fatalf("grown reopened Len = %d, want %d", col3.Len(), totalRows)
	}
	for _, check := range []int{0, 25, 49, 50, 200, totalRows - 1} {
		key := fmt.Sprintf("user:%04d", check)
		got, ok, err := col3.AppendRaw(nil, []byte(key))
		if err != nil || !ok || len(got) == 0 {
			t.Fatalf("AppendRaw(%s) = (len=%d, ok=%v, err=%v)", key, len(got), ok, err)
		}
	}
}

func TestSmallStoreFootprintVCSBSmallAndGrowth(t *testing.T) {
	const maxSmallBytes = 32 << 10
	path := filepath.Join(t.TempDir(), "vcsb-small.vdb")
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	opts := Options{Durability: DurabilitySync}

	col, err := Create(f, opts)
	if err != nil {
		f.Close()
		t.Fatalf("Create: %v", err)
	}

	const smallRows = 60
	keys, batch := buildColumnarTestBatch(0, smallRows)
	if err := col.PutColumnarBatch(keys, batch); err != nil {
		columnbatch.PutBatch(batch)
		t.Fatalf("PutColumnarBatch small: %v", err)
	}
	columnbatch.PutBatch(batch)

	if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
		t.Fatalf("60-row VCSB PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
	}
	info, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	t.Logf("60-row VCSB before CompactOnline: %d bytes (%.1f KiB)", info.Size(), float64(info.Size())/1024)
	if info.Size() > maxSmallBytes {
		t.Fatalf("60-row VCSB = %d bytes, want <= %d bytes", info.Size(), maxSmallBytes)
	}

	// Delete 10 rows and confirm direct leaf stays compact.
	deleted, err := col.DeleteColumnarKeys(keys[:10])
	if err != nil || deleted != 10 {
		t.Fatalf("DeleteColumnarKeys = (%d, %v), want (10, nil)", deleted, err)
	}
	if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
		t.Fatalf("50-row VCSB after delete PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
	}

	// CompactOnline preserves compact direct-leaf footprint.
	if _, err := col.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline (small VCSB): %v", err)
	}
	if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
		t.Fatalf("50-row VCSB after CompactOnline PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
	}

	if err := col.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	infoCompact, err := f.Stat()
	if err != nil {
		t.Fatalf("Stat after compact: %v", err)
	}
	t.Logf("50-row VCSB after CompactOnline: %d bytes (%.1f KiB)", infoCompact.Size(), float64(infoCompact.Size())/1024)

	// Verify + Salvage on direct-leaf VCSB store.
	if report, err := Verify(f); err != nil || !report.OK() {
		t.Fatalf("Verify small VCSB: err=%v findings=%+v", err, report.Findings)
	}
	salvagePath := filepath.Join(t.TempDir(), "vcsb-salvaged.vdb")
	sf, err := os.OpenFile(salvagePath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	srep, err := Salvage(f, sf, opts)
	if err != nil {
		sf.Close()
		t.Fatalf("Salvage small VCSB: %v", err)
	}
	if srep.Documents != smallRows-10 {
		sf.Close()
		t.Fatalf("Salvage small VCSB recovered %d, want %d", srep.Documents, smallRows-10)
	}
	sf.Close()
	f.Close()

	// Reopen, verify point read + scan, and grow into multi-leaf PagePrimaryCatalog.
	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	col2, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("Open small VCSB: %v", err)
	}
	dst := columnbatch.GetBatch()
	found, err := col2.GetColumnarInto(keys[25], nil, dst)
	columnbatch.PutBatch(dst)
	if err != nil || !found {
		t.Fatalf("GetColumnarInto small VCSB = (%v, %v), want (true, nil)", found, err)
	}

	// Grow past DirectPrimaryLeafMaxBytes into PagePrimaryCatalog.
	growKeys, growBatch := buildColumnarTestBatch(smallRows, 2500)
	if err := col2.PutColumnarBatch(growKeys, growBatch); err != nil {
		columnbatch.PutBatch(growBatch)
		t.Fatalf("PutColumnarBatch grow: %v", err)
	}
	columnbatch.PutBatch(growBatch)
	if got := col2.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
		t.Fatalf("grown VCSB PrimaryRoot.Kind = %v, want PagePrimaryCatalog", got)
	}
	if _, err := col2.CompactOnline(); err != nil {
		t.Fatalf("CompactOnline (grown VCSB): %v", err)
	}
	if err := col2.Close(); err != nil {
		t.Fatalf("Close grown VCSB: %v", err)
	}

	if report, err := Verify(f2); err != nil || !report.OK() {
		t.Fatalf("Verify grown VCSB: err=%v findings=%+v", err, report.Findings)
	}
	col3, err := Open(f2, opts)
	if err != nil {
		t.Fatalf("Open grown VCSB: %v", err)
	}
	defer col3.Close()
	scanned := 0
	scanDst := columnbatch.GetBatch()
	defer columnbatch.PutBatch(scanDst)
	if err := col3.ScanColumnarInto(nil, scanDst, func(b *columnbatch.Batch) error {
		scanned += b.Rows
		return nil
	}); err != nil {
		t.Fatalf("ScanColumnarInto grown VCSB: %v", err)
	}
	wantRows := (smallRows - 10) + 2500
	if scanned != wantRows {
		t.Fatalf("ScanColumnar grown VCSB rows = %d, want %d", scanned, wantRows)
	}
}

func TestSmallStoreFootprintEdgeCases(t *testing.T) {
	t.Run("buffered_promote_and_reopen", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "buffered-promote.vdb")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		opts := Options{Durability: DurabilityBufferedVisible}
		col, err := Create(f, opts)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		for i := 0; i < 30; i++ {
			key := fmt.Sprintf("buf:%04d", i)
			doc := fmt.Sprintf(`{"id":%d,"v":"small-%04d"}`, i, i)
			if _, err := col.Put([]byte(key), []byte(doc)); err != nil {
				t.Fatalf("Put small %d: %v", i, err)
			}
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush small: %v", err)
		}
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
			t.Fatalf("buffered 30-row PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
		}
		if info, err := f.Stat(); err != nil || info.Size() > 32<<10 {
			t.Fatalf("buffered 30-row size = %d (err=%v), want <= 32 KiB", info.Size(), err)
		}
		for i := 30; i < 600; i++ {
			key := fmt.Sprintf("buf:%04d", i)
			h := uint64(i) * 0x9e3779b97f4a7c15
			doc := fmt.Sprintf(`{"id":%d,"a":"%016x","b":"%016x","c":"%016x","d":"%016x"}`, i, h, h^0x123456789abcdef0, h*17+3, h*131+17)
			if _, err := col.Put([]byte(key), []byte(doc)); err != nil {
				t.Fatalf("Put grow %d: %v", i, err)
			}
		}
		if err := col.Flush(); err != nil {
			t.Fatalf("Flush grown: %v", err)
		}
		if err := col.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if report, err := Verify(f); err != nil || !report.OK() {
			t.Fatalf("Verify buffered promoted: err=%v findings=%+v", err, report.Findings)
		}
		col2, err := Open(f, opts)
		if err != nil {
			t.Fatalf("Open buffered promoted: %v", err)
		}
		defer col2.Close()
		if col2.Len() != 600 {
			t.Fatalf("reopened Len = %d, want 600", col2.Len())
		}
		// Flush made the new rows durable in the journal; the root changes
		// when their pages are written.
		if got := col2.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
			t.Fatalf("buffered grown PrimaryRoot.Kind = %v, want PagePrimaryCatalog", got)
		}
	})

	t.Run("promote_shrink_repromote_cycle", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "cycle.vdb")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		opts := Options{Durability: DurabilitySync}
		col, err := Create(f, opts)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		for i := 0; i < 600; i++ {
			key := fmt.Sprintf("k:%04d", i)
			h := uint64(i) * 0x9e3779b97f4a7c15
			doc := fmt.Sprintf(`{"id":%d,"a":"%016x","b":"%016x","c":"%016x","d":"%016x"}`, i, h, h^0xdeadbeefcafebabe, h*31+7, h*131+17)
			if _, err := col.Put([]byte(key), []byte(doc)); err != nil {
				t.Fatalf("Put %d: %v", i, err)
			}
		}
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
			t.Fatalf("grown PrimaryRoot.Kind = %v, want PagePrimaryCatalog", got)
		}
		for i := 5; i < 600; i++ {
			if _, err := col.Delete([]byte(fmt.Sprintf("k:%04d", i))); err != nil {
				t.Fatalf("Delete %d: %v", i, err)
			}
		}
		if _, err := col.CompactOnline(); err != nil {
			t.Fatalf("CompactOnline shrink: %v", err)
		}
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
			t.Fatalf("shrunk PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
		}
		// Re-promote from direct leaf back to PagePrimaryCatalog.
		for i := 5; i < 600; i++ {
			key := fmt.Sprintf("k:%04d", i)
			h := uint64(i) * 0x9e3779b97f4a7c15
			doc := fmt.Sprintf(`{"id":%d,"a":"%016x","b":"%016x","c":"%016x","d":"%016x"}`, i, h, h^0xdeadbeefcafebabe, h*31+7, h*131+17)
			if _, err := col.Put([]byte(key), []byte(doc)); err != nil {
				t.Fatalf("Put re-promote %d: %v", i, err)
			}
		}
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
			t.Fatalf("re-promoted PrimaryRoot.Kind = %v, want PagePrimaryCatalog", got)
		}
		if err := col.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if report, err := Verify(f); err != nil || !report.OK() {
			t.Fatalf("Verify cycle: err=%v findings=%+v", err, report.Findings)
		}
	})

	t.Run("direct_leaf_overflow_tail_reclaim", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "direct-overflow.vdb")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		opts := Options{Durability: DurabilitySync}
		col, err := Create(f, opts)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		big := make([]byte, 160<<10)
		for i := range big {
			big[i] = 'a' + byte(i%26)
		}
		bigDoc := fmt.Sprintf(`{"blob":"%s"}`, string(big))
		if _, err := col.Put([]byte("big"), []byte(bigDoc)); err != nil {
			t.Fatalf("Put big: %v", err)
		}
		if _, err := col.Put([]byte("tiny"), []byte(`{"ok":true}`)); err != nil {
			t.Fatalf("Put tiny: %v", err)
		}
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
			t.Fatalf("overflow direct-leaf PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
		}
		if _, err := col.Delete([]byte("big")); err != nil {
			t.Fatalf("Delete big: %v", err)
		}
		// Another small update triggers retirement + tail reclaim eligibility.
		if _, err := col.Put([]byte("tiny2"), []byte(`{"ok":2}`)); err != nil {
			t.Fatalf("Put tiny2: %v", err)
		}
		if err := col.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if report, err := Verify(f); err != nil || !report.OK() {
			t.Fatalf("Verify direct overflow: err=%v findings=%+v", err, report.Findings)
		}
		col2, err := Open(f, opts)
		if err != nil {
			t.Fatalf("Open direct overflow: %v", err)
		}
		defer col2.Close()
		if col2.Len() != 2 {
			t.Fatalf("reopened Len = %d, want 2", col2.Len())
		}
	})

	t.Run("vcsb_delete_all_to_empty_and_regrow", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "vcsb-empty-cycle.vdb")
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		opts := Options{Durability: DurabilitySync}
		col, err := Create(f, opts)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}
		keys, batch := buildColumnarTestBatch(0, 60)
		if err := col.PutColumnarBatch(keys, batch); err != nil {
			columnbatch.PutBatch(batch)
			t.Fatalf("PutColumnarBatch: %v", err)
		}
		columnbatch.PutBatch(batch)
		deleted, err := col.DeleteColumnarKeys(keys)
		if err != nil || deleted != 60 {
			t.Fatalf("DeleteColumnarKeys all = (%d, %v), want (60, nil)", deleted, err)
		}
		if got := col.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryLeaf {
			t.Fatalf("emptied VCSB PrimaryRoot.Kind = %v, want PagePrimaryLeaf", got)
		}
		if err := col.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		if report, err := Verify(f); err != nil || !report.OK() {
			t.Fatalf("Verify emptied VCSB: err=%v findings=%+v", err, report.Findings)
		}
		col2, err := Open(f, opts)
		if err != nil {
			t.Fatalf("Open emptied VCSB: %v", err)
		}
		defer col2.Close()
		bigKeys, bigBatch := buildColumnarTestBatch(0, 1500)
		if err := col2.PutColumnarBatch(bigKeys, bigBatch); err != nil {
			columnbatch.PutBatch(bigBatch)
			t.Fatalf("PutColumnarBatch regrow: %v", err)
		}
		columnbatch.PutBatch(bigBatch)
		if got := col2.state.Load().root.PrimaryRoot.Kind; got != storeio.PagePrimaryCatalog {
			t.Fatalf("regrown VCSB PrimaryRoot.Kind = %v, want PagePrimaryCatalog", got)
		}
	})
}
