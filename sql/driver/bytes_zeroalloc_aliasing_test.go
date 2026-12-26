package driver

import (
	"context"
	"fmt"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/columnbatch"
	"github.com/thesyncim/vibedb/internal/pgfts"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

// TestByteSliceNoAliasingPGFTS verifies that mutating caller-owned key and doc
// buffers immediately after PGFTS index operations never corrupts stored keys,
// lookups, deletions, or persisted map files.
func TestByteSliceNoAliasingPGFTS(t *testing.T) {
	dir := t.TempDir()
	entry, err := newPGFTSIndexEntry(dir, pgftsIndexMeta{
		Table:      "docs",
		Name:       "docs_tsv_idx",
		ColumnPath: "/tsv",
		FileBase:   "docs_tsv_idx",
	})
	if err != nil {
		t.Fatalf("newPGFTSIndexEntry: %v", err)
	}
	entry.setBP128Locked(pgfts.NewBP128Builder(pgfts.ConfigSimple).Build())
	entry.releaseRedundantTINLocked()

	var tsv pgfts.TSVector
	if err := pgfts.ParseTSVectorInto(&tsv, "'alpha':1 'beta':2"); err != nil {
		t.Fatalf("ParseTSVectorInto: %v", err)
	}

	const n = 200
	keyBuf := make([]byte, 32)
	docBuf := make([]byte, 64)
	want := make([]string, n+1)

	for i := 1; i <= n; i++ {
		k := fmt.Sprintf("pk-%05d", i)
		want[i] = k
		copy(keyBuf, k)
		key := keyBuf[:len(k)]

		if i%2 == 0 {
			entry.upsertDeltaTSVLocked(key, &tsv, true)
		} else {
			d := fmt.Sprintf(`{"tsv":"'alpha':1 'doc%d':2"}`, i)
			docBuf = append(docBuf[:0], d...)
			entry.upsertDeltaDocLocked(key, docBuf, true)
			// Overwrite caller doc buffer immediately.
			for j := range docBuf {
				docBuf[j] = 'Z'
			}
		}
		// Overwrite caller key buffer immediately after insert.
		for j := range key {
			key[j] = 'X'
		}
	}

	// Verify all keys and docIDs survived caller buffer mutation intact.
	for i := 1; i <= n; i++ {
		if got := string(docIDSlabKey(entry.docIDToKey, entry.docIDDead, uint64(i))); got != want[i] {
			t.Fatalf("docIDToKey[%d] = %q, want %q", i, got, want[i])
		}
		probe := append(keyBuf[:0], want[i]...)
		got := entry.lookupDocIDNoTINLocked(probe)
		for j := range probe {
			probe[j] = 'Y'
		}
		if got != uint64(i) {
			t.Fatalf("lookupDocIDNoTINLocked(%q) = %d, want %d", want[i], got, i)
		}
	}

	// Delete odd keys with reusable buffer overwritten immediately after each call.
	for i := 1; i <= n; i += 2 {
		probe := append(keyBuf[:0], want[i]...)
		entry.deleteDeltaKeyLocked(probe)
		for j := range probe {
			probe[j] = 'Q'
		}
	}
	for i := 1; i <= n; i++ {
		probe := append(keyBuf[:0], want[i]...)
		got := entry.lookupDocIDNoTINLocked(probe)
		if i%2 == 1 && got != 0 {
			t.Fatalf("expected deleted key %q to return 0, got %d", want[i], got)
		}
		if i%2 == 0 && got != uint64(i) {
			t.Fatalf("expected live key %q to return %d, got %d", want[i], i, got)
		}
	}

	// Persist via saveSidecarMapSlab and verify both legacy and slab reload round-trip.
	entry.ensureKeyMapLocked()
	mapPath := filepath.Join(dir, "roundtrip.vfmap")
	if err := saveSidecarMapSlab(mapPath, pgftsMapMagic, 7, entry.nextDocID, entry.docIDToKey, entry.docIDDead, entry.keyToDocID, nil); err != nil {
		t.Fatalf("saveSidecarMapSlab: %v", err)
	}
	gen, nextID, idToKey, keyToID, err := loadSidecarMapFile(mapPath, pgftsMapMagic)
	if err != nil {
		t.Fatalf("loadSidecarMapFile: %v", err)
	}
	if gen != 7 || nextID != entry.nextDocID {
		t.Fatalf("loaded gen=%d nextID=%d, want 7/%d", gen, nextID, entry.nextDocID)
	}
	for i := 1; i <= n; i++ {
		if i%2 == 1 {
			if idToKey[i] != "" {
				t.Fatalf("reloaded deleted slot %d = %q, want empty", i, idToKey[i])
			}
			continue
		}
		if idToKey[i] != want[i] || keyToID[want[i]] != uint64(i) {
			t.Fatalf("reloaded slot %d mismatch: idToKey=%q keyToID=%d", i, idToKey[i], keyToID[want[i]])
		}
	}
	sGen, sNext, sSlab, sDead, err := loadSidecarMapSlab(mapPath, pgftsMapMagic)
	if err != nil {
		t.Fatalf("loadSidecarMapSlab: %v", err)
	}
	if sGen != 7 || sNext != entry.nextDocID {
		t.Fatalf("slab reloaded gen=%d nextID=%d, want 7/%d", sGen, sNext, entry.nextDocID)
	}
	for i := 1; i <= n; i++ {
		got := string(docIDSlabKey(sSlab, sDead, uint64(i)))
		if i%2 == 1 {
			if got != "" {
				t.Fatalf("slab reloaded deleted slot %d = %q, want empty", i, got)
			}
			continue
		}
		if got != want[i] {
			t.Fatalf("slab reloaded slot %d = %q, want %q", i, got, want[i])
		}
	}

	// Verify TIN upsert/delete path with buffer mutation too.
	entry.idx = nil
	entry.keyToDocID = bytemap.NewTable[uint64](0)
	entry.docIDToKey = newDocIDKeySlab(1, 0)
	entry.docIDDead = nil
	entry.nextDocID = 0
	entry.bp128 = nil
	entry.bp128Delta = nil
	entry.bp128DeltaKeys = nil
	entry.ensureTINLoadedLocked(nil)
	for i := 1; i <= 32; i++ {
		k := fmt.Sprintf("tin-%04d", i)
		probe := append(keyBuf[:0], k...)
		doc := []byte(`{"tsv":"'gamma':1 'delta':2"}`)
		entry.upsertDocLocked(probe, doc)
		for j := range probe {
			probe[j] = '!'
		}
		for j := range doc {
			doc[j] = '#'
		}
		if got, ok := entry.keyToDocID.Get([]byte(k)); !ok || got != uint64(i) {
			t.Fatalf("TIN keyToDocID[%q] = (%d,%v), want (%d,true)", k, got, ok, i)
		}
	}
}

// TestByteSliceNoAliasingWidePartitionSeenKeys verifies that widePartitionBuf
// duplicate checking backed by *bytemap.Set copies keys and detects duplicates
// even after caller buffers are overwritten.
func TestByteSliceNoAliasingWidePartitionSeenKeys(t *testing.T) {
	pb := &widePartitionBuf{strictlyAsc: true}
	buf := make([]byte, 32)
	add := func(s string) error {
		copy(buf, s)
		start := uint32(len(pb.keyArena))
		pb.keyArena = append(pb.keyArena, buf[:len(s)]...)
		end := uint32(len(pb.keyArena))
		// Overwrite caller buffer immediately.
		for i := range buf {
			buf[i] = 'Z'
		}
		return pb.checkAndRecordKey(start, end)
	}
	if err := add("k-002"); err != nil {
		t.Fatalf("add k-002: %v", err)
	}
	if err := add("k-003"); err != nil {
		t.Fatalf("add k-003: %v", err)
	}
	// Trigger unsorted fallback to bytemap.Set.
	if err := add("k-001"); err != nil {
		t.Fatalf("add k-001: %v", err)
	}
	if pb.strictlyAsc || pb.seenKeys == nil {
		t.Fatalf("expected unsorted transition to bytemap.Set")
	}
	// Mutate original keyArena bytes? Wait: bytemap.Set MUST own copies!
	saved := append([]byte(nil), pb.keyArena...)
	for i := range pb.keyArena {
		pb.keyArena[i] = 0xAA
	}
	if !pb.seenKeys.Has([]byte("k-001")) || !pb.seenKeys.Has([]byte("k-002")) || !pb.seenKeys.Has([]byte("k-003")) {
		t.Fatalf("seenKeys aliased keyArena instead of copying bytes")
	}
	copy(pb.keyArena, saved)
	if err := add("k-002"); err == nil {
		t.Fatalf("expected duplicate error for k-002")
	}
}

// TestByteSliceNoAliasingUniquePostimages verifies that validateUniquePostimages
// handles >16 rows and accurately rejects duplicates after document buffer reuse.
func TestByteSliceNoAliasingUniquePostimages(t *testing.T) {
	indexes := []indexMeta{{
		Name:   "users_email_uq",
		Paths:  []string{"/email"},
		Unique: true,
	}}
	const rows = 24
	docs := make([][]byte, rows)
	post := make([]seedDocument, rows)
	for i := range rows {
		docs[i] = []byte(fmt.Sprintf(`{"id":%d,"email":"u%d@example.com"}`, i, i))
		post[i] = seedDocument{key: fmt.Sprintf("k%02d", i), document: docs[i]}
	}
	if err := validateUniquePostimages(context.Background(), indexes, nil, post, nil); err != nil {
		t.Fatalf("expected unique batch to pass, got %v", err)
	}
	// Mutate one document to collide with row 3.
	copy(docs[rows-1], docs[3])
	if err := validateUniquePostimages(context.Background(), indexes, nil, post, nil); err == nil {
		t.Fatalf("expected duplicate error after mutating doc buffer")
	}
}

// TestByteSliceNoAliasingVRS1DeltaTextPred verifies VRS1 delta text comparisons
// using byteview.String reflect live buffer mutations cleanly without aliasing.
func TestByteSliceNoAliasingVRS1DeltaTextPred(t *testing.T) {
	buf := []byte("bravo")
	delta := &durable.VRS1DeltaOverlay{
		RowCount: 1,
		Texts:    [][][]byte{{buf}},
	}
	bpEq := vrs1BoundPred{
		col:      0,
		kind:     durable.TypedColText,
		exprKind: sqlast.ExprCompare,
		op:       sqlast.OpEq,
		s1:       "bravo",
	}
	bpLt := vrs1BoundPred{
		col:      0,
		kind:     durable.TypedColText,
		exprKind: sqlast.ExprCompare,
		op:       sqlast.OpLt,
		s1:       "charlie",
	}
	bpBetween := vrs1BoundPred{
		col:      0,
		kind:     durable.TypedColText,
		exprKind: sqlast.ExprBetween,
		s1:       "alpha",
		s2:       "delta",
	}
	bpIn := vrs1BoundPred{
		col:      0,
		kind:     durable.TypedColText,
		exprKind: sqlast.ExprIn,
		sList:    []string{"alpha", "bravo", "zulu"},
	}
	if !vrs1EvalDeltaPredVal(&bpEq, delta, 0) || !vrs1EvalDeltaPredVal(&bpLt, delta, 0) ||
		!vrs1EvalDeltaPredVal(&bpBetween, delta, 0) || !vrs1EvalDeltaPredVal(&bpIn, delta, 0) {
		t.Fatalf("expected all delta text predicates to match 'bravo'")
	}
	copy(buf, "omega")
	if vrs1EvalDeltaPredVal(&bpEq, delta, 0) || vrs1EvalDeltaPredVal(&bpLt, delta, 0) ||
		vrs1EvalDeltaPredVal(&bpBetween, delta, 0) || vrs1EvalDeltaPredVal(&bpIn, delta, 0) {
		t.Fatalf("expected all delta text predicates to stop matching after buffer overwrite to 'omega'")
	}
}

// --- Microbenchmarks for converted paths ---

func BenchmarkByteZeroAllocWideSeenKeys(b *testing.B) {
	const n = 256
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(fmt.Sprintf("key-%08d", (i*73)%n))
	}
	b.Run("bytemap_set", func(b *testing.B) {
		b.ReportAllocs()
		s := bytemap.NewSet(n)
		for b.Loop() {
			s.Reset()
			for _, k := range keys {
				s.Add(k)
			}
		}
	})
	b.Run("map_string_baseline", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			m := make(map[string]struct{}, n)
			for _, k := range keys {
				m[string(k)] = struct{}{}
			}
		}
	})
}

func BenchmarkByteZeroAllocUniqueByTuple(b *testing.B) {
	const n = 64
	tuples := make([][]byte, n)
	for i := range n {
		tuples[i] = []byte(fmt.Sprintf("tuple-email-%06d@example.com", i))
	}
	b.Run("bytemap_table", func(b *testing.B) {
		b.ReportAllocs()
		var byTuple bytemap.Table[int]
		for b.Loop() {
			byTuple.Reset()
			byTuple.Reserve(n)
			for i, t := range tuples {
				byTuple.Put(t, i)
			}
			for _, t := range tuples {
				_, _ = byTuple.Get(t)
			}
		}
	})
	b.Run("map_string_baseline", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			m := make(map[string]int, n)
			for i, t := range tuples {
				m[string(t)] = i
			}
			for _, t := range tuples {
				_ = m[string(t)]
			}
		}
	})
}

func BenchmarkByteZeroAllocPGFTSKeyMap(b *testing.B) {
	const n = 256
	keys := make([][]byte, n)
	for i := range n {
		keys[i] = []byte(fmt.Sprintf("pk-%08d", i))
	}
	b.Run("get_bytemap_table", func(b *testing.B) {
		b.ReportAllocs()
		m := bytemap.NewTable[uint64](n)
		for i, k := range keys {
			m.Put(k, uint64(i+1))
		}
		var sink uint64
		for b.Loop() {
			for _, k := range keys {
				id, _ := m.Get(k)
				sink += id
			}
		}
		_ = sink
	})
	b.Run("get_map_string_baseline", func(b *testing.B) {
		b.ReportAllocs()
		m := make(map[string]uint64, n)
		for i, k := range keys {
			m[string(k)] = uint64(i + 1)
		}
		var sink uint64
		for b.Loop() {
			for _, k := range keys {
				sink += m[string(k)]
			}
		}
		_ = sink
	})
	b.Run("put_get_bytemap_table", func(b *testing.B) {
		b.ReportAllocs()
		m := bytemap.NewTable[uint64](n)
		var sink uint64
		for b.Loop() {
			m.Reset()
			for i, k := range keys {
				m.Put(k, uint64(i+1))
			}
			for _, k := range keys {
				id, _ := m.Get(k)
				sink += id
			}
		}
		_ = sink
	})
	b.Run("put_get_map_string_baseline", func(b *testing.B) {
		b.ReportAllocs()
		var sink uint64
		for b.Loop() {
			m := make(map[string]uint64, n)
			for i, k := range keys {
				m[string(k)] = uint64(i + 1)
			}
			for _, k := range keys {
				sink += m[string(k)]
			}
		}
		_ = sink
	})
}

func BenchmarkByteZeroAllocVRS1DeltaTextPred(b *testing.B) {
	const rows = 512
	texts := make([][]byte, rows)
	for i := range rows {
		texts[i] = []byte("region-" + strconv.Itoa(i%16))
	}
	delta := &durable.VRS1DeltaOverlay{
		RowCount: rows,
		Texts:    [][][]byte{texts},
	}
	bp := vrs1BoundPred{
		col:      0,
		kind:     durable.TypedColText,
		exprKind: sqlast.ExprBetween,
		s1:       "region-2",
		s2:       "region-8",
	}
	b.Run("eval_func_byteview", func(b *testing.B) {
		b.ReportAllocs()
		hits := 0
		for b.Loop() {
			for r := range rows {
				if vrs1EvalDeltaPredVal(&bp, delta, r) {
					hits++
				}
			}
		}
		_ = hits
	})
	b.Run("inline_byteview_string", func(b *testing.B) {
		b.ReportAllocs()
		hits := 0
		for b.Loop() {
			for r := range rows {
				raw := byteview.String(delta.Texts[0][r])
				if raw >= bp.s1 && raw <= bp.s2 {
					hits++
				}
			}
		}
		_ = hits
	})
	b.Run("inline_string_conv", func(b *testing.B) {
		b.ReportAllocs()
		hits := 0
		for b.Loop() {
			for r := range rows {
				raw := delta.Texts[0][r]
				if string(raw) >= bp.s1 && string(raw) <= bp.s2 {
					hits++
				}
			}
		}
		_ = hits
	})
}

func BenchmarkByteZeroAllocPathMatchesPointer(b *testing.B) {
	path := &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "user_email"}}}
	const want = "/user_email"
	b.Run("stack_buf_byteview", func(b *testing.B) {
		b.ReportAllocs()
		hits := 0
		for b.Loop() {
			if pathMatchesPointer(path, want) {
				hits++
			}
		}
		_ = hits
	})
	b.Run("alloc_nil_baseline", func(b *testing.B) {
		b.ReportAllocs()
		hits := 0
		for b.Loop() {
			if string(path.AppendPointer(nil)) == want {
				hits++
			}
		}
		_ = hits
	})
}

func BenchmarkByteZeroAllocCopyPKStrSet(b *testing.B) {
	const n = 512
	var col columnbatch.Column
	col.Init(columnbatch.ColSpec{Type: columnbatch.TypeBytes})
	for i := range n {
		col.AppendBytes([]byte(fmt.Sprintf("tenant-%08d", i)))
	}
	b.Run("bytemap_set", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			s := bytemap.NewSet(n)
			for r := range n {
				s.Add(col.Bytes(r))
			}
			for r := range n {
				_ = s.Has(col.Bytes(r))
			}
		}
	})
	b.Run("map_string_baseline", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			m := make(map[string]struct{}, n)
			for r := range n {
				m[string(col.Bytes(r))] = struct{}{}
			}
			for r := range n {
				_, _ = m[string(col.Bytes(r))]
			}
		}
	})
}
