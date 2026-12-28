package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibejson/x/byteview"
)

func lane30EMakeBulkByteRecords(n, valWidth int) []PrimaryBulkBytesRecord {
	recs := make([]PrimaryBulkBytesRecord, n)
	keyBuf := make([]byte, 0, n*16)
	valBuf := make([]byte, 0, n*(valWidth+16))
	for i := range n {
		kStart := len(keyBuf)
		keyBuf = strconv.AppendUint(keyBuf, 1e15+uint64(i), 10)
		kEnd := len(keyBuf)

		vStart := len(valBuf)
		valBuf = append(valBuf, `{"i":`...)
		valBuf = strconv.AppendInt(valBuf, int64(i), 10)
		valBuf = append(valBuf, `,"g":"g`...)
		valBuf = strconv.AppendInt(valBuf, int64(i%8), 10)
		valBuf = append(valBuf, `","p":"`...)
		x := (uint64(i) * 0x9e3779b97f4a7c15) >> 40 % uint64(len(ingestLetters)-valWidth)
		valBuf = append(valBuf, ingestLetters[x:x+uint64(valWidth)]...)
		valBuf = append(valBuf, `"}`...)
		vEnd := len(valBuf)

		recs[i] = PrimaryBulkBytesRecord{
			Key:   keyBuf[kStart:kEnd:kEnd],
			Value: valBuf[vStart:vEnd:vEnd],
		}
	}
	return recs
}

func lane30EMakeCopyRows(n, valWidth int) []CopyBulkRow {
	recs := lane30EMakeBulkByteRecords(n, valWidth)
	rows := make([]CopyBulkRow, n)
	for i, r := range recs {
		rows[i] = CopyBulkRow{Key: r.Key, Value: r.Value}
	}
	return rows
}

func lane30EReferenceBulkStoreID(records []storeio.PrimaryGraphRecord, options normalizedFileStoreOptions) [16]byte {
	hash := sha256.New()
	_, _ = hash.Write([]byte("vibejson unified primary bulk v0\x00"))
	var fixed [8]byte
	writeUint64 := func(value uint64) {
		binary.LittleEndian.PutUint64(fixed[:], value)
		_, _ = hash.Write(fixed[:])
	}
	writeUint64(uint64(options.PageSize))
	writeUint64(uint64(options.MaxPageSize))
	writeUint64(uint64(options.MaterializationDamageGranule))
	writeUint64(options.PhysicalCapacityBytes)
	writeUint64(uint64(max(options.Table.IndexOptions.MaxDepth, 0)))
	writeUint64(uint64(options.MaxKeyBytes))
	writeUint64(uint64(options.InlineValueBytes))
	writeUint64(uint64(options.MaxDocumentBytes))
	writeUint64(uint64(fileStoreTableOptionFlags(
		options.Table, len(options.SkipIndexes) != 0,
		len(options.tinIndexes) != 0, options.OpaqueValues,
	)))
	writeUint64(uint64(len(options.indexes)))
	writeUint64(options.indexCatalogHash)
	writeUint64(uint64(len(records)))
	for _, record := range records {
		writeUint64(uint64(len(record.Key)))
		_, _ = hash.Write(byteview.Bytes(record.Key))
		writeUint64(uint64(len(record.Value)))
		_, _ = hash.Write(byteview.Bytes(record.Value))
	}
	var sum [sha256.Size]byte
	hash.Sum(sum[:0])
	var storeID [16]byte
	copy(storeID[:], sum[:])
	if storeID == ([16]byte{}) {
		storeID[0] = 1
	}
	return storeID
}

func TestLane30E_PrimaryBulkStoreIDDeterministic(t *testing.T) {
	opts, err := testFileStoreOptions().normalized()
	if err != nil {
		t.Fatal(err)
	}
	// Mix tiny keys/values and a value larger than a 4 KiB batch buffer.
	bigVal := string(bytes.Repeat([]byte("a"), 5000))
	cases := [][]storeio.PrimaryGraphRecord{
		nil,
		{{Key: "k1", Value: `{"a":1}`}},
		{
			{Key: "k1", Value: `{"a":1}`},
			{Key: "k2", Value: `{"b":"` + bigVal + `"}`},
			{Key: "k3", Value: `{"c":true}`},
		},
		func() []storeio.PrimaryGraphRecord {
			raw := lane30EMakeBulkByteRecords(512, 64)
			out := make([]storeio.PrimaryGraphRecord, len(raw))
			for i, r := range raw {
				out[i] = storeio.PrimaryGraphRecord{Key: string(r.Key), Value: string(r.Value)}
			}
			return out
		}(),
	}
	for ci, recs := range cases {
		got := primaryBulkStoreID(recs, opts)
		want := lane30EReferenceBulkStoreID(recs, opts)
		if got != want {
			t.Fatalf("case %d: primaryBulkStoreID=%x want=%x", ci, got, want)
		}
	}
}

func TestLane30E_CopyBulkSliceSourceZeroAlloc(t *testing.T) {
	rows := lane30EMakeCopyRows(64, 32)
	src := NewCopyBulkSliceSource(rows)
	allocs := testing.AllocsPerRun(100, func() {
		src.Mark()
		_ = src.Rewind()
		src.pos = 0
		for {
			_, _, _, ok, err := src.Next()
			if err != nil {
				t.Fatal(err)
			}
			if !ok {
				break
			}
		}
	})
	if allocs != 0 {
		t.Fatalf("CopyBulkSliceSource allocs/run = %v, want 0", allocs)
	}
}

func BenchmarkLane30E_PrimaryBulkStoreID(b *testing.B) {
	opts, err := testFileStoreOptions().normalized()
	if err != nil {
		b.Fatal(err)
	}
	raw := lane30EMakeBulkByteRecords(2048, 128)
	recs := make([]storeio.PrimaryGraphRecord, len(raw))
	for i, r := range raw {
		recs[i] = storeio.PrimaryGraphRecord{Key: string(r.Key), Value: string(r.Value)}
	}
	b.ReportAllocs()
	var sink [16]byte
	for b.Loop() {
		sink = primaryBulkStoreID(recs, opts)
	}
	if sink == ([16]byte{}) {
		b.Fatal("zero storeID")
	}
}

func BenchmarkLane30E_CreateFromByteRecords(b *testing.B) {
	recs := lane30EMakeBulkByteRecords(1024, 128)
	dir := b.TempDir()
	opts := testFileStoreOptions()
	opts.PageSize = 4096
	opts.MaxPageSize = storeio.GlobalTabletCatalogRootBytes
	b.ReportAllocs()
	for i := range b.N {
		path := filepath.Join(dir, fmt.Sprintf("bulk-%d.db", i))
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := CreateFromByteRecords(recs, f, opts); err != nil {
			_ = f.Close()
			b.Fatal(err)
		}
		_ = f.Close()
		_ = os.Remove(path)
	}
}

func TestLane30E_IngestWindowCursorAndFreeLocal(t *testing.T) {
	ws := ingestWorkspacePool.Get()
	defer ingestWorkspacePool.Put(ws)
	ws.hasBulkShape = true
	ws.bulkHoles = 2
	for i := range 10 {
		k := fmt.Appendf(nil, "k%04d", i)
		v := fmt.Appendf(nil, `{"v":%d}`, i)
		ws.bulkHoleLens = append(ws.bulkHoleLens, uint16(i), uint16(i+1))
		if err := ws.appendRow(k, storeio.CommonPrimaryLeafValue{Inline: v}); err != nil {
			t.Fatal(err)
		}
	}
	ws.shift(3)
	if ws.pendingSpans() != 7 {
		t.Fatalf("pendingSpans = %d, want 7", ws.pendingSpans())
	}
	s0 := ws.firstSpan()
	if string(ws.arena[s0.keyStart:s0.keyEnd]) != "k0003" {
		t.Fatalf("first key after shift(3) = %q, want k0003", ws.arena[s0.keyStart:s0.keyEnd])
	}
	// Verify save/compact preserves exact live tail and hole lengths.
	ws.savedSpans = ws.savedSpans[:0]
	ws.savedArena = ws.savedArena[:0]
	ws.savedBulkHoleLens = ws.savedBulkHoleLens[:0]
	ws.compactWindow()
	if ws.spanHead != 0 || ws.arenaHead != 0 || ws.holeHead != 0 {
		t.Fatalf("heads not zeroed after compact: %d %d %d", ws.spanHead, ws.arenaHead, ws.holeHead)
	}
	if ws.pendingSpans() != 7 || string(ws.arena[ws.spans[0].keyStart:ws.spans[0].keyEnd]) != "k0003" {
		t.Fatalf("first key after compact = %q", ws.arena[ws.spans[0].keyStart:ws.spans[0].keyEnd])
	}
	if len(ws.bulkHoleLens) != 14 || ws.bulkHoleLens[0] != 3 || ws.bulkHoleLens[1] != 4 {
		t.Fatalf("bulkHoleLens after compact = %v", ws.bulkHoleLens)
	}
	ws.shift(7)
	if ws.pendingSpans() != 0 || len(ws.arena) != 0 || len(ws.bulkHoleLens) != 0 {
		t.Fatalf("window not drained: spans=%d arena=%d holes=%d", len(ws.spans), len(ws.arena), len(ws.bulkHoleLens))
	}
	// Verify freeLocal returns sequential unused IDs via TrailingZeros64.
	clear(ws.used[:])
	ws.used[0] = 0b1011
	id, ok := ws.freeLocal()
	if !ok || id != 2 || ws.used[0] != 0b1111 {
		t.Fatalf("freeLocal = (%d, %v) used[0]=%b, want (2, true) used[0]=1111", id, ok, ws.used[0])
	}
	ws.used[0] = ^uint64(0)
	id, ok = ws.freeLocal()
	if !ok || id != 64 {
		t.Fatalf("freeLocal word1 = (%d, %v), want (64, true)", id, ok)
	}
}

func TestLane30E_SameBackingArray(t *testing.T) {
	buf := make([]byte, 128)
	other := make([]byte, 128)
	if !sameBackingArray(buf[:32], buf) {
		t.Fatal("prefix slice should match")
	}
	if !sameBackingArray(buf[16:64], buf) {
		t.Fatal("offset slice should match")
	}
	if sameBackingArray(other[:32], buf) {
		t.Fatal("different backing array must not match")
	}
	if sameBackingArray(buf[:0], buf) {
		t.Fatal("empty slice must return false")
	}
}

func BenchmarkLane30E_IngestWorkspaceShift(b *testing.B) {
	ws := ingestWorkspacePool.Get()
	defer ingestWorkspacePool.Put(ws)
	key := []byte("0000000000000001")
	val := bytes.Repeat([]byte("x"), 200)
	b.ReportAllocs()
	for b.Loop() {
		ws.spans, ws.arena = ws.spans[:0], ws.arena[:0]
		ws.spanHead, ws.arenaHead, ws.holeHead = 0, 0, 0
		for range 512 {
			_ = ws.appendRow(key, storeio.CommonPrimaryLeafValue{Inline: val})
		}
		for range 16 {
			ws.shift(32)
		}
	}
}

func BenchmarkLane30E_IngestSortedIncremental(b *testing.B) {
	rows := lane30EMakeCopyRows(4096, 160)
	b.ReportAllocs()
	for range b.N {
		b.StopTimer()
		path := filepath.Join(b.TempDir(), "store")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		opts := ingestTestOptions()
		opts.Durability = DurabilitySync
		coll, err := Create(file, opts)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := coll.Put([]byte("0"), []byte(`{"seed":true}`)); err != nil {
			b.Fatal(err)
		}
		src := NewCopyBulkSliceSource(rows)
		b.StartTimer()
		if err := coll.BeginRedoOwned(); err != nil {
			b.Fatal(err)
		}
		if _, err := coll.IngestSorted(src); err != nil {
			b.Fatal(err)
		}
		if err := coll.EndRedoOwned(); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		_ = coll.Close()
		_ = file.Close()
	}
}

func BenchmarkLane30E_IngestSortedExactIndex(b *testing.B) {
	rows := lane30EMakeCopyRows(2048, 96)
	b.ReportAllocs()
	for range b.N {
		b.StopTimer()
		path := filepath.Join(b.TempDir(), "store")
		file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			b.Fatal(err)
		}
		opts := ingestIndexedOptions()
		opts.Durability = DurabilitySync
		coll, err := Create(file, opts)
		if err != nil {
			b.Fatal(err)
		}
		src := NewCopyBulkSliceSource(rows)
		b.StartTimer()
		if err := coll.BeginRedoOwned(); err != nil {
			b.Fatal(err)
		}
		if _, err := coll.IngestSorted(src); err != nil {
			b.Fatal(err)
		}
		if err := coll.EndRedoOwned(); err != nil {
			b.Fatal(err)
		}
		b.StopTimer()
		_ = coll.Close()
		_ = file.Close()
	}
}

func BenchmarkLane30E_PrimaryFoldCrewEncode(b *testing.B) {
	path := filepath.Join(b.TempDir(), "store")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()
	opts := ingestTestOptions()
	opts.Durability = DurabilityBufferedVisible
	opts.RecoveryJournal = true
	opts.BufferCount = 0
	coll, err := Create(file, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer coll.Close()

	// Populate enough incompressible rows across distinct leaves so a crew encodes a full multi-worker wave.
	const numRows = 4096
	for i := range numRows {
		k := fmt.Sprintf("k%06d", i)
		x := (uint64(i) * 0x9e3779b97f4a7c15) >> 40 % uint64(len(ingestLetters)-256)
		v := fmt.Sprintf(`{"i":%d,"p":"%s"}`, i, ingestLetters[x:x+256])
		if _, err := coll.Put([]byte(k), []byte(v)); err != nil {
			b.Fatal(err)
		}
	}
	if err := coll.Flush(); err != nil {
		b.Fatal(err)
	}
	// Dirty each existing leaf once via overlay without checkpointing.
	coll.writer.Lock()
	state := coll.state.Load()
	router := coll.primaryRouter.Load()
	buckets := make([]storeio.BucketID, 0, 16)
	seen := make(map[storeio.BucketID]struct{})
	for i := 0; i < numRows && len(buckets) < 16; i += 16 {
		k := fmt.Sprintf("k%06d", i)
		route, rerr := coll.currentPrimaryResidentRoute(state, []byte(k))
		if rerr != nil {
			coll.writer.Unlock()
			b.Fatal(rerr)
		}
		if _, ok := seen[route.Bucket]; ok {
			continue
		}
		seen[route.Bucket] = struct{}{}
		buckets = append(buckets, route.Bucket)
	}
	pending := make([]filePrimaryPendingParent, 0, len(buckets))
	for _, bkt := range buckets {
		route, ok := router.ResolveBucketID(bkt)
		if !ok {
			continue
		}
		pending = append(pending, filePrimaryPendingParent{
			resident:    route,
			leafRoute:   storeio.SegmentedTabletRouterRoute{Bucket: route.Bucket},
			volatileRef: route.Ref,
		})
	}
	coll.writer.Unlock()
	if len(pending) < 2 {
		b.Skipf("only %d leaves populated", len(pending))
	}
	crew, err := coll.startPrimaryCrew(min(4, len(pending)))
	if err != nil {
		b.Fatal(err)
	}
	defer crew.finish()
	crew.table = coll
	crew.base = state
	crew.visible = state
	crew.generation = state.root.Generation + 1
	b.ReportAllocs()
	for b.Loop() {
		leaves := crew.encode(pending)
		for i := range leaves {
			if !leaves[i].ok {
				b.Fatalf("leaf %d encode failed", i)
			}
		}
	}
}

func BenchmarkLane30E_PrimaryNativeFoldWave(b *testing.B) {
	recs := lane30EMakeBulkByteRecords(4096, 256)
	path := filepath.Join(b.TempDir(), "store")
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()
	opts := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
	}
	if _, err := CreateFromByteRecords(recs, file, opts); err != nil {
		b.Fatal(err)
	}
	coll, err := Open(file, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer coll.Close()

	// Dirty distinct leaves via Put so primaryPendingParents holds real overlay-backed leaves.
	for i := 0; i < len(recs); i += 64 {
		v := fmt.Appendf(nil, `{"i":%d,"g":"g0","p":"%s"}`, i, ingestLetters[i%1024:i%1024+256])
		if _, err := coll.Put(recs[i].Key, v); err != nil {
			b.Fatal(err)
		}
		if len(coll.primaryPendingParents) >= 4 {
			break
		}
	}
	coll.writer.Lock()
	defer coll.writer.Unlock()
	state := coll.state.Load()
	active := coll.primaryNativeFoldActiveContexts(len(coll.primaryPendingParents))
	if active < 2 {
		b.Skipf("primaryNativeFoldActiveContexts=%d pending=%d", active, len(coll.primaryPendingParents))
	}
	coll.startPrimaryNativeFoldWorkers(active)
	defer coll.stopPrimaryNativeFoldWorkers(active)
	gen := state.root.Generation + 1
	b.ReportAllocs()
	for b.Loop() {
		coll.preparePrimaryNativeFoldWave(0, active, state, gen)
		for i := range active {
			if coll.primaryNativeFoldContexts[i].err != nil {
				b.Fatalf("ctx %d err: %v", i, coll.primaryNativeFoldContexts[i].err)
			}
		}
	}
}

func BenchmarkLane30E_UnifiedFixedReplacements(b *testing.B) {
	overlay := newTestPrimaryUnifiedOverlay(2<<20, primaryUnifiedOverlayBuckets)
	const bucket = storeio.BucketID(1)
	const n = storeio.CommonPrimaryLeafWideSlots
	var keyBuf [16]byte
	val := []byte(`{"status":"ok","count":42}`)
	for i := range n {
		k := strconv.AppendUint(keyBuf[:0], 1e15+uint64(i), 10)
		h := uint64(i)*0x9e3779b97f4a7c15 + 3
		p, err := overlay.prepareWithLeafReservation(
			bucket, h, uint64(i+1), k, val,
			0, 0, primaryUnifiedOverlayPut, uint8(i), 4096, false,
			overlayRecordZeroPatch(),
		)
		if err != nil {
			b.Fatal(err)
		}
		overlay.publish(p)
	}
	dst := make([]storeio.CommonPrimaryUnifiedReplacement, 0, n)
	b.ReportAllocs()
	for b.Loop() {
		var ok bool
		var err error
		dst, ok, err = overlay.primaryUnifiedFixedReplacements(dst[:0], bucket, uint64(n+1))
		if err != nil || !ok || len(dst) != n {
			b.Fatalf("len=%d ok=%v err=%v", len(dst), ok, err)
		}
	}
}
