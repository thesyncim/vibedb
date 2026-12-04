package durable

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
)

func TestDurableTinPersistsAcrossReopenZeroScanAndIncrementalCatchup(t *testing.T) {
	dir := t.TempDir()
	db1, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	options := testDatabaseOptions()
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	docs1, err := db1.CreateCollection("docs", options)
	if err != nil {
		t.Fatal(err)
	}
	const initialDocs = 500
	for i := 0; i < initialDocs; i++ {
		body := fmt.Sprintf("ordinary archive document %04d", i)
		if i%50 == 0 {
			body = fmt.Sprintf("luxury vintage timepiece %04d", i)
		}
		mustPut(t, docs1, fmt.Sprintf("doc-%04d", i), fmt.Sprintf(`{"body":%q}`, body))
	}

	snap1, err := docs1.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits1, err := docs1.TinSearch(snap1, "/body", "luxury", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits1) != initialDocs/50 {
		t.Fatalf("initial hits = %d, want %d", len(hits1), initialDocs/50)
	}
	if err := snap1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen #1: exact generation match -> ZERO full scans, loaded straight from sidecar!
	db2, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	docs2, ok := db2.Collection("docs")
	if !ok {
		t.Fatal("missing docs collection after reopen")
	}
	snap2, err := docs2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits2, err := docs2.TinSearch(snap2, "/body", "luxury", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits2) != len(hits1) {
		t.Fatalf("reopened hits = %d, want %d", len(hits2), len(hits1))
	}
	if docs2.tinPersistedLoads != 1 || docs2.tinFullBuilds != 0 || docs2.snapshotFullScanCalls.Load() != 0 {
		t.Fatalf("reopen #1 expected zero-scan persisted load: persisted=%d full=%d fullScans=%d",
			docs2.tinPersistedLoads, docs2.tinFullBuilds, docs2.snapshotFullScanCalls.Load())
	}
	if err := snap2.Close(); err != nil {
		t.Fatal(err)
	}

	// Write a new document BEFORE closing (without searching first!), so the
	// on-disk sidecar is 1 generation behind the collection on reopen #2.
	mustPut(t, docs2, "doc-9001", `{"body":"luxury sapphire timepiece"}`)
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen #2: sidecar is behind by 1 write -> loads sidecar and catches up
	// incrementally with ZERO full collection scan!
	db3, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	docs3, ok := db3.Collection("docs")
	if !ok {
		t.Fatal("missing docs collection after reopen #2")
	}
	snap3, err := docs3.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits3, err := docs3.TinSearch(snap3, "/body", "sapphire", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits3) != 1 || hits3[0].Key != "doc-9001" {
		t.Fatalf("reopen #2 sapphire hits = %+v, want [doc-9001]", hits3)
	}
	if docs3.tinPersistedLoads != 1 || docs3.tinIncrementalBuilds != 1 || docs3.tinFullBuilds != 0 || docs3.snapshotFullScanCalls.Load() != 0 {
		t.Fatalf("reopen #2 expected incremental catchup from sidecar: persisted=%d inc=%d full=%d fullScans=%d",
			docs3.tinPersistedLoads, docs3.tinIncrementalBuilds, docs3.tinFullBuilds, docs3.snapshotFullScanCalls.Load())
	}
	if err := snap3.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen #3 with a corrupted .tin sidecar -> must fail closed to a full
	// rebuild and return exact results!
	matches, err := filepath.Glob(filepath.Join(dir, "*.tin"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 .tin sidecar file, got %v (err=%v)", matches, err)
	}
	if err := os.WriteFile(matches[0], []byte("corrupted-sidecar-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	db4, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer db4.Close()
	docs4, ok := db4.Collection("docs")
	if !ok {
		t.Fatal("missing docs collection after reopen #3")
	}
	snap4, err := docs4.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap4.Close()
	hits4, err := docs4.TinSearch(snap4, "/body", "sapphire", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits4) != 1 || hits4[0].Key != "doc-9001" {
		t.Fatalf("reopen #3 after corruption sapphire hits = %+v, want [doc-9001]", hits4)
	}
	if docs4.tinFullBuilds != 1 {
		t.Fatalf("expected fallback full build after corruption, got tinFullBuilds=%d", docs4.tinFullBuilds)
	}
	// DropCollection must remove the .tin sidecar cleanly.
	if err := snap4.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db4.DropCollection("docs"); err != nil {
		t.Fatal(err)
	}
	remaining, _ := filepath.Glob(filepath.Join(dir, "*.tin"))
	if len(remaining) != 0 {
		t.Fatalf("DropCollection left .tin sidecar(s) behind: %v", remaining)
	}
}

func TestDurableTinStreamingSidecarZeroHeapHydrationAndParity(t *testing.T) {
	dir := t.TempDir()
	db1, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	options := testDatabaseOptions()
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	docs1, err := db1.CreateCollection("docs", options)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 800; i++ {
		var body string
		switch {
		case i%40 == 0:
			body = fmt.Sprintf("luxury vintage timepiece sapphire crystal %04d", i)
		case i%25 == 0:
			body = fmt.Sprintf("luxury mechanical timepiece watch %04d", i)
		case i%17 == 0:
			body = fmt.Sprintf("sapphire blue gemstone archive %04d", i)
		default:
			body = fmt.Sprintf("ordinary archive document filler words %04d", i)
		}
		mustPut(t, docs1, fmt.Sprintf("doc-%04d", i), fmt.Sprintf(`{"body":%q}`, body))
	}

	// Every operator family, dedicated streams and the shared evaluator
	// alike: none may hydrate a reopened build.
	queries := []string{
		"luxury",
		"luxury AND timepiece",
		"luxury OR sapphire",
		"time*",
		`"luxury vintage"`,
		`"luxury timepiece"~2`,
		"luxury AND NOT sapphire",
		"(luxury OR sapphire) AND NOT (vintage AND crystal)",
		"(luxury AND timepiece)^2 OR sapphire",
		"AT LEAST 2 OF [luxury sapphire timepiece archive]",
		"luxury NEAR/2 timepiece",
		"luxury THEN/1 timepiece",
		"(luxury NEAR/4 crystal) ENCLOSES sapphire",
		"timepiece IN FIRST 3 WORDS",
		"archive IN LAST 40%",
		"* AND NOT ordinary",
		"saphire~1 OR MATCHES gem.*",
	}
	snap1, err := docs1.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	wantByQuery := make(map[string][]TinHit, len(queries))
	for _, q := range queries {
		hits, err := docs1.TinSearch(snap1, "/body", q, 25)
		if err != nil {
			t.Fatalf("initial TinSearch(%q): %v", q, err)
		}
		wantByQuery[q] = hits
	}
	if err := snap1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen: all supported streaming queries must serve directly from io.ReaderAt
	// with ZERO posting hydration into Go heap (build.indexes["body_tin"] == nil).
	db2, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	docs2, ok := db2.Collection("docs")
	if !ok {
		t.Fatal("missing docs collection after reopen")
	}
	snap2, err := docs2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range queries {
		got, err := docs2.TinSearch(snap2, "/body", q, 25)
		if err != nil {
			t.Fatalf("reopened TinSearch(%q): %v", q, err)
		}
		want := wantByQuery[q]
		if len(got) != len(want) {
			t.Fatalf("reopened %q: len=%d, want %d", q, len(got), len(want))
		}
		for i := range want {
			if got[i].Key != want[i].Key || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
				t.Fatalf("reopened %q rank %d: got %+v, want %+v", q, i, got[i], want[i])
			}
		}
	}

	// Concurrent -race streaming queries must keep build.indexes["body_tin"] == nil.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for iter := 0; iter < 15; iter++ {
				q := queries[(id+iter)%len(queries)]
				if _, err := docs2.TinSearch(snap2, "/body", q, 10); err != nil {
					t.Errorf("concurrent TinSearch(%q): %v", q, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	build, ok := docs2.tinBuilds[snap2.Generation()]
	if !ok || build == nil {
		t.Fatal("expected cached tinSnapshotBuild for reopened generation")
	}
	if build.readers["body_tin"] == nil {
		t.Fatal("expected streaming SealedReader to be populated")
	}
	if build.indexes["body_tin"] != nil {
		t.Fatal("expected zero heap hydration (build.indexes[body_tin] == nil) after streaming queries")
	}
	if open, _, _, _ := tinBaseFileStats(docs2); open != 1 {
		t.Fatalf("%d open base files while the collection is open, want the sidecar", open)
	}

	// The SQL ==> / SCORE() handle serves Match and statistics from the
	// reader too; hydrating afterwards must reproduce them exactly.
	handle, err := snap2.TinBuildForPath("/body")
	if err != nil {
		t.Fatal(err)
	}
	type served struct {
		q   tin.Query
		ids []tin.DocID
		st  *tin.ScoreStats
	}
	var streamed []served
	for _, input := range queries {
		q, err := handle.ParseTINQL(input)
		if err != nil {
			t.Fatalf("handle.ParseTINQL(%q): %v", input, err)
		}
		ids, err := handle.Match(q, nil, nil)
		if err != nil {
			t.Fatalf("handle.Match(%q): %v", input, err)
		}
		st, err := handle.RefreshScoreStats(q, nil, nil)
		if err != nil {
			t.Fatalf("handle.RefreshScoreStats(%q): %v", input, err)
		}
		streamed = append(streamed, served{q: q, ids: ids, st: st})
	}
	build.materializeMu.Lock()
	hydrated := build.indexes["body_tin"] != nil
	build.materializeMu.Unlock()
	if hydrated {
		t.Fatal("expected zero heap hydration after every operator family through TinSearch and TinBuild")
	}
	ix, err := build.ensureIndex("body_tin")
	if err != nil {
		t.Fatal(err)
	}
	for i, input := range queries {
		q, err := ix.ParseTINQL(input)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(q, streamed[i].q) {
			t.Fatalf("%q: reader AST %+v, hydrated %+v", input, streamed[i].q, q)
		}
		if want := ix.Match(q, nil); !slices.Equal(streamed[i].ids, want) {
			t.Fatalf("%q: reader Match %v, hydrated %v", input, streamed[i].ids, want)
		}
		if want := ix.RefreshScoreStats(q, nil); !reflect.DeepEqual(streamed[i].st, want) {
			t.Fatalf("%q: reader stats %+v, hydrated %+v", input, streamed[i].st, want)
		}
	}

	if err := snap2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	if open, _, _, forced := tinBaseFileStats(docs2); open != 0 || forced != 0 {
		t.Fatalf("after Close: %d base files open, %d force-closed; want every one released by its holders", open, forced)
	}

	// Single-bit corruption inside the embedded "tinF" stream must fail closed to a full rebuild.
	matches, err := filepath.Glob(filepath.Join(dir, "*.tin"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 .tin sidecar, got %v (err=%v)", matches, err)
	}
	raw, err := os.ReadFile(matches[0])
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)-16] ^= 0x01
	if err := os.WriteFile(matches[0], raw, 0o600); err != nil {
		t.Fatal(err)
	}
	db3, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	defer db3.Close()
	docs3, _ := db3.Collection("docs")
	snap3, err := docs3.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap3.Close()
	gotAfterCorrupt, err := docs3.TinSearch(snap3, "/body", "luxury", 25)
	if err != nil {
		t.Fatalf("TinSearch after 1-bit stream corruption: %v", err)
	}
	if len(gotAfterCorrupt) != len(wantByQuery["luxury"]) {
		t.Fatalf("after 1-bit corruption len=%d, want %d", len(gotAfterCorrupt), len(wantByQuery["luxury"]))
	}
	if docs3.tinFullBuilds != 1 {
		t.Fatalf("expected fallback full build on 1-bit stream corruption, got tinFullBuilds=%d", docs3.tinFullBuilds)
	}
}

func TestDurableTinZeroLeafRaceStaleSidecarCloseAndBadLiveRows(t *testing.T) {
	dir := t.TempDir()
	db1, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	options := testDatabaseOptions()
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	docs1, err := db1.CreateCollection("docs", options)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 64; i++ {
		if _, err := docs1.Put(
			[]byte(fmt.Sprintf("doc-%03d", i)),
			[]byte(fmt.Sprintf(`{"body":"quantum sapphire engine doc %03d"}`, i)),
		); err != nil {
			t.Fatal(err)
		}
	}
	snap1, err := docs1.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := docs1.TinSearch(snap1, "/body", "quantum", 10); err != nil {
		t.Fatal(err)
	}
	if err := snap1.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// 1. Reopen, obtain sidecar-backed base build, derive zero-leaf-change build via
	// buildTinSnapshotIncremental, and race ensureIndex concurrently on both.
	db2, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	docs2, ok := db2.Collection("docs")
	if !ok {
		t.Fatal("missing docs collection")
	}
	snap2, err := docs2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	baseBuild, err := docs2.tinBuild(snap2)
	if err != nil {
		t.Fatal(err)
	}
	if baseBuild.indexes["body_tin"] != nil {
		t.Fatal("expected unhydrated sidecar baseBuild")
	}
	derived, inc, err := buildTinSnapshotIncremental(snap2, baseBuild, baseBuild.paths)
	if err != nil || !inc || derived == nil {
		t.Fatalf("expected zero-leaf incremental share, got inc=%v err=%v", inc, err)
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if _, err := baseBuild.ensureIndex("body_tin"); err != nil {
			t.Errorf("baseBuild.ensureIndex: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if _, err := derived.ensureIndex("body_tin"); err != nil {
			t.Errorf("derived.ensureIndex: %v", err)
		}
	}()
	wg.Wait()
	derived.release()
	if err := snap2.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}

	// 2. Reopen, mutate BEFORE calling TinSearch so the on-disk sidecar is stale
	// and used as an incremental base: the derived build layers over it, so the
	// sidecar stays open (its postings are the build's base) and nothing hydrates.
	db3, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	docs3, _ := db3.Collection("docs")
	if _, err := docs3.Put([]byte("doc-000"), []byte(`{"body":"updated emerald engine doc 000"}`)); err != nil {
		t.Fatal(err)
	}
	snap3, err := docs3.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits, err := docs3.TinSearch(snap3, "/body", "emerald", 10)
	if err != nil || len(hits) != 1 || hits[0].Key != "doc-000" {
		t.Fatalf("stale sidecar incremental TinSearch: hits=%+v err=%v", hits, err)
	}
	if open, _, _, _ := tinBaseFileStats(docs3); open != 1 {
		t.Fatal("the layered build's on-disk base was closed under it")
	}
	if streaming, hydrated, cached := TinBuildStateForTest(docs3, snap3, "body_tin"); !cached || !streaming || hydrated {
		t.Fatalf("incremental build over the stale sidecar: streaming=%v hydrated=%v cached=%v, want streaming and unhydrated", streaming, hydrated, cached)
	}
	if err := snap3.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db3.Close(); err != nil {
		t.Fatal(err)
	}

	// 3. Re-signed sidecar with crafted liveRows = 0xFFFFFFFF must fail closed without OOM/panic.
	matches, err := filepath.Glob(filepath.Join(dir, "*.tin"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("expected 1 .tin sidecar, got %v (err=%v)", matches, err)
	}
	raw, err := os.ReadFile(matches[0])
	if err != nil {
		t.Fatal(err)
	}
	metaLen := binary.LittleEndian.Uint32(raw[5:9])
	// liveRows sits at tinSidecarPrefix (9) + storeID (16) + generation (8) = offset 33.
	binary.LittleEndian.PutUint32(raw[33:37], 0xFFFFFFFF)
	newCRC := crc32.Checksum(raw[:metaLen], tinSidecarCRCTable)
	binary.LittleEndian.PutUint32(raw[metaLen:metaLen+tinSidecarCRCSize], newCRC)
	if err := os.WriteFile(matches[0], raw, 0o600); err != nil {
		t.Fatal(err)
	}
	db4, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
	if err != nil {
		t.Fatal(err)
	}
	docs4, _ := db4.Collection("docs")
	snap4, err := docs4.Snapshot()
	if err != nil {
		_ = db4.Close()
		t.Fatal(err)
	}
	hits4, err := docs4.TinSearch(snap4, "/body", "emerald", 10)
	_ = snap4.Close()
	if err != nil || len(hits4) != 1 || hits4[0].Key != "doc-000" {
		_ = db4.Close()
		t.Fatalf("TinSearch after crafted liveRows: hits=%+v err=%v", hits4, err)
	}
	if docs4.tinFullBuilds != 1 {
		_ = db4.Close()
		t.Fatalf("expected fallback full build on crafted liveRows, got tinFullBuilds=%d", docs4.tinFullBuilds)
	}
	if err := db4.Close(); err != nil {
		t.Fatal(err)
	}

	// 4. Re-signed sidecar with unsupported versions must fail closed to a
	// rebuild.
	for _, badVer := range []byte{0, tinSidecarVersion + 1} {
		rawVer, err := os.ReadFile(matches[0])
		if err != nil {
			t.Fatal(err)
		}
		verMetaLen := binary.LittleEndian.Uint32(rawVer[5:9])
		rawVer[4] = badVer
		verCRC := crc32.Checksum(rawVer[:verMetaLen], tinSidecarCRCTable)
		binary.LittleEndian.PutUint32(rawVer[verMetaLen:verMetaLen+tinSidecarCRCSize], verCRC)
		if err := os.WriteFile(matches[0], rawVer, 0o600); err != nil {
			t.Fatal(err)
		}
		dbVer, err := OpenDatabase(dir, DatabaseOptions{Options: testDatabaseOptions()})
		if err != nil {
			t.Fatal(err)
		}
		docsVer, _ := dbVer.Collection("docs")
		snapVer, err := docsVer.Snapshot()
		if err != nil {
			_ = dbVer.Close()
			t.Fatal(err)
		}
		hitsVer, err := docsVer.TinSearch(snapVer, "/body", "emerald", 10)
		_ = snapVer.Close()
		if err != nil || len(hitsVer) != 1 || hitsVer[0].Key != "doc-000" {
			_ = dbVer.Close()
			t.Fatalf("TinSearch after unsupported version %d: hits=%+v err=%v", badVer, hitsVer, err)
		}
		if docsVer.tinFullBuilds != 1 {
			_ = dbVer.Close()
			t.Fatalf("version %d: expected fallback full build, got tinFullBuilds=%d", badVer, docsVer.tinFullBuilds)
		}
		if err := dbVer.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestStandaloneCreateOpenTinSidecarZeroScanReopen(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "standalone.vibe")
	opts := testDatabaseOptions()
	opts.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}

	f1, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	c1, err := Create(f1, opts)
	if err != nil {
		_ = f1.Close()
		t.Fatal(err)
	}
	if c1.tinSidecarPath != tinSidecarPath(path) {
		_ = c1.Close()
		_ = f1.Close()
		t.Fatalf("standalone Create tinSidecarPath = %q, want %q", c1.tinSidecarPath, tinSidecarPath(path))
	}
	for i := 0; i < 200; i++ {
		body := fmt.Sprintf("ordinary standalone document %04d", i)
		if i%25 == 0 {
			body = fmt.Sprintf("obsidian chronometer %04d", i)
		}
		mustPut(t, c1, fmt.Sprintf("doc-%04d", i), fmt.Sprintf(`{"body":%q}`, body))
	}
	snap1, err := c1.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits1, err := c1.TinSearch(snap1, "/body", "obsidian", 20)
	_ = snap1.Close()
	if err != nil || len(hits1) != 8 {
		t.Fatalf("initial TinSearch: hits=%d err=%v", len(hits1), err)
	}
	if err := c1.Close(); err != nil {
		t.Fatal(err)
	}
	_ = f1.Close()

	if _, err := os.Stat(tinSidecarPath(path)); err != nil {
		t.Fatalf("expected standalone .tin sidecar at %q: %v", tinSidecarPath(path), err)
	}

	f2, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f2.Close()
	c2, err := Open(f2, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close()
	if c2.tinSidecarPath != tinSidecarPath(path) {
		t.Fatalf("standalone Open tinSidecarPath = %q, want %q", c2.tinSidecarPath, tinSidecarPath(path))
	}
	snap2, err := c2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits2, err := c2.TinSearch(snap2, "/body", "obsidian", 20)
	_ = snap2.Close()
	if err != nil || len(hits2) != len(hits1) {
		t.Fatalf("reopened standalone TinSearch: hits=%d want=%d err=%v", len(hits2), len(hits1), err)
	}
	if c2.tinPersistedLoads != 1 || c2.tinFullBuilds != 0 || c2.snapshotFullScanCalls.Load() != 0 {
		t.Fatalf("standalone reopen expected zero-scan sidecar load: persisted=%d full=%d scans=%d",
			c2.tinPersistedLoads, c2.tinFullBuilds, c2.snapshotFullScanCalls.Load())
	}
}

func TestTinSaveReaderBuildRawCopyAndSlabPackedKeys(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rawcopy.vibe")
	opts := testDatabaseOptions()
	opts.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}

	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	c, err := Create(f, opts)
	if err != nil {
		_ = f.Close()
		t.Fatal(err)
	}
	defer func() {
		_ = c.Close()
		_ = f.Close()
	}()
	for i := 0; i < 120; i++ {
		body := fmt.Sprintf("common filler text %04d", i)
		if i%20 == 0 {
			body = fmt.Sprintf("celestial astrolabe %04d", i)
		}
		mustPut(t, c, fmt.Sprintf("k-%04d", i), fmt.Sprintf(`{"body":%q}`, body))
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	build, err := c.tinBuild(snap)
	if err != nil {
		_ = snap.Close()
		t.Fatal(err)
	}
	// Compact heap build into a clean reader-only scratch base with readerSections.
	if err := c.compactTinBuild(c.tinSidecarPath, build); err != nil {
		_ = snap.Close()
		t.Fatal(err)
	}
	c.tinMu.Lock()
	compacted := c.tinBuilds[build.generation]
	if compacted != nil {
		compacted.acquire()
	}
	c.tinMu.Unlock()
	_ = snap.Close()
	if compacted == nil {
		t.Fatal("expected compacted reader build in cache")
	}
	defer compacted.release()
	if len(compacted.layers) != 0 || len(compacted.readers) == 0 || len(compacted.readerSections) != len(compacted.paths) {
		t.Fatalf("unexpected compacted build state: layers=%d readers=%d sections=%d",
			len(compacted.layers), len(compacted.readers), len(compacted.readerSections))
	}

	// Save the clean reader-only build to a fresh path via the raw-copy fast path.
	copyPath := filepath.Join(dir, "copied.tin")
	if err := saveTinSnapshotBuild(copyPath, c.storeID, compacted); err != nil {
		t.Fatalf("saveTinSnapshotBuild raw copy: %v", err)
	}
	opened, openedFile, err := openTinSnapshotBuild(copyPath, c.storeID, compacted.paths)
	if err != nil {
		t.Fatalf("openTinSnapshotBuild: %v", err)
	}
	defer openedFile.Close()
	if len(opened.keys) != 120 || opened.liveRows != 120 || len(opened.readerSections) != len(compacted.paths) {
		t.Fatalf("opened build mismatch: keys=%d live=%d sections=%d",
			len(opened.keys), opened.liveRows, len(opened.readerSections))
	}
	// Verify keys are slab-packed (cap == len, non-empty, exact values).
	for i, k := range opened.keys {
		if len(k) == 0 || cap(k) != len(k) {
			t.Fatalf("key[%d] len=%d cap=%d want exact slab sub-slice", i, len(k), cap(k))
		}
		if ord, ok := opened.keyToOrdinal[string(k)]; !ok || ord != uint64(i) {
			t.Fatalf("keyToOrdinal[%q] = %d/%v want %d", k, ord, ok, i)
		}
	}
	sr := opened.readers["body_tin"]
	if sr == nil {
		t.Fatal("missing body_tin SealedReader after raw copy")
	}
	q, err := sr.ParseTINQL("celestial")
	if err != nil {
		t.Fatal(err)
	}
	var scratch tin.SealedReadScratch
	hits, _, err := sr.Score(q, 20, &scratch, nil)
	if err != nil || len(hits) != 6 {
		t.Fatalf("SealedReader.Score after raw copy: hits=%d err=%v", len(hits), err)
	}
}
