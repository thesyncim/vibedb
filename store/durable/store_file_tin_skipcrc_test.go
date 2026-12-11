package durable

import (
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"testing"

	"github.com/thesyncim/vibedb/internal/tin"
)

// TestDurableTinColdReopenDetectsCorruptPostingByteFailClosed verifies that
// wiring SkipFileCRC on freshly self-written reopens never weakens cold-start
// or Verify() integrity checks: flipping a single bit inside the embedded
// .tinF posting region (leaving sidecar metadata CRC, .tinF footer, term
// directory, doc lengths, and dictionary intact) MUST still be rejected by
// openTinSnapshotBuild, Verify(), and cold database reopen, while
// openTinSnapshotBuildWithOptions(SkipFileCRC: true) still enforces sidecar
// metadata CRC, StoreID, declaration, structural footer, and per-block
// payloadCRC checks.
func TestDurableTinColdReopenDetectsCorruptPostingByteFailClosed(t *testing.T) {
	dir := t.TempDir()
	db, c := openTinTestDatabase(t, dir, DurabilitySync)
	for i := 0; i < 300; i++ {
		body := fmt.Sprintf("common shared corpus alpha bravo charlie delta %04d", i)
		if i%15 == 0 {
			body += " sapphire chronometer"
		}
		mustPut(t, c, fmt.Sprintf("doc-%04d", i), fmt.Sprintf(`{"body":%q}`, body))
	}
	wantCommon := tinSearchKeys(t, c, "common")
	wantSapphire := tinSearchKeys(t, c, "sapphire")
	if len(wantCommon) != 300 || len(wantSapphire) != 20 {
		t.Fatalf("setup hits common=%d sapphire=%d, want 300/20", len(wantCommon), len(wantSapphire))
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	storeID := snap.state.root.StoreID
	paths, err := compileSnapshotTinPaths(snap)
	if err != nil {
		_ = snap.Close()
		t.Fatal(err)
	}
	_ = snap.Close()
	primaryPath := c.file.Name()
	sidecarPath := c.tinSidecarPath
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	good, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	metaLen := uint64(binary.LittleEndian.Uint32(good[5:9]))
	// Single declared index: its (offset, length) entry sits at the end of metadata.
	sOff := binary.LittleEndian.Uint64(good[metaLen-16:])
	sLen := binary.LittleEndian.Uint64(good[metaLen-8:])
	footerOff := sOff + sLen - 64
	dirOff := binary.LittleEndian.Uint64(good[footerOff+36:])
	if dirOff == 0 {
		t.Fatal("setup: expected non-empty .tinF posting region")
	}

	// Flip 1 bit in the middle of the .tinF posting region; sidecar metadata CRC,
	// .tinF footer, term directory, doc lengths, and dict remain untouched.
	corruptPost := append([]byte(nil), good...)
	corruptPost[sOff+dirOff/2] ^= 0x01
	if err := os.WriteFile(sidecarPath, corruptPost, 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Cold openTinSnapshotBuild (default SkipFileCRC: false) MUST fail closed.
	if b, f, err := openTinSnapshotBuild(sidecarPath, storeID, paths); err == nil {
		_ = f.Close()
		t.Fatalf("cold openTinSnapshotBuild accepted corrupt posting byte (gen=%d)", b.generation)
	}

	// 2. Verify() MUST detect the corrupt posting byte via full-file CRC32C.
	pf, err := os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err := Verify(pf)
	_ = pf.Close()
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if report.OK() || report.TinSidecarCheck != "corrupt" {
		t.Fatalf("Verify on corrupt posting byte: OK=%v TinSidecarCheck=%q findings=%+v",
			report.OK(), report.TinSidecarCheck, report.Findings)
	}

	// 3. Verify SkipFileCRC: true skips only the full-file CRC scan on open,
	// while still detecting block payload corruption on read (per-block payloadCRC)
	// and still rejecting metadata CRC, StoreID, path, and footer corruption.
	// Bytes [36:40] at the start of the posting region hold the first non-inline
	// term's first block payloadCRC header field.
	if dirOff < 40 {
		t.Fatalf("setup: expected posting region >= 40 bytes, got %d", dirOff)
	}
	corruptBlockCRC := append([]byte(nil), good...)
	corruptBlockCRC[sOff+36] ^= 0x01
	if err := os.WriteFile(sidecarPath, corruptBlockCRC, 0o600); err != nil {
		t.Fatal(err)
	}
	// Cold open MUST reject this corrupted block byte too.
	if b, f, err := openTinSnapshotBuild(sidecarPath, storeID, paths); err == nil {
		_ = f.Close()
		t.Fatalf("cold openTinSnapshotBuild accepted corrupt block CRC byte (gen=%d)", b.generation)
	}
	skipped, sf, err := openTinSnapshotBuildWithOptions(sidecarPath, storeID, paths, tin.OpenSealedOptions{SkipFileCRC: true})
	if err != nil {
		t.Fatalf("openTinSnapshotBuildWithOptions(SkipFileCRC) failed on block-only bitflip: %v", err)
	}
	sr := skipped.readers["body_tin"]
	if sr == nil {
		_ = sf.Close()
		t.Fatal("missing body_tin reader")
	}
	if _, err := sr.MaterializeIndex(); err == nil {
		_ = sf.Close()
		t.Fatal("expected per-block payloadCRC error when reading corrupted posting block with SkipFileCRC")
	}
	_ = sf.Close()

	// Metadata CRC corruption MUST still fail even with SkipFileCRC: true.
	corruptMeta := append([]byte(nil), good...)
	corruptMeta[tinSidecarPrefix+1] ^= 0x01
	if err := os.WriteFile(sidecarPath, corruptMeta, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, f, err := openTinSnapshotBuildWithOptions(sidecarPath, storeID, paths, tin.OpenSealedOptions{SkipFileCRC: true}); err == nil {
		_ = f.Close()
		t.Fatal("SkipFileCRC accepted corrupted sidecar metadata CRC")
	}

	// StoreID mismatch MUST still fail even with SkipFileCRC: true.
	if err := os.WriteFile(sidecarPath, good, 0o600); err != nil {
		t.Fatal(err)
	}
	badStoreID := storeID
	badStoreID[0] ^= 0xff
	if _, f, err := openTinSnapshotBuildWithOptions(sidecarPath, badStoreID, paths, tin.OpenSealedOptions{SkipFileCRC: true}); err == nil {
		_ = f.Close()
		t.Fatal("SkipFileCRC accepted mismatched StoreID")
	}

	// Stream footer magic corruption MUST still fail even with SkipFileCRC: true.
	corruptFooter := append([]byte(nil), good...)
	corruptFooter[footerOff] ^= 0xff
	if err := os.WriteFile(sidecarPath, corruptFooter, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, f, err := openTinSnapshotBuildWithOptions(sidecarPath, storeID, paths, tin.OpenSealedOptions{SkipFileCRC: true}); err == nil {
		_ = f.Close()
		t.Fatal("SkipFileCRC accepted corrupted .tinF footer magic")
	}

	// 4. Cold Database reopen on the posting-corrupted sidecar MUST fail closed
	// to a full rebuild and return exact results (even for unaffected terms).
	if err := os.WriteFile(sidecarPath, corruptPost, 0o600); err != nil {
		t.Fatal(err)
	}
	db2, c2 := openTinTestDatabase(t, dir, DurabilitySync)
	defer db2.Close()
	assertTinMatchesFresh(t, c2, "cold reopen after corrupt posting byte", "common", "sapphire")
	if c2.tinPersistedLoads != 0 || c2.tinFullBuilds != 1 {
		t.Fatalf("cold reopen on corrupt posting byte: persisted=%d full=%d, want 0/1",
			c2.tinPersistedLoads, c2.tinFullBuilds)
	}
}

// TestDurableTinCompactionAndInstallSidecarPassColdReopenAndVerify exercises
// all freshly self-written SkipFileCRC reopen paths (compactTinBuild,
// ensureIndex on a layered build, and installTinSidecar after saver flush)
// and verifies that the persisted sidecar passes both Verify() and a cold
// zero-scan full-CRC reopen with exact search parity.
func TestDurableTinCompactionAndInstallSidecarPassColdReopenAndVerify(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	dir := t.TempDir()

	// Seed initial corpus (300 ~220-byte docs spanning ~15+ primary leaves so
	// small mutations stay well below the 50% changed-leaf incremental cutoff)
	// and persist sidecar.
	db1, c1 := openTinTestDatabase(t, dir, DurabilityAsyncVisible)
	const pad = "distributed durable fulltext storage engine blockmax wand postings index snapshot generation verification"
	for i := 0; i < 300; i++ {
		body := fmt.Sprintf("archive baseline document %04d %s", i, pad)
		if i%15 == 0 {
			body += " obsidian chronometer"
		}
		mustPut(t, c1, fmt.Sprintf("doc-%04d", i), fmt.Sprintf(`{"body":%q}`, body))
	}
	if err := c1.Flush(); err != nil {
		t.Fatal(err)
	}
	assertTinMatchesFresh(t, c1, "initial seed", "obsidian", "archive")
	waitTinSidecarSaverIdle(c1)
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen from durable sidecar, mutate + delete a few keys to create a layered
	// build requiring ordinal remap, then exercise:
	//   1) ensureIndex (in-memory WriteLayeredStream + SkipFileCRC reopen)
	//   2) compactTinBuild (scratch file + SkipFileCRC reopen)
	//   3) saveTinSnapshotBuild (raw copy from compacted scratch base) + installTinSidecar (SkipFileCRC reopen)
	//   4) live background saver + installTinSidecar after Flush
	db2, c2 := openTinTestDatabase(t, dir, DurabilityAsyncVisible)
	if got := tinSearchKeys(t, c2, "obsidian"); len(got) != 20 {
		t.Fatalf("reopened obsidian hits = %d, want 20", len(got))
	}
	if c2.tinPersistedLoads != 1 || c2.tinFullBuilds != 0 {
		t.Fatalf("first reopen expected sidecar load: persisted=%d full=%d", c2.tinPersistedLoads, c2.tinFullBuilds)
	}
	// Hold background saver briefly so we can deterministically inspect layered -> compacted -> saved.
	waitTinSidecarSaverIdle(c2)
	c2.tinSaver.mu.Lock()
	c2.tinSaver.closed = true
	c2.tinSaver.mu.Unlock()

	for i := 0; i < 3; i++ {
		mustPut(t, c2, fmt.Sprintf("doc-%04d", i), fmt.Sprintf(`{"body":"remapped emerald astrolabe %04d"}`, i))
	}
	for i := 0; i < 2; i++ {
		if _, err := c2.Delete([]byte(fmt.Sprintf("doc-%04d", 10+i))); err != nil {
			t.Fatal(err)
		}
	}
	if err := c2.Flush(); err != nil {
		t.Fatal(err)
	}

	snap, err := c2.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	layered, err := c2.tinBuild(snap)
	if err != nil || !layered.acquire() {
		_ = snap.Close()
		t.Fatalf("setup: retain layered build: %v", err)
	}
	storeID := snap.state.root.StoreID
	if len(layered.layers) == 0 {
		layered.release()
		_ = snap.Close()
		t.Fatal("setup: expected layered build after updates and deletes")
	}

	// Exercise ensureIndex on the layered build (self-written buffer + SkipFileCRC).
	hydrated, err := c2.TinIndex(snap, "body_tin")
	_ = snap.Close()
	if err != nil {
		layered.release()
		t.Fatalf("TinIndex on layered build: %v", err)
	}
	qEmerald, err := hydrated.ParseTINQL("emerald")
	if err != nil {
		layered.release()
		t.Fatal(err)
	}
	if hits := hydrated.Score(qEmerald, 100, nil); len(hits) != 3 {
		layered.release()
		t.Fatalf("hydrated TinIndex emerald hits = %d, want 3", len(hits))
	}

	// Exercise compactTinBuild (self-written scratch base + SkipFileCRC).
	if err := c2.compactTinBuild(c2.tinSidecarPath, layered); err != nil {
		layered.release()
		t.Fatalf("compactTinBuild: %v", err)
	}
	layered.release()
	c2.tinMu.Lock()
	compacted := c2.tinBuilds[layered.generation]
	if compacted != nil {
		compacted.acquire()
	}
	c2.tinMu.Unlock()
	if compacted == nil || len(compacted.layers) != 0 || len(compacted.readers) == 0 {
		t.Fatalf("expected compacted reader build installed, got %+v", compacted)
	}
	assertTinMatchesFresh(t, c2, "after compactTinBuild", "obsidian", "emerald", "archive")

	// Exercise saveTinSnapshotBuild (raw copy from compacted scratch base) + installTinSidecar (SkipFileCRC).
	installsBefore := c2.tinInstalls
	save := &tinSidecarSave{path: c2.tinSidecarPath, storeID: storeID, build: compacted}
	if err := saveTinSnapshotBuild(save.path, save.storeID, save.build); err != nil {
		compacted.release()
		t.Fatalf("saveTinSnapshotBuild(compacted): %v", err)
	}
	c2.installTinSidecar(save)
	compacted.release()
	c2.tinMu.Lock()
	installsAfter := c2.tinInstalls
	c2.tinMu.Unlock()
	if installsAfter != installsBefore+1 {
		t.Fatalf("tinInstalls = %d, want %d", installsAfter, installsBefore+1)
	}
	assertTinMatchesFresh(t, c2, "after installTinSidecar(compacted)", "obsidian", "emerald", "archive")

	// Re-enable background saver, apply another durable mutation, and verify live
	// saver -> installTinSidecar also lands a valid sidecar.
	c2.tinSaver.mu.Lock()
	c2.tinSaver.closed = false
	c2.tinSaver.mu.Unlock()
	mustPut(t, c2, "doc-0999", `{"body":"celestial sapphire beacon"}`)
	if err := c2.Flush(); err != nil {
		t.Fatal(err)
	}
	assertTinMatchesFresh(t, c2, "after live mutation", "celestial", "emerald", "obsidian")
	waitTinSidecarSaverIdle(c2)
	if saves, errs, saveErr := c2.tinSidecarSaveStats(); saves == 0 || errs != 0 || saveErr != nil {
		t.Fatalf("live saver stats: saves=%d errs=%d err=%v", saves, errs, saveErr)
	}

	primaryPath := c2.file.Name()
	if err := db2.Close(); err != nil {
		t.Fatal(err)
	}
	if open, _, _, forced := tinBaseFileStats(c2); open != 0 || forced != 0 {
		t.Fatalf("after db2.Close: open=%d forced=%d, want 0/0", open, forced)
	}

	// Verify() MUST pass with full CRC32C check on the persisted sidecar.
	pf, err := os.Open(primaryPath)
	if err != nil {
		t.Fatal(err)
	}
	report, err := Verify(pf)
	_ = pf.Close()
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if !report.OK() || report.TinSidecarCheck != "checked" {
		t.Fatalf("Verify after compaction + installTinSidecar: OK=%v TinSidecarCheck=%q findings=%+v",
			report.OK(), report.TinSidecarCheck, report.Findings)
	}

	// Cold reopen MUST load directly from the sidecar with full CRC32C verification
	// and zero full scans.
	db3, c3 := openTinTestDatabase(t, dir, DurabilityAsyncVisible)
	defer db3.Close()
	if got := tinSearchKeys(t, c3, "celestial"); len(got) != 1 || got[0] != "doc-0999" {
		t.Fatalf("cold reopen celestial hits = %v, want [doc-0999]", got)
	}
	if c3.tinPersistedLoads != 1 || c3.tinFullBuilds != 0 || c3.snapshotFullScanCalls.Load() != 0 {
		t.Fatalf("cold reopen expected zero-scan sidecar load: persisted=%d full=%d fullScans=%d",
			c3.tinPersistedLoads, c3.tinFullBuilds, c3.snapshotFullScanCalls.Load())
	}
	assertTinMatchesFresh(t, c3, "cold reopen after compaction + installTinSidecar", "celestial", "emerald", "obsidian", "archive")
}
