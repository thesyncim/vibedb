package durable

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// waitTinSidecarSaverIdle blocks until the collection's saver goroutine has
// exited. It never polls: the saver broadcasts idle under its mutex.
func waitTinSidecarSaverIdle(c *Collection) {
	s := &c.tinSaver
	s.mu.Lock()
	for s.running {
		s.idle.Wait()
	}
	s.mu.Unlock()
}

// tinSidecarFileGeneration reports the generation a current-version sidecar
// at path names, or false when none exists.
func tinSidecarFileGeneration(t *testing.T, path string) (uint64, bool) {
	t.Helper()
	generation, ok, err := readTinSidecarGeneration(path)
	if err != nil {
		t.Fatal(err)
	}
	return generation, ok
}

// readTinSidecarGeneration is the non-fatal form for save hooks, which run on
// the saver goroutine where t.Fatal would strand the saver mid-run.
func readTinSidecarGeneration(path string) (uint64, bool, error) {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if len(raw) < tinSidecarPrefix+16+8 || string(raw[:4]) != tinSidecarMagic || raw[4] != tinSidecarVersion {
		return 0, false, fmt.Errorf("sidecar %s is not a version %d sidecar", path, tinSidecarVersion)
	}
	return binary.LittleEndian.Uint64(raw[tinSidecarPrefix+16:]), true, nil
}

// copyTinCrashImage copies every regular file in src to dst without failing
// the test from the saver goroutine.
func copyTinCrashImage(src, dst string) error {
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(src, entry.Name()))
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dst, entry.Name()), raw, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func setTinSidecarSaveHook(t *testing.T, hook func(tinSidecarSaveStage)) {
	t.Helper()
	tinSidecarSaveHook = hook
	t.Cleanup(func() { tinSidecarSaveHook = nil })
}

func openTinTestDatabase(t *testing.T, dir string, mode DurabilityMode) (*Database, *Collection) {
	t.Helper()
	options := testDatabaseOptions()
	options.Durability = mode
	db, err := OpenDatabase(dir, DatabaseOptions{Options: options})
	if err != nil {
		t.Fatal(err)
	}
	if c, ok := db.Collection("docs"); ok {
		return db, c
	}
	options.Indexes = []store.IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: store.IndexTin},
	}
	c, err := db.CreateCollection("docs", options)
	if err != nil {
		_ = db.Close()
		t.Fatal(err)
	}
	return db, c
}

// tinSearchKeys returns the sorted keys TinSearch reports for query.
func tinSearchKeys(t *testing.T, c *Collection, query string) []string {
	t.Helper()
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	hits, err := c.TinSearch(snap, "/body", query, 1000)
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, len(hits))
	for i, hit := range hits {
		keys[i] = hit.Key
	}
	slices.Sort(keys)
	return keys
}

// freshTinSearchKeys answers query from a fresh full scan of the current
// generation, bypassing every cached and persisted build.
func freshTinSearchKeys(t *testing.T, c *Collection, query string) []string {
	t.Helper()
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	paths, err := compileSnapshotTinPaths(snap)
	if err != nil {
		t.Fatal(err)
	}
	build, err := buildTinSnapshot(snap, paths)
	if err != nil {
		t.Fatal(err)
	}
	ix := build.indexes["body_tin"]
	q, err := ix.ParseTINQL(query)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for _, hit := range ix.Score(q, 1000, nil) {
		keys = append(keys, string(build.keys[hit.Doc]))
	}
	slices.Sort(keys)
	return keys
}

func assertTinMatchesFresh(t *testing.T, c *Collection, label string, queries ...string) {
	t.Helper()
	for _, q := range queries {
		got, want := tinSearchKeys(t, c, q), freshTinSearchKeys(t, c, q)
		if !slices.Equal(got, want) {
			t.Fatalf("%s: TinSearch(%q) = %v, fresh full build = %v", label, q, got, want)
		}
	}
}

func putTinWords(t *testing.T, c *Collection, n int, word string) {
	t.Helper()
	for i := 0; i < n; i++ {
		mustPut(t, c, fmt.Sprintf("k%03d", i), fmt.Sprintf(`{"body":"%s %03d"}`, word, i))
	}
}

// Given a buffered-visible collection whose published generations run ahead
// of its durable root, when a query builds over an unrooted generation, a
// crash loses it, and a reopen reissues the same generation numbers over
// different documents of the same shape, then the reopened index must
// describe the current documents. Unmodified, the build was persisted for the
// lost generation, the reissued generation reproduced its leaf PageRefs
// exactly, and the reopen served all 40 lost documents and none of the current
// ones straight from the stale sidecar.
func TestDurableTinSidecarNeverTrustsLostGeneration(t *testing.T) {
	const n = 40
	dir := t.TempDir()
	db, c := openTinTestDatabase(t, dir, DurabilityBufferedVisible)
	putTinWords(t, c, n, "seedword")
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	assertTinMatchesFresh(t, c, "durable seed", "seedword")
	putTinWords(t, c, n, "lostword")
	if c.committer.DurableGeneration() >= c.Generation() {
		t.Fatalf("setup: generation %d is already durable", c.Generation())
	}
	lostGeneration := c.Generation()
	if got := tinSearchKeys(t, c, "lostword"); len(got) != n {
		t.Fatalf("pre-crash lostword hits = %d, want %d", len(got), n)
	}
	waitTinSidecarSaverIdle(c)
	crash := t.TempDir()
	copyDirFiles(t, dir, crash)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	db2, c2 := openTinTestDatabase(t, crash, DurabilityBufferedVisible)
	defer db2.Close()
	putTinWords(t, c2, n, "keptword")
	if c2.Generation() != lostGeneration {
		t.Fatalf("setup: reissued generation %d, want %d", c2.Generation(), lostGeneration)
	}
	if got := tinSearchKeys(t, c2, "lostword"); len(got) != 0 {
		t.Fatalf("reopened index serves %d documents from the lost generation", len(got))
	}
	if got := tinSearchKeys(t, c2, "keptword"); len(got) != n {
		t.Fatalf("reopened keptword hits = %d, want %d", len(got), n)
	}
	assertTinMatchesFresh(t, c2, "after reissue", "seedword", "keptword", "lostword")
}

// Given each durability lane, when queries build over published generations,
// then every sidecar the saver lands names a generation the committer's root
// already covers at that moment, never one only published or journal-durable.
func TestDurableTinSidecarWrittenOnlyForDurableGenerations(t *testing.T) {
	for _, mode := range []DurabilityMode{
		DurabilitySync, DurabilityAsyncVisible, DurabilityBufferedVisible,
	} {
		t.Run(fmt.Sprint(mode), func(t *testing.T) {
			dir := t.TempDir()
			db, c := openTinTestDatabase(t, dir, mode)
			sidecar := c.tinSidecarPath
			var mu sync.Mutex
			var violations []string
			landed := 0
			setTinSidecarSaveHook(t, func(stage tinSidecarSaveStage) {
				if stage != tinSidecarSaveRenamed {
					return
				}
				generation, _, err := readTinSidecarGeneration(sidecar)
				durable := c.committer.DurableGeneration()
				mu.Lock()
				defer mu.Unlock()
				landed++
				if err != nil {
					violations = append(violations, err.Error())
				} else if generation > durable {
					violations = append(violations,
						fmt.Sprintf("sidecar generation %d past durable %d", generation, durable))
				}
			})
			for round := 0; round < 4; round++ {
				putTinWords(t, c, 16, fmt.Sprintf("round%d", round))
				assertTinMatchesFresh(t, c, "live", fmt.Sprintf("round%d", round))
				if mode == DurabilityBufferedVisible {
					waitTinSidecarSaverIdle(c)
					if generation, ok := tinSidecarFileGeneration(t, sidecar); ok && generation > c.committer.DurableGeneration() {
						t.Fatalf("buffered sidecar generation %d before Flush (durable %d)", generation, c.committer.DurableGeneration())
					}
				}
			}
			final := c.Generation()
			if err := db.Close(); err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if len(violations) != 0 {
				t.Fatal(violations)
			}
			if landed == 0 {
				t.Fatal("no sidecar was written, even by the Close drain")
			}
			if generation, ok := tinSidecarFileGeneration(t, sidecar); !ok || generation != final {
				t.Fatalf("sidecar after Close names %d (present %v), want final generation %d", generation, ok, final)
			}
		})
	}
}

// Given a sidecar-backed build, when a generation changes no primary leaf,
// then its build shares the base without hydrating postings, no sidecar byte
// is written for it at runtime or at Close, and a reopen at that generation
// still serves from the older sidecar without a full scan.
func TestDurableTinSidecarSkipsNoLeafChangeGeneration(t *testing.T) {
	dir := t.TempDir()
	db, c := openTinTestDatabase(t, dir, DurabilitySync)
	putTinWords(t, c, 64, "quantum")
	assertTinMatchesFresh(t, c, "seed", "quantum")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	sidecar := c.tinSidecarPath
	savedGeneration, ok := tinSidecarFileGeneration(t, sidecar)
	if !ok {
		t.Fatal("Close did not persist the sidecar")
	}

	var mu sync.Mutex
	writes := 0
	setTinSidecarSaveHook(t, func(stage tinSidecarSaveStage) {
		if stage == tinSidecarSaveWrite {
			mu.Lock()
			writes++
			mu.Unlock()
		}
	})
	db, c = openTinTestDatabase(t, dir, DurabilitySync)
	if got := tinSearchKeys(t, c, "quantum"); len(got) != 64 {
		t.Fatalf("reopened hits = %d, want 64", len(got))
	}
	// Declaring an exact index publishes a generation without touching a
	// primary leaf.
	if _, err := c.CreateIndex(store.IndexDefinition{
		Name: "body_exact", Paths: []string{"/body"}, Kind: store.IndexExact,
	}); err != nil {
		t.Fatal(err)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap.Generation() == savedGeneration {
		t.Fatal("setup: CreateIndex did not publish a generation")
	}
	if _, err := c.TinSearch(snap, "/body", "quantum", 10); err != nil {
		t.Fatal(err)
	}
	build := c.tinBuilds[snap.Generation()]
	if build == nil || !build.sharesBase || build.readers["body_tin"] == nil {
		t.Fatalf("expected a no-leaf-change share of the sidecar build, got %+v", build)
	}
	if build.indexes["body_tin"] != nil {
		t.Fatal("no-leaf-change generation hydrated postings")
	}
	noChangeGeneration := snap.Generation()
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if writes != 0 {
		mu.Unlock()
		t.Fatalf("no-leaf-change generation wrote %d sidecars", writes)
	}
	mu.Unlock()
	if generation, _ := tinSidecarFileGeneration(t, sidecar); generation != savedGeneration {
		t.Fatalf("sidecar generation = %d, want untouched %d", generation, savedGeneration)
	}

	db, c = openTinTestDatabase(t, dir, DurabilitySync)
	defer db.Close()
	if c.Generation() != noChangeGeneration {
		t.Fatalf("reopened generation = %d, want %d", c.Generation(), noChangeGeneration)
	}
	if got := tinSearchKeys(t, c, "quantum"); len(got) != 64 {
		t.Fatalf("reopened hits = %d, want 64", len(got))
	}
	if c.tinPersistedLoads != 1 || c.tinFullBuilds != 0 || c.snapshotFullScanCalls.Load() != 0 {
		t.Fatalf("reopen at a no-leaf-change generation scanned: persisted=%d full=%d fullScans=%d",
			c.tinPersistedLoads, c.tinFullBuilds, c.snapshotFullScanCalls.Load())
	}
}

// Given a durable generation, when the saver's write blocks, then queries
// return without waiting for it, a newer build queues behind it in the single
// latest-wins slot, and both land in order once the write is released.
func TestDurableTinSidecarSaveDoesNotBlockQueries(t *testing.T) {
	dir := t.TempDir()
	db, c := openTinTestDatabase(t, dir, DurabilityAsyncVisible)
	defer db.Close()
	sidecar := c.tinSidecarPath
	entered := make(chan struct{}, 4)
	release := make(chan struct{})
	setTinSidecarSaveHook(t, func(stage tinSidecarSaveStage) {
		if stage == tinSidecarSaveWrite {
			entered <- struct{}{}
			<-release
		}
	})
	putTinWords(t, c, 32, "alpha")
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if durable := c.committer.DurableGeneration(); durable < c.Generation() {
		t.Fatalf("setup: Flush rooted %d, want %d", durable, c.Generation())
	}
	if got := tinSearchKeys(t, c, "alpha"); len(got) != 32 {
		t.Fatalf("alpha hits = %d, want 32", len(got))
	}
	<-entered // the save is now blocked inside its write

	putTinWords(t, c, 32, "bravo")
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := tinSearchKeys(t, c, "bravo"); len(got) != 32 {
		t.Fatalf("bravo hits = %d, want 32", len(got))
	}
	newest := c.Generation()
	if _, ok := tinSidecarFileGeneration(t, sidecar); ok {
		t.Fatal("sidecar landed while its write was blocked")
	}
	close(release)
	waitTinSidecarSaverIdle(c)
	if generation, ok := tinSidecarFileGeneration(t, sidecar); !ok || generation != newest {
		t.Fatalf("sidecar names %d (present %v), want %d", generation, ok, newest)
	}
	if saves, errs, err := c.tinSidecarSaveStats(); saves != 2 || errs != 0 {
		t.Fatalf("saves=%d errs=%d err=%v, want 2 saves", saves, errs, err)
	}
}

// Given two builds of different generations, when the older is offered while
// the newer is pending, in flight, or concurrently, then the older is dropped
// and the sidecar names the newer one.
func TestDurableTinSidecarOlderBuildNeverOverwritesNewer(t *testing.T) {
	buildAt := func(t *testing.T, c *Collection) *tinSidecarSave {
		t.Helper()
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		build, _, err := c.tinBuildForPath(snap, "/body")
		if err != nil {
			t.Fatal(err)
		}
		return &tinSidecarSave{path: c.tinSidecarPath, storeID: snap.state.root.StoreID, build: build}
	}

	t.Run("in-flight", func(t *testing.T) {
		db, c := openTinTestDatabase(t, t.TempDir(), DurabilityBufferedVisible)
		defer db.Close()
		putTinWords(t, c, 32, "older")
		older := buildAt(t, c)
		putTinWords(t, c, 32, "newer")
		newer := buildAt(t, c)
		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		setTinSidecarSaveHook(t, func(stage tinSidecarSaveStage) {
			if stage == tinSidecarSaveWrite {
				entered <- struct{}{}
				<-release
			}
		})
		// Neither build is durable yet; the newer one holds the slot. The first
		// buffered Flush roots the store physically, which kicks the saver.
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		if durable := c.committer.DurableGeneration(); durable < newer.build.generation {
			t.Fatalf("setup: Flush rooted %d, want at least %d", durable, newer.build.generation)
		}
		<-entered
		c.offerTinSidecarSave(older)
		close(release)
		waitTinSidecarSaverIdle(c)
		if generation, _ := tinSidecarFileGeneration(t, c.tinSidecarPath); generation != newer.build.generation {
			t.Fatalf("sidecar names %d, want newer %d", generation, newer.build.generation)
		}
		if saves, _, _ := c.tinSidecarSaveStats(); saves != 1 {
			t.Fatalf("saves = %d, want only the newer build", saves)
		}
	})

	t.Run("concurrent", func(t *testing.T) {
		db, c := openTinTestDatabase(t, t.TempDir(), DurabilityBufferedVisible)
		defer db.Close()
		putTinWords(t, c, 32, "older")
		older := buildAt(t, c)
		putTinWords(t, c, 32, "newer")
		newer := buildAt(t, c)
		// A fresh slot so both offers race on an unclaimed saver.
		c.tinSaver.mu.Lock()
		c.tinSaver.claimed, c.tinSaver.pending = 0, nil
		c.tinSaver.mu.Unlock()
		if err := c.Flush(); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for _, save := range []*tinSidecarSave{older, newer, older, newer} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				c.offerTinSidecarSave(save)
			}()
		}
		wg.Wait()
		waitTinSidecarSaverIdle(c)
		if generation, _ := tinSidecarFileGeneration(t, c.tinSidecarPath); generation != newer.build.generation {
			t.Fatalf("sidecar names %d, want newer %d", generation, newer.build.generation)
		}
	})
}

// Given a durable sidecar, when the process crashes at each point of the next
// save, then every reopened image answers exactly like a fresh full build:
// before the rename it catches up from the previous sidecar, after it loads
// the new one.
func TestDurableTinSidecarSaveCrashMatrix(t *testing.T) {
	dir := t.TempDir()
	db, c := openTinTestDatabase(t, dir, DurabilityAsyncVisible)
	putTinWords(t, c, 48, "first")
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	tinSearchKeys(t, c, "first")
	waitTinSidecarSaverIdle(c)
	if _, ok := tinSidecarFileGeneration(t, c.tinSidecarPath); !ok {
		t.Fatal("setup: no durable sidecar")
	}

	stages := []tinSidecarSaveStage{tinSidecarSaveSync, tinSidecarSaveRename, tinSidecarSaveRenamed}
	images := make(map[tinSidecarSaveStage]string, len(stages))
	for _, stage := range stages {
		images[stage] = t.TempDir()
	}
	captured := make(map[tinSidecarSaveStage]bool, len(stages))
	var captureErr error
	setTinSidecarSaveHook(t, func(stage tinSidecarSaveStage) {
		if image, ok := images[stage]; ok && !captured[stage] && captureErr == nil {
			captureErr = copyTinCrashImage(dir, image)
			captured[stage] = true
		}
	})
	for i := 0; i < 48; i += 3 {
		mustPut(t, c, fmt.Sprintf("k%03d", i), fmt.Sprintf(`{"body":"second %03d"}`, i))
	}
	if err := c.Flush(); err != nil {
		t.Fatal(err)
	}
	tinSearchKeys(t, c, "second")
	waitTinSidecarSaverIdle(c)
	setTinSidecarSaveHook(t, nil)
	if captureErr != nil {
		t.Fatal(captureErr)
	}
	if len(captured) != len(stages) {
		t.Fatalf("captured crash images for %d of %d stages", len(captured), len(stages))
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	for _, stage := range stages {
		dbImage, cImage := openTinTestDatabase(t, images[stage], DurabilityAsyncVisible)
		assertTinMatchesFresh(t, cImage, fmt.Sprintf("crash at stage %d", stage), "first", "second")
		if stage == tinSidecarSaveRenamed {
			if cImage.tinFullBuilds != 0 || cImage.tinIncrementalBuilds != 0 {
				t.Fatalf("after-rename image rebuilt: full=%d inc=%d", cImage.tinFullBuilds, cImage.tinIncrementalBuilds)
			}
		} else if cImage.tinFullBuilds != 0 || cImage.tinIncrementalBuilds != 1 {
			t.Fatalf("stage %d image did not catch up from the previous sidecar: full=%d inc=%d",
				stage, cImage.tinFullBuilds, cImage.tinIncrementalBuilds)
		}
		if err := dbImage.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// Given a collection whose saver ran, when it closes, then the saver is idle,
// refuses later offers, and starts no goroutine.
func TestDurableTinSidecarCloseDrainsSaver(t *testing.T) {
	db, c := openTinTestDatabase(t, t.TempDir(), DurabilitySync)
	putTinWords(t, c, 16, "drain")
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	build, _, err := c.tinBuildForPath(snap, "/body")
	if err != nil {
		t.Fatal(err)
	}
	storeID := snap.state.root.StoreID
	if err := snap.Close(); err != nil {
		t.Fatal(err)
	}
	// The synchronous lane roots nothing before Close, so the build waits in
	// the slot and only the drain can write it.
	if generation, ok := tinSidecarFileGeneration(t, c.tinSidecarPath); ok {
		t.Fatalf("sidecar for generation %d written before its root", generation)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if generation, ok := tinSidecarFileGeneration(t, c.tinSidecarPath); !ok || generation != build.generation {
		t.Fatalf("drained sidecar names %d (present %v), want %d", generation, ok, build.generation)
	}
	c.offerTinSidecarSave(&tinSidecarSave{path: c.tinSidecarPath, storeID: storeID, build: &tinSnapshotBuild{generation: build.generation + 1}})
	s := &c.tinSaver
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.running || s.pending != nil || !s.closed {
		t.Fatalf("saver after Close: running=%v pending=%v closed=%v", s.running, s.pending != nil, s.closed)
	}
}

// Given a current-version sidecar, when its embedded "tinF" stream is
// re-signed as the superseded version 1 or with a footer section offset that
// no longer tiles the stream, then the reopen rebuilds with exact results
// instead of failing or trusting the stream.
func TestDurableTinSidecarRejectsStaleOrCorruptStreamFooter(t *testing.T) {
	dir := t.TempDir()
	db, c := openTinTestDatabase(t, dir, DurabilitySync)
	putTinWords(t, c, 64, "orchid")
	tinSearchKeys(t, c, "orchid")
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	good, err := os.ReadFile(c.tinSidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	metaLen := binary.LittleEndian.Uint32(good[5:9])
	// One declared index: its stream table entry is the last 16 metadata bytes.
	sOff := binary.LittleEndian.Uint64(good[metaLen-16:])
	sLen := binary.LittleEndian.Uint64(good[metaLen-8:])
	footer := sOff + sLen - 64
	resign := func(raw []byte) {
		end := sOff + sLen - tinSidecarCRCSize
		binary.LittleEndian.PutUint32(raw[end:], crc32.Checksum(raw[sOff:end], tinSidecarCRCTable))
	}
	for _, tc := range []struct {
		name   string
		mutate func(raw []byte)
	}{
		{"stream version 1", func(raw []byte) { binary.LittleEndian.PutUint32(raw[footer+4:], 1) }},
		{"directory offset", func(raw []byte) {
			dirOff := binary.LittleEndian.Uint64(raw[footer+36:])
			binary.LittleEndian.PutUint64(raw[footer+36:], dirOff+24)
		}},
		{"dictionary offset", func(raw []byte) {
			dictOff := binary.LittleEndian.Uint64(raw[footer+52:])
			binary.LittleEndian.PutUint64(raw[footer+52:], dictOff+1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := append([]byte(nil), good...)
			tc.mutate(raw)
			resign(raw)
			if err := os.WriteFile(c.tinSidecarPath, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			dbBad, cBad := openTinTestDatabase(t, dir, DurabilitySync)
			defer dbBad.Close()
			assertTinMatchesFresh(t, cBad, tc.name, "orchid")
			if cBad.tinFullBuilds != 1 || cBad.tinPersistedLoads != 0 {
				t.Fatalf("%s: full=%d persisted=%d, want a rebuild", tc.name, cBad.tinFullBuilds, cBad.tinPersistedLoads)
			}
		})
	}
}
