package durable

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// Given a scratch base the platform refused to unlink while open, when a
// later compaction installs, then the name is removed then, not at Close.
func TestTinCompactLeftoverRetriedAtNextInstall(t *testing.T) {
	setTinCompactRows(t, 300)
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 2000)
	leftover := c.tinSidecarPath + tinCompactInfix + "refused"
	if err := os.WriteFile(leftover, []byte("closed scratch base"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.tinMu.Lock()
	c.tinCompactLeftovers = append(c.tinCompactLeftovers, leftover)
	c.tinMu.Unlock()
	rng, n := uint64(0xfeed), 2000
	for step := 0; step < 6 && c.tinCompactionsLocked() == 0; step++ {
		layeredMutation(t, c, &rng, &n, step)
		_ = tinSearchKeys(t, c, "apple")
		waitTinCompactorIdle(c)
	}
	if c.tinCompactionsLocked() == 0 {
		t.Fatal("setup: no compaction installed")
	}
	if _, err := os.Stat(leftover); !os.IsNotExist(err) {
		t.Fatalf("leftover survived the install: %v", err)
	}
	c.tinMu.Lock()
	defer c.tinMu.Unlock()
	if len(c.tinCompactLeftovers) != 0 {
		t.Fatalf("leftovers still tracked: %v", c.tinCompactLeftovers)
	}
}

// Given a compaction installed for a newer generation, when a save of an
// older generation installs afterwards, then later derivations still layer
// over the newer base: bases rank by the generation they hold, not by the
// order their installs finish.
func TestTinBaseOrderFollowsGenerationNotInstallOrder(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 1200)
	derive := func(key string, v int) (*tinSnapshotBuild, [16]byte) {
		t.Helper()
		mustPut(t, c, key, layeredDoc(v, 17))
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		defer snap.Close()
		build, err := c.tinBuild(snap)
		if err != nil {
			t.Fatal(err)
		}
		waitTinSidecarSaverIdle(c)
		return build, snap.state.root.StoreID
	}
	older, storeID := derive("doc-00011", 1)
	newer, _ := derive("doc-00733", 2)
	if !newer.diskBacked() {
		t.Fatal("setup: the newer build is not layered")
	}
	if err := c.compactTinBuild(c.tinSidecarPath, newer); err != nil {
		t.Fatal(err)
	}
	c.tinMu.Lock()
	newerBase := c.tinBuilds[newer.generation]
	c.tinMu.Unlock()
	if newerBase == nil || newerBase.readers["body_tin"] == nil {
		t.Fatal("setup: the compaction installed no base")
	}
	save := &tinSidecarSave{path: c.tinSidecarPath, storeID: storeID, build: older}
	if err := saveTinSnapshotBuild(save.path, save.storeID, save.build); err != nil {
		t.Fatal(err)
	}
	c.installTinSidecar(save)
	latest, _ := derive("doc-00211", 3)
	l := latest.layers["body_tin"]
	if l == nil || l.Base() != newerBase.readers["body_tin"] {
		t.Fatalf("generation %d derived from base epoch %d, want the generation %d base", latest.generation, latest.baseEpoch, newer.generation)
	}
}

// Given compactions that always fail, when writes keep growing the delta,
// then offers back off until the build doubles instead of rewriting a base
// per write, the builds stay correct, and Stats reports the failures.
func TestTinCompactionFailureBacksOff(t *testing.T) {
	setTinCompactRows(t, 300)
	dir := t.TempDir()
	_, c := openReopenedLayeredFixture(t, dir, 3000)
	_ = tinSearchKeys(t, c, "apple")
	c.tinMu.Lock()
	c.tinSidecarPath = filepath.Join(dir, "missing", "docs.tin")
	c.tinMu.Unlock()
	const steps = 12
	for step := 0; step < steps; step++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", (step*263)%3000), layeredDoc(step, 23))
		_ = tinSearchKeys(t, c, "apple")
		waitTinCompactorIdle(c)
	}
	runs, errs, err := c.tinCompactStats()
	if errs == 0 || errs != runs || err == nil {
		t.Fatalf("setup: runs=%d errs=%d err=%v, want every attempt failed", runs, errs, err)
	}
	if runs > 4 {
		t.Fatalf("%d failing compactions over %d writes, want at most 4", runs, steps)
	}
	if st := c.Stats(); st.TinCompactionErrors != errs || st.TinCompactions != 0 {
		t.Fatalf("Stats compactions=%d errors=%d, want 0/%d", st.TinCompactions, st.TinCompactionErrors, errs)
	}
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	assertLayeredDurableParity(t, c, snap, "after failed compactions", false)

	// Once the failure clears, a save install (a new base) lifts the
	// backoff and later builds compact again without waiting for the
	// corpus to double.
	c.tinMu.Lock()
	c.tinSidecarPath = filepath.Join(dir, filepath.Base(c.tinSidecarPath))
	c.tinMu.Unlock()
	installs := c.tinInstalls
	for step := 0; step < 12; step++ {
		mustPut(t, c, fmt.Sprintf("doc-%05d", (step*389+7)%3000), layeredDoc(step, 31))
		_ = tinSearchKeys(t, c, "apple")
		waitTinSidecarSaverIdle(c)
		waitTinCompactorIdle(c)
	}
	c.tinMu.Lock()
	installed := c.tinInstalls > installs
	c.tinMu.Unlock()
	if !installed {
		t.Fatal("setup: no save installed after the failure cleared")
	}
	if st := c.Stats(); st.TinCompactions == 0 {
		t.Fatalf("no compaction succeeded after the failure cleared (errors=%d)", st.TinCompactionErrors)
	}
}

// Given a save waiting for the committer's root with the layered build of
// a generation, when a compaction installs that generation's scratch
// base, then the save holds the scratch base instead of the delta and
// tombstones, and the sidecar it writes at Close reopens to that
// generation's documents.
func TestTinPendingSaveAdoptsCompactedBase(t *testing.T) {
	setTinCompactRows(t, math.MaxInt/8)
	dir := t.TempDir()
	db, c := openReopenedLayeredFixture(t, dir, 1200)
	mustPut(t, c, "doc-00021", layeredDoc(21, 29))
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	layered, err := c.tinBuild(snap)
	storeID := snap.state.root.StoreID
	_ = snap.Close()
	if err != nil {
		t.Fatal(err)
	}
	if len(layered.layers) == 0 {
		t.Fatal("setup: the build is not layered")
	}
	waitTinSidecarSaverIdle(c)
	c.tinSaver.mu.Lock()
	c.tinSaver.pending = &tinSidecarSave{path: c.tinSidecarPath, storeID: storeID, build: layered}
	c.tinSaver.mu.Unlock()
	if err := c.compactTinBuild(c.tinSidecarPath, layered); err != nil {
		t.Fatal(err)
	}
	c.tinSaver.mu.Lock()
	pending := c.tinSaver.pending.build
	c.tinSaver.mu.Unlock()
	if pending == layered || len(pending.layers) != 0 || len(pending.readers) == 0 {
		t.Fatalf("pending save still holds the layered build (layers=%d readers=%d)", len(pending.layers), len(pending.readers))
	}
	savesBefore, _, _ := c.tinSidecarSaveStats()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if saves, errs, err := c.tinSidecarSaveStats(); saves != savesBefore+1 || errs != 0 {
		t.Fatalf("Close saves %d -> %d errs=%d err=%v, want the adopted save written", savesBefore, saves, errs, err)
	}
	if gen, ok := tinSidecarFileGeneration(t, c.tinSidecarPath); !ok || gen != layered.generation {
		t.Fatalf("sidecar generation %d (%v), want %d", gen, ok, layered.generation)
	}
	dbReopened, reopened := openLayeredTinDatabase(t, dir)
	t.Cleanup(func() { _ = dbReopened.Close() })
	snap, err = reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()
	assertLayeredDurableParity(t, reopened, snap, "reopened from the adopted save")
	if reopened.tinFullBuilds != 0 {
		t.Fatalf("reopen full-scanned %d times", reopened.tinFullBuilds)
	}
}

func (c *Collection) tinCompactionsLocked() uint64 {
	c.tinMu.Lock()
	defer c.tinMu.Unlock()
	return c.tinCompactions
}

// Given a sidecar whose name holds glob metacharacters beside a sibling
// collection's scratch base, when leftovers are removed, then exactly the
// sidecar's own scratch bases go.
func TestRemoveTinCompactLeftoversMatchesLiterally(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d[1]")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sidecar := filepath.Join(dir, "[ab].tin")
	own := sidecar + tinCompactInfix + "1"
	sibling := filepath.Join(dir, "a.tin"+tinCompactInfix+"2")
	for _, name := range []string{own, sibling} {
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	removeTinCompactLeftovers(sidecar)
	if _, err := os.Stat(own); !os.IsNotExist(err) {
		t.Fatalf("own scratch base survived: %v", err)
	}
	if _, err := os.Stat(sibling); err != nil {
		t.Fatalf("sibling scratch base removed: %v", err)
	}
}
