package manifest

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func publishBase(t *testing.T, m *Manager, dir string, gen uint64, content string) *GenerationManifest {
	t.Helper()
	name := "base-" + strings.Repeat("0", 2) + string(rune('0'+gen)) + ".seg"
	base := stageBase(t, dir, "base", name, []byte(content))
	out, err := m.Publish(GenerationManifest{Gen: gen, Base: base})
	if err != nil {
		t.Fatalf("Publish(%d): %v", gen, err)
	}
	return out
}

func readFileString(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(raw)
}

func TestGenHWMTracksCurrentAndFailsClosedOnRegression(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	if got := m.Stats().GenHWM; got != 0 {
		t.Fatalf("GenHWM before first publish = %d, want 0", got)
	}
	if _, err := os.Lstat(filepath.Join(dir, GenHWMFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("GEN_HWM exists before first publish: %v", err)
	}
	for gen := uint64(1); gen <= 3; gen++ {
		publishBase(t, m, dir, gen, "payload"+string(rune('0'+gen)))
		if got := m.Stats().GenHWM; got != gen {
			t.Fatalf("GenHWM after Publish(%d) = %d", gen, got)
		}
		if got := readFileString(t, filepath.Join(dir, GenHWMFilename)); got != string(formatCurrentPointer(gen)) {
			t.Fatalf("GEN_HWM content after Publish(%d) = %q", gen, got)
		}
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Moving CURRENT backward must never be treated as crash residue.
	current := filepath.Join(dir, CurrentFilename)
	if err := os.WriteFile(current, formatCurrentPointer(2), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := Open(dir)
	if !errors.Is(err, ErrGenerationRegressed) || !errors.Is(err, ErrCorruptManifest) {
		t.Fatalf("Open with CURRENT behind GEN_HWM = %v, want ErrGenerationRegressed", err)
	}
	if _, statErr := os.Lstat(filepath.Join(dir, ManifestFilename(3))); statErr != nil {
		t.Fatalf("MANIFEST-3.json must survive a refused open: %v", statErr)
	}
	r, err := OpenReader(dir)
	if err != nil {
		t.Fatalf("OpenReader: %v", err)
	}
	if _, err := r.CurrentGen(); !errors.Is(err, ErrGenerationRegressed) {
		t.Fatalf("Reader.CurrentGen with regressed CURRENT = %v", err)
	}
	if _, err := r.Latest(); !errors.Is(err, ErrGenerationRegressed) {
		t.Fatalf("Reader.Latest with regressed CURRENT = %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}

	// CURRENT missing while GEN_HWM records generations is also a regression.
	if err := os.Remove(current); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrGenerationRegressed) {
		t.Fatalf("Open with missing CURRENT = %v, want ErrGenerationRegressed", err)
	}

	// A malformed mark fails closed.
	if err := os.WriteFile(current, formatCurrentPointer(3), 0o600); err != nil {
		t.Fatal(err)
	}
	hwmPath := filepath.Join(dir, GenHWMFilename)
	if err := os.WriteFile(hwmPath, []byte("three\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
		t.Fatalf("Open with malformed GEN_HWM = %v, want ErrCorruptManifest", err)
	}

	// A mark that is absent or behind CURRENT is the documented crash window
	// between the CURRENT rename and the mark update; Open repairs it.
	for _, stale := range []string{"", string(formatCurrentPointer(2))} {
		if stale == "" {
			if err := os.Remove(hwmPath); err != nil {
				t.Fatal(err)
			}
		} else if err := os.WriteFile(hwmPath, []byte(stale), 0o600); err != nil {
			t.Fatal(err)
		}
		m2 := mustOpen(t, dir)
		if got := m2.Stats().GenHWM; got != 3 {
			t.Fatalf("repaired GenHWM = %d, want 3", got)
		}
		if got := readFileString(t, hwmPath); got != string(formatCurrentPointer(3)) {
			t.Fatalf("repaired GEN_HWM content = %q", got)
		}
		if _, err := m2.Publish(GenerationManifest{Gen: 3, Base: stageBase(t, dir, "b", "again.seg", []byte("x"))}); !errors.Is(err, ErrNonMonotonicGen) {
			t.Fatalf("republishing generation 3 = %v, want ErrNonMonotonicGen", err)
		}
		if err := m2.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestGenHWMAdvanceFailurePoisonsAndReopenRepairs(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	publishBase(t, m, dir, 1, "one")

	injected := errors.New("injected mark failure")
	m.hooks = &testHooks{beforeHWMAdvance: func(gen uint64) error {
		if gen != 2 {
			t.Errorf("beforeHWMAdvance gen = %d, want 2", gen)
		}
		return injected
	}}
	base2 := stageBase(t, dir, "base", "base-002.seg", []byte("two"))
	_, err := m.Publish(GenerationManifest{Gen: 2, Base: base2})
	if !errors.Is(err, ErrManagerPoisoned) || !errors.Is(err, injected) {
		t.Fatalf("Publish with failing mark update = %v, want poisoned", err)
	}
	if m.Poisoned() == nil {
		t.Fatal("manager must be poisoned after a failed mark update")
	}
	if _, err := m.PlanRollback(1); !errors.Is(err, ErrManagerPoisoned) {
		t.Fatalf("PlanRollback on poisoned manager = %v", err)
	}
	if _, err := m.StageCandidate(GenerationManifest{Gen: 3, Base: base2}); !errors.Is(err, ErrManagerPoisoned) {
		t.Fatalf("StageCandidate on poisoned manager = %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	// CURRENT durably named generation 2, so reopening keeps it and repairs the mark.
	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	if st := m2.Stats(); st.CurrentGen != 2 || st.GenHWM != 2 {
		t.Fatalf("after reopen: current=%d hwm=%d, want 2/2", st.CurrentGen, st.GenHWM)
	}
}

func TestReservedControlPathsRejected(t *testing.T) {
	t.Parallel()

	for _, p := range []string{
		"GEN_HWM", "gen_hwm", "staging", "staging/candidate.bin", "Staging/x", "pins", "pins/1-00.pin", "PINS/x",
	} {
		if err := ValidateRelativePath(p); !errors.Is(err, ErrUnsafePath) {
			t.Errorf("ValidateRelativePath(%q) = %v, want ErrUnsafePath", p, err)
		}
	}
	for _, p := range []string{"data/staging/x.bin", "stagingx.bin", "pinsx/a.bin", "a/pins"} {
		if err := ValidateRelativePath(p); err != nil {
			t.Errorf("ValidateRelativePath(%q) = %v, want nil", p, err)
		}
	}
}

func TestPlanRollbackPublishesForwardGeneration(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	if _, err := m.PlanRollback(1); !errors.Is(err, ErrNoGeneration) {
		t.Fatalf("PlanRollback on empty manager = %v, want ErrNoGeneration", err)
	}

	sc := stageSidecar(t, dir, "records", "sidecars/records.vrec", "VREC0001:v1", []byte("records"))
	base1 := stageBase(t, dir, "base", "base-001.seg", []byte("one"))
	g1, err := m.Publish(GenerationManifest{
		Gen: 1, Base: base1, Sidecars: []SidecarRef{sc},
		LexStats:  LexStats{DocCount: 3, TotalTokens: 9, AvgDocLen: 3, VocabSize: 2},
		Freshness: map[string]int64{"feed": 100},
	})
	if err != nil {
		t.Fatalf("Publish(1): %v", err)
	}
	publishBase(t, m, dir, 2, "two")
	publishBase(t, m, dir, 3, "three")

	for _, bad := range []uint64{0, 3, 4} {
		if _, err := m.PlanRollback(bad); !errors.Is(err, ErrInvalidRollback) {
			t.Fatalf("PlanRollback(%d) = %v, want ErrInvalidRollback", bad, err)
		}
	}

	plan, err := m.PlanRollback(1)
	if err != nil {
		t.Fatalf("PlanRollback(1): %v", err)
	}
	if plan.Gen != 4 || plan.Rollback == nil || plan.Rollback.RollbackOf != 1 ||
		plan.Rollback.TargetManifestSHA256 != g1.ManifestSHA256 ||
		plan.ManifestSHA256 != "" || plan.PublishedAtUnix != 0 {
		t.Fatalf("unexpected rollback plan: %+v rollback=%+v", plan, plan.Rollback)
	}
	if m.CurrentGen() != 3 {
		t.Fatalf("PlanRollback moved CURRENT to %d", m.CurrentGen())
	}

	// A plan whose closure or target digest was altered is refused.
	tampered := plan.Clone()
	tampered.Base = stageBase(t, dir, "base", "other.seg", []byte("other"))
	if _, err := m.Publish(*tampered); !errors.Is(err, ErrInvalidRollback) {
		t.Fatalf("Publish(tampered closure) = %v, want ErrInvalidRollback", err)
	}
	wrongSHA := plan.Clone()
	wrongSHA.Rollback.TargetManifestSHA256 = strings.Repeat("a", 64)
	if _, err := m.Publish(*wrongSHA); !errors.Is(err, ErrInvalidRollback) {
		t.Fatalf("Publish(wrong target digest) = %v, want ErrInvalidRollback", err)
	}
	selfRef := plan.Clone()
	selfRef.Rollback.RollbackOf = 4
	if _, err := m.Publish(*selfRef); !errors.Is(err, ErrInvalidRollback) {
		t.Fatalf("Publish(rollback_of == gen) = %v, want ErrInvalidRollback", err)
	}
	badDigest := plan.Clone()
	badDigest.Rollback.TargetManifestSHA256 = "zz"
	if _, err := m.Publish(*badDigest); !errors.Is(err, ErrInvalidRollback) {
		t.Fatalf("Publish(malformed target digest) = %v, want ErrInvalidRollback", err)
	}

	g4, err := m.Publish(*plan)
	if err != nil {
		t.Fatalf("Publish(rollback plan): %v", err)
	}
	if g4.Gen != 4 || g4.Base != g1.Base || !slices.Equal(g4.Sidecars, g1.Sidecars) ||
		g4.LexStats != g1.LexStats || g4.Freshness["feed"] != 100 {
		t.Fatalf("rollback generation does not reference generation 1's closure: %+v", g4)
	}
	if st := m.Stats(); st.CurrentGen != 4 || st.GenHWM != 4 {
		t.Fatalf("after rollback: current=%d hwm=%d, want 4/4", st.CurrentGen, st.GenHWM)
	}

	// Generation 1 can be collected; generation 4 keeps its artifacts alive.
	report, err := m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("CollectGarbage: %v", err)
	}
	if !slices.Equal(report.RemovedGenerations, []uint64{1, 2, 3}) {
		t.Fatalf("RemovedGenerations = %v", report.RemovedGenerations)
	}
	if slices.Contains(report.RemovedArtifacts, base1.Path) || slices.Contains(report.RemovedArtifacts, sc.Path) {
		t.Fatalf("GC removed artifacts referenced by the rollback generation: %v", report.RemovedArtifacts)
	}
	if err := m.Verify(4); err != nil {
		t.Fatalf("Verify(4): %v", err)
	}
	if _, err := m.PlanRollback(1); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("PlanRollback(collected) = %v, want ErrGenerationNotFound", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	// Rollback metadata is part of the canonical digest and survives reopen.
	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	latest, err := m2.Latest()
	if err != nil {
		t.Fatal(err)
	}
	if latest.Rollback == nil || *latest.Rollback != *g4.Rollback || latest.ManifestSHA256 != g4.ManifestSHA256 {
		t.Fatalf("reopened rollback metadata = %+v, want %+v", latest.Rollback, g4.Rollback)
	}
	noMeta := latest.Clone()
	noMeta.Rollback = nil
	if sha, _ := noMeta.ComputeManifestSHA256(); sha == latest.ManifestSHA256 {
		t.Fatal("rollback metadata must be covered by the canonical digest")
	}

	raw, err := latest.MarshalCanonical()
	if err != nil {
		t.Fatal(err)
	}
	withUnknown := strings.Replace(string(raw), `"rollback_of"`, `"extra": 1, "rollback_of"`, 1)
	if _, err := ParseManifestJSON([]byte(withUnknown)); !errors.Is(err, ErrCorruptManifest) {
		t.Fatalf("ParseManifestJSON(unknown rollback field) = %v, want ErrCorruptManifest", err)
	}
	var nilMgr *Manager
	if _, err := nilMgr.PlanRollback(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil manager PlanRollback = %v", err)
	}
}

func TestStageCandidateLifecycle(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	fixed := time.Unix(1_700_000_000, 0)
	m := mustOpen(t, dir, WithClock(func() time.Time { return fixed }))
	publishBase(t, m, dir, 1, "one")

	base2 := stageBase(t, dir, "base", "compacted/base-002.seg", []byte("two"))
	cand := GenerationManifest{Gen: 2, Base: base2}

	if _, err := m.StageCandidate(GenerationManifest{Gen: 3, Base: base2}); !errors.Is(err, ErrNonMonotonicGen) {
		t.Fatalf("StageCandidate(wrong gen) = %v, want ErrNonMonotonicGen", err)
	}
	missing := base2
	missing.Path = "compacted/absent.seg"
	if _, err := m.StageCandidate(GenerationManifest{Gen: 2, Base: missing}); !errors.Is(err, ErrMissingArtifact) {
		t.Fatalf("StageCandidate(missing artifact) = %v, want ErrMissingArtifact", err)
	}
	wrongDigest := cand
	wrongDigest.ManifestSHA256 = strings.Repeat("b", 64)
	if _, err := m.StageCandidate(wrongDigest); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("StageCandidate(wrong digest) = %v, want ErrChecksumMismatch", err)
	}
	conflict := GenerationManifest{Gen: 2, Base: ArtifactRef{ID: "base", Path: "base-001.seg", SHA256: strings.Repeat("c", 64), SizeBytes: 3}}
	if _, err := m.StageCandidate(conflict); !errors.Is(err, ErrImmutableArtifactConflict) {
		t.Fatalf("StageCandidate(conflicting live path) = %v, want ErrImmutableArtifactConflict", err)
	}
	if staged, _ := m.ListStaged(); len(staged) != 0 {
		t.Fatalf("failed StageCandidate calls left %d candidates", len(staged))
	}

	staged, err := m.StageCandidate(cand)
	if err != nil {
		t.Fatalf("StageCandidate: %v", err)
	}
	if staged.ID != staged.Manifest.ManifestSHA256 || staged.Manifest.PublishedAtUnix != fixed.Unix() || staged.Manifest.Gen != 2 {
		t.Fatalf("unexpected staged candidate: %+v", staged)
	}
	// Staging never publishes: CURRENT, GEN_HWM, and MANIFEST-2.json are untouched.
	if m.CurrentGen() != 1 || m.Stats().GenHWM != 1 {
		t.Fatalf("StageCandidate advanced the published generation: %+v", m.Stats())
	}
	if _, err := os.Lstat(filepath.Join(dir, ManifestFilename(2))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("StageCandidate wrote MANIFEST-2.json: %v", err)
	}
	again, err := m.StageCandidate(cand)
	if err != nil || again.ID != staged.ID {
		t.Fatalf("re-staging identical content = (%v, %v), want idempotent", again, err)
	}
	listed, err := m.ListStaged()
	if err != nil || len(listed) != 1 || listed[0].ID != staged.ID {
		t.Fatalf("ListStaged = (%v, %v)", listed, err)
	}
	if _, err := m.LoadStaged("not-a-digest"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("LoadStaged(bad id) = %v, want ErrInvalidConfig", err)
	}
	if _, err := m.LoadStaged(strings.Repeat("d", 64)); !errors.Is(err, ErrStagedCandidateNotFound) {
		t.Fatalf("LoadStaged(unknown) = %v, want ErrStagedCandidateNotFound", err)
	}
	if err := m.DiscardStaged(strings.Repeat("d", 64)); !errors.Is(err, ErrStagedCandidateNotFound) {
		t.Fatalf("DiscardStaged(unknown) = %v, want ErrStagedCandidateNotFound", err)
	}
	if err := m.DiscardStaged("bad"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("DiscardStaged(bad id) = %v, want ErrInvalidConfig", err)
	}
	if err := m.Close(); err != nil {
		t.Fatal(err)
	}

	// Crash recovery on Open must leave the staged candidate alone.
	m = mustOpen(t, dir, WithClock(func() time.Time { return fixed }))
	defer func() { _ = m.Close() }()
	if st := m.Stats(); st.RecoveredUncommittedManifests != 0 || st.CurrentGen != 1 {
		t.Fatalf("recovery disturbed state: %+v", st)
	}
	loaded, err := m.LoadStaged(staged.ID)
	if err != nil || !manifestsEqual(loaded.Manifest, staged.Manifest) {
		t.Fatalf("LoadStaged after reopen = (%v, %v)", loaded, err)
	}

	// A candidate whose bytes no longer match its ID fails closed.
	candPath := filepath.Join(dir, StagingDirname, staged.ID, stagedCandidateFilename)
	original := readFileString(t, candPath)
	if err := os.WriteFile(candPath, []byte(strings.Replace(original, `"gen": 2`, `"gen": 7`, 1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := m.LoadStaged(staged.ID); err == nil {
		t.Fatal("LoadStaged accepted a tampered candidate")
	}
	if _, err := m.PublishStaged(staged.ID); err == nil {
		t.Fatal("PublishStaged accepted a tampered candidate")
	}
	if _, err := m.ListStaged(); err == nil {
		t.Fatal("ListStaged accepted a tampered candidate")
	}
	if err := os.WriteFile(candPath, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	published, err := m.PublishStaged(staged.ID)
	if err != nil {
		t.Fatalf("PublishStaged: %v", err)
	}
	if published.Gen != 2 || published.ManifestSHA256 != staged.ID || published.Base != base2 {
		t.Fatalf("PublishStaged published different content: %+v", published)
	}
	if _, err := os.Lstat(filepath.Join(dir, StagingDirname, staged.ID)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging directory survived PublishStaged: %v", err)
	}
	if _, err := m.PublishStaged(staged.ID); !errors.Is(err, ErrStagedCandidateNotFound) {
		t.Fatalf("second PublishStaged = %v, want ErrStagedCandidateNotFound", err)
	}

	// A staged rollback plan is validated against its target at staging time.
	plan, err := m.PlanRollback(1)
	if err != nil {
		t.Fatal(err)
	}
	stagedRollback, err := m.StageCandidate(*plan)
	if err != nil {
		t.Fatalf("StageCandidate(rollback plan): %v", err)
	}
	if err := m.DiscardStaged(stagedRollback.ID); err != nil {
		t.Fatalf("DiscardStaged: %v", err)
	}
	if staged, _ := m.ListStaged(); len(staged) != 0 {
		t.Fatalf("DiscardStaged left %d candidates", len(staged))
	}

	var nilMgr *Manager
	if _, err := nilMgr.StageCandidate(cand); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil StageCandidate = %v", err)
	}
	if _, err := nilMgr.LoadStaged(staged.ID); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil LoadStaged = %v", err)
	}
	if _, err := nilMgr.ListStaged(); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil ListStaged = %v", err)
	}
	if err := nilMgr.DiscardStaged(staged.ID); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil DiscardStaged = %v", err)
	}
}

func TestStagedCandidatesAreGCRootsUntilGraceExpires(t *testing.T) {
	t.Parallel()

	if _, err := Open(t.TempDir(), WithStagingGracePeriod(0)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open(grace=0) = %v, want ErrInvalidConfig", err)
	}

	dir := t.TempDir()
	now := time.Now()
	clock := func() time.Time { return now }
	m := mustOpen(t, dir, WithClock(clock), WithStagingGracePeriod(time.Hour))
	defer func() { _ = m.Close() }()

	baseX := stageBase(t, dir, "base", "base-x.seg", []byte("x payload"))
	sidecar := stageSidecar(t, dir, "records", "sidecars/old.vrec", "VREC0001:v1", []byte("old records"))
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: baseX, Sidecars: []SidecarRef{sidecar}}); err != nil {
		t.Fatal(err)
	}
	publishBase(t, m, dir, 2, "two")

	// The candidate reuses generation 1's base and adds an artifact of its own.
	fresh := stageSidecar(t, dir, "remap", "sidecars/remap.vrec", "VREC0001:v1", []byte("remap"))
	staged, err := m.StageCandidate(GenerationManifest{Gen: 3, Base: baseX, Sidecars: []SidecarRef{fresh}})
	if err != nil {
		t.Fatalf("StageCandidate: %v", err)
	}

	report, err := m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("CollectGarbage: %v", err)
	}
	if !slices.Equal(report.RemovedGenerations, []uint64{1}) {
		t.Fatalf("RemovedGenerations = %v, want [1]", report.RemovedGenerations)
	}
	if !slices.Equal(report.RemovedArtifacts, []string{sidecar.Path}) {
		t.Fatalf("RemovedArtifacts = %v, want only the unreferenced sidecar", report.RemovedArtifacts)
	}
	if report.StagedRootArtifacts != 2 || len(report.ExpiredStagedCandidates) != 0 {
		t.Fatalf("staging report = roots %d expired %v", report.StagedRootArtifacts, report.ExpiredStagedCandidates)
	}
	if _, err := os.Lstat(filepath.Join(dir, baseX.Path)); err != nil {
		t.Fatalf("artifact rooted by a young staged candidate was collected: %v", err)
	}
	// The candidate is still publishable after the generation it borrowed from is gone.
	if _, err := m.LoadStaged(staged.ID); err != nil {
		t.Fatalf("LoadStaged after GC: %v", err)
	}

	// An unreadable candidate inside the grace period aborts GC before anything is reaped.
	publishBase(t, m, dir, 3, "three")
	candPath := filepath.Join(dir, StagingDirname, staged.ID, stagedCandidateFilename)
	original := readFileString(t, candPath)
	if err := os.WriteFile(candPath, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := m.CollectGarbage(1); !errors.Is(err, ErrCorruptManifest) {
		t.Fatalf("CollectGarbage with unreadable young candidate = %v, want ErrCorruptManifest", err)
	}
	if gens, _ := m.ListGenerations(); !slices.Equal(gens, []uint64{2, 3}) {
		t.Fatalf("generations after aborted GC = %v, want [2 3]", gens)
	}
	if err := os.WriteFile(candPath, []byte(original), 0o600); err != nil {
		t.Fatal(err)
	}

	// An interrupted StageCandidate leaves a directory without a candidate file.
	orphanID := strings.Repeat("e", 64)
	if err := os.Mkdir(filepath.Join(dir, StagingDirname, orphanID), 0o750); err != nil {
		t.Fatal(err)
	}
	// Entries that are not candidate directories are never touched.
	if err := os.WriteFile(filepath.Join(dir, StagingDirname, "notes.txt"), []byte("keep"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Past the grace period the candidate is removed and its artifacts are reclaimable.
	now = now.Add(2 * time.Hour)
	report, err = m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("CollectGarbage after grace: %v", err)
	}
	wantExpired := []string{staged.ID, orphanID}
	slices.Sort(wantExpired)
	if !slices.Equal(report.ExpiredStagedCandidates, wantExpired) {
		t.Fatalf("ExpiredStagedCandidates = %v", report.ExpiredStagedCandidates)
	}
	wantRemoved := []string{baseX.Path, "base-002.seg", fresh.Path}
	slices.Sort(wantRemoved)
	if !slices.Equal(report.RemovedArtifacts, wantRemoved) {
		t.Fatalf("RemovedArtifacts after grace = %v, want %v", report.RemovedArtifacts, wantRemoved)
	}
	if report.StagedRootArtifacts != 0 {
		t.Fatalf("StagedRootArtifacts after grace = %d, want 0", report.StagedRootArtifacts)
	}
	if _, err := os.Lstat(filepath.Join(dir, StagingDirname, "notes.txt")); err != nil {
		t.Fatalf("GC touched an unrelated staging entry: %v", err)
	}
	if err := m.Verify(3); err != nil {
		t.Fatalf("Verify(3): %v", err)
	}
}
