package compact

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/corpus/delta"
	"github.com/thesyncim/vibedb/corpus/manifest"
)

// publishFixture writes the fixture's base and deltas into a manifest
// directory and publishes them as generation 1.
func publishFixture(t *testing.T, f *fixture, extraSidecars bool) (*manifest.Manager, string) {
	t.Helper()
	dir := t.TempDir()
	fixed := time.Unix(1_700_000_000, 0)
	mgr, err := manifest.Open(dir, manifest.WithClock(func() time.Time { return fixed }))
	if err != nil {
		t.Fatalf("manifest.Open: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	write := func(rel string, data []byte) {
		t.Helper()
		full := filepath.Join(dir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, data, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("base-1.vdelta", f.baseRaw)
	base, err := manifest.NewArtifactRef(dir, "base-1", "base-1.vdelta")
	if err != nil {
		t.Fatal(err)
	}
	gen := manifest.GenerationManifest{Gen: 1, Base: base, Freshness: map[string]int64{"feed": 1_699_999_000}}
	for i, blob := range f.blobs {
		rel := "deltas/d-" + string(rune('a'+i)) + ".vdelta"
		write(rel, blob)
		seq := f.deltas[i].seq
		ref, err := manifest.NewDeltaRef(dir, "d-"+string(rune('a'+i)), rel, f.deltas[i].tag, seq, seq)
		if err != nil {
			t.Fatal(err)
		}
		gen.Deltas = append(gen.Deltas, ref)
	}
	if extraSidecars {
		write("sidecars/old-stats.vlxs", []byte("stale statistics"))
		write("sidecars/notes.bin", []byte("caller sidecar"))
		oldStats, err := manifest.NewSidecarRef(dir, StatsSidecarName, "sidecars/old-stats.vlxs", StatsSidecarSchemaTag)
		if err != nil {
			t.Fatal(err)
		}
		notes, err := manifest.NewSidecarRef(dir, "notes", "sidecars/notes.bin", "NOTES:v1")
		if err != nil {
			t.Fatal(err)
		}
		gen.Sidecars = []manifest.SidecarRef{oldStats, notes}
	}
	if _, err := mgr.Publish(gen); err != nil {
		t.Fatalf("Publish(1): %v", err)
	}
	return mgr, dir
}

func tempFiles(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	_ = filepath.WalkDir(dir, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasPrefix(d.Name(), ".") && d.Name() != manifest.LockFilename &&
			!strings.HasPrefix(filepath.Base(filepath.Dir(p)), manifest.PinsDirname) {
			out = append(out, p)
		}
		return nil
	})
	return out
}

func TestStageBaseCompactionStagesVerifiableCandidateWithoutPublishing(t *testing.T) {
	t.Parallel()

	f := newFixtureAt(t, delta.QuantSQ8, 1)
	mgr, dir := publishFixture(t, f, true)
	res := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 2, PreviousGraveyard: []uint64{3}})

	staged, err := StageBaseCompaction(mgr, res, StageOptions{})
	if err != nil {
		t.Fatalf("StageBaseCompaction: %v", err)
	}
	// Nothing was published.
	if mgr.CurrentGen() != 1 || mgr.Stats().GenHWM != 1 {
		t.Fatalf("staging advanced the published generation: %+v", mgr.Stats())
	}
	if _, err := os.Lstat(filepath.Join(dir, manifest.ManifestFilename(2))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("staging wrote MANIFEST-2.json: %v", err)
	}
	if left := tempFiles(t, dir); len(left) != 0 {
		t.Fatalf("staging left temporary files: %v", left)
	}

	cand := staged.Candidate.Manifest
	if cand.Gen != 2 || len(cand.Deltas) != 0 || cand.ShadowBitmap != nil || cand.Freshness["feed"] != 1_699_999_000 {
		t.Fatalf("candidate manifest: %+v", cand)
	}
	if cand.LexStats.DocCount != res.StatsSummary.DocCount || cand.LexStats.TotalTokens != res.StatsSummary.TotalTokens ||
		cand.LexStats.VocabSize != res.StatsSummary.VocabSize || cand.LexStats.AvgDocLen != res.StatsSummary.AvgDocLen {
		t.Fatalf("candidate lexical statistics: %+v", cand.LexStats)
	}
	// A base compaction changes every ordinal, so no parent sidecar is carried.
	var names []string
	for _, sc := range cand.Sidecars {
		names = append(names, sc.Name)
	}
	if !slices.Equal(names, []string{StatsSidecarName, RemapSidecarName, GraveyardSidecarName}) {
		t.Fatalf("candidate sidecars = %v", names)
	}
	if len(staged.Artifacts) != 4 || !strings.HasPrefix(cand.Base.Path, DefaultArtifactDir+"/") {
		t.Fatalf("staged artifacts = %v (base %q)", staged.Artifacts, cand.Base.Path)
	}
	var total uint64
	for _, rel := range staged.Artifacts {
		info, err := os.Lstat(filepath.Join(dir, filepath.FromSlash(rel)))
		if err != nil {
			t.Fatalf("artifact %q: %v", rel, err)
		}
		total += uint64(info.Size())
	}
	if total != staged.OutputBytes {
		t.Fatalf("OutputBytes = %d, artifacts total %d", staged.OutputBytes, total)
	}

	// The gate runs on the staged artifacts reopened from disk.
	baseSeg, err := delta.Open(filepath.Join(dir, filepath.FromSlash(cand.Base.Path)))
	if err != nil {
		t.Fatalf("reopen staged base: %v", err)
	}
	defer func() { _ = baseSeg.Close() }()
	stagedBase, err := NewSegmentBase(baseSeg)
	if err != nil {
		t.Fatal(err)
	}
	remapRef, _ := cand.Sidecar(RemapSidecarName)
	fromGen, toGen, ok := ParseRemapSidecarSchemaTag(remapRef.SchemaTag)
	if !ok || fromGen != 1 || toGen != 2 {
		t.Fatalf("remap sidecar tag %q", remapRef.SchemaTag)
	}
	remap, err := ReadRemapFile(filepath.Join(dir, filepath.FromSlash(remapRef.Path)), fromGen, toGen)
	if err != nil {
		t.Fatalf("ReadRemapFile: %v", err)
	}
	graveRef, _ := cand.Sidecar(GraveyardSidecarName)
	grave, err := ReadGraveyardFile(filepath.Join(dir, filepath.FromSlash(graveRef.Path)))
	if err != nil || !slices.Equal(grave, res.Graveyard) {
		t.Fatalf("staged graveyard = (%v, %v), want %v", grave, err, res.Graveyard)
	}
	statsRef, _ := cand.Sidecar(StatsSidecarName)
	statsImage, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(statsRef.Path)))
	if err != nil {
		t.Fatal(err)
	}
	rep, err := VerifyCompactionEquivalence(f.view, View{Base: stagedBase}, VerifyOptions{
		Remap: remap, Stats: statsImage, Queries: rankQueries(),
		CheckGraveyard: true, PreviousGraveyard: []uint64{3}, Graveyard: grave,
	})
	if err != nil || !rep.OK() {
		t.Fatalf("gate on staged artifacts: (%+v, %v)", rep, err)
	}

	// Staging again resumes: same artifacts, same candidate.
	again, err := StageBaseCompaction(mgr, res, StageOptions{})
	if err != nil || again.Candidate.ID != staged.Candidate.ID || !slices.Equal(again.Artifacts, staged.Artifacts) {
		t.Fatalf("restaging = (%+v, %v)", again, err)
	}
	if listed, _ := mgr.ListStaged(); len(listed) != 1 {
		t.Fatalf("restaging created %d candidates", len(listed))
	}

	// Promotion is a separate, explicit step.
	published, err := mgr.PublishStaged(staged.Candidate.ID)
	if err != nil {
		t.Fatalf("PublishStaged: %v", err)
	}
	if published.Gen != 2 || published.ManifestSHA256 != staged.Candidate.ID || mgr.CurrentGen() != 2 {
		t.Fatalf("published generation: %+v", published)
	}
	if err := mgr.Verify(2); err != nil {
		t.Fatalf("Verify(2): %v", err)
	}
	// The pre-compaction closure stays until garbage collection is asked to
	// drop it; afterwards only the compacted artifacts remain referenced.
	if err := mgr.Verify(1); err != nil {
		t.Fatalf("pre-compaction generation must still verify: %v", err)
	}
	report, err := mgr.CollectGarbage(1)
	if err != nil || !slices.Equal(report.RemovedGenerations, []uint64{1}) {
		t.Fatalf("CollectGarbage: (%+v, %v)", report, err)
	}
	for _, rel := range staged.Artifacts {
		if slices.Contains(report.RemovedArtifacts, rel) {
			t.Fatalf("GC removed compacted artifact %q", rel)
		}
	}
	if !slices.Contains(report.RemovedArtifacts, "base-1.vdelta") || !slices.Contains(report.RemovedArtifacts, "deltas/d-a.vdelta") {
		t.Fatalf("GC kept pre-compaction artifacts: %v", report.RemovedArtifacts)
	}
}

func TestStageBaseCompactionFailsClosed(t *testing.T) {
	t.Parallel()

	f := newFixtureAt(t, delta.QuantNone, 1)
	mgr, dir := publishFixture(t, f, false)
	res := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 2})

	if _, err := StageBaseCompaction(nil, res, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil manager = %v", err)
	}
	if _, err := StageBaseCompaction(mgr, nil, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil result = %v", err)
	}
	if _, err := StageDeltaCompaction(mgr, nil, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("nil delta result = %v", err)
	}
	noDigest := *res
	noDigest.PlanDigest = ""
	if _, err := StageBaseCompaction(mgr, &noDigest, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("missing plan digest = %v", err)
	}
	for _, bad := range []string{"../escape", "/abs", "staging", "pins/x", ".hidden"} {
		if _, err := StageBaseCompaction(mgr, res, StageOptions{ArtifactDir: bad}); !errors.Is(err, ErrInvalidOptions) {
			t.Fatalf("ArtifactDir %q = %v, want ErrInvalidOptions", bad, err)
		}
	}
	// The compacted base must be numbered as the next generation.
	wrongGen := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 5})
	if _, err := StageBaseCompaction(mgr, wrongGen, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("wrong generation = %v, want ErrInvalidOptions", err)
	}
	if staged, _ := mgr.ListStaged(); len(staged) != 0 {
		t.Fatalf("rejected staging left %d candidates", len(staged))
	}

	// An output name that already exists with different content is never
	// overwritten.
	staged, err := StageBaseCompaction(mgr, res, StageOptions{ArtifactDir: "out/compact"})
	if err != nil {
		t.Fatalf("StageBaseCompaction: %v", err)
	}
	basePath := filepath.Join(dir, filepath.FromSlash(staged.Candidate.Manifest.Base.Path))
	original, err := os.ReadFile(basePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := mgr.DiscardStaged(staged.Candidate.ID); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(basePath, []byte("different content"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := StageBaseCompaction(mgr, res, StageOptions{ArtifactDir: "out/compact"}); !errors.Is(err, ErrArtifactConflict) {
		t.Fatalf("conflicting artifact = %v, want ErrArtifactConflict", err)
	}
	if got, _ := os.ReadFile(basePath); string(got) != "different content" {
		t.Fatal("a conflicting artifact was overwritten")
	}
	if err := os.Remove(basePath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(basePath, 0o750); err != nil {
		t.Fatal(err)
	}
	if _, err := StageBaseCompaction(mgr, res, StageOptions{ArtifactDir: "out/compact"}); !errors.Is(err, ErrArtifactConflict) {
		t.Fatalf("directory in place of an artifact = %v, want ErrArtifactConflict", err)
	}
	if err := os.Remove(basePath); err != nil {
		t.Fatal(err)
	}
	restaged, err := StageBaseCompaction(mgr, res, StageOptions{ArtifactDir: "out/compact"})
	if err != nil {
		t.Fatalf("restaging after clearing the conflict: %v", err)
	}
	if got, _ := os.ReadFile(basePath); string(got) != string(original) {
		t.Fatal("restaged base differs from the first staging")
	}
	if left := tempFiles(t, dir); len(left) != 0 {
		t.Fatalf("failed stagings left temporary files: %v", left)
	}
	_ = restaged

	// A directory with no published generation has no parent to stage against.
	empty, err := manifest.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = empty.Close() }()
	if _, err := StageBaseCompaction(empty, res, StageOptions{}); !errors.Is(err, manifest.ErrNoGeneration) {
		t.Fatalf("staging without a parent generation = %v, want ErrNoGeneration", err)
	}
}

func TestStageDeltaCompactionReplacesDeltasAndKeepsOrdinalStableSidecars(t *testing.T) {
	t.Parallel()

	f := newFixtureAt(t, delta.QuantFloat32, 1)
	mgr, dir := publishFixture(t, f, true)
	res, err := CompactDeltas(f.view, DeltaOptions{})
	if err != nil {
		t.Fatal(err)
	}
	parent, _ := mgr.Latest()

	staged, err := StageDeltaCompaction(mgr, res, StageOptions{})
	if err != nil {
		t.Fatalf("StageDeltaCompaction: %v", err)
	}
	cand := staged.Candidate.Manifest
	if mgr.CurrentGen() != 1 || cand.Gen != 2 || cand.Base != parent.Base || len(cand.Deltas) != 1 {
		t.Fatalf("candidate: %+v", cand)
	}
	// One delta covering the merged sequence interval of the three it replaces.
	if d := cand.Deltas[0]; d.SourceTag != "feed" || d.SeqFrom != 1 || d.SeqTo != 4 || !strings.HasPrefix(d.Path, DefaultArtifactDir+"/") {
		t.Fatalf("merged delta ref: %+v", d)
	}
	// Ordinals did not change, so the caller's sidecar is carried over; the
	// lexical statistics sidecar is replaced.
	stats, ok := cand.Sidecar(StatsSidecarName)
	notes, okNotes := cand.Sidecar("notes")
	if !ok || !okNotes || stats.Path == "sidecars/old-stats.vlxs" || notes.Path != "sidecars/notes.bin" || len(cand.Sidecars) != 2 {
		t.Fatalf("candidate sidecars: %+v", cand.Sidecars)
	}

	// Gate on the staged artifacts, then promote.
	mergedStack, err := delta.OpenStack([]string{filepath.Join(dir, filepath.FromSlash(cand.Deltas[0].Path))}, delta.WithExpectedBaseGen(1))
	if err != nil {
		t.Fatalf("reopen merged delta: %v", err)
	}
	defer func() { _ = mergedStack.Close() }()
	statsImage, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(stats.Path)))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := VerifyCompactionEquivalence(f.view, View{Base: f.base, Stack: mergedStack}, VerifyOptions{Stats: statsImage, Queries: rankQueries()}); err != nil {
		t.Fatalf("gate on staged merged delta: %v", err)
	}
	if _, err := mgr.PublishStaged(staged.Candidate.ID); err != nil {
		t.Fatalf("PublishStaged: %v", err)
	}
	report, err := mgr.CollectGarbage(1)
	if err != nil {
		t.Fatal(err)
	}
	wantRemoved := []string{"deltas/d-a.vdelta", "deltas/d-b.vdelta", "deltas/d-c.vdelta", "sidecars/old-stats.vlxs"}
	if !slices.Equal(report.RemovedArtifacts, wantRemoved) {
		t.Fatalf("GC removed %v, want %v", report.RemovedArtifacts, wantRemoved)
	}

	// The staged result must describe exactly the current generation's deltas.
	if _, err := StageDeltaCompaction(mgr, res, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("staging a result for an older delta set = %v, want ErrInvalidOptions", err)
	}

	// Deltas from different sources cannot be folded into one manifest entry.
	mixed := newFixtureAt(t, delta.QuantNone, 1)
	mixed.deltas[1].tag = "other"
	mixedMgr, _ := publishFixture(t, mixed, false)
	mixedRes, err := CompactDeltas(mixed.view, DeltaOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StageDeltaCompaction(mixedMgr, mixedRes, StageOptions{}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("mixed delta source tags = %v, want ErrInvalidOptions", err)
	}
}

// These tests replace the package-level free-space probe, so they must not run
// in parallel with tests that stage.
func TestPreflightRequiresHeadroom(t *testing.T) {
	real := freeBytesFunc
	defer func() { freeBytesFunc = real }()

	// The real probe answers on this platform's temp directory.
	if free, known, err := real(t.TempDir()); err != nil || (known && free == 0) {
		t.Fatalf("free-space probe = (%d, %v, %v)", free, known, err)
	}
	if err := Preflight(t.TempDir(), 1, 0); err != nil {
		t.Fatalf("Preflight with the real probe: %v", err)
	}

	set := func(free uint64, known bool, err error) {
		freeBytesFunc = func(string) (uint64, bool, error) { return free, known, err }
	}
	// 1.2 x 1000 = 1200 bytes are required.
	set(1200, true, nil)
	if err := Preflight("dir", 1000, 0); err != nil {
		t.Fatalf("exactly enough space: %v", err)
	}
	set(1199, true, nil)
	if err := Preflight("dir", 1000, 0); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("one byte short = %v, want ErrInsufficientSpace", err)
	}
	// The factor rounds up: 1.2 x 1001 = 1201.2 needs 1202 bytes.
	set(1201, true, nil)
	if err := Preflight("dir", 1001, 0); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("rounding = %v, want ErrInsufficientSpace", err)
	}
	set(1202, true, nil)
	if err := Preflight("dir", 1001, 0); err != nil {
		t.Fatalf("rounded requirement met: %v", err)
	}
	// Reserved headroom must remain free on top of the output.
	set(1200, true, nil)
	if err := Preflight("dir", 1000, 1); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("reserve = %v, want ErrInsufficientSpace", err)
	}
	set(^uint64(0), true, nil)
	if err := Preflight("dir", ^uint64(0), 0); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("overflowing requirement = %v, want ErrInsufficientSpace", err)
	}
	if err := Preflight("dir", 10, ^uint64(0)); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("overflowing reserve = %v, want ErrInsufficientSpace", err)
	}
	// Unknown free space skips the check; a probe failure does not.
	set(0, false, nil)
	if err := Preflight("dir", 1<<40, 1<<40); err != nil {
		t.Fatalf("unknown free space: %v", err)
	}
	boom := errors.New("probe failed")
	set(0, false, boom)
	if err := Preflight("dir", 1, 0); !errors.Is(err, boom) {
		t.Fatalf("probe failure = %v", err)
	}

	// A failed preflight writes nothing and stages nothing.
	f := newFixtureAt(t, delta.QuantNone, 1)
	mgr, dir := publishFixture(t, f, false)
	res := mustCompactToBase(t, f.view, BaseOptions{NewBaseGen: 2})
	set(64, true, nil)
	if _, err := StageBaseCompaction(mgr, res, StageOptions{}); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("StageBaseCompaction without space = %v, want ErrInsufficientSpace", err)
	}
	merged, err := CompactDeltas(f.view, DeltaOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := StageDeltaCompaction(mgr, merged, StageOptions{}); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("StageDeltaCompaction without space = %v, want ErrInsufficientSpace", err)
	}
	entries, _ := os.ReadDir(filepath.Join(dir, DefaultArtifactDir))
	if staged, _ := mgr.ListStaged(); len(staged) != 0 || len(entries) != 0 {
		t.Fatalf("failed preflight left %d candidates and %d artifacts", len(staged), len(entries))
	}
	// The reserve is honoured by staging as well.
	set(1<<30, true, nil)
	if _, err := StageBaseCompaction(mgr, res, StageOptions{ReserveBytes: 1 << 30}); !errors.Is(err, ErrInsufficientSpace) {
		t.Fatalf("StageBaseCompaction with an unmet reserve = %v, want ErrInsufficientSpace", err)
	}
	if _, err := StageBaseCompaction(mgr, res, StageOptions{}); err != nil {
		t.Fatalf("StageBaseCompaction with space: %v", err)
	}
}

func TestSweepOrphanTempsHonoursAgeGate(t *testing.T) {
	t.Parallel()

	if n, err := SweepOrphanTemps(filepath.Join(t.TempDir(), "absent"), time.Hour); n != 0 || err != nil {
		t.Fatalf("sweep of a missing directory = (%d, %v)", n, err)
	}
	dir := t.TempDir()
	old := filepath.Join(dir, TempPrefix+"old")
	young := filepath.Join(dir, TempPrefix+"young")
	other := filepath.Join(dir, "artifact.vdelta")
	subdir := filepath.Join(dir, TempPrefix+"dir")
	for _, p := range []string{old, young, other} {
		if err := os.WriteFile(p, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(subdir, 0o750); err != nil {
		t.Fatal(err)
	}
	past := time.Now().Add(-3 * time.Hour)
	for _, p := range []string{old, other, subdir} {
		if err := os.Chtimes(p, past, past); err != nil {
			t.Fatal(err)
		}
	}
	n, err := SweepOrphanTemps(dir, time.Hour)
	if err != nil || n != 1 {
		t.Fatalf("SweepOrphanTemps = (%d, %v), want 1", n, err)
	}
	if _, err := os.Lstat(old); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("an old temporary file survived the sweep")
	}
	for _, p := range []string{young, other, subdir} {
		if _, err := os.Lstat(p); err != nil {
			t.Fatalf("the sweep removed %q: %v", p, err)
		}
	}
}
