package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func stageFileErr(dir, relPath string, content []byte) (shaHex string, size int64, err error) {
	full := filepath.Join(dir, filepath.FromSlash(relPath))
	if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
		return "", 0, fmt.Errorf("mkdir parent for %q: %w", relPath, err)
	}
	if err := os.WriteFile(full, content, 0o600); err != nil {
		return "", 0, fmt.Errorf("write staged file %q: %w", relPath, err)
	}
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:]), int64(len(content)), nil
}

func stageFile(t *testing.T, dir, relPath string, content []byte) (shaHex string, size int64) {
	t.Helper()
	s, n, err := stageFileErr(dir, relPath, content)
	if err != nil {
		t.Fatal(err)
	}
	return s, n
}

func stageBase(t *testing.T, dir, id, relPath string, content []byte) ArtifactRef {
	t.Helper()
	stageFile(t, dir, relPath, content)
	ref, err := NewArtifactRef(dir, id, relPath)
	if err != nil {
		t.Fatalf("NewArtifactRef(%q): %v", relPath, err)
	}
	return ref
}

func stageDelta(t *testing.T, dir, id, relPath, sourceTag string, seqFrom, seqTo uint64, content []byte) DeltaRef {
	t.Helper()
	stageFile(t, dir, relPath, content)
	ref, err := NewDeltaRef(dir, id, relPath, sourceTag, seqFrom, seqTo)
	if err != nil {
		t.Fatalf("NewDeltaRef(%q): %v", relPath, err)
	}
	return ref
}

func stageSidecar(t *testing.T, dir, name, relPath, schemaTag string, content []byte) SidecarRef {
	t.Helper()
	stageFile(t, dir, relPath, content)
	ref, err := NewSidecarRef(dir, name, relPath, schemaTag)
	if err != nil {
		t.Fatalf("NewSidecarRef(%q): %v", relPath, err)
	}
	return ref
}

func mustOpen(t *testing.T, dir string, opts ...OpenOption) *Manager {
	t.Helper()
	m, err := Open(dir, opts...)
	if err != nil {
		t.Fatalf("Open(%q): %v", dir, err)
	}
	return m
}

func TestOpenEmptyAndLifecycle(t *testing.T) {
	t.Parallel()

	if _, err := Open(""); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open empty dir = %v, want ErrInvalidConfig", err)
	}
	if _, err := Open(t.TempDir(), WithClock(nil)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open nil clock = %v, want ErrInvalidConfig", err)
	}
	if _, err := Open(t.TempDir(), WithMaxManifestBytes(0)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open maxManifestBytes=0 = %v, want ErrInvalidConfig", err)
	}
	if _, err := Open(t.TempDir(), WithMaxManifestBytes(math.MaxInt64)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open maxManifestBytes=MaxInt64 = %v, want ErrInvalidConfig", err)
	}
	if _, err := Open(t.TempDir(), WithMaxManifestBytes(MaxAllowedManifestBytes+1)); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open maxManifestBytes>MaxAllowed = %v, want ErrInvalidConfig", err)
	}

	dir := filepath.Join(t.TempDir(), "fresh-corpus")
	m := mustOpen(t, dir)

	if m.Dir() != filepath.Clean(dir) {
		t.Fatalf("Dir() = %q, want %q", m.Dir(), filepath.Clean(dir))
	}
	if m.CurrentGen() != 0 {
		t.Fatalf("CurrentGen() = %d, want 0", m.CurrentGen())
	}
	if m.Poisoned() != nil {
		t.Fatalf("Poisoned() = %v, want nil", m.Poisoned())
	}
	if _, err := m.PinLatest(); !errors.Is(err, ErrNoGeneration) {
		t.Fatalf("PinLatest empty = %v, want ErrNoGeneration", err)
	}
	if _, err := m.Pin(1); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Pin(1) empty = %v, want ErrGenerationNotFound", err)
	}
	if _, err := m.Pin(0); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Pin(0) = %v, want ErrGenerationNotFound", err)
	}
	if _, err := m.Latest(); !errors.Is(err, ErrNoGeneration) {
		t.Fatalf("Latest empty = %v, want ErrNoGeneration", err)
	}
	if _, err := m.Manifest(1); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Manifest(1) empty = %v, want ErrGenerationNotFound", err)
	}
	gens, err := m.ListGenerations()
	if err != nil || len(gens) != 0 {
		t.Fatalf("ListGenerations empty = (%v, %v), want ([], nil)", gens, err)
	}
	rep, err := m.CollectGarbage(1)
	if err != nil || len(rep.RemovedGenerations) != 0 || len(rep.RemovedArtifacts) != 0 {
		t.Fatalf("CollectGarbage empty = (%+v, %v)", rep, err)
	}
	if st := m.Stats(); st.CurrentGen != 0 || st.LiveGenerations != 0 || st.TotalActivePins != 0 || st.Closed || st.Poisoned {
		t.Fatalf("unexpected empty stats: %+v", st)
	}

	// Close must be idempotent and fence all subsequent operations.
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if !m.Stats().Closed {
		t.Fatalf("expected Stats().Closed == true")
	}
	if m.CurrentGen() != 0 {
		t.Fatalf("CurrentGen after Close = %d, want 0", m.CurrentGen())
	}
	if _, err := m.Publish(GenerationManifest{Gen: 1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("Publish after Close = %v, want ErrClosed", err)
	}
	if _, err := m.PinLatest(); !errors.Is(err, ErrClosed) {
		t.Fatalf("PinLatest after Close = %v, want ErrClosed", err)
	}
	if _, err := m.Pin(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Pin after Close = %v, want ErrClosed", err)
	}
	if _, err := m.Latest(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Latest after Close = %v, want ErrClosed", err)
	}
	if _, err := m.Manifest(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Manifest after Close = %v, want ErrClosed", err)
	}
	if _, err := m.ListGenerations(); !errors.Is(err, ErrClosed) {
		t.Fatalf("ListGenerations after Close = %v, want ErrClosed", err)
	}
	if err := m.Verify(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("Verify after Close = %v, want ErrClosed", err)
	}
	if _, err := m.CollectGarbage(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("CollectGarbage after Close = %v, want ErrClosed", err)
	}

	// Nil receiver safety.
	var nilMgr *Manager
	if err := nilMgr.Close(); err != nil {
		t.Fatalf("nil Manager.Close = %v", err)
	}
	if nilMgr.Dir() != "" || nilMgr.CurrentGen() != 0 || nilMgr.ActivePins(1) != 0 || !nilMgr.Stats().Closed || nilMgr.Poisoned() != nil {
		t.Fatalf("unexpected nil Manager accessors")
	}
	var nilPin *PinnedGeneration
	if nilPin.Gen() != 0 || !nilPin.Released() || nilPin.Manifest() != nil {
		t.Fatalf("unexpected nil PinnedGeneration accessors")
	}
	if _, err := nilPin.OpenArtifact("base.bin"); !errors.Is(err, ErrPinReleased) {
		t.Fatalf("nilPin.OpenArtifact = %v, want ErrPinReleased", err)
	}
	nilPin.Release()
}

func TestPublishAndReopenFullSchema(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	fixedTime := time.Unix(1734172800, 0).UTC()
	m := mustOpen(t, dir, WithClock(func() time.Time { return fixedTime }))
	defer func() { _ = m.Close() }()

	var syncOrder []string
	m.hooks = &testHooks{
		onDirSync: func(label string) error {
			syncOrder = append(syncOrder, label)
			return nil
		},
	}

	base := stageBase(t, dir, "base-001", "base-001.seg", []byte("base segment payload bytes"))
	dA1 := stageDelta(t, dir, "d-a-1", "deltas/sub/src-a-001.delta", "source-a", 0, 0, []byte("delta a0"))
	dB1 := stageDelta(t, dir, "d-b-1", "deltas/src-b-001.delta", "source-b", 1, 10, []byte("delta b1..10"))
	dA2 := stageDelta(t, dir, "d-a-2", "deltas/sub/src-a-002.delta", "source-a", 1, 5, []byte("delta a1..5"))
	dB2 := stageDelta(t, dir, "d-b-2", "deltas/src-b-002.delta", "source-b", 11, 11, []byte("")) // 0-byte artifact
	sc1 := stageSidecar(t, dir, "records", "sidecars/records.vrec", "VREC0001:v1", []byte("fixed records"))
	sc2 := stageSidecar(t, dir, "lexicon", "lexicon.bin", "LEX:v2", []byte("lexicon bytes"))
	shadow := stageBase(t, dir, "shadow-001", "shadow-001.roar", []byte{0x01, 0x02, 0x03, 0x04})

	input := GenerationManifest{
		Gen:      1,
		Base:     base,
		Deltas:   []DeltaRef{dA1, dB1, dA2, dB2},
		Sidecars: []SidecarRef{sc1, sc2},
		ShadowBitmap: &ArtifactRef{
			ID:        shadow.ID,
			Path:      shadow.Path,
			SHA256:    shadow.SHA256,
			SizeBytes: shadow.SizeBytes,
		},
		LexStats: LexStats{
			DocCount:    4200,
			TotalTokens: 1260000,
			AvgDocLen:   300.0,
			VocabSize:   48120,
		},
		Freshness: map[string]int64{
			"source-a": 1734172700,
			"source-b": 1734172750,
		},
	}

	pub, err := m.Publish(input)
	if err != nil {
		t.Fatalf("Publish(1): %v", err)
	}
	// Verify P0-2 durability ordering: parent subdirs (deepest first) -> artifacts-root -> MANIFEST-1.json -> CURRENT.
	wantSyncOrder := []string{
		"subdir:deltas/sub",
		"subdir:deltas",
		"subdir:sidecars",
		"artifacts-root",
		"rename:MANIFEST-1.json",
		"rename:CURRENT",
	}
	if !slices.Equal(syncOrder, wantSyncOrder) {
		t.Fatalf("durability sync order = %v, want %v", syncOrder, wantSyncOrder)
	}

	// Publishing Gen 2 reusing the exact same already-durable artifacts must skip artifact subdir fsync.
	syncOrder = nil
	if _, err := m.Publish(GenerationManifest{
		Gen:      2,
		Base:     base,
		Sidecars: []SidecarRef{sc1},
	}); err != nil {
		t.Fatalf("Publish(2) reusing durable refs: %v", err)
	}
	if !slices.Equal(syncOrder, []string{"rename:MANIFEST-2.json", "rename:CURRENT"}) {
		t.Fatalf("reused-artifact sync order = %v, want manifest+CURRENT only", syncOrder)
	}

	if pub.SchemaVersion != SchemaVersion {
		t.Fatalf("SchemaVersion = %d, want %d", pub.SchemaVersion, SchemaVersion)
	}
	if pub.PublishedAtUnix != fixedTime.Unix() {
		t.Fatalf("PublishedAtUnix = %d, want %d", pub.PublishedAtUnix, fixedTime.Unix())
	}
	if err := ValidateSHA256(pub.ManifestSHA256); err != nil {
		t.Fatalf("ManifestSHA256 invalid: %v", err)
	}
	if pub.ShadowBitmapSHA256() != shadow.SHA256 {
		t.Fatalf("ShadowBitmapSHA256 = %q, want %q", pub.ShadowBitmapSHA256(), shadow.SHA256)
	}

	// Mutating returned copy must not affect Manager's internal state.
	pubCopy := pub.Clone()
	pub.Deltas[0].ID = "mutated"
	pub.Freshness["source-a"] = 0
	pub.ShadowBitmap.ID = "mutated"

	got1, err := m.Manifest(1)
	if err != nil {
		t.Fatalf("Manifest(1): %v", err)
	}
	if !reflect.DeepEqual(got1, pubCopy) {
		t.Fatalf("Manifest(1) mutated by caller:\ngot:  %+v\nwant: %+v", got1, pubCopy)
	}

	// Verify CURRENT file content on disk.
	curBytes, err := os.ReadFile(filepath.Join(dir, CurrentFilename))
	if err != nil {
		t.Fatalf("read CURRENT: %v", err)
	}
	if string(curBytes) != "2\n" {
		t.Fatalf("CURRENT = %q, want %q", string(curBytes), "2\n")
	}

	// Verify pin helpers & OpenArtifact on Gen 1.
	pin, err := m.Pin(1)
	if err != nil {
		t.Fatalf("Pin(1): %v", err)
	}
	if pin.Gen() != 1 || m.ActivePins(1) != 1 {
		t.Fatalf("pin gen=%d active=%d, want 1/1", pin.Gen(), m.ActivePins(1))
	}
	scGot, ok := pin.Sidecar("records")
	if !ok || scGot != sc1 {
		t.Fatalf("pin.Sidecar(records) = (%+v, %v), want %+v", scGot, ok, sc1)
	}
	srcADeltas := pin.DeltasForSource("source-a")
	if len(srcADeltas) != 2 || srcADeltas[0].ID != "d-a-1" || srcADeltas[1].ID != "d-a-2" {
		t.Fatalf("DeltasForSource(source-a) = %+v", srcADeltas)
	}
	f, err := pin.OpenArtifact("deltas/sub/src-a-002.delta")
	if err != nil {
		t.Fatalf("OpenArtifact: %v", err)
	}
	gotBytes, err := io.ReadAll(f)
	_ = f.Close()
	if err != nil || string(gotBytes) != "delta a1..5" {
		t.Fatalf("OpenArtifact content = (%q, %v)", string(gotBytes), err)
	}
	stageFile(t, dir, "unreferenced.bin", []byte("not pinned"))
	if _, err := pin.OpenArtifact("unreferenced.bin"); !errors.Is(err, ErrMissingArtifact) {
		t.Fatalf("OpenArtifact unreferenced = %v, want ErrMissingArtifact", err)
	}
	pin.Release()
	if !pin.Released() || pin.Manifest() != nil {
		t.Fatalf("expected released pin to report Released()==true and nil Manifest()")
	}
	if _, err := pin.OpenArtifact("base-001.seg"); !errors.Is(err, ErrPinReleased) {
		t.Fatalf("OpenArtifact after Release = %v, want ErrPinReleased", err)
	}

	if err := m.Verify(1); err != nil {
		t.Fatalf("Verify(1): %v", err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen and verify exact persistence round-trip.
	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	if m2.CurrentGen() != 2 {
		t.Fatalf("reopened CurrentGen = %d, want 2", m2.CurrentGen())
	}
	reloaded1, err := m2.Manifest(1)
	if err != nil {
		t.Fatalf("reopened Manifest(1): %v", err)
	}
	if !reflect.DeepEqual(reloaded1, pubCopy) {
		t.Fatalf("reopened manifest mismatch:\ngot:  %+v\nwant: %+v", reloaded1, pubCopy)
	}
}

func TestPublishStrictMonotonicityAndFailureAtomicity(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	base1 := stageBase(t, dir, "base-1", "base-1.bin", []byte("gen1 base"))

	if _, err := m.Publish(GenerationManifest{Gen: 0, Base: base1}); !errors.Is(err, ErrInvalidManifest) {
		t.Fatalf("Publish(0) = %v, want ErrInvalidManifest", err)
	}
	if _, err := m.Publish(GenerationManifest{Gen: 2, Base: base1}); !errors.Is(err, ErrNonMonotonicGen) {
		t.Fatalf("Publish(2) on empty = %v, want ErrNonMonotonicGen", err)
	}

	badSHA := strings.Repeat("a", 64)
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: base1, ManifestSHA256: badSHA}); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("Publish wrong ManifestSHA256 = %v, want ErrChecksumMismatch", err)
	}

	missingRef := base1
	missingRef.Path = "does-not-exist.bin"
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: missingRef}); !errors.Is(err, ErrMissingArtifact) {
		t.Fatalf("Publish missing artifact = %v, want ErrMissingArtifact", err)
	}
	badSizeRef := base1
	badSizeRef.SizeBytes++
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: badSizeRef}); !errors.Is(err, ErrSizeMismatch) {
		t.Fatalf("Publish wrong size = %v, want ErrSizeMismatch", err)
	}
	badDigestRef := base1
	badDigestRef.SHA256 = strings.Repeat("0", 64)
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: badDigestRef}); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("Publish wrong sha = %v, want ErrChecksumMismatch", err)
	}

	if _, err := os.Stat(filepath.Join(dir, ManifestFilename(1))); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("MANIFEST-1.json should not exist after failed publishes: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, CurrentFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("CURRENT should not exist after failed publishes: %v", err)
	}

	m1 := GenerationManifest{
		SchemaVersion:   SchemaVersion,
		Gen:             1,
		PublishedAtUnix: 1700000001,
		Base:            base1,
	}
	preSHA, err := m1.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("ComputeManifestSHA256: %v", err)
	}
	m1.ManifestSHA256 = preSHA
	if _, err := m.Publish(m1); err != nil {
		t.Fatalf("Publish(1): %v", err)
	}

	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: base1}); !errors.Is(err, ErrNonMonotonicGen) {
		t.Fatalf("Publish(1) duplicate = %v, want ErrNonMonotonicGen", err)
	}
	if _, err := m.Publish(GenerationManifest{Gen: 3, Base: base1}); !errors.Is(err, ErrNonMonotonicGen) {
		t.Fatalf("Publish(3) skip = %v, want ErrNonMonotonicGen", err)
	}
	if _, err := m.Publish(GenerationManifest{Gen: 2, Base: base1}); err != nil {
		t.Fatalf("Publish(2): %v", err)
	}
}
