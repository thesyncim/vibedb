package manifest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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

func TestCanonicalManifestGoldenSHA256(t *testing.T) {
	t.Parallel()

	m := GenerationManifest{
		SchemaVersion:   SchemaVersion,
		Gen:             7,
		PublishedAtUnix: 1734172800,
		Base: ArtifactRef{
			ID:        "base-007",
			Path:      "base-007.seg",
			SHA256:    "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
			SizeBytes: 5,
		},
		Deltas: []DeltaRef{
			{
				ID:        "d-a-1",
				Path:      "deltas/a-1.bin",
				SHA256:    "486ea46224d1bb4fb680f34f7c9ad96a8f24ec88be73ea8e5a6c65260e9cb8a7",
				SizeBytes: 5,
				SourceTag: "feed-a",
				SeqFrom:   1,
				SeqTo:     10,
			},
		},
		Sidecars: []SidecarRef{
			{
				Name:      "records",
				Path:      "sidecars/records.vrec",
				SHA256:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
				SizeBytes: 0,
				SchemaTag: "VREC0001:v1",
			},
		},
		ShadowBitmap: &ArtifactRef{
			ID:        "shadow-007",
			Path:      "shadow-007.roar",
			SHA256:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
			SizeBytes: 0,
		},
		LexStats: LexStats{
			DocCount:    1000,
			TotalTokens: 250000,
			AvgDocLen:   250.0,
			VocabSize:   12345,
		},
		Freshness: map[string]int64{
			"feed-b": 1734172750,
			"feed-a": 1734172700,
		},
	}

	got, err := m.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("ComputeManifestSHA256: %v", err)
	}
	// Frozen golden SHA-256 over the canonical manifest body bytes
	// (sorted freshness keys, deterministic field order, no ManifestSHA256).
	const wantGoldenSHA256 = "05ebec5e52e9936f90c4d488c574a6d0857abc4ca13bfec45285f6ce2b4e4305"
	if got != wantGoldenSHA256 {
		t.Fatalf("golden canonical SHA-256 drift:\ngot:  %s\nwant: %s", got, wantGoldenSHA256)
	}
	m.ManifestSHA256 = got
	raw, err := m.MarshalCanonical()
	if err != nil {
		t.Fatalf("MarshalCanonical: %v", err)
	}
	parsed, err := ParseManifestJSON(raw)
	if err != nil {
		t.Fatalf("ParseManifestJSON: %v", err)
	}
	if !manifestsEqual(parsed, &m) {
		t.Fatalf("round-trip mismatch:\ngot:  %+v\nwant: %+v", parsed, &m)
	}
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

func TestSchemaValidationDeltaOrderingAndUTF8(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	base := stageBase(t, dir, "base", "base.bin", []byte("base"))
	d1 := stageDelta(t, dir, "d1", "d1.bin", "feed-1", 1, 10, []byte("d1"))
	d2 := stageDelta(t, dir, "d2", "d2.bin", "feed-1", 10, 20, []byte("d2"))
	d3 := stageDelta(t, dir, "d3", "d3.bin", "feed-1", 11, 20, []byte("d3"))
	sc := stageSidecar(t, dir, "meta", "meta.vrec", "VREC0001", []byte("meta"))

	cases := []struct {
		name     string
		manifest GenerationManifest
		wantErr  error
	}{
		{
			name:     "unsupported schema version 2",
			manifest: GenerationManifest{SchemaVersion: 2, Gen: 1, Base: base},
			wantErr:  ErrUnsupportedVersion,
		},
		{
			name:     "negative published_at_unix",
			manifest: GenerationManifest{Gen: 1, PublishedAtUnix: -5, Base: base},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "overlapping deltas same source",
			manifest: GenerationManifest{Gen: 1, Base: base, Deltas: []DeltaRef{d1, d2}},
			wantErr:  ErrInvalidDeltaOrder,
		},
		{
			name:     "out-of-order deltas same source",
			manifest: GenerationManifest{Gen: 1, Base: base, Deltas: []DeltaRef{d3, d1}},
			wantErr:  ErrInvalidDeltaOrder,
		},
		{
			name: "inverted delta range SeqFrom > SeqTo",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Deltas: []DeltaRef{{
					ID: "inv", Path: "d1.bin", SHA256: d1.SHA256, SizeBytes: d1.SizeBytes,
					SourceTag: "feed-1", SeqFrom: 12, SeqTo: 10,
				}},
			},
			wantErr: ErrInvalidDeltaOrder,
		},
		{
			name: "duplicate delta id",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Deltas: []DeltaRef{
					d1,
					{
						ID: d1.ID, Path: d3.Path, SHA256: d3.SHA256, SizeBytes: d3.SizeBytes,
						SourceTag: "feed-2", SeqFrom: 1, SeqTo: 5,
					},
				},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "duplicate sidecar name",
			manifest: GenerationManifest{
				Gen:      1,
				Base:     base,
				Sidecars: []SidecarRef{sc, sc},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 sidecar names collapse guard",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{
					{Name: "\xff", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes},
					{Name: "\xfe", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes},
				},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 freshness keys collapse guard",
			manifest: GenerationManifest{
				Gen:       1,
				Base:      base,
				Freshness: map[string]int64{"\xff": 1, "\xfe": 2},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 base id",
			manifest: GenerationManifest{
				Gen:  1,
				Base: ArtifactRef{ID: "bad\xffid", Path: base.Path, SHA256: base.SHA256, SizeBytes: base.SizeBytes},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "invalid UTF-8 schema_tag",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "meta", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes,
					SchemaTag: "v1\xff",
				}},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "sidecar control char in schema_tag",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "bad", Path: sc.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes,
					SchemaTag: "v1\x00bad",
				}},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name: "uppercase hex sha256",
			manifest: GenerationManifest{
				Gen: 1,
				Base: ArtifactRef{
					ID: "base", Path: base.Path, SHA256: strings.ToUpper(base.SHA256), SizeBytes: base.SizeBytes,
				},
			},
			wantErr: ErrInvalidManifest,
		},
		{
			name:     "negative size_bytes",
			manifest: GenerationManifest{Gen: 1, Base: ArtifactRef{ID: "base", Path: base.Path, SHA256: base.SHA256, SizeBytes: -1}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "lexstats NaN avg_doc_len",
			manifest: GenerationManifest{Gen: 1, Base: base, LexStats: LexStats{AvgDocLen: math.NaN()}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "lexstats +Inf avg_doc_len",
			manifest: GenerationManifest{Gen: 1, Base: base, LexStats: LexStats{AvgDocLen: math.Inf(1)}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "lexstats negative avg_doc_len",
			manifest: GenerationManifest{Gen: 1, Base: base, LexStats: LexStats{AvgDocLen: -0.5}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "freshness empty source key",
			manifest: GenerationManifest{Gen: 1, Base: base, Freshness: map[string]int64{"": 100}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name:     "freshness negative timestamp",
			manifest: GenerationManifest{Gen: 1, Base: base, Freshness: map[string]int64{"feed-1": -1}},
			wantErr:  ErrInvalidManifest,
		},
		{
			name: "intra-manifest conflicting refs for same path",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "conflict", Path: base.Path, SHA256: sc.SHA256, SizeBytes: sc.SizeBytes,
				}},
			},
			wantErr: ErrImmutableArtifactConflict,
		},
		{
			name: "intra-manifest case-folding path collision",
			manifest: GenerationManifest{
				Gen:  1,
				Base: base,
				Sidecars: []SidecarRef{{
					Name: "casefold", Path: "BASE.bin", SHA256: base.SHA256, SizeBytes: base.SizeBytes,
				}},
			},
			wantErr: ErrInvalidManifest,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := m.Publish(tc.manifest); !errors.Is(err, tc.wantErr) {
				t.Fatalf("Publish(%s) = %v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	// Negative zero AvgDocLen must canonicalize identically to +0.0.
	negZero := GenerationManifest{
		SchemaVersion:   SchemaVersion,
		Gen:             1,
		PublishedAtUnix: 100,
		Base:            base,
		LexStats:        LexStats{AvgDocLen: math.Copysign(0, -1)},
	}
	posZero := negZero
	posZero.LexStats.AvgDocLen = 0
	s1, err := negZero.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("negZero hash: %v", err)
	}
	s2, err := posZero.ComputeManifestSHA256()
	if err != nil {
		t.Fatalf("posZero hash: %v", err)
	}
	if s1 != s2 {
		t.Fatalf("negative zero hash %s != positive zero hash %s", s1, s2)
	}

	for _, bad := range []string{
		"MANIFEST-0.json", "MANIFEST-01.json", "MANIFEST-+1.json",
		"MANIFEST-abc.json", "MANIFEST-.json", "manifest-1.json", "MANIFEST-1.json.bak",
	} {
		if g, ok := ParseManifestFilename(bad); ok {
			t.Fatalf("ParseManifestFilename(%q) = (%d, true), want false", bad, g)
		}
	}
	if g, ok := ParseManifestFilename("MANIFEST-42.json"); !ok || g != 42 {
		t.Fatalf("ParseManifestFilename(MANIFEST-42.json) = (%d, %v), want (42, true)", g, ok)
	}
}

func TestImmutabilityAcrossGenerationsAndCaseFoldSafety(t *testing.T) {
	t.Parallel()

	t.Run("overwriting live artifact path rejected on Publish", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		b1 := stageBase(t, dir, "b1", "base.bin", []byte("version one payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatalf("Publish(1): %v", err)
		}
		// Overwrite base.bin with different content (same length!) and attempt Publish(2).
		b2 := stageBase(t, dir, "b2", "base.bin", []byte("version two payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, ErrImmutableArtifactConflict) {
			t.Fatalf("Publish(2) mutated live path = %v, want ErrImmutableArtifactConflict", err)
		}
	})

	t.Run("case-folding path collision across live generations rejected on Publish", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		b1 := stageBase(t, dir, "b1", "Seg.bin", []byte("segment payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatalf("Publish(1): %v", err)
		}
		// Stage lowercase seg.bin (on case-sensitive FS this creates a second file; on APFS it's the same file).
		b2 := stageBase(t, dir, "b2", "seg.bin", []byte("segment payload"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, ErrInvalidManifest) {
			t.Fatalf("Publish(2) case-folding collision = %v, want ErrInvalidManifest", err)
		}
	})

	t.Run("GC os.SameFile protects aliased live artifact (case-insensitive or hardlink)", func(t *testing.T) {
		dir := t.TempDir()
		// Create a directory with Gen 1 referencing Seg.bin and Gen 2 referencing seg-live.bin
		// aliased to the SAME underlying inode (hardlink works identically on Linux, macOS, and Windows!).
		sha, sz := stageFile(t, dir, "seg-live.bin", []byte("shared inode bytes"))
		if err := os.Link(filepath.Join(dir, "seg-live.bin"), filepath.Join(dir, "Seg.bin")); err != nil {
			t.Fatalf("os.Link: %v", err)
		}

		writeRawManifest := func(gen uint64, path string) {
			gm := GenerationManifest{
				SchemaVersion:   SchemaVersion,
				Gen:             gen,
				PublishedAtUnix: 1700000000 + int64(gen),
				Base:            ArtifactRef{ID: fmt.Sprintf("b%d", gen), Path: path, SHA256: sha, SizeBytes: sz},
			}
			digest, err := gm.ComputeManifestSHA256()
			if err != nil {
				t.Fatal(err)
			}
			gm.ManifestSHA256 = digest
			raw, err := gm.MarshalCanonical()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, ManifestFilename(gen)), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeRawManifest(1, "Seg.bin")
		writeRawManifest(2, "seg-live.bin")
		if err := os.WriteFile(filepath.Join(dir, CurrentFilename), []byte("2\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		rep, err := m.CollectGarbage(1)
		if err != nil {
			t.Fatalf("CollectGarbage(1): %v", err)
		}
		if !slices.Equal(rep.RemovedGenerations, []uint64{1}) {
			t.Fatalf("RemovedGenerations = %v, want [1]", rep.RemovedGenerations)
		}
		if len(rep.RemovedArtifacts) != 0 {
			t.Fatalf("GC unlinked aliased live file: RemovedArtifacts = %v", rep.RemovedArtifacts)
		}
		if err := m.Verify(2); err != nil {
			t.Fatalf("Verify(2) after GC: %v", err)
		}
	})

	t.Run("GC os.SameFile protects Seg.bin vs seg.bin on case-insensitive FS", func(t *testing.T) {
		dir := t.TempDir()
		sha, sz := stageFile(t, dir, "Seg.bin", []byte("case-insensitive payload"))
		// Detect whether temp dir filesystem is case-insensitive.
		infoUpper, err1 := os.Lstat(filepath.Join(dir, "Seg.bin"))
		infoLower, err2 := os.Lstat(filepath.Join(dir, "seg.bin"))
		if err1 != nil || err2 != nil || !os.SameFile(infoUpper, infoLower) {
			t.Skip("filesystem is case-sensitive; covered by hardlink os.SameFile test")
		}

		writeRawManifest := func(gen uint64, path string) {
			gm := GenerationManifest{
				SchemaVersion:   SchemaVersion,
				Gen:             gen,
				PublishedAtUnix: 1700000000 + int64(gen),
				Base:            ArtifactRef{ID: fmt.Sprintf("b%d", gen), Path: path, SHA256: sha, SizeBytes: sz},
			}
			digest, err := gm.ComputeManifestSHA256()
			if err != nil {
				t.Fatal(err)
			}
			gm.ManifestSHA256 = digest
			raw, err := gm.MarshalCanonical()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, ManifestFilename(gen)), raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeRawManifest(1, "Seg.bin")
		writeRawManifest(2, "seg.bin")
		if err := os.WriteFile(filepath.Join(dir, CurrentFilename), []byte("2\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		rep, err := m.CollectGarbage(1)
		if err != nil {
			t.Fatalf("CollectGarbage(1): %v", err)
		}
		if len(rep.RemovedArtifacts) != 0 {
			t.Fatalf("GC deleted case-folded live artifact: %v", rep.RemovedArtifacts)
		}
		if err := m.Verify(2); err != nil {
			t.Fatalf("Verify(2) after case-folded GC: %v", err)
		}
	})
}

func TestPathValidationSecurity(t *testing.T) {
	t.Parallel()

	badPaths := []string{
		"", ".", "..", "../escape.bin", "sub/../../escape.bin", "sub/../ok.bin",
		"./ok.bin", "a//b.bin", "a/", "/etc/passwd", `a\b.bin`, "C:foo.bin", `C:\foo.bin`,
		".hidden", ".tmp-123", "sub/.hidden", "CURRENT", "current",
		"MANIFEST-1.json", "manifest-99.json", ".manifest.lock", "partial.tmp",
		"CON", "nul.bin", "COM1.dat", "sub/LPT9",
		"bad\x00name.bin", "bad\nname.bin", "bad\xffutf8.bin", "trailing ", "trailing.",
	}
	for _, p := range badPaths {
		if err := ValidateRelativePath(p); !errors.Is(err, ErrUnsafePath) {
			t.Errorf("ValidateRelativePath(%q) = %v, want ErrUnsafePath", p, err)
		}
	}

	goodPaths := []string{
		"base-001.bin",
		"deltas/feed-a/seg-001.delta",
		"sidecars/records.vrec",
		"manifest_notes.dat",
	}
	for _, p := range goodPaths {
		if err := ValidateRelativePath(p); err != nil {
			t.Errorf("ValidateRelativePath(%q) unexpected err: %v", p, err)
		}
	}

	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "asdir"), 0o750); err != nil {
		t.Fatalf("mkdir asdir: %v", err)
	}
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()
	_, err := m.Publish(GenerationManifest{
		Gen: 1,
		Base: ArtifactRef{
			ID: "dir-artifact", Path: "asdir", SHA256: strings.Repeat("a", 64), SizeBytes: 0,
		},
	})
	if !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("Publish directory as artifact = %v, want ErrUnsafePath", err)
	}
}

func TestTamperAndCorruptionFailClosed(t *testing.T) {
	t.Parallel()

	newTwoGenDir := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("base one payload"))
		if _, err := m.Publish(GenerationManifest{
			Gen:      1,
			Base:     b1,
			LexStats: LexStats{DocCount: 10, TotalTokens: 100, AvgDocLen: 10, VocabSize: 50},
		}); err != nil {
			t.Fatalf("Publish(1): %v", err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("base two payload"))
		sc2 := stageSidecar(t, dir, "meta", "meta.vrec", "VREC0001", []byte("sidecar two"))
		if _, err := m.Publish(GenerationManifest{
			Gen:      2,
			Base:     b2,
			Sidecars: []SidecarRef{sc2},
			LexStats: LexStats{DocCount: 20, TotalTokens: 200, AvgDocLen: 10, VocabSize: 75},
		}); err != nil {
			t.Fatalf("Publish(2): %v", err)
		}
		if err := m.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		return dir
	}

	t.Run("tampered manifest body field fails checksum", func(t *testing.T) {
		dir := newTwoGenDir(t)
		p := filepath.Join(dir, ManifestFilename(2))
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		tampered := strings.Replace(string(raw), `"doc_count": 20`, `"doc_count": 21`, 1)
		if err := os.WriteFile(p, []byte(tampered), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("Open tampered field = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("tampered historical manifest fails closed", func(t *testing.T) {
		dir := newTwoGenDir(t)
		p := filepath.Join(dir, ManifestFilename(1))
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		tampered := strings.Replace(string(raw), `"doc_count": 10`, `"doc_count": 99`, 1)
		if err := os.WriteFile(p, []byte(tampered), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("Open tampered historical = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("duplicate and case-variant JSON keys rejected", func(t *testing.T) {
		dir := newTwoGenDir(t)
		raw, err := os.ReadFile(filepath.Join(dir, ManifestFilename(2)))
		if err != nil {
			t.Fatal(err)
		}
		// Case-variant top-level key ("GEN" instead of "gen").
		caseVar := strings.Replace(string(raw), `"gen":`, `"GEN":`, 1)
		if _, err := ParseManifestJSON([]byte(caseVar)); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("ParseManifestJSON case-variant key = %v, want ErrCorruptManifest", err)
		}
		// Duplicate top-level key ("gen": 2, "gen": 2).
		dupKey := strings.Replace(string(raw), `"gen": 2,`, `"gen": 2, "gen": 2,`, 1)
		if _, err := ParseManifestJSON([]byte(dupKey)); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("ParseManifestJSON duplicate key = %v, want ErrCorruptManifest", err)
		}
		// Duplicate nested freshness key.
		dupFresh := strings.Replace(string(raw), `"freshness": {}`, `"freshness": {"a": 1, "a": 2}`, 1)
		if _, err := ParseManifestJSON([]byte(dupFresh)); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("ParseManifestJSON duplicate freshness key = %v, want ErrCorruptManifest", err)
		}
		// Case-variant nested field ("Doc_Count").
		nestedCase := strings.Replace(string(raw), `"doc_count":`, `"Doc_Count":`, 1)
		if _, err := ParseManifestJSON([]byte(nestedCase)); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("ParseManifestJSON nested case-variant = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("unknown json field rejected", func(t *testing.T) {
		dir := newTwoGenDir(t)
		p := filepath.Join(dir, ManifestFilename(2))
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		var obj map[string]any
		if err := json.Unmarshal(raw, &obj); err != nil {
			t.Fatal(err)
		}
		obj["unexpected_field"] = true
		out, _ := json.Marshal(obj)
		if err := os.WriteFile(p, out, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open unknown field = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("trailing garbage after manifest json rejected", func(t *testing.T) {
		dir := newTwoGenDir(t)
		p := filepath.Join(dir, ManifestFilename(2))
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, append(raw, []byte("{}\n")...), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open trailing garbage = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("filename vs gen mismatch rejected", func(t *testing.T) {
		dir := newTwoGenDir(t)
		m1Bytes, err := os.ReadFile(filepath.Join(dir, ManifestFilename(1)))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ManifestFilename(2)), m1Bytes, 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open filename/gen mismatch = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("oversized manifest exceeds MaxManifestBytes", func(t *testing.T) {
		dir := newTwoGenDir(t)
		if _, err := Open(dir, WithMaxManifestBytes(32)); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open oversized manifest = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("strict CURRENT pointer rejects non-canonical forms", func(t *testing.T) {
		for _, bad := range []string{"", "2", "2\r", "2\r\n", "0\n", "02\n", "abc\n", "2 3\n", "-1\n"} {
			dir := newTwoGenDir(t)
			if err := os.WriteFile(filepath.Join(dir, CurrentFilename), []byte(bad), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
				t.Fatalf("Open CURRENT=%q got %v, want ErrCorruptManifest", bad, err)
			}
		}
	})

	t.Run("missing CURRENT with multiple manifests fails closed without deleting", func(t *testing.T) {
		dir := newTwoGenDir(t)
		if err := os.Remove(filepath.Join(dir, CurrentFilename)); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open missing CURRENT = %v, want ErrCorruptManifest", err)
		}
		// Neither manifest may be deleted on fail-closed refusal.
		for _, gen := range []uint64{1, 2} {
			if _, err := os.Stat(filepath.Join(dir, ManifestFilename(gen))); err != nil {
				t.Fatalf("MANIFEST-%d.json should remain intact after fail-closed Open: %v", gen, err)
			}
		}
	})

	t.Run("CURRENT pointing to missing manifest fails closed", func(t *testing.T) {
		dir := newTwoGenDir(t)
		if err := os.Remove(filepath.Join(dir, ManifestFilename(2))); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open missing target manifest = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("unexpected future manifest gen > current+1 fails closed", func(t *testing.T) {
		dir := newTwoGenDir(t)
		if err := os.WriteFile(filepath.Join(dir, ManifestFilename(4)), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open future manifest gen=4 = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("regular file passed as manifest dir fails closed", func(t *testing.T) {
		filePath := filepath.Join(t.TempDir(), "not-a-dir")
		if err := os.WriteFile(filePath, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(filePath); !errors.Is(err, ErrUnsafePath) {
			t.Fatalf("Open regular file = %v, want ErrUnsafePath", err)
		}
	})

	t.Run("malformed manifest filename fails closed while stray non-json backup ignored", func(t *testing.T) {
		dir := newTwoGenDir(t)
		// Stray .tmp-stray-dir and MANIFEST-1.json.bak must not brick Open.
		if err := os.Mkdir(filepath.Join(dir, ".tmp-stray-dir"), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "MANIFEST-1.json.bak"), []byte("backup"), 0o600); err != nil {
			t.Fatal(err)
		}
		m := mustOpen(t, dir)
		if m.CurrentGen() != 2 {
			t.Fatalf("CurrentGen with stray files = %d, want 2", m.CurrentGen())
		}
		_ = m.Close()

		// Malformed MANIFEST-02.json MUST fail closed.
		if err := os.WriteFile(filepath.Join(dir, "MANIFEST-02.json"), []byte("{}"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrCorruptManifest) {
			t.Fatalf("Open malformed filename = %v, want ErrCorruptManifest", err)
		}
	})

	t.Run("missing pinned artifact fails closed", func(t *testing.T) {
		dir := newTwoGenDir(t)
		if err := os.Remove(filepath.Join(dir, "meta.vrec")); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrMissingArtifact) {
			t.Fatalf("Open missing sidecar = %v, want ErrMissingArtifact", err)
		}
	})

	t.Run("tampered artifact same size fails checksum on Open and Verify", func(t *testing.T) {
		dir := newTwoGenDir(t)
		m := mustOpen(t, dir)
		if err := os.WriteFile(filepath.Join(dir, "b2.bin"), []byte("Base two payload"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := m.Verify(2); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("Verify tampered artifact = %v, want ErrChecksumMismatch", err)
		}
		_ = m.Close()
		if _, err := Open(dir); !errors.Is(err, ErrChecksumMismatch) {
			t.Fatalf("Open tampered artifact = %v, want ErrChecksumMismatch", err)
		}
	})

	t.Run("truncated artifact fails size mismatch", func(t *testing.T) {
		dir := newTwoGenDir(t)
		if err := os.WriteFile(filepath.Join(dir, "b2.bin"), []byte("short"), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Open(dir); !errors.Is(err, ErrSizeMismatch) {
			t.Fatalf("Open truncated artifact = %v, want ErrSizeMismatch", err)
		}
	})
}

func TestCrashRecoveryOnOpen(t *testing.T) {
	t.Parallel()

	t.Run("P0-1 crash during first Publish(1) before CURRENT rename recovers cleanly", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("first gen payload"))
		var orphanCurrentTmp string
		m.hooks = &testHooks{
			beforeCurrentRename: func(gen uint64, tmpName string) error {
				orphanCurrentTmp = tmpName
				return errSimulatedCrash
			},
		}
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		// MANIFEST-1.json and .tmp-CURRENT-* exist on disk with NO CURRENT file.
		if _, err := os.Stat(filepath.Join(dir, ManifestFilename(1))); err != nil {
			t.Fatalf("expected uncommitted MANIFEST-1.json on disk: %v", err)
		}
		if _, err := os.Stat(filepath.Join(dir, orphanCurrentTmp)); err != nil {
			t.Fatalf("expected orphan %q on disk: %v", orphanCurrentTmp, err)
		}
		if _, err := os.Stat(filepath.Join(dir, CurrentFilename)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("CURRENT should not exist yet: %v", err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen must sweep orphan .tmp-CURRENT-* AND uncommitted MANIFEST-1.json,
		// returning a clean empty manager ready for Publish(1).
		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if m2.CurrentGen() != 0 {
			t.Fatalf("recovered CurrentGen = %d, want 0", m2.CurrentGen())
		}
		if st := m2.Stats(); st.RecoveredTempFiles != 1 || st.RecoveredUncommittedManifests != 1 {
			t.Fatalf("unexpected recovery stats: %+v", st)
		}
		if _, err := os.Stat(filepath.Join(dir, ManifestFilename(1))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("uncommitted MANIFEST-1.json should be cleaned on recovery: %v", err)
		}
		if _, err := m2.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatalf("Publish(1) after P0-1 recovery: %v", err)
		}
		if m2.CurrentGen() != 1 {
			t.Fatalf("CurrentGen after retry = %d, want 1", m2.CurrentGen())
		}
	})

	t.Run("orphan temp files cleaned on Open", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2"))
		var orphanName string
		m.hooks = &testHooks{
			beforeManifestRename: func(gen uint64, tmpName string) error {
				orphanName = tmpName
				return errSimulatedCrash
			},
		}
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		if orphanName == "" {
			t.Fatalf("expected temp filename to be recorded")
		}
		_ = m.Close()

		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if m2.CurrentGen() != 1 {
			t.Fatalf("recovered CurrentGen = %d, want 1", m2.CurrentGen())
		}
		if st := m2.Stats(); st.RecoveredTempFiles != 1 || st.RecoveredUncommittedManifests != 0 {
			t.Fatalf("unexpected recovery stats: %+v", st)
		}
		if _, err := os.Stat(filepath.Join(dir, orphanName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("orphan temp %q should have been cleaned: %v", orphanName, err)
		}
		if _, err := m2.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatalf("Publish(2) after recovery: %v", err)
		}
	})

	t.Run("crash after MANIFEST-(G+1).json before CURRENT rename recovers cleanly", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2"))
		m.hooks = &testHooks{
			beforeCurrentRename: func(gen uint64, tmpName string) error {
				return errSimulatedCrash
			},
		}
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		_ = m.Close()

		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if m2.CurrentGen() != 1 {
			t.Fatalf("recovered CurrentGen = %d, want 1", m2.CurrentGen())
		}
		if st := m2.Stats(); st.RecoveredTempFiles != 1 || st.RecoveredUncommittedManifests != 1 {
			t.Fatalf("unexpected recovery stats: %+v", st)
		}
		if _, err := m2.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatalf("Publish(2) after recovery: %v", err)
		}
	})

	t.Run("crash before first MANIFEST-1.json rename recovers empty cleanly", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		m.hooks = &testHooks{
			beforeManifestRename: func(gen uint64, tmpName string) error {
				return errSimulatedCrash
			},
		}
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); !errors.Is(err, errSimulatedCrash) {
			t.Fatalf("expected simulated crash, got %v", err)
		}
		_ = m.Close()

		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if m2.CurrentGen() != 0 {
			t.Fatalf("CurrentGen = %d, want 0", m2.CurrentGen())
		}
		if st := m2.Stats(); st.RecoveredTempFiles != 1 {
			t.Fatalf("RecoveredTempFiles = %d, want 1", st.RecoveredTempFiles)
		}
		if _, err := m2.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatalf("Publish(1) after empty recovery: %v", err)
		}
	})

	t.Run("non-crash error before CURRENT rename unwinds MANIFEST-(G+1).json immediately", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2"))
		injected := errors.New("injected io error")
		m.hooks = &testHooks{
			beforeCurrentRename: func(gen uint64, tmpName string) error {
				return injected
			},
		}
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, injected) {
			t.Fatalf("got %v, want injected error", err)
		}
		if _, err := os.Stat(filepath.Join(dir, ManifestFilename(2))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected uncommitted MANIFEST-2.json unwound immediately: %v", err)
		}
		m.hooks = nil
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatalf("retry Publish(2): %v", err)
		}
	})
}

func TestFsyncFailurePoisoningAndGCFailStop(t *testing.T) {
	t.Parallel()

	t.Run("dir fsync failure after MANIFEST rename poisons manager until reopen", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2"))
		fsyncErr := errors.New("injected manifest dir fsync failure")
		m.hooks = &testHooks{
			onDirSync: func(label string) error {
				if label == "rename:MANIFEST-2.json" {
					return fsyncErr
				}
				return nil
			},
		}
		_, err := m.Publish(GenerationManifest{Gen: 2, Base: b2})
		if !errors.Is(err, ErrManagerPoisoned) || !errors.Is(err, fsyncErr) {
			t.Fatalf("Publish(2) manifest dir fsync fail = %v, want ErrManagerPoisoned + fsyncErr", err)
		}
		if !m.Stats().Poisoned || !errors.Is(m.Poisoned(), ErrManagerPoisoned) {
			t.Fatalf("expected manager to be poisoned")
		}
		// Subsequent mutations MUST fail closed with ErrManagerPoisoned.
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); !errors.Is(err, ErrManagerPoisoned) {
			t.Fatalf("Publish on poisoned manager = %v, want ErrManagerPoisoned", err)
		}
		if _, err := m.CollectGarbage(1); !errors.Is(err, ErrManagerPoisoned) {
			t.Fatalf("CollectGarbage on poisoned manager = %v, want ErrManagerPoisoned", err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		// Reopen recovers to Gen 1 and cleans uncommitted MANIFEST-2.json.
		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if m2.CurrentGen() != 1 || m2.Stats().RecoveredUncommittedManifests != 1 {
			t.Fatalf("post-poison recovery state: current=%d stats=%+v", m2.CurrentGen(), m2.Stats())
		}
		if _, err := m2.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatalf("Publish(2) after reopen recovery: %v", err)
		}
	})

	t.Run("dir fsync failure after CURRENT rename poisons manager without installing gen", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2"))
		fsyncErr := errors.New("injected CURRENT dir fsync failure")
		m.hooks = &testHooks{
			onDirSync: func(label string) error {
				if label == "rename:CURRENT" {
					return fsyncErr
				}
				return nil
			},
		}
		_, err := m.Publish(GenerationManifest{Gen: 2, Base: b2})
		if !errors.Is(err, ErrManagerPoisoned) || !errors.Is(err, fsyncErr) {
			t.Fatalf("Publish(2) CURRENT dir fsync fail = %v, want ErrManagerPoisoned", err)
		}
		// Gen 2 must NOT be installed in memory, and GC must be blocked so Gen 1 is safe.
		if m.CurrentGen() != 1 {
			t.Fatalf("CurrentGen after poisoned CURRENT fsync = %d, want 1", m.CurrentGen())
		}
		if _, err := m.CollectGarbage(1); !errors.Is(err, ErrManagerPoisoned) {
			t.Fatalf("CollectGarbage on poisoned manager = %v, want ErrManagerPoisoned", err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		// On reopen, CURRENT on disk already points to 2 and both artifacts are durable!
		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if m2.CurrentGen() != 2 {
			t.Fatalf("reopened CurrentGen = %d, want 2", m2.CurrentGen())
		}
	})

	t.Run("GC Phase 1 dir fsync failure aborts Phase 2 and poisons manager", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1 unique"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2 unique"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatal(err)
		}

		fsyncErr := errors.New("injected gc manifest dir fsync failure")
		m.hooks = &testHooks{
			onDirSync: func(label string) error {
				if label == "gc-manifests" {
					return fsyncErr
				}
				return nil
			},
		}
		rep, err := m.CollectGarbage(1)
		if !errors.Is(err, ErrManagerPoisoned) || !errors.Is(err, fsyncErr) {
			t.Fatalf("CollectGarbage Phase 1 fsync fail = %v, want ErrManagerPoisoned", err)
		}
		if len(rep.RemovedArtifacts) != 0 {
			t.Fatalf("GC Phase 2 ran despite Phase 1 fsync failure! RemovedArtifacts=%v", rep.RemovedArtifacts)
		}
		// b1.bin MUST STILL EXIST on disk because Phase 2 was aborted!
		if _, err := os.Stat(filepath.Join(dir, "b1.bin")); err != nil {
			t.Fatalf("b1.bin was deleted despite GC Phase 1 fsync failure: %v", err)
		}
		if err := m.Close(); err != nil {
			t.Fatal(err)
		}

		m2 := mustOpen(t, dir)
		defer func() { _ = m2.Close() }()
		if err := m2.Verify(2); err != nil {
			t.Fatalf("Verify(2) after reopen: %v", err)
		}
	})

	t.Run("GC Phase 1 manifest remove failure restores slot and preserves its artifacts", func(t *testing.T) {
		dir := t.TempDir()
		m := mustOpen(t, dir)
		defer func() { _ = m.Close() }()

		b1 := stageBase(t, dir, "b1", "b1.bin", []byte("gen1"))
		if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
			t.Fatal(err)
		}
		b2 := stageBase(t, dir, "b2", "b2.bin", []byte("gen2"))
		if _, err := m.Publish(GenerationManifest{Gen: 2, Base: b2}); err != nil {
			t.Fatal(err)
		}
		b3 := stageBase(t, dir, "b3", "b3.bin", []byte("gen3"))
		if _, err := m.Publish(GenerationManifest{Gen: 3, Base: b3}); err != nil {
			t.Fatal(err)
		}

		rmErr := errors.New("injected manifest unlink failure")
		m.hooks = &testHooks{
			beforeManifestRemove: func(gen uint64) error {
				if gen == 1 {
					return rmErr
				}
				return nil
			},
		}
		rep, err := m.CollectGarbage(1)
		if !errors.Is(err, rmErr) {
			t.Fatalf("CollectGarbage remove fail = %v, want rmErr", err)
		}
		// Gen 1 must be restored and b1.bin preserved; Gen 2 removed and b2.bin deleted.
		if !slices.Equal(rep.RemovedGenerations, []uint64{2}) {
			t.Fatalf("RemovedGenerations = %v, want [2]", rep.RemovedGenerations)
		}
		if !slices.Equal(rep.RetainedGenerations, []uint64{1, 3}) {
			t.Fatalf("RetainedGenerations = %v, want [1 3]", rep.RetainedGenerations)
		}
		if !slices.Equal(rep.RemovedArtifacts, []string{"b2.bin"}) {
			t.Fatalf("RemovedArtifacts = %v, want [b2.bin]", rep.RemovedArtifacts)
		}
		if err := m.Verify(1); err != nil {
			t.Fatalf("restored Gen 1 failed Verify: %v", err)
		}
		if err := m.Verify(3); err != nil {
			t.Fatalf("Gen 3 failed Verify: %v", err)
		}
	})
}

func TestExclusiveDirectoryLock(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m1 := mustOpen(t, dir)
	if _, err := Open(dir); !errors.Is(err, ErrDirectoryLocked) {
		t.Fatalf("second Open on locked dir = %v, want ErrDirectoryLocked", err)
	}
	if err := m1.Close(); err != nil {
		t.Fatalf("Close first manager: %v", err)
	}
	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	if m2.CurrentGen() != 0 {
		t.Fatalf("reopened CurrentGen = %d, want 0", m2.CurrentGen())
	}
}

func TestPinningIdempotentReleaseAndGCRetention(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	if _, err := m.CollectGarbage(-1); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("CollectGarbage(-1) = %v, want ErrInvalidConfig", err)
	}

	base1 := stageBase(t, dir, "base-1", "base-1.bin", []byte("base-one-data"))
	base3 := stageBase(t, dir, "base-3", "base-3.bin", []byte("base-three-compacted-data"))
	scShared := stageSidecar(t, dir, "shared", "sidecars/shared.vrec", "VREC0001", []byte("shared-sidecar-bytes"))
	scOld := stageSidecar(t, dir, "old", "sidecars/old.vrec", "VREC0001", []byte("old-sidecar-bytes"))

	d1 := stageDelta(t, dir, "d1", "deltas/d1.bin", "s1", 1, 10, []byte("delta-1"))
	d2 := stageDelta(t, dir, "d2", "deltas/d2.bin", "s1", 11, 20, []byte("delta-2-bytes"))
	d3 := stageDelta(t, dir, "d3", "deltas/d3.bin", "s1", 21, 30, []byte("delta-3-bytes"))
	d4 := stageDelta(t, dir, "d4", "deltas/d4.bin", "s1", 31, 40, []byte("delta-4"))
	d5 := stageDelta(t, dir, "d5", "deltas/d5.bin", "s1", 41, 50, []byte("delta-5"))

	sh1 := stageBase(t, dir, "sh1", "shadow-1.roar", []byte("sh1"))
	sh2 := stageBase(t, dir, "sh2", "shadow-2.roar", []byte("sh22"))
	sh3 := stageBase(t, dir, "sh3", "shadow-3.roar", []byte("sh333"))
	sh4 := stageBase(t, dir, "sh4", "shadow-4.roar", []byte("sh4444"))
	sh5 := stageBase(t, dir, "sh5", "shadow-5.roar", []byte("sh55555"))

	stageFile(t, dir, "staged-future.bin", []byte("do not delete staged file"))

	manifests := []GenerationManifest{
		{Gen: 1, Base: base1, Deltas: []DeltaRef{d1}, Sidecars: []SidecarRef{scShared, scOld}, ShadowBitmap: &sh1},
		{Gen: 2, Base: base1, Deltas: []DeltaRef{d2}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh2},
		{Gen: 3, Base: base3, Deltas: []DeltaRef{d3}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh3},
		{Gen: 4, Base: base3, Deltas: []DeltaRef{d4}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh4},
		{Gen: 5, Base: base3, Deltas: []DeltaRef{d5}, Sidecars: []SidecarRef{scShared}, ShadowBitmap: &sh5},
	}
	for _, gm := range manifests {
		if _, err := m.Publish(gm); err != nil {
			t.Fatalf("Publish(%d): %v", gm.Gen, err)
		}
	}

	pin1a, err := m.Pin(1)
	if err != nil {
		t.Fatalf("Pin(1) a: %v", err)
	}
	pin1b, err := m.Pin(1)
	if err != nil {
		t.Fatalf("Pin(1) b: %v", err)
	}
	if m.ActivePins(1) != 2 || m.Stats().TotalActivePins != 2 {
		t.Fatalf("ActivePins(1)=%d total=%d, want 2/2", m.ActivePins(1), m.Stats().TotalActivePins)
	}
	var relWG sync.WaitGroup
	for range 8 {
		relWG.Add(1)
		go func() {
			defer relWG.Done()
			pin1b.Release()
		}()
	}
	relWG.Wait()
	if m.ActivePins(1) != 1 || m.Stats().TotalActivePins != 1 {
		t.Fatalf("after idempotent multi-Release: ActivePins(1)=%d total=%d, want 1/1",
			m.ActivePins(1), m.Stats().TotalActivePins)
	}

	rep, err := m.CollectGarbage(2)
	if err != nil {
		t.Fatalf("CollectGarbage(2): %v", err)
	}
	if !slices.Equal(rep.RemovedGenerations, []uint64{2, 3}) {
		t.Fatalf("RemovedGenerations = %v, want [2 3]", rep.RemovedGenerations)
	}
	if !slices.Equal(rep.SkippedPinned, []uint64{1}) {
		t.Fatalf("SkippedPinned = %v, want [1]", rep.SkippedPinned)
	}
	if !slices.Equal(rep.RetainedGenerations, []uint64{1, 4, 5}) {
		t.Fatalf("RetainedGenerations = %v, want [1 4 5]", rep.RetainedGenerations)
	}
	wantRemoved := []string{"deltas/d2.bin", "deltas/d3.bin", "shadow-2.roar", "shadow-3.roar"}
	if !slices.Equal(rep.RemovedArtifacts, wantRemoved) {
		t.Fatalf("RemovedArtifacts = %v, want %v", rep.RemovedArtifacts, wantRemoved)
	}
	wantReclaimed := d2.SizeBytes + d3.SizeBytes + sh2.SizeBytes + sh3.SizeBytes
	if rep.ReclaimedBytes != wantReclaimed {
		t.Fatalf("ReclaimedBytes = %d, want %d", rep.ReclaimedBytes, wantReclaimed)
	}

	for _, mustExist := range []string{
		"base-1.bin", "deltas/d1.bin", "sidecars/shared.vrec", "sidecars/old.vrec",
		"shadow-1.roar", "base-3.bin", "deltas/d4.bin", "deltas/d5.bin",
		"staged-future.bin", ManifestFilename(1), ManifestFilename(4), ManifestFilename(5),
	} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(mustExist))); err != nil {
			t.Fatalf("expected %q to survive GC: %v", mustExist, err)
		}
	}
	for _, mustBeGone := range []string{
		ManifestFilename(2), ManifestFilename(3),
		"deltas/d2.bin", "deltas/d3.bin", "shadow-2.roar", "shadow-3.roar",
	} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(mustBeGone))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %q to be removed by GC, stat err = %v", mustBeGone, err)
		}
	}

	if _, err := m.Pin(2); !errors.Is(err, ErrGenerationNotFound) {
		t.Fatalf("Pin(2) after GC = %v, want ErrGenerationNotFound", err)
	}
	f, err := pin1a.OpenArtifact("base-1.bin")
	if err != nil {
		t.Fatalf("pin1a.OpenArtifact(base-1.bin): %v", err)
	}
	got, _ := io.ReadAll(f)
	_ = f.Close()
	if string(got) != "base-one-data" {
		t.Fatalf("pinned base-1 content = %q", string(got))
	}

	pin1a.Release()
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	gens, err := m2.ListGenerations()
	if err != nil || !slices.Equal(gens, []uint64{1, 4, 5}) {
		t.Fatalf("reopened sparse generations = (%v, %v), want [1 4 5]", gens, err)
	}

	rep2, err := m2.CollectGarbage(0)
	if err != nil {
		t.Fatalf("CollectGarbage(0): %v", err)
	}
	if !slices.Equal(rep2.RemovedGenerations, []uint64{1, 4}) {
		t.Fatalf("rep2 RemovedGenerations = %v, want [1 4]", rep2.RemovedGenerations)
	}
	if !slices.Equal(rep2.RetainedGenerations, []uint64{5}) {
		t.Fatalf("rep2 RetainedGenerations = %v, want [5]", rep2.RetainedGenerations)
	}
	wantRemoved2 := []string{"base-1.bin", "deltas/d1.bin", "deltas/d4.bin", "shadow-1.roar", "shadow-4.roar", "sidecars/old.vrec"}
	if !slices.Equal(rep2.RemovedArtifacts, wantRemoved2) {
		t.Fatalf("rep2 RemovedArtifacts = %v, want %v", rep2.RemovedArtifacts, wantRemoved2)
	}
	if err := m2.Verify(5); err != nil {
		t.Fatalf("Verify(5) after GC(0): %v", err)
	}
}

func TestCloseRefusesActivePinsUntilReleased(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	b1 := stageBase(t, dir, "b1", "b1.bin", []byte("pinned-data"))
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
		t.Fatal(err)
	}
	pin, err := m.PinLatest()
	if err != nil {
		t.Fatal(err)
	}

	// Close MUST refuse while active pins remain, preserving exclusive lock.
	if err := m.Close(); !errors.Is(err, ErrPinsActive) {
		t.Fatalf("Close with active pin = %v, want ErrPinsActive", err)
	}
	if _, err := Open(dir); !errors.Is(err, ErrDirectoryLocked) {
		t.Fatalf("Open while active pin prevents Close = %v, want ErrDirectoryLocked", err)
	}
	// Active pin remains completely usable.
	f, err := pin.OpenArtifact("b1.bin")
	if err != nil {
		t.Fatalf("OpenArtifact while pin active: %v", err)
	}
	_ = f.Close()

	// Once released, Close succeeds cleanly and repeat Release remains idempotent.
	pin.Release()
	if err := m.Close(); err != nil {
		t.Fatalf("Close after Release: %v", err)
	}
	pin.Release()
	if m.Stats().TotalActivePins != 0 {
		t.Fatalf("TotalActivePins = %d, want 0", m.Stats().TotalActivePins)
	}
}

func TestVerifyDoesNotStallConcurrentPinAndPublish(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	// Stage a 1 MiB artifact so Verify performs non-trivial SHA-256 work.
	big := make([]byte, 1<<20)
	for i := range big {
		big[i] = byte(i * 31)
	}
	b1 := stageBase(t, dir, "b1", "b1.bin", big)
	if _, err := m.Publish(GenerationManifest{Gen: 1, Base: b1}); err != nil {
		t.Fatal(err)
	}

	var (
		wg       sync.WaitGroup
		errCount atomic.Int64
		firstErr atomic.Value
	)
	recordErr := func(err error) {
		if errCount.Add(1) == 1 {
			firstErr.Store(err)
		}
	}

	// Continuous Verify(1) + concurrent PinLatest + concurrent Publish(2..6).
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 10 {
				if err := m.Verify(1); err != nil && !errors.Is(err, ErrGenerationNotFound) {
					recordErr(fmt.Errorf("Verify(1): %w", err))
					return
				}
			}
		}()
	}
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 50 {
				pin, err := m.PinLatest()
				if err != nil {
					recordErr(fmt.Errorf("PinLatest: %w", err))
					return
				}
				pin.Release()
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for gen := uint64(2); gen <= 6; gen++ {
			rel := fmt.Sprintf("deltas/d-%d.bin", gen)
			if _, _, err := stageFileErr(dir, rel, []byte(fmt.Sprintf("delta-%d", gen))); err != nil {
				recordErr(err)
				return
			}
			d, err := NewDeltaRef(dir, fmt.Sprintf("d-%d", gen), rel, "s1", gen, gen)
			if err != nil {
				recordErr(err)
				return
			}
			if _, err := m.Publish(GenerationManifest{Gen: gen, Base: b1, Deltas: []DeltaRef{d}}); err != nil {
				recordErr(err)
				return
			}
		}
	}()

	wg.Wait()
	if errCount.Load() > 0 {
		t.Fatalf("concurrent Verify/Pin/Publish error: %v", firstErr.Load())
	}
}

func TestHashFileHelper(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	wantSHA, wantSize := stageFile(t, dir, "sample.dat", []byte("hello hash helper"))
	gotSHA, gotSize, err := HashFile(filepath.Join(dir, "sample.dat"))
	if err != nil {
		t.Fatalf("HashFile: %v", err)
	}
	if gotSHA != wantSHA || gotSize != wantSize {
		t.Fatalf("HashFile = (%s, %d), want (%s, %d)", gotSHA, gotSize, wantSHA, wantSize)
	}
	if _, _, err := HashFile(""); !errors.Is(err, ErrUnsafePath) {
		t.Fatalf("HashFile empty = %v, want ErrUnsafePath", err)
	}
}

func TestConcurrentPublishPinGCStress(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	m := mustOpen(t, dir)
	defer func() { _ = m.Close() }()

	const totalGens = 24
	sharedSC := stageSidecar(t, dir, "shared", "sidecars/shared.vrec", "VREC0001", []byte("shared-stress-sidecar"))
	base1 := stageBase(t, dir, "base-1", "base-1.bin", []byte("initial-base-payload"))
	if _, err := m.Publish(GenerationManifest{
		Gen:      1,
		Base:     base1,
		Sidecars: []SidecarRef{sharedSC},
		LexStats: LexStats{DocCount: 1, TotalTokens: 10, AvgDocLen: 10, VocabSize: 5},
	}); err != nil {
		t.Fatalf("Publish(1): %v", err)
	}

	var (
		donePublishing atomic.Bool
		errCount       atomic.Int64
		firstErr       atomic.Value
		wg             sync.WaitGroup
	)
	recordErr := func(err error) {
		if errCount.Add(1) == 1 {
			firstErr.Store(err)
		}
	}

	// Publisher goroutine: never calls t.Fatalf; reports all errors via recordErr.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer donePublishing.Store(true)
		curBase := base1
		for gen := uint64(2); gen <= totalGens; gen++ {
			if gen%6 == 0 {
				bPath := fmt.Sprintf("base-%d.bin", gen)
				if _, _, err := stageFileErr(dir, bPath, []byte(fmt.Sprintf("compacted-base-gen-%d", gen))); err != nil {
					recordErr(err)
					return
				}
				var err error
				curBase, err = NewArtifactRef(dir, fmt.Sprintf("base-%d", gen), bPath)
				if err != nil {
					recordErr(err)
					return
				}
			}
			dPath := fmt.Sprintf("deltas/d-%d.bin", gen)
			if _, _, err := stageFileErr(dir, dPath, []byte(fmt.Sprintf("delta-payload-%d", gen))); err != nil {
				recordErr(err)
				return
			}
			d, err := NewDeltaRef(dir, fmt.Sprintf("d-%d", gen), dPath, "feed-a", gen, gen)
			if err != nil {
				recordErr(err)
				return
			}
			shPath := fmt.Sprintf("shadow-%d.roar", gen)
			if _, _, err := stageFileErr(dir, shPath, []byte(fmt.Sprintf("shadow-payload-%d", gen))); err != nil {
				recordErr(err)
				return
			}
			sh, err := NewArtifactRef(dir, fmt.Sprintf("sh-%d", gen), shPath)
			if err != nil {
				recordErr(err)
				return
			}

			if _, err := m.Publish(GenerationManifest{
				Gen:          gen,
				Base:         curBase,
				Deltas:       []DeltaRef{d},
				Sidecars:     []SidecarRef{sharedSC},
				ShadowBitmap: &sh,
				LexStats: LexStats{
					DocCount:    gen * 100,
					TotalTokens: gen * 1000,
					AvgDocLen:   10,
					VocabSize:   gen * 25,
				},
				Freshness: map[string]int64{"feed-a": int64(1700000000 + gen)},
			}); err != nil {
				recordErr(fmt.Errorf("Publish(%d): %w", gen, err))
				return
			}
		}
	}()

	for r := range 8 {
		wg.Add(1)
		go func(readerID int) {
			defer wg.Done()
			for i := 0; !donePublishing.Load() || i < 8; i++ {
				var (
					pin *PinnedGeneration
					err error
				)
				if (readerID+i)%3 == 0 {
					cur := m.CurrentGen()
					target := cur
					if cur > 2 {
						target = cur - uint64((readerID+i)%3)
					}
					pin, err = m.Pin(target)
					if errors.Is(err, ErrGenerationNotFound) {
						continue
					}
				} else {
					pin, err = m.PinLatest()
				}
				if err != nil {
					recordErr(fmt.Errorf("reader %d pin: %w", readerID, err))
					return
				}

				gm := pin.Manifest()
				if gm == nil {
					pin.Release()
					recordErr(errors.New("nil manifest on active pin"))
					return
				}
				for _, ref := range gm.allFileRefs() {
					f, openErr := pin.OpenArtifact(ref.path)
					if openErr != nil {
						pin.Release()
						recordErr(fmt.Errorf("gen %d OpenArtifact(%q) while pinned: %w", gm.Gen, ref.path, openErr))
						return
					}
					h := sha256.New()
					n, copyErr := io.Copy(h, f)
					_ = f.Close()
					if copyErr != nil || n != ref.sizeBytes || hex.EncodeToString(h.Sum(nil)) != ref.sha256 {
						pin.Release()
						recordErr(fmt.Errorf("gen %d pinned artifact %q corrupted (n=%d want=%d err=%v)",
							gm.Gen, ref.path, n, ref.sizeBytes, copyErr))
						return
					}
				}

				pin.Release()
				pin.Release()
			}
		}(r)
	}

	for g := range 2 {
		wg.Add(1)
		go func(gcID int) {
			defer wg.Done()
			keep := gcID + 1
			for !donePublishing.Load() {
				if _, err := m.CollectGarbage(keep); err != nil {
					recordErr(fmt.Errorf("gc %d: %w", gcID, err))
					return
				}
			}
		}(g)
	}

	wg.Wait()
	if errCount.Load() > 0 {
		t.Fatalf("stress encountered %d errors; first: %v", errCount.Load(), firstErr.Load())
	}
	if m.CurrentGen() != totalGens {
		t.Fatalf("final CurrentGen = %d, want %d", m.CurrentGen(), totalGens)
	}
	if st := m.Stats(); st.TotalActivePins != 0 {
		t.Fatalf("leaked active pins after stress: %d", st.TotalActivePins)
	}

	rep, err := m.CollectGarbage(1)
	if err != nil {
		t.Fatalf("final CollectGarbage(1): %v", err)
	}
	if !slices.Equal(rep.RetainedGenerations, []uint64{totalGens}) {
		t.Fatalf("final retained = %v, want [%d]", rep.RetainedGenerations, totalGens)
	}
	if err := m.Verify(totalGens); err != nil {
		t.Fatalf("final Verify(%d): %v", totalGens, err)
	}
	if err := m.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	m2 := mustOpen(t, dir)
	defer func() { _ = m2.Close() }()
	if m2.CurrentGen() != totalGens {
		t.Fatalf("reopened CurrentGen = %d, want %d", m2.CurrentGen(), totalGens)
	}
}

func TestAppendCanonicalBodyJSONMatchesMarshal(t *testing.T) {
	digest := strings.Repeat("b", 64)
	cases := []struct {
		name   string
		m      *GenerationManifest
		wantOK bool
	}{
		{
			name: "empty_tables",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           1,
				Base:          ArtifactRef{ID: "base", Path: "base/b.bin", SHA256: digest, SizeBytes: 12},
			},
			wantOK: true,
		},
		{
			name: "full_manifest_unsorted_freshness",
			m: &GenerationManifest{
				SchemaVersion:   SchemaVersion,
				Gen:             7,
				PublishedAtUnix: 1700000000,
				Base:            ArtifactRef{ID: "base-0", Path: "base/b.bin", SHA256: digest, SizeBytes: 4096},
				Deltas: []DeltaRef{
					{ID: "d-1", Path: "deltas/d1.vdelta", SHA256: digest, SizeBytes: 100, SourceTag: "src-a", SeqFrom: 1, SeqTo: 5},
					{ID: "d-2", Path: "deltas/d2.vdelta", SHA256: digest, SizeBytes: 200, SourceTag: "src-b", SeqFrom: 10, SeqTo: 12},
				},
				Sidecars: []SidecarRef{
					{Name: "lex", Path: "sidecars/lex.vlxs", SHA256: digest, SizeBytes: 512, SchemaTag: "v1"},
				},
				ShadowBitmap: &ArtifactRef{ID: "sh-1", Path: "shadow/s.bin", SHA256: digest, SizeBytes: 64},
				LexStats:     LexStats{DocCount: 42, TotalTokens: 999, AvgDocLen: 23.785714285714285, VocabSize: 300},
				Freshness:    map[string]int64{"z": 3, "a": 1, "m": 2},
				Rollback:     &RollbackMeta{RollbackOf: 3, TargetManifestSHA256: digest},
			},
			wantOK: true,
		},
		{
			name: "neg_zero_float",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           2,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: math.Copysign(0, -1)},
			},
			wantOK: true,
		},
		{
			name: "boundary_floats_fast_low",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           3,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e-6},
			},
			wantOK: true,
		},
		{
			name: "boundary_floats_fast_high",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           4,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e20},
			},
			wantOK: true,
		},
		{
			name: "fallback_tiny_float",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           5,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e-7},
			},
			wantOK: false,
		},
		{
			name: "fallback_huge_float",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           6,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				LexStats:      LexStats{AvgDocLen: 1e21},
			},
			wantOK: false,
		},
		{
			name: "fallback_html_escape",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           8,
				Base:          ArtifactRef{ID: "base<1>", Path: "b", SHA256: digest},
			},
			wantOK: false,
		},
		{
			name: "fallback_non_ascii_key",
			m: &GenerationManifest{
				SchemaVersion: SchemaVersion,
				Gen:           9,
				Base:          ArtifactRef{ID: "base", Path: "b", SHA256: digest},
				Freshness:     map[string]int64{"\xff": 1},
			},
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf [2048]byte
			got, ok := appendCanonicalBodyJSON(buf[:0], tc.m)
			if ok != tc.wantOK {
				t.Fatalf("ok = %v, want %v", ok, tc.wantOK)
			}
			want, err := json.Marshal(tc.m.canonicalBody())
			if err != nil {
				t.Fatalf("json.Marshal: %v", err)
			}
			if ok && string(got) != string(want) {
				t.Fatalf("mismatch:\ngot:  %s\nwant: %s", got, want)
			}
		})
	}
}
