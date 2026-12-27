package manifest

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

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
