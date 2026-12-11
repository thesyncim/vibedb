package clusterbackup

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
)

func repositoryCertificate(t *testing.T, payloads ...[]byte) Certificate {
	t.Helper()
	cuts := make([]GroupCut, len(payloads))
	groups := make([]raftmember.GroupKey, len(payloads))
	for index, payload := range payloads {
		cuts[index] = backupCut(byte(index + 1))
		cuts[index].ArtifactHash = sha256.Sum256(payload)
		cuts[index].ArtifactBytes = uint64(len(payload))
		groups[index] = cuts[index].Group
	}
	certificate, err := Certify(filled32(61), CatalogCut{Generation: 17,
		Digest: filled32(62), PolicyGeneration: 18, Groups: groups}, cuts)
	if err != nil {
		t.Fatal(err)
	}
	return certificate
}

func repositoryLimits() RepositoryLimits {
	return RepositoryLimits{MaxBackups: 4, MaxArtifacts: 16,
		MaxArtifactBytes: 1 << 20, MaxDiskBytes: 8 << 20}
}

func artifactInputs(payloads ...[]byte) []ArtifactInput {
	result := make([]ArtifactInput, len(payloads))
	for index := range payloads {
		result[index].Reader = bytes.NewReader(payloads[index])
	}
	return result
}

func TestRepositoryPublishesReopensAndExportsExactAuthenticatedArtifacts(t *testing.T) {
	directory := t.TempDir()
	payloads := [][]byte{bytes.Repeat([]byte("first"), 711), bytes.Repeat([]byte("second"), 913)}
	certificate := repositoryCertificate(t, payloads...)
	repository, err := OpenBackupRepository(directory, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = repository.Publish(certificate, artifactInputs(payloads...)...); err != nil {
		t.Fatal(err)
	}
	stats := repository.Stats()
	if stats.Backups != 1 || stats.Artifacts != 2 || stats.DiskBytes != uint64(len(payloads[0])+len(payloads[1])+HeaderBytes+2*GroupCutBytes+TrailerBytes) {
		t.Fatalf("stats=%+v", stats)
	}
	// An exact retry must neither consume the readers nor rewrite bytes.
	if err = repository.Publish(certificate, []ArtifactInput{{Reader: nil}, {Reader: nil}}...); err != nil {
		t.Fatalf("idempotent publish: %v", err)
	}
	if err = repository.Close(); err != nil {
		t.Fatal(err)
	}
	repository, err = OpenBackupRepository(directory, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	opened, err := repository.Certificate(certificate.Digest)
	if err != nil || opened.Digest != certificate.Digest || len(opened.Groups) != 2 {
		t.Fatalf("certificate=%+v err=%v", opened, err)
	}
	// Certificate() owns its result.
	opened.Groups[0] = GroupCut{}
	again, err := repository.Certificate(certificate.Digest)
	if err != nil || !again.Groups[0].Valid() {
		t.Fatalf("aliased certificate err=%v", err)
	}
	for index, want := range payloads {
		artifact, err := repository.OpenArtifact(certificate.Digest, index)
		if err != nil {
			t.Fatal(err)
		}
		got, readErr := io.ReadAll(artifact)
		closeErr := artifact.Close()
		if readErr != nil || closeErr != nil || !bytes.Equal(got, want) {
			t.Fatalf("artifact %d bytes=%d read=%v close=%v", index, len(got), readErr, closeErr)
		}
	}
	artifact, err := repository.OpenBackupArtifact(t.Context(), certificate.Operation, certificate.Groups[1].Group)
	if err != nil {
		t.Fatal(err)
	}
	got, readErr := io.ReadAll(artifact)
	if closeErr := artifact.Close(); readErr != nil || closeErr != nil || !bytes.Equal(got, payloads[1]) {
		t.Fatalf("artifact source got=%d read=%v close=%v", len(got), readErr, closeErr)
	}
}

func TestRepositoryRejectsWrongSizeHashAndTrailingBytesWithoutPublication(t *testing.T) {
	tests := []struct {
		name string
		data []byte
	}{
		{name: "short", data: []byte("payloa")},
		{name: "wrong-hash", data: []byte("payloae")},
		{name: "trailing", data: []byte("payload!")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			directory := t.TempDir()
			certificate := repositoryCertificate(t, []byte("payload"))
			repository, err := OpenBackupRepository(directory, repositoryLimits())
			if err != nil {
				t.Fatal(err)
			}
			if err = repository.Publish(certificate, artifactInputs(test.data)...); !errors.Is(err, ErrArtifactEvidence) {
				t.Fatalf("err=%v", err)
			}
			if repository.Stats().Backups != 0 {
				t.Fatal("failed bytes became visible")
			}
			if err = repository.Close(); err != nil {
				t.Fatal(err)
			}
			repository, err = OpenBackupRepository(directory, repositoryLimits())
			if err != nil {
				t.Fatal(err)
			}
			defer repository.Close()
			if repository.Stats().Backups != 0 {
				t.Fatal("failed bytes recovered")
			}
		})
	}
}

func TestRepositoryCrashBoundariesNeverExposePartialPublicationOrReleasedBackup(t *testing.T) {
	injected := errors.New("injected crash")
	payload := bytes.Repeat([]byte{7}, 4096)
	certificate := repositoryCertificate(t, payload)

	t.Run("artifacts-before-certificate", func(t *testing.T) {
		directory := t.TempDir()
		repository, err := openBackupRepository(directory, repositoryLimits(), func(point repositoryFault) error {
			if point == faultAfterArtifactsSync {
				return injected
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err = repository.Publish(certificate, artifactInputs(payload)...); !errors.Is(err, injected) {
			t.Fatalf("err=%v", err)
		}
		_ = repository.Close()
		repository, err = OpenBackupRepository(directory, repositoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer repository.Close()
		if repository.Stats().Backups != 0 {
			t.Fatal("artifact-only cut became visible")
		}
	})

	t.Run("certificate-rename", func(t *testing.T) {
		directory := t.TempDir()
		repository, err := openBackupRepository(directory, repositoryLimits(), func(point repositoryFault) error {
			if point == faultAfterCertificateRename {
				return injected
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if err = repository.Publish(certificate, artifactInputs(payload)...); !errors.Is(err, injected) {
			t.Fatalf("err=%v", err)
		}
		_ = repository.Close()
		repository, err = OpenBackupRepository(directory, repositoryLimits())
		if err != nil || repository.Stats().Backups != 1 {
			t.Fatalf("stats=%+v err=%v", repository.Stats(), err)
		}
		_ = repository.Close()
	})

	t.Run("release-rename", func(t *testing.T) {
		directory := t.TempDir()
		repository, err := OpenBackupRepository(directory, repositoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		if err = repository.Publish(certificate, artifactInputs(payload)...); err != nil {
			t.Fatal(err)
		}
		repository.fault = func(point repositoryFault) error {
			if point == faultAfterReleaseRename {
				return injected
			}
			return nil
		}
		if err = repository.Release(certificate.Digest); !errors.Is(err, injected) {
			t.Fatalf("err=%v", err)
		}
		_ = repository.Close()
		repository, err = OpenBackupRepository(directory, repositoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer repository.Close()
		if repository.Stats().Backups != 0 {
			t.Fatal("released backup resurrected")
		}
	})
}

func TestRepositoryRejectsSymlinkCorruptionAndMissingArtifactOnReopen(t *testing.T) {
	payload := bytes.Repeat([]byte{9}, 128)
	certificate := repositoryCertificate(t, payload)

	t.Run("symlink", func(t *testing.T) {
		directory := t.TempDir()
		if err := os.Symlink(filepath.Join(directory, "target"), filepath.Join(directory, certificateName(certificate.Digest))); err != nil {
			t.Fatal(err)
		}
		if _, err := OpenBackupRepository(directory, repositoryLimits()); !errors.Is(err, ErrRepository) {
			t.Fatalf("err=%v", err)
		}
	})

	for _, test := range []struct {
		name   string
		mutate func(string) error
	}{
		{name: "corrupt-artifact", mutate: func(directory string) error {
			return os.WriteFile(filepath.Join(directory, artifactName(certificate.Digest, 0)), []byte("corrupt"), 0o600)
		}},
		{name: "missing-artifact", mutate: func(directory string) error {
			return os.Remove(filepath.Join(directory, artifactName(certificate.Digest, 0)))
		}},
		{name: "corrupt-certificate", mutate: func(directory string) error {
			path := filepath.Join(directory, certificateName(certificate.Digest))
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			raw[len(raw)-1] ^= 1
			return os.WriteFile(path, raw, 0o600)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			directory := t.TempDir()
			repository, err := OpenBackupRepository(directory, repositoryLimits())
			if err != nil {
				t.Fatal(err)
			}
			if err = repository.Publish(certificate, artifactInputs(payload)...); err != nil {
				t.Fatal(err)
			}
			if err = repository.Close(); err != nil {
				t.Fatal(err)
			}
			if err = test.mutate(directory); err != nil {
				t.Fatal(err)
			}
			if _, err = OpenBackupRepository(directory, repositoryLimits()); !errors.Is(err, ErrRepository) {
				t.Fatalf("err=%v", err)
			}
		})
	}
}

func TestRepositoryRecoveryRemovesPartialTemporaryAndUncommittedArtifactState(t *testing.T) {
	directory := t.TempDir()
	payload := []byte("uncommitted")
	certificate := repositoryCertificate(t, payload)
	for name, raw := range map[string][]byte{
		certificateTempName(certificate.Digest): []byte("partial certificate"),
		artifactTempName(certificate.Digest, 0): []byte("partial artifact"),
		artifactName(certificate.Digest, 0):     payload,
	} {
		if err := os.WriteFile(filepath.Join(directory, name), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	repository, err := OpenBackupRepository(directory, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if repository.Stats().Backups != 0 || repository.Stats().DiskBytes != 0 {
		t.Fatalf("stats=%+v", repository.Stats())
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "repository.lock" {
		t.Fatalf("entries=%v", entries)
	}
}

func TestRepositoryRecoveryDurablyRemovesRogueLiveCertificateArtifacts(t *testing.T) {
	directory := t.TempDir()
	payload := bytes.Repeat([]byte{3}, 4096)
	certificate := repositoryCertificate(t, payload)
	repository, err := OpenBackupRepository(directory, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	if err = repository.Publish(certificate, artifactInputs(payload)...); err != nil {
		t.Fatal(err)
	}
	if err = repository.Close(); err != nil {
		t.Fatal(err)
	}

	// Model a crash leaving a published-looking, but uncertified, high index.
	// It is larger than MaxDiskBytes and must not survive or enter accounting.
	rogue := make([]byte, 9<<20)
	state := uint64(0x9e3779b97f4a7c15)
	for index := range rogue {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		rogue[index] = byte(state)
	}
	rogueName := artifactName(certificate.Digest, len(certificate.Groups)+77)
	if err = os.WriteFile(filepath.Join(directory, rogueName), rogue, 0o600); err != nil {
		t.Fatal(err)
	}
	before, measured, err := repositoryAllocatedBytes(directory)
	if err != nil {
		t.Fatal(err)
	}

	repository, err = OpenBackupRepository(directory, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	stats := repository.Stats()
	if stats.Backups != 1 || stats.Artifacts != 1 || stats.DiskBytes != uint64(len(payload)+HeaderBytes+GroupCutBytes+TrailerBytes) {
		t.Fatalf("stats=%+v", stats)
	}
	if _, err = os.Lstat(filepath.Join(directory, rogueName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rogue artifact survived: %v", err)
	}
	after, afterMeasured, err := repositoryAllocatedBytes(directory)
	if err != nil {
		t.Fatal(err)
	}
	if measured && afterMeasured && (after >= before || after > 64<<10) {
		t.Fatalf("allocated bytes before=%d after=%d", before, after)
	}
	if err = repository.Close(); err != nil {
		t.Fatal(err)
	}
	// Cleanup is itself durable; a second reopen cannot resurrect or account it.
	repository, err = OpenBackupRepository(directory, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repository.Close()
	if repository.Stats() != stats {
		t.Fatalf("second reopen stats=%+v want=%+v", repository.Stats(), stats)
	}
}

func TestRepositoryEnforcesResourceBoundsBeforeWriting(t *testing.T) {
	payload := bytes.Repeat([]byte{1}, 1024)
	certificate := repositoryCertificate(t, payload)
	raw, _ := AppendCertificate(nil, certificate)
	tests := []RepositoryLimits{
		{MaxBackups: 1, MaxArtifacts: 1, MaxArtifactBytes: 1023, MaxDiskBytes: 4096},
		{MaxBackups: 1, MaxArtifacts: 1, MaxArtifactBytes: 1024, MaxDiskBytes: uint64(len(raw) + len(payload) - 1)},
	}
	for _, limits := range tests {
		directory := t.TempDir()
		repository, err := OpenBackupRepository(directory, limits)
		if err != nil {
			// A nonsensical repository-wide bound may be rejected at open.
			if !errors.Is(err, ErrBound) {
				t.Fatal(err)
			}
			continue
		}
		if err = repository.Publish(certificate, artifactInputs(payload)...); !errors.Is(err, ErrBound) {
			t.Fatalf("limits=%+v err=%v", limits, err)
		}
		_ = repository.Close()
	}

	directory := t.TempDir()
	limits := repositoryLimits()
	limits.MaxBackups = 1
	repository, err := OpenBackupRepository(directory, limits)
	if err != nil {
		t.Fatal(err)
	}
	if err = repository.Publish(certificate, artifactInputs(payload)...); err != nil {
		t.Fatal(err)
	}
	other := repositoryCertificate(t, bytes.Repeat([]byte{2}, 1024))
	if err = repository.Publish(other, artifactInputs(bytes.Repeat([]byte{2}, 1024))...); !errors.Is(err, ErrBound) {
		t.Fatalf("backup count err=%v", err)
	}
	_ = repository.Close()
}

func TestPublishedArtifactStreamsVerificationOffLockAndFailsClosedOnTamper(t *testing.T) {
	dir := t.TempDir()
	payload := bytes.Repeat([]byte("stream-verify-payload-"), 4096) // ~90 KiB
	cert := repositoryCertificate(t, payload)
	repo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()
	if err := repo.Publish(cert, artifactInputs(payload)...); err != nil {
		t.Fatal(err)
	}

	// OpenArtifact and OpenBackupArtifact must NOT eagerly read/hash the entire
	// file under r.mu.RLock(): readBytes starts at 0 and verified is false until
	// streaming reaches EOF.
	view, err := repo.OpenBackupArtifact(t.Context(), cert.Operation, cert.Groups[0].Group)
	if err != nil {
		t.Fatalf("OpenBackupArtifact: %v", err)
	}
	pa, ok := view.(*PublishedArtifact)
	if !ok {
		t.Fatalf("expected *PublishedArtifact, got %T", view)
	}
	if pa.readBytes != 0 || pa.verified {
		t.Fatalf("OpenBackupArtifact eagerly hashed file under lock: readBytes=%d verified=%v", pa.readBytes, pa.verified)
	}

	// Read first half, then exercise concurrent repo mutations (Publish + Release)
	// and reads (List + Stats) to prove an open streaming view never stalls r.mu.
	half := make([]byte, len(payload)/2)
	if _, err := io.ReadFull(pa, half); err != nil {
		t.Fatalf("ReadFull half: %v", err)
	}
	otherPayload := bytes.Repeat([]byte("concurrent-backup"), 512)
	otherCert := func() Certificate {
		cut := backupCut(2)
		cut.ArtifactHash = sha256.Sum256(otherPayload)
		cut.ArtifactBytes = uint64(len(otherPayload))
		c, cErr := Certify(filled32(71), CatalogCut{Generation: 17, Digest: filled32(62), PolicyGeneration: 18, Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
		if cErr != nil {
			t.Fatal(cErr)
		}
		return c
	}()
	if err := repo.Publish(otherCert, artifactInputs(otherPayload)...); err != nil {
		t.Fatalf("concurrent Publish while artifact open: %v", err)
	}
	if summaries, err := repo.List(); err != nil || len(summaries) != 2 {
		t.Fatalf("concurrent List=%+v err=%v", summaries, err)
	}
	if err := repo.Release(otherCert.Digest); err != nil {
		t.Fatalf("concurrent Release: %v", err)
	}
	rest, err := io.ReadAll(pa)
	if err != nil || !bytes.Equal(append(half, rest...), payload) || !pa.verified || pa.readBytes != uint64(len(payload)) {
		t.Fatalf("streaming completion err=%v verified=%v readBytes=%d", err, pa.verified, pa.readBytes)
	}
	if err := pa.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	artifactPath := filepath.Join(dir, artifactName(cert.Digest, 0))

	// 1. Same-size in-place bit flip must fail closed across io.ReadAll, io.ReadFull,
	//    and io.CopyN (verifying terminal read errors cannot be discarded).
	corrupt := bytes.Clone(payload)
	corrupt[len(corrupt)/3] ^= 0xff
	if err := os.WriteFile(artifactPath, corrupt, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		read func(io.Reader) error
	}{
		{name: "ReadAll", read: func(r io.Reader) error { _, err := io.ReadAll(r); return err }},
		{name: "ReadFull", read: func(r io.Reader) error { _, err := io.ReadFull(r, make([]byte, len(payload))); return err }},
		{name: "CopyN", read: func(r io.Reader) error { _, err := io.CopyN(io.Discard, r, int64(len(payload))); return err }},
	} {
		t.Run("same-size-flip/"+tc.name, func(t *testing.T) {
			art, openErr := repo.OpenArtifact(cert.Digest, 0)
			if openErr != nil {
				t.Fatalf("OpenArtifact: %v", openErr)
			}
			readErr := tc.read(art)
			closeErr := art.Close()
			if !errors.Is(readErr, ErrRepository) || !errors.Is(readErr, ErrArtifactEvidence) {
				t.Fatalf("readErr=%v, want ErrRepository+ErrArtifactEvidence", readErr)
			}
			if !errors.Is(closeErr, ErrArtifactEvidence) {
				t.Fatalf("closeErr=%v, want ErrArtifactEvidence", closeErr)
			}
			if _, _, ok := art.verifiedDigest(); ok {
				t.Fatal("tampered artifact reported verifiedDigest ok=true")
			}
		})
	}

	// Restore valid bytes, then verify mid-stream truncation and append after open.
	if err := os.WriteFile(artifactPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("truncate-after-open", func(t *testing.T) {
		art, openErr := repo.OpenArtifact(cert.Digest, 0)
		if openErr != nil {
			t.Fatal(openErr)
		}
		if _, err := io.ReadFull(art, make([]byte, 1024)); err != nil {
			t.Fatal(err)
		}
		if err := os.Truncate(artifactPath, int64(len(payload)-100)); err != nil {
			t.Fatal(err)
		}
		_, readErr := io.ReadAll(art)
		_ = art.Close()
		if !errors.Is(readErr, ErrArtifactEvidence) || !errors.Is(readErr, io.ErrUnexpectedEOF) {
			t.Fatalf("truncate-after-open err=%v, want ErrArtifactEvidence+ErrUnexpectedEOF", readErr)
		}
	})

	if err := os.WriteFile(artifactPath, payload, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Run("append-after-open", func(t *testing.T) {
		art, openErr := repo.OpenArtifact(cert.Digest, 0)
		if openErr != nil {
			t.Fatal(openErr)
		}
		f, err := os.OpenFile(artifactPath, os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Write([]byte("X")); err != nil {
			_ = f.Close()
			t.Fatal(err)
		}
		_ = f.Close()
		_, readErr := io.ReadAll(art)
		_ = art.Close()
		if !errors.Is(readErr, ErrArtifactEvidence) {
			t.Fatalf("append-after-open err=%v, want ErrArtifactEvidence", readErr)
		}
	})

	// Size tamper before open is caught immediately at OpenArtifact/OpenBackupArtifact.
	if err := os.WriteFile(artifactPath, payload[:len(payload)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.OpenArtifact(cert.Digest, 0); !errors.Is(err, ErrArtifactEvidence) {
		t.Fatalf("truncated OpenArtifact err=%v, want ErrArtifactEvidence", err)
	}
	if _, err := repo.OpenBackupArtifact(t.Context(), cert.Operation, cert.Groups[0].Group); !errors.Is(err, ErrArtifactEvidence) {
		t.Fatalf("truncated OpenBackupArtifact err=%v, want ErrArtifactEvidence", err)
	}
}

func BenchmarkOpenBackupArtifactAndStreamRead1MiB(b *testing.B) {
	payload := bytes.Repeat([]byte("vibedb-benchmark-artifact-bytes-"), 32768) // 1 MiB
	cut := backupCut(1)
	cut.ArtifactHash = sha256.Sum256(payload)
	cut.ArtifactBytes = uint64(len(payload))
	cert, err := Certify(filled32(81), CatalogCut{Generation: 17, Digest: filled32(82), PolicyGeneration: 18,
		Groups: []raftmember.GroupKey{cut.Group}}, []GroupCut{cut})
	if err != nil {
		b.Fatal(err)
	}
	repo, err := OpenBackupRepository(b.TempDir(), RepositoryLimits{
		MaxBackups: 4, MaxArtifacts: 16, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20,
	})
	if err != nil {
		b.Fatal(err)
	}
	defer repo.Close()
	if err := repo.Publish(cert, ArtifactInput{Reader: bytes.NewReader(payload)}); err != nil {
		b.Fatal(err)
	}
	buf := make([]byte, 64<<10)
	b.Run("open-only", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			art, oErr := repo.OpenBackupArtifact(b.Context(), cert.Operation, cert.Groups[0].Group)
			if oErr != nil {
				b.Fatal(oErr)
			}
			_ = art.Close()
		}
	})
	b.Run("open-and-stream-verify", func(b *testing.B) {
		b.ReportAllocs()
		b.SetBytes(int64(len(payload)))
		for b.Loop() {
			art, oErr := repo.OpenBackupArtifact(b.Context(), cert.Operation, cert.Groups[0].Group)
			if oErr != nil {
				b.Fatal(oErr)
			}
			if _, cErr := io.CopyBuffer(io.Discard, art, buf); cErr != nil {
				b.Fatal(cErr)
			}
			if cErr := art.Close(); cErr != nil {
				b.Fatal(cErr)
			}
		}
	})
}
