package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
)

type consistentTestExporter struct {
	payload []byte
	cut     GroupCut
	cutTS   hlc.Timestamp
	err     error
}

func (e consistentTestExporter) ExportAt(_ context.Context, req ConsistentLiveRequest, w io.Writer) (ConsistentGroupCut, error) {
	if _, err := w.Write(e.payload); err != nil {
		return ConsistentGroupCut{}, err
	}
	cut := e.cut
	cut.Group = req.Group
	cut.SourceMember = req.SourceMember
	cut.ArtifactBytes = uint64(len(e.payload))
	cut.ArtifactHash = sha256.Sum256(e.payload)
	ts := e.cutTS
	if ts == (hlc.Timestamp{}) {
		ts = req.SnapshotTimestamp
	}
	return ConsistentGroupCut{
		Cut:               cut,
		SnapshotTimestamp: req.SnapshotTimestamp,
		CutTimestamp:      ts,
	}, e.err
}

func TestCollectConsistentLiveCoordinatesSharedHLCSnapshot(t *testing.T) {
	payloads := [][]byte{bytes.Repeat([]byte{0x11}, 4096), bytes.Repeat([]byte{0x22}, 6144)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 7, Digest: filled32(8), PolicyGeneration: 9, Groups: groups}

	t1 := hlc.Timestamp{WallTime: 1_700_000_000_000_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_050_000_000, Logical: 3}

	sources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1)},
			ProbeClock:   func(context.Context) (ClockProbeResult, error) { return ClockProbeResult{CommitClock: t1}, nil },
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2)},
			ProbeClock:   func(context.Context) (ClockProbeResult, error) { return ClockProbeResult{CommitClock: t2}, nil },
		},
	}

	repo, err := OpenBackupRepository(t.TempDir(), repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	defer repo.Close()

	cc, err := repo.CollectConsistentLive(t.Context(), filled32(42), authority, hlc.Timestamp{}, sources, acceptCuts)
	if err != nil {
		t.Fatalf("CollectConsistentLive: %v", err)
	}
	if cc.SnapshotTimestamp != t2 {
		t.Fatalf("SnapshotTimestamp = %v, want max HLC %v", cc.SnapshotTimestamp, t2)
	}
	if err := VerifyConsistentCertificate(cc); err != nil {
		t.Fatalf("VerifyConsistentCertificate: %v", err)
	}
	reopened, err := repo.ReadConsistentCertificate(cc.Certificate)
	if err != nil {
		t.Fatalf("ReadConsistentCertificate: %v", err)
	}
	if reopened.Digest != cc.Digest || reopened.SnapshotTimestamp != t2 {
		t.Fatalf("reopened consistent cert mismatch: %+v vs %+v", reopened, cc)
	}

	// Tampering with a group timestamp must fail verification.
	tampered := reopened
	tampered.GroupTimestamps = append([]hlc.Timestamp(nil), reopened.GroupTimestamps...)
	tampered.GroupTimestamps[0] = t1 // precedes t2
	if err := VerifyConsistentCertificate(tampered); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("tampered cert err = %v, want ErrConsistentTimestamp", err)
	}

	// Reject an exporter whose cut precedes the requested snapshot timestamp.
	laggingSources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1), cutTS: t1},
			ProbeClock:   probeArmedAt(t2),
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2), cutTS: t2},
			ProbeClock:   probeArmedAt(t2),
		},
	}
	if _, err := repo.CollectConsistentLive(t.Context(), filled32(43), authority, t2, laggingSources, acceptCuts); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("lagging cut err = %v, want ErrConsistentTimestamp", err)
	}
}

func TestCollectConsistentLiveReopenReleaseAndOrphanCleanup(t *testing.T) {
	dir := t.TempDir()
	payloads := [][]byte{bytes.Repeat([]byte{0x33}, 4096), bytes.Repeat([]byte{0x44}, 6144)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 11, Digest: filled32(12), PolicyGeneration: 13, Groups: groups}

	snapTS := hlc.Timestamp{WallTime: 1_700_000_100_000_000_000, Logical: 2}
	sources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1)},
			ProbeClock:   probeArmedAt(snapTS),
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2)},
			ProbeClock:   probeArmedAt(snapTS),
		},
	}

	repo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("OpenBackupRepository(1): %v", err)
	}
	cc, err := repo.CollectConsistentLive(t.Context(), filled32(77), authority, snapTS, sources, acceptCuts)
	if err != nil {
		t.Fatalf("CollectConsistentLive: %v", err)
	}
	statsBefore := repo.Stats()
	if statsBefore.Backups != 1 || statsBefore.DiskBytes == 0 {
		t.Fatalf("unexpected stats before close: %+v", statsBefore)
	}
	if err := repo.Close(); err != nil {
		t.Fatalf("Close(1): %v", err)
	}

	// Plant an orphan consistent sidecar and a leftover .tmp sidecar before reopen.
	orphanSidecar := filepath.Join(dir, consistentSidecarName(filled32(0xfe)))
	if err := os.WriteFile(orphanSidecar, []byte("orphan"), 0o600); err != nil {
		t.Fatalf("write orphan sidecar: %v", err)
	}
	tmpSidecar := filepath.Join(dir, consistentSidecarName(cc.Certificate.Digest)+".tmp")
	if err := os.WriteFile(tmpSidecar, []byte("partial"), 0o600); err != nil {
		t.Fatalf("write tmp sidecar: %v", err)
	}

	// Reopen MUST succeed, clean up orphan/tmp sidecars, and preserve exact DiskBytes and consistent cert.
	reopened, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("OpenBackupRepository(2): %v", err)
	}
	if _, err := os.Stat(orphanSidecar); !os.IsNotExist(err) {
		t.Fatalf("orphan sidecar not cleaned up on reopen: stat err=%v", err)
	}
	if _, err := os.Stat(tmpSidecar); !os.IsNotExist(err) {
		t.Fatalf("tmp sidecar not cleaned up on reopen: stat err=%v", err)
	}
	statsAfter := reopened.Stats()
	if statsAfter.Backups != 1 || statsAfter.DiskBytes != statsBefore.DiskBytes {
		t.Fatalf("reopened stats = %+v, want Backups=1 DiskBytes=%d", statsAfter, statsBefore.DiskBytes)
	}

	gotCC, err := reopened.ReadConsistentCertificate(cc.Certificate)
	if err != nil {
		t.Fatalf("ReadConsistentCertificate after reopen: %v", err)
	}
	if gotCC.Digest != cc.Digest || gotCC.SnapshotTimestamp != snapTS {
		t.Fatalf("ReadConsistentCertificate mismatch: got %+v, want %+v", gotCC, cc)
	}

	// Release MUST remove the consistent sidecar and reclaim all accounted DiskBytes.
	liveSidecar := filepath.Join(dir, consistentSidecarName(cc.Certificate.Digest))
	if err := reopened.Release(cc.Certificate.Digest); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if _, err := os.Stat(liveSidecar); !os.IsNotExist(err) {
		t.Fatalf("consistent sidecar leaked after Release: stat err=%v", err)
	}
	if st := reopened.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
		t.Fatalf("stats after Release = %+v, want all zero", st)
	}
	if err := reopened.Close(); err != nil {
		t.Fatalf("Close(2): %v", err)
	}

	// Reopen after Release MUST succeed cleanly with an empty repository.
	finalRepo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("OpenBackupRepository(3): %v", err)
	}
	defer finalRepo.Close()
	if st := finalRepo.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
		t.Fatalf("final reopened stats = %+v, want all zero", st)
	}
}

func TestCollectConsistentLiveQuotaTightAroundSidecarNeverWedgesRetry(t *testing.T) {
	payloads := [][]byte{bytes.Repeat([]byte{0x71}, 4096), bytes.Repeat([]byte{0x72}, 6144)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 15, Digest: filled32(16), PolicyGeneration: 17, Groups: groups}
	snapTS := hlc.Timestamp{WallTime: 1_700_000_200_000_000_000, Logical: 4}
	op := filled32(0x91)

	sources := []ConsistentArtifactSource{
		{
			Group:        groups[0],
			SourceMember: 1,
			Exporter:     consistentTestExporter{payload: payloads[0], cut: backupCut(1)},
			ProbeClock:   probeArmedAt(snapTS),
		},
		{
			Group:        groups[1],
			SourceMember: 2,
			Exporter:     consistentTestExporter{payload: payloads[1], cut: backupCut(2)},
			ProbeClock:   probeArmedAt(snapTS),
		},
	}

	certBytes := uint64(HeaderBytes + len(groups)*GroupCutBytes + TrailerBytes)
	sidecarBytes := consistentSidecarSize(len(groups))
	artifactsBytes := uint64(len(payloads[0]) + len(payloads[1]))
	exactTotal := artifactsBytes + certBytes + sidecarBytes

	// Case 1: MaxDiskBytes fits artifacts + certificate, but is 1 byte short of
	// sidecarBytes. Previously CollectLive published c-<digest> without a sidecar
	// and permanently wedged all retries at ErrConsistentTimestamp!
	dir := t.TempDir()
	tightLimits := RepositoryLimits{
		MaxBackups:       2,
		MaxArtifacts:     8,
		MaxArtifactBytes: 8192,
		MaxDiskBytes:     exactTotal - 1,
	}
	repo, err := OpenBackupRepository(dir, tightLimits)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts); !errors.Is(err, ErrBound) {
		t.Fatalf("tight quota CollectConsistentLive err=%v, want ErrBound", err)
	}
	if st := repo.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
		t.Fatalf("tight quota published wedged backup: stats=%+v", st)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "repository.lock" {
		t.Fatalf("tight quota left residue files: %v", entries)
	}
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen with exact-fit MaxDiskBytes -> retry SAME operation succeeds cleanly!
	exactLimits := tightLimits
	exactLimits.MaxDiskBytes = exactTotal
	reopened, err := OpenBackupRepository(dir, exactLimits)
	if err != nil {
		t.Fatalf("reopen with exact limits: %v", err)
	}
	defer reopened.Close()
	cc, err := reopened.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts)
	if err != nil {
		t.Fatalf("retry CollectConsistentLive with exact fit failed: %v", err)
	}
	if st := reopened.Stats(); st.Backups != 1 || st.Artifacts != 2 || st.DiskBytes != exactTotal {
		t.Fatalf("exact-fit stats=%+v want DiskBytes=%d", st, exactTotal)
	}
	if verified, ok, vErr := reopened.VerifyConsistentSidecarIfPresent(cc.Certificate); vErr != nil || !ok || verified.Digest != cc.Digest {
		t.Fatalf("VerifyConsistentSidecarIfPresent=(%+v, %v, %v)", verified, ok, vErr)
	}

	// Case 2: Same open repository — tight around an existing backup; first try
	// fails ErrBound without wedging, then releasing the old backup lets retry
	// with the EXACT same operation succeed on the live repository!
	dir2 := t.TempDir()
	priorPayload := bytes.Repeat([]byte{0x55}, 1024)
	priorCert := repositoryCertificate(t, priorPayload)
	priorBytes := uint64(len(priorPayload) + HeaderBytes + GroupCutBytes + TrailerBytes)
	limits2 := RepositoryLimits{
		MaxBackups:       2,
		MaxArtifacts:     8,
		MaxArtifactBytes: 8192,
		MaxDiskBytes:     priorBytes + exactTotal - 1,
	}
	repo2, err := OpenBackupRepository(dir2, limits2)
	if err != nil {
		t.Fatal(err)
	}
	defer repo2.Close()
	if err := repo2.Publish(priorCert, artifactInputs(priorPayload)...); err != nil {
		t.Fatal(err)
	}
	if _, err := repo2.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts); !errors.Is(err, ErrBound) {
		t.Fatalf("live tight quota err=%v, want ErrBound", err)
	}
	if st := repo2.Stats(); st.Backups != 1 {
		t.Fatalf("live tight quota published partial backup: %+v", st)
	}
	if err := repo2.Release(priorCert.Digest); err != nil {
		t.Fatalf("Release prior backup: %v", err)
	}
	cc2, err := repo2.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts)
	if err != nil || cc2.SnapshotTimestamp != snapTS {
		t.Fatalf("live retry after Release failed: cc=%+v err=%v", cc2, err)
	}
}

func TestCollectConsistentLiveCrashPointsNeverWedgeAndRecoverCleanly(t *testing.T) {
	if faultMode := os.Getenv("VIBEDB_CONSISTENT_CRASH_MODE"); faultMode != "" {
		dir := os.Getenv("VIBEDB_CONSISTENT_CRASH_DIR")
		var targetFault repositoryFault
		switch faultMode {
		case "before-sidecar":
			targetFault = faultBeforeSidecarWrite
		case "after-sidecar-before-cert":
			targetFault = faultAfterSidecarBeforeCertificate
		case "after-cert-rename":
			targetFault = faultAfterCertificateRename
		default:
			os.Exit(91)
		}
		repo, err := openBackupRepository(dir, repositoryLimits(), func(point repositoryFault) error {
			if point == targetFault {
				os.Exit(98)
			}
			return nil
		})
		if err != nil {
			os.Exit(92)
		}
		groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
		authority := CatalogCut{Generation: 15, Digest: filled32(16), PolicyGeneration: 17, Groups: groups}
		snapTS := hlc.Timestamp{WallTime: 1_700_000_300_000_000_000, Logical: 2}
		sources := []ConsistentArtifactSource{
			{Group: groups[0], SourceMember: 1, Exporter: consistentTestExporter{payload: bytes.Repeat([]byte{0x11}, 4096), cut: backupCut(1)}, ProbeClock: probeArmedAt(snapTS)},
			{Group: groups[1], SourceMember: 2, Exporter: consistentTestExporter{payload: bytes.Repeat([]byte{0x22}, 4096), cut: backupCut(2)}, ProbeClock: probeArmedAt(snapTS)},
		}
		_, _ = repo.CollectConsistentLive(context.Background(), filled32(0x95), authority, snapTS, sources, acceptCuts)
		os.Exit(93)
	}

	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 15, Digest: filled32(16), PolicyGeneration: 17, Groups: groups}
	snapTS := hlc.Timestamp{WallTime: 1_700_000_300_000_000_000, Logical: 2}
	op := filled32(0x95)
	sources := []ConsistentArtifactSource{
		{Group: groups[0], SourceMember: 1, Exporter: consistentTestExporter{payload: bytes.Repeat([]byte{0x11}, 4096), cut: backupCut(1)}, ProbeClock: probeArmedAt(snapTS)},
		{Group: groups[1], SourceMember: 2, Exporter: consistentTestExporter{payload: bytes.Repeat([]byte{0x22}, 4096), cut: backupCut(2)}, ProbeClock: probeArmedAt(snapTS)},
	}

	// 1. In-process fault injection before sidecar write and after sidecar write
	//    (before c-<digest> rename): zero backups published, immediate retry succeeds!
	injected := errors.New("injected consistent fault")
	for _, tc := range []struct {
		name  string
		point repositoryFault
	}{
		{name: "in-process-before-sidecar", point: faultBeforeSidecarWrite},
		{name: "in-process-after-sidecar-before-cert", point: faultAfterSidecarBeforeCertificate},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			active := true
			repo, err := openBackupRepository(dir, repositoryLimits(), func(point repositoryFault) error {
				if active && point == tc.point {
					return injected
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			defer repo.Close()
			if _, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts); !errors.Is(err, injected) {
				t.Fatalf("fault err=%v, want injected", err)
			}
			if st := repo.Stats(); st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
				t.Fatalf("fault published backup: %+v", st)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Name() != "repository.lock" {
				t.Fatalf("fault left residue files: %v", entries)
			}
			active = false
			cc, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts)
			if err != nil || cc.SnapshotTimestamp != snapTS {
				t.Fatalf("retry after fault failed: cc=%+v err=%v", cc, err)
			}
		})
	}

	// 2. Subprocess hard crashes (os.Exit) at every pre-commit and post-commit boundary.
	for _, tc := range []struct {
		mode            string
		expectCommitted bool
	}{
		{mode: "before-sidecar", expectCommitted: false},
		{mode: "after-sidecar-before-cert", expectCommitted: false},
		{mode: "after-cert-rename", expectCommitted: true},
	} {
		t.Run("subprocess-crash/"+tc.mode, func(t *testing.T) {
			dir := t.TempDir()
			cmd := exec.Command(os.Args[0], "-test.run=^TestCollectConsistentLiveCrashPointsNeverWedgeAndRecoverCleanly$")
			cmd.Env = append(os.Environ(),
				"VIBEDB_CONSISTENT_CRASH_MODE="+tc.mode,
				"VIBEDB_CONSISTENT_CRASH_DIR="+dir,
			)
			err := cmd.Run()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 98 {
				t.Fatalf("subprocess err=%v", err)
			}
			repo, err := OpenBackupRepository(dir, repositoryLimits())
			if err != nil {
				t.Fatalf("reopen after %s crash: %v", tc.mode, err)
			}
			defer repo.Close()
			st := repo.Stats()
			if tc.expectCommitted {
				if st.Backups != 1 || st.Artifacts != 2 {
					t.Fatalf("post-commit crash expected 1 committed backup, got %+v", st)
				}
				list, lErr := repo.List()
				if lErr != nil || len(list) != 1 || !list[0].Consistent || list[0].SnapshotTimestamp != snapTS {
					t.Fatalf("post-commit crash List=%+v err=%v", list, lErr)
				}
			} else {
				if st.Backups != 0 || st.Artifacts != 0 || st.DiskBytes != 0 {
					t.Fatalf("pre-commit crash recovered wedged backup: %+v", st)
				}
			}
			// Retry with the exact same operation MUST succeed cleanly in all cases!
			cc, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts)
			if err != nil || cc.SnapshotTimestamp != snapTS {
				t.Fatalf("retry after %s crash failed: cc=%+v err=%v", tc.mode, cc, err)
			}
		})
	}

	// 3. Recovery from an externally corrupted/missing sidecar on an already-published
	//    backup: fails closed on retry/verify, then ReleaseOperation cleanly unblocks retry.
	t.Run("corrupted-or-missing-sidecar-release-recovery", func(t *testing.T) {
		dir := t.TempDir()
		repo, err := OpenBackupRepository(dir, repositoryLimits())
		if err != nil {
			t.Fatal(err)
		}
		defer repo.Close()
		cc, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts)
		if err != nil {
			t.Fatal(err)
		}
		sidecarPath := filepath.Join(dir, consistentSidecarName(cc.Certificate.Digest))
		if err := os.Remove(sidecarPath); err != nil {
			t.Fatal(err)
		}
		if _, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts); !errors.Is(err, ErrConsistentTimestamp) {
			t.Fatalf("missing sidecar retry err=%v, want ErrConsistentTimestamp", err)
		}
		if _, err := repo.ReleaseOperation(op); err != nil {
			t.Fatalf("ReleaseOperation on missing-sidecar backup: %v", err)
		}
		if st := repo.Stats(); st.Backups != 0 || st.DiskBytes != 0 {
			t.Fatalf("stats after ReleaseOperation=%+v", st)
		}
		retried, err := repo.CollectConsistentLive(t.Context(), op, authority, snapTS, sources, acceptCuts)
		if err != nil || retried.SnapshotTimestamp != snapTS {
			t.Fatalf("retry after ReleaseOperation: cc=%+v err=%v", retried, err)
		}
	})
}

// probeArmedAt is a clock probe for a group whose AS OF window retains
// history from ts.
func probeArmedAt(ts hlc.Timestamp) func(context.Context) (ClockProbeResult, error) {
	return func(context.Context) (ClockProbeResult, error) {
		return ClockProbeResult{CommitClock: ts, AsOfFloor: ts, AsOfArmed: true}, nil
	}
}
