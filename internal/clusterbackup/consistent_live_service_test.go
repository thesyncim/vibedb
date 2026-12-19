package clusterbackup

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func TestConsistentLiveWireRoundTripAndCorruptionClosed(t *testing.T) {
	// Verify v1 wire grammar constants are completely unchanged.
	if LiveRequestBytes != 160 || LiveResponseBytes != 352 || LiveRequestDiscriminator() != [8]byte{'V', 'B', 'B', 'A', 'C', 'K', 'U', 'P'} {
		t.Fatalf("v1 wire grammar changed: req=%d resp=%d disc=%q", LiveRequestBytes, LiveResponseBytes, LiveRequestDiscriminator())
	}

	op := filled32(1)
	group := backupGroup(2)
	baseReq := LiveRequest{Operation: op, Group: group, SourceMember: 3}

	// Clock probe request/response round-trip and bit-flip rejection.
	probeRaw := AppendClockProbeRequest(baseReq)
	openedProbe, err := OpenClockProbeRequest(probeRaw[:])
	if err != nil || openedProbe != baseReq {
		t.Fatalf("OpenClockProbeRequest=%+v err=%v", openedProbe, err)
	}
	for idx := 0; idx < len(probeRaw); idx += 19 {
		corrupt := probeRaw
		corrupt[idx] ^= 1
		if _, err := OpenClockProbeRequest(corrupt[:]); !errors.Is(err, ErrLiveBackup) {
			t.Fatalf("corrupt clock probe req idx=%d err=%v", idx, err)
		}
	}

	probeRes := ClockProbeResult{
		CommitClock:     hlc.Timestamp{WallTime: 1_700_000_000_000_000_010, Logical: 4},
		ClosedTimestamp: hlc.Timestamp{WallTime: 1_700_000_000_000_000_005, Logical: 2},
		AsOfFloor:       hlc.Timestamp{WallTime: 1_700_000_000_000_000_001, Logical: 0},
		AsOfArmed:       true,
	}
	probeRespRaw, err := AppendClockProbeResponse(op, probeRes)
	if err != nil {
		t.Fatalf("AppendClockProbeResponse: %v", err)
	}
	openedProbeRes, err := OpenClockProbeResponse(probeRespRaw[:], op)
	if err != nil || openedProbeRes != probeRes {
		t.Fatalf("OpenClockProbeResponse=%+v err=%v", openedProbeRes, err)
	}
	for idx := 0; idx < len(probeRespRaw); idx += 13 {
		corrupt := probeRespRaw
		corrupt[idx] ^= 1
		if _, err := OpenClockProbeResponse(corrupt[:], op); !errors.Is(err, ErrLiveBackup) {
			t.Fatalf("corrupt clock probe resp idx=%d err=%v", idx, err)
		}
	}
	// Reject invalid clock probe states (zero CommitClock, Closed > Commit, Floor when disarmed).
	for _, bad := range []ClockProbeResult{
		{},
		{CommitClock: hlc.Timestamp{WallTime: 10}, ClosedTimestamp: hlc.Timestamp{WallTime: 20}},
		{CommitClock: hlc.Timestamp{WallTime: 10}, AsOfFloor: hlc.Timestamp{WallTime: 5}, AsOfArmed: false},
	} {
		if _, err := AppendClockProbeResponse(op, bad); !errors.Is(err, ErrLiveBackup) {
			t.Fatalf("invalid clock probe %+v accepted: err=%v", bad, err)
		}
	}

	// v2 consistent request/response round-trip (both explicit HLC and zero/latest).
	snapTS := hlc.Timestamp{WallTime: 1_700_000_000_100_000_000, Logical: 7}
	cutTS := hlc.Timestamp{WallTime: 1_700_000_000_200_000_000, Logical: 1}
	for _, ts := range []hlc.Timestamp{{}, snapTS} {
		creq := ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: ts}
		raw, err := AppendConsistentLiveRequest(creq)
		if err != nil {
			t.Fatalf("AppendConsistentLiveRequest(%v): %v", ts, err)
		}
		opened, err := OpenConsistentLiveRequest(raw[:])
		if err != nil || opened != creq {
			t.Fatalf("OpenConsistentLiveRequest=%+v err=%v", opened, err)
		}
		for idx := 0; idx < len(raw); idx += 23 {
			corrupt := raw
			corrupt[idx] ^= 1
			if _, err := OpenConsistentLiveRequest(corrupt[:]); !errors.Is(err, ErrLiveBackup) {
				t.Fatalf("corrupt v2 req idx=%d err=%v", idx, err)
			}
		}

		ccut := ConsistentGroupCut{Cut: backupCut(2), SnapshotTimestamp: ts, CutTimestamp: cutTS}
		respRaw, err := AppendConsistentLiveResponse(op, ccut)
		if err != nil {
			t.Fatalf("AppendConsistentLiveResponse(%v): %v", ts, err)
		}
		openedCut, err := OpenConsistentLiveResponse(respRaw[:], op)
		if err != nil || openedCut != ccut {
			t.Fatalf("OpenConsistentLiveResponse=%+v err=%v", openedCut, err)
		}
		for idx := 0; idx < len(respRaw); idx += 31 {
			corrupt := respRaw
			corrupt[idx] ^= 1
			if _, err := OpenConsistentLiveResponse(corrupt[:], op); !errors.Is(err, ErrLiveBackup) {
				t.Fatalf("corrupt v2 resp idx=%d err=%v", idx, err)
			}
		}
	}

	// Lagging CutTimestamp < SnapshotTimestamp must be rejected by both encoder and decoder.
	if _, err := AppendConsistentLiveResponse(op, ConsistentGroupCut{
		Cut: backupCut(2), SnapshotTimestamp: cutTS, CutTimestamp: snapTS,
	}); !errors.Is(err, ErrLiveBackup) {
		t.Fatalf("lagging cut accepted: err=%v", err)
	}

	// Refusal frame round-trip and typed error matching.
	errRaw, err := AppendConsistentLiveErrorResponse(op, ConsistentErrorHistoryUnavailable, snapTS)
	if err != nil {
		t.Fatalf("AppendConsistentLiveErrorResponse: %v", err)
	}
	remoteErr, err := OpenConsistentLiveErrorResponse(errRaw[:], op)
	if err != nil || remoteErr.Code != ConsistentErrorHistoryUnavailable || remoteErr.AvailableFloor != snapTS {
		t.Fatalf("OpenConsistentLiveErrorResponse=%+v err=%v", remoteErr, err)
	}
	if !errors.Is(remoteErr, ErrLiveBackup) || !errors.Is(remoteErr, ErrConsistentTimestamp) || !errors.Is(remoteErr, ErrConsistentHistoryUnavailable) {
		t.Fatalf("remoteErr Is() mismatch: %v", remoteErr)
	}
}

func TestLiveClientProbeClockAndExportAtRoundTripAndRefusal(t *testing.T) {
	payload := bytes.Repeat([]byte("consistent-v2"), 2048)
	op := filled32(11)
	group := backupGroup(2)
	baseReq := LiveRequest{Operation: op, Group: group, SourceMember: 3}
	snapTS := hlc.Timestamp{WallTime: 1_700_000_500_000_000_000, Logical: 2}
	cutTS := hlc.Timestamp{WallTime: 1_700_000_500_000_000_500, Logical: 0}
	cut := backupCut(2)
	cut.SourceMember = baseReq.SourceMember
	cut.ArtifactBytes = uint64(len(payload))
	cut.ArtifactHash = sha256.Sum256(payload)

	deadline := func() time.Time { return time.Now().Add(time.Second) }

	t.Run("probe clock", func(t *testing.T) {
		server, client := net.Pipe()
		want := ClockProbeResult{CommitClock: cutTS, ClosedTimestamp: snapTS, AsOfFloor: snapTS, AsOfArmed: true}
		done := make(chan error, 1)
		go func() {
			defer server.Close()
			var raw [ClockProbeRequestBytes]byte
			if _, err := io.ReadFull(server, raw[:]); err != nil {
				done <- err
				return
			}
			req, err := OpenClockProbeRequest(raw[:])
			if err != nil || req != baseReq {
				done <- errors.Join(ErrLiveBackup, err)
				return
			}
			resp, err := AppendClockProbeResponse(req.Operation, want)
			if err != nil {
				done <- err
				return
			}
			done <- writeFull(server, resp[:])
		}()
		lc := LiveClient{
			Open: func(context.Context) (rafttransport.PeerConnection, error) {
				return liveTestConnection{client}, nil
			},
			ReadDeadline:  deadline,
			WriteDeadline: deadline,
		}
		got, err := lc.ProbeClock(t.Context(), baseReq)
		if err != nil || got != want {
			t.Fatalf("ProbeClock=%+v err=%v", got, err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("export at success", func(t *testing.T) {
		server, client := net.Pipe()
		want := ConsistentGroupCut{Cut: cut, SnapshotTimestamp: snapTS, CutTimestamp: cutTS}
		done := make(chan error, 1)
		go func() {
			defer server.Close()
			var raw [ConsistentLiveRequestBytes]byte
			if _, err := io.ReadFull(server, raw[:]); err != nil {
				done <- err
				return
			}
			req, err := OpenConsistentLiveRequest(raw[:])
			if err != nil || req.LiveRequest != baseReq || req.SnapshotTimestamp != snapTS {
				done <- errors.Join(ErrLiveBackup, err)
				return
			}
			resp, err := AppendConsistentLiveResponse(req.Operation, want)
			if err != nil {
				done <- err
				return
			}
			if err := writeFull(server, resp[:]); err != nil {
				done <- err
				return
			}
			done <- writeFull(server, payload)
		}()
		lc := LiveClient{
			Open: func(context.Context) (rafttransport.PeerConnection, error) {
				return liveTestConnection{client}, nil
			},
			ReadDeadline:  deadline,
			WriteDeadline: deadline,
		}
		var out bytes.Buffer
		got, err := lc.ExportAt(t.Context(), ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: snapTS}, &out)
		if err != nil || got != want || !bytes.Equal(out.Bytes(), payload) {
			t.Fatalf("ExportAt=%+v bytes=%d err=%v", got, out.Len(), err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("export at pruned history refusal", func(t *testing.T) {
		server, client := net.Pipe()
		floor := cutTS
		done := make(chan error, 1)
		go func() {
			defer server.Close()
			var raw [ConsistentLiveRequestBytes]byte
			if _, err := io.ReadFull(server, raw[:]); err != nil {
				done <- err
				return
			}
			req, err := OpenConsistentLiveRequest(raw[:])
			if err != nil {
				done <- err
				return
			}
			frame, err := AppendConsistentLiveErrorResponse(req.Operation, ConsistentErrorHistoryUnavailable, floor)
			if err != nil {
				done <- err
				return
			}
			done <- writeFull(server, frame[:])
		}()
		lc := LiveClient{
			Open: func(context.Context) (rafttransport.PeerConnection, error) {
				return liveTestConnection{client}, nil
			},
			ReadDeadline:  deadline,
			WriteDeadline: deadline,
		}
		_, err := lc.ExportAt(t.Context(), ConsistentLiveRequest{LiveRequest: baseReq, SnapshotTimestamp: snapTS}, io.Discard)
		var remoteErr *ConsistentRemoteError
		if !errors.As(err, &remoteErr) || !errors.Is(err, ErrConsistentHistoryUnavailable) || remoteErr.AvailableFloor != floor {
			t.Fatalf("refusal err=%v remote=%+v", err, remoteErr)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

func TestBackupRepositoryConsistentSummaryIdempotencyAndTamperRefusal(t *testing.T) {
	dir := t.TempDir()
	payloads := [][]byte{bytes.Repeat([]byte{0x55}, 4096), bytes.Repeat([]byte{0x66}, 6144)}
	groups := []raftmember.GroupKey{backupGroup(1), backupGroup(2)}
	authority := CatalogCut{Generation: 21, Digest: filled32(22), PolicyGeneration: 23, Groups: groups}
	t1 := hlc.Timestamp{WallTime: 1_700_000_000_010_000_000, Logical: 1}
	t2 := hlc.Timestamp{WallTime: 1_700_000_000_020_000_000, Logical: 4}
	op := filled32(88)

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

	repo, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatal(err)
	}
	cc, err := repo.CollectConsistentLive(t.Context(), op, authority, hlc.Timestamp{}, sources, acceptCuts)
	if err != nil {
		t.Fatalf("CollectConsistentLive: %v", err)
	}

	// List() must surface consistent=true and snapshot_timestamp=t2.
	summaries, err := repo.List()
	if err != nil || len(summaries) != 1 || !summaries[0].Consistent || summaries[0].SnapshotTimestamp != t2 {
		t.Fatalf("List()=%+v err=%v", summaries, err)
	}

	// Idempotent replay succeeds without calling exporters again and refuses mismatched explicit timestamps.
	replayed, err := repo.CollectConsistentLive(t.Context(), op, authority, hlc.Timestamp{}, sources, acceptCuts)
	if err != nil || replayed.Digest != cc.Digest || replayed.SnapshotTimestamp != t2 {
		t.Fatalf("idempotent replay=%+v err=%v", replayed, err)
	}
	if _, err := repo.CollectConsistentLive(t.Context(), op, authority, t1, sources, acceptCuts); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("mismatched replay err=%v, want ErrConsistentTimestamp", err)
	}

	// VerifyConsistentSidecarIfPresent succeeds while intact.
	verified, ok, err := repo.VerifyConsistentSidecarIfPresent(cc.Certificate)
	if err != nil || !ok || verified.Digest != cc.Digest {
		t.Fatalf("VerifyConsistentSidecarIfPresent=(%+v, %v, %v)", verified, ok, err)
	}

	// Tamper with sidecar on disk while repository is open -> VerifyConsistentSidecarIfPresent AND OpenBackupArtifact fail closed!
	sidecarPath := filepath.Join(dir, consistentSidecarName(cc.Certificate.Digest))
	origSidecar, err := os.ReadFile(sidecarPath)
	if err != nil {
		t.Fatal(err)
	}
	tampered := append([]byte(nil), origSidecar...)
	tampered[len(tampered)-1] ^= 0xff
	if err := os.WriteFile(sidecarPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.VerifyConsistentSidecarIfPresent(cc.Certificate); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("tampered VerifyConsistentSidecarIfPresent err=%v, want ErrConsistentTimestamp", err)
	}
	if _, err := repo.OpenBackupArtifact(t.Context(), op, groups[0]); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("tampered OpenBackupArtifact err=%v, want ErrConsistentTimestamp", err)
	}

	// Deleting sidecar while open also fails closed!
	if err := os.Remove(sidecarPath); err != nil {
		t.Fatal(err)
	}
	if _, _, err := repo.VerifyConsistentSidecarIfPresent(cc.Certificate); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("missing sidecar err=%v, want ErrConsistentTimestamp", err)
	}
	if _, err := repo.OpenBackupArtifact(t.Context(), op, groups[0]); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("missing sidecar OpenBackupArtifact err=%v, want ErrConsistentTimestamp", err)
	}

	// Restore valid sidecar, close, reopen -> List() preserves Consistent and SnapshotTimestamp.
	if err := os.WriteFile(sidecarPath, origSidecar, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := repo.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenBackupRepository(dir, repositoryLimits())
	if err != nil {
		t.Fatalf("reopen valid: %v", err)
	}
	reopenedSummaries, err := reopened.List()
	if err != nil || len(reopenedSummaries) != 1 || !reopenedSummaries[0].Consistent || reopenedSummaries[0].SnapshotTimestamp != t2 {
		t.Fatalf("reopened List()=%+v err=%v", reopenedSummaries, err)
	}
	if err := reopened.Close(); err != nil {
		t.Fatal(err)
	}

	// Tamper sidecar while closed -> OpenBackupRepository refuses to open!
	if err := os.WriteFile(sidecarPath, tampered, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBackupRepository(dir, repositoryLimits()); !errors.Is(err, ErrConsistentTimestamp) {
		t.Fatalf("reopen tampered err=%v, want ErrConsistentTimestamp", err)
	}
}
