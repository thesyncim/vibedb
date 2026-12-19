package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

type rf3BackupPipeConn struct{ net.Conn }

func (rf3BackupPipeConn) PeerIdentity() rafttransport.PeerIdentity {
	return rafttransport.PeerIdentity{Node: rafttransport.NodeID{7}}
}
func (rf3BackupPipeConn) PeerKeyDigest() [32]byte { return [32]byte{} }
func (rf3BackupPipeConn) TrafficClass() rafttransport.TrafficClass {
	return rafttransport.TrafficShardControl
}

// collectExplicitRF3Backup runs one consistent backup at an explicit
// timestamp through the shipped shard readers, the backup wire service and
// the repository coordinator, exactly as the gateway drives it.
func collectExplicitRF3Backup(t *testing.T, g *rf3BackupTestGroup, label string, at int64) (clusterbackup.ConsistentCertificate, error) {
	t.Helper()
	deadline := func() time.Time { return time.Now().Add(5 * time.Second) }
	service, err := clusterbackupservice.New(clusterbackupservice.Options{
		Owner:            g,
		ReadSnapshotAsOf: readRF3BackupAsOfSnapshot(g, g.history),
		ReadClock:        readRF3BackupClock(g.history),
		Authorize:        func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
		ReadDeadline:     deadline, WriteDeadline: deadline,
		ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
		MaxConcurrent: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	client := clusterbackup.LiveClient{
		Open: func(ctx context.Context) (rafttransport.PeerConnection, error) {
			server, local := net.Pipe()
			go func() { _ = service.Serve(ctx, rf3BackupPipeConn{server}) }()
			return rf3BackupPipeConn{local}, nil
		},
		ReadDeadline: deadline, WriteDeadline: deadline,
	}
	operation := sha256.Sum256([]byte(label))
	repository, err := clusterbackup.OpenBackupRepository(filepath.Join(t.TempDir(), "repository"),
		clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repository.Close() })
	request := clusterbackup.LiveRequest{Operation: operation, Group: g.group, SourceMember: g.member}
	source := clusterbackup.ConsistentArtifactSource{
		Group: g.group, SourceMember: g.member, Exporter: client,
		ProbeClock: func(ctx context.Context) (clusterbackup.ClockProbeResult, error) {
			return client.ProbeClock(ctx, request)
		},
	}
	authority := clusterbackup.CatalogCut{Generation: 1, Digest: [32]byte{1}, PolicyGeneration: 1, Groups: []raftmember.GroupKey{g.group}}
	return repository.CollectConsistentLive(t.Context(), operation, authority, rf3BackupTS(at),
		[]clusterbackup.ConsistentArtifactSource{source},
		func(context.Context, []clusterbackup.GroupCut) error { return nil })
}

// TestRF3ExplicitTimestampBackupArmsHistory pins that a backup at an explicit
// timestamp arms each group's AS OF window itself: on a group nothing else
// armed, a timestamp at or above the group's clock is exported rewound to it,
// and one below the retained floor is refused up front naming the floor.
func TestRF3ExplicitTimestampBackupArmsHistory(t *testing.T) {
	t.Run("at or above the clock", func(t *testing.T) {
		g := newRF3BackupTestGroup(t, rf3BackupTS(1_000))
		// The closure wait's stale-read tick moves the group past the
		// requested timestamp, so the export must rewind through the window.
		g.nudgeTo = rf3BackupTS(3_000)
		cc, err := collectExplicitRF3Backup(t, g, "explicit-future", 2_000)
		if err != nil {
			t.Fatalf("explicit backup on a group nothing armed: %v", err)
		}
		if cc.SnapshotTimestamp != rf3BackupTS(2_000) || len(cc.GroupTimestamps) != 1 || cc.GroupTimestamps[0] != rf3BackupTS(3_000) {
			t.Fatalf("certificate snapshot=%v groups=%v", cc.SnapshotTimestamp, cc.GroupTimestamps)
		}
	})
	t.Run("below retained history", func(t *testing.T) {
		g := newRF3BackupTestGroup(t, rf3BackupTS(1_000))
		_, err := collectExplicitRF3Backup(t, g, "explicit-past", 500)
		if !errors.Is(err, clusterbackup.ErrConsistentHistoryUnavailable) ||
			!strings.Contains(err.Error(), "retained history floor "+rf3BackupTS(1_000).String()) {
			t.Fatalf("explicit backup below the floor = %v, want history unavailable naming floor 1000", err)
		}
		if g.nudges != 0 {
			t.Fatalf("refused backup still exported (nudges=%d)", g.nudges)
		}
	})
}
