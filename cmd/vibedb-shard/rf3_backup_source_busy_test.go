package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/clusterbackupservice"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// rf3BackupNode is one shard process hosting several groups behind a single
// backup service, as a node leading several exported groups does.
type rf3BackupNode struct {
	groups map[raftmember.GroupKey]*rf3BackupTestGroup
}

func (n *rf3BackupNode) Probe(ctx context.Context, group raftmember.GroupKey) (raftservice.ServingState, error) {
	g, ok := n.groups[group]
	if !ok {
		return raftservice.ServingState{}, raftservice.ErrInvalidOwner
	}
	return g.Probe(ctx, group)
}

func (n *rf3BackupNode) ReadLinearizableSnapshot(
	context.Context, raftservice.LinearizableSnapshotRequest,
) (*raftservice.LinearizableSnapshotCut, error) {
	return nil, errors.New("unexpected latest-state backup read")
}

func (n *rf3BackupNode) history(group raftmember.GroupKey) rf3BackupHistory {
	if g, ok := n.groups[group]; ok {
		return g.history(group)
	}
	return nil
}

func (n *rf3BackupNode) NudgeClosedTimestamp(context.Context, raftservice.ServingState) {}

func (n *rf3BackupNode) ReadSnapshot(
	ctx context.Context, state raftservice.ServingState,
) (*replicatedstate.ReadSnapshot, func() error, error) {
	return n.groups[state.Identity.Group].ReadSnapshot(ctx, state)
}

// TestRF3BackupWaitsForTheShardsStreamSlots pins that a node leading more
// concurrently exported groups than its backup service admits does not fail
// the backup: exports beyond the admitted streams wait for a slot instead of
// being refused.
func TestRF3BackupWaitsForTheShardsStreamSlots(t *testing.T) {
	const admitted, groups = 2, 3
	clock := rf3BackupTS(1_000)
	node := &rf3BackupNode{groups: map[raftmember.GroupKey]*rf3BackupTestGroup{}}
	var keys []raftmember.GroupKey
	var members []uint64
	for i := range groups {
		g := newRF3BackupTestGroupWithID(t, clock, byte(30+20*i))
		node.groups[g.group] = g
		keys = append(keys, g.group)
		members = append(members, g.member)
	}

	// Hold the admitted exports inside the shard until a further export has
	// reached the service, so the streams genuinely overlap.
	release := make(chan struct{})
	var entered sync.WaitGroup
	entered.Add(admitted)
	var enteredOnce [groups]sync.Once
	readAsOf := readRF3BackupAsOfSnapshot(node, node.history)
	deadline := func() time.Time { return time.Now().Add(10 * time.Second) }
	var service *clusterbackupservice.Service
	service, err := clusterbackupservice.New(clusterbackupservice.Options{
		Owner: node,
		ReadSnapshotAsOf: func(ctx context.Context, request clusterbackupservice.AsOfSnapshotRequest) (*clusterbackupservice.AsOfSnapshotCut, error) {
			for i, key := range keys {
				if key == request.Fence.Group {
					enteredOnce[i].Do(func() {
						select {
						case <-release:
						default:
							entered.Done()
							<-release
						}
					})
				}
			}
			return readAsOf(ctx, request)
		},
		ReadClock:     readRF3BackupClock(node.history),
		Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
		ChunkBytes:    replicatedstate.MinSnapshotArtifactChunkBytes,
		MaxConcurrent: admitted,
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
	go func() {
		entered.Wait()
		// Every probe (one per group) and the two held exports have been
		// served or admitted; wait until a third export reached the service.
		for service.Metrics().Requests < groups+admitted+1 {
			time.Sleep(time.Millisecond)
		}
		close(release)
	}()

	operation := sha256.Sum256([]byte("backup-source-slots"))
	repository, err := clusterbackup.OpenBackupRepository(filepath.Join(t.TempDir(), "repository"),
		clusterbackup.RepositoryLimits{MaxBackups: 4, MaxArtifacts: 8, MaxArtifactBytes: 4 << 20, MaxDiskBytes: 16 << 20})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = repository.Close() })
	sources := make([]clusterbackup.ConsistentArtifactSource, groups)
	for i := range groups {
		request := clusterbackup.LiveRequest{Operation: operation, Group: keys[i], SourceMember: members[i]}
		sources[i] = clusterbackup.ConsistentArtifactSource{
			Group: keys[i], SourceMember: members[i], Exporter: client,
			ProbeClock: func(ctx context.Context) (clusterbackup.ClockProbeResult, error) {
				return client.ProbeClock(ctx, request)
			},
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	authority := clusterbackup.CatalogCut{Generation: 1, Digest: [32]byte{1}, PolicyGeneration: 1, Groups: keys}
	cc, err := repository.CollectConsistentLive(ctx, operation, authority, rf3BackupTS(1_000), sources,
		func(context.Context, []clusterbackup.GroupCut) error { return nil })
	if err != nil {
		t.Fatalf("backup of %d groups through %d admitted streams: %v", groups, admitted, err)
	}
	if len(cc.GroupTimestamps) != groups {
		t.Fatalf("certificate covers %d groups, want %d", len(cc.GroupTimestamps), groups)
	}
}
