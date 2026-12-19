package clusterbackupservice

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// blockingOwner holds the first Probe until released, keeping one backup
// stream slot in use.
type blockingOwner struct {
	entered chan struct{}
	release chan struct{}
}

func (o blockingOwner) Probe(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
	o.entered <- struct{}{}
	<-o.release
	return raftservice.ServingState{}, errors.New("released")
}

func (blockingOwner) ReadLinearizableSnapshot(context.Context, raftservice.LinearizableSnapshotRequest) (*raftservice.LinearizableSnapshotCut, error) {
	return nil, errors.New("not implemented")
}

// TestServiceAnswersEveryRequestKindBusyWhenSlotsAreFull pins the typed
// busy refusal: with every stream slot in use, a v1 export, a v2 export and
// a clock probe are each refused with ErrSourceBusy before any artifact byte,
// so the coordinator can wait and retry rather than see a closed connection.
func TestServiceAnswersEveryRequestKindBusyWhenSlotsAreFull(t *testing.T) {
	owner := blockingOwner{entered: make(chan struct{}, 1), release: make(chan struct{})}
	deadline := func() time.Time { return time.Now().Add(2 * time.Second) }
	svc, err := New(Options{
		Owner:         owner,
		Authorize:     func(rafttransport.PeerIdentity, clusterbackup.LiveRequest) bool { return true },
		ReadDeadline:  deadline,
		WriteDeadline: deadline,
		ChunkBytes:    64 << 10,
		MaxConcurrent: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	client, _ := makePipedLiveClient(t, svc, rafttransport.PeerIdentity{Node: rafttransport.NodeID{7}})
	request := clusterbackup.LiveRequest{Operation: [32]byte{1}, Group: raftmember.GroupKey{
		ClusterID: [16]byte{1}, ClusterIncarnation: [16]byte{2}, TopologyRecoveryEpoch: 3,
		ShardIncarnation: [16]byte{4}, GroupID: [16]byte{5},
	}, SourceMember: 1}
	held := make(chan error, 1)
	go func() {
		_, err := client.Export(context.Background(), request, &bytes.Buffer{})
		held <- err
	}()
	select {
	case <-owner.entered:
	case err := <-held:
		t.Fatalf("held export returned before taking a slot: %v", err)
	}

	var artifact bytes.Buffer
	if _, err := client.Export(t.Context(), request, &artifact); !errors.Is(err, clusterbackup.ErrSourceBusy) || artifact.Len() != 0 {
		t.Fatalf("v1 export with slots full = %v (%d bytes), want ErrSourceBusy", err, artifact.Len())
	}
	if _, err := client.ExportAt(t.Context(), clusterbackup.ConsistentLiveRequest{LiveRequest: request}, &artifact); !errors.Is(err, clusterbackup.ErrSourceBusy) ||
		errors.Is(err, clusterbackup.ErrConsistentTimestamp) || artifact.Len() != 0 {
		t.Fatalf("v2 export with slots full = %v (%d bytes), want ErrSourceBusy only", err, artifact.Len())
	}
	if _, err := client.ProbeClock(t.Context(), request); !errors.Is(err, clusterbackup.ErrSourceBusy) {
		t.Fatalf("clock probe with slots full = %v, want ErrSourceBusy", err)
	}
	close(owner.release)
	if err := <-held; err == nil || errors.Is(err, clusterbackup.ErrSourceBusy) {
		t.Fatalf("held export = %v, want its own failure", err)
	}
}
