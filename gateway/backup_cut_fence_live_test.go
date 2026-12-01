package gateway

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

// TestBackupCutFencesMatchLiveCatalogRoutes exports a real linearizable cut
// from every group of a live two-group RF3 cluster at rest and proves each cut's
// ownership epoch, owned range, and schema generation equal the catalog route
// the backup would certify. A mismatch at rest would make every backup fail.
func TestBackupCutFencesMatchLiveCatalogRoutes(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	snapshot := h.holder.Current()
	// The harness catalog has no request-ledger topology, so it cannot certify
	// a backup; its replicated routes are the ones BackupCatalogCut would use.
	routes := make([]ReplicatedRoute, snapshot.ReplicatedRouteCount())
	for index := range routes {
		route, ok := snapshot.ReplicatedRouteAt(index, nil)
		if !ok {
			t.Fatal("missing replicated route")
		}
		routes[index] = route
	}
	var err error
	cuts := make([]clusterbackup.GroupCut, len(routes))
	for index, route := range routes {
		var group *liveRF3ShardGroup
		for _, candidate := range []*liveRF3ShardGroup{h.left, h.right} {
			if candidate.group == route.Group {
				group = candidate
			}
		}
		if group == nil {
			t.Fatalf("route %s/%s has no live group", route.Distribution, route.Shard)
		}
		cuts[index] = exportLiveBackupCut(t, group)
	}
	if err = CheckBackupCutFences(snapshot, routes, cuts); err != nil {
		t.Fatalf("live cuts disagree with their catalog routes at rest: %v", err)
	}
	moved := cuts[0]
	moved.OwnershipEpoch++
	if err = CheckBackupCutFences(snapshot, routes, append([]clusterbackup.GroupCut{moved}, cuts[1:]...)); !errors.Is(err, ErrBackupCatalogDrift) {
		t.Fatalf("moved ownership accepted: %v", err)
	}
}

func exportLiveBackupCut(t *testing.T, group *liveRF3ShardGroup) clusterbackup.GroupCut {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for member, owner := range group.owners {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
			state, err := owner.Probe(ctx, group.group)
			if err != nil || state.Status.LeaderID != state.Identity.MemberID {
				cancel()
				continue
			}
			snapshotCut, err := owner.ReadLinearizableSnapshot(ctx, raftservice.LinearizableSnapshotRequest{
				Fence: state.Fence(), Capability: serviceauthz.CapabilityBackup})
			if err != nil {
				cancel()
				continue
			}
			cut, _, err := clusterbackup.ExportLinearizableGroupCut(io.Discard, snapshotCut.Snapshot(), group.group,
				uint64(member+1), replicatedstate.DefaultSnapshotArtifactChunkBytes,
				make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes))
			closeErr := snapshotCut.Close()
			cancel()
			if err != nil || closeErr != nil {
				t.Fatalf("export %s: %v %v", group.shard, err, closeErr)
			}
			return cut
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("group %s elected no leader", group.shard)
	return clusterbackup.GroupCut{}
}
