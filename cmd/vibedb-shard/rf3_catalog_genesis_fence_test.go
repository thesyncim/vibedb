package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A restarted catalog voter re-runs the genesis initializer while the running
// cluster moves the catalog group. The initializer probes its owner, then
// reads the reserved relation under that probe's fence; a membership command
// of the move applies in between, and the owner refuses the read as a stale
// fence. Genesis committed long before (a move needs the catalog), so this is
// not a failure of genesis: the next attempt re-probes the moved fence and
// verifies the existing catalog. The process must not exit.
func TestRF3CatalogGenesisReobservesAFenceMovedByACatalogMove(t *testing.T) {
	localNode := rafttransport.NodeID{1}
	identity, state, config := rf3CatalogGenesisExistingFixture(t, localNode)
	startupCommand := state.Command
	owner := state // the owner's live state; the move advances its command
	cut := rf3CatalogGenesisExistingCutFixture(t, localNode, gateway.NodeActive)
	attempts, staleReads := 0, 0
	initialize := func(ctx context.Context) error {
		attempts++
		return initializeRF3CatalogGenesisWithReaders(ctx, config, nil, localNode, identity, startupCommand,
			func(context.Context, raftmember.GroupKey) (raftservice.ServingState, error) {
				probed := owner
				if attempts == 1 {
					// The move's next membership command applies right after
					// this probe.
					owner.Command.ReplicaSetVersion++
				}
				return probed, nil
			},
			func(_ context.Context, fence raftservice.ServingFence, _ replication.RelationID) (bool, bool, int, error) {
				if fence != owner.Fence() {
					staleReads++
					return false, false, 0, fmt.Errorf("catalog relation read: %w", raftservice.ErrServingFence)
				}
				return true, true, 3, nil
			},
			func(context.Context, gateway.FrontendDrainRuntimeCatalogRoute) (gateway.FrontendDrainRuntimeCut, error) {
				return cut, nil
			})
	}
	// This replica is not retired: finish returns every failure unchanged.
	finish := func(_ context.Context, err error) error { return err }
	if err := runRF3CatalogGenesis(t.Context(), initialize, finish); err != nil {
		t.Fatalf("genesis exited on a moved fence: %v", err)
	}
	if attempts != 2 || staleReads != 1 {
		t.Fatalf("attempts=%d stale reads=%d", attempts, staleReads)
	}
}

// A catalog self-move that retires this replica leaves its runtime refusing
// every fence until it is removed. Once the durable retirement of this exact
// storage identity exists, genesis is settled here; before that the
// initializer keeps observing.
func TestRF3CatalogGenesisSettlesWhenARetiringReplicaIsDurablyRetired(t *testing.T) {
	journal, err := replicaaction.OpenFileJournal(t.TempDir(), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	record := rf3RetirementRecoveryRecord(rf3RecoveryEnrollmentIntent())
	if err = journal.PublishReplicaAction(t.Context(), 0, record); err != nil {
		t.Fatal(err)
	}
	fence := record.Request.Fence
	identity := raftmember.RuntimeIdentity{Group: fence.Group, MemberID: fence.MemberID,
		StoreID: fence.StoreID, AllocationGeneration: fence.AllocationGeneration, NodeIncarnation: 4}
	attempts := 0
	initialize := func(context.Context) error {
		attempts++
		if attempts == 2 {
			// The source durably authorizes its retirement.
			authorized := record
			authorized.Revision, authorized.State = 2, replicaaction.RetirementAuthorized
			if err := journal.PublishReplicaAction(t.Context(), 1, authorized); err != nil {
				t.Fatal(err)
			}
		}
		return fmt.Errorf("existing catalog read: %w", raftservice.ErrServingFence)
	}
	err = runRF3CatalogGenesis(t.Context(), initialize, func(ctx context.Context, err error) error {
		return finishRF3CatalogGenesis(ctx, journal, identity, err)
	})
	if err != nil || attempts != 2 {
		t.Fatalf("retired replica genesis err=%v attempts=%d", err, attempts)
	}
}

func TestRF3CatalogGenesisStillFailsOnUnprovenAbsenceAndTerminalErrors(t *testing.T) {
	journal, err := replicaaction.OpenFileJournal(t.TempDir(), 8)
	if err != nil {
		t.Fatal(err)
	}
	defer journal.Close()
	identity := raftmember.RuntimeIdentity{Group: raftmember.GroupKey{GroupID: [16]byte{9}}, MemberID: 2,
		StoreID: [16]byte{3}, AllocationGeneration: 4, NodeIncarnation: 5}
	for _, cause := range []error{multiraft.ErrGroupNotFound, errRF3CatalogGenesis} {
		attempts := 0
		err := runRF3CatalogGenesis(t.Context(), func(context.Context) error {
			attempts++
			return cause
		}, func(ctx context.Context, err error) error {
			return finishRF3CatalogGenesis(ctx, journal, identity, err)
		})
		if !errors.Is(err, cause) || attempts != 1 {
			t.Fatalf("%v: err=%v attempts=%d", cause, err, attempts)
		}
	}
}
