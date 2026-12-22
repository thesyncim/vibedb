package raftmodel

import (
	"errors"
	"fmt"

	pb "go.etcd.io/raft/v3/raftpb"
)

func (n *Node) acceptNormalPublication(meta ApplyMeta, noop bool, returned Publication) error {
	previous := n.published
	if err := n.validateObservedPublication(meta.Index, returned); err != nil {
		return err
	}
	if !EqualConfState(returned.ConfState, previous.ConfState) {
		return errors.New("normal entry changed ConfState")
	}
	if returned.ReplicaSetVersion != previous.ReplicaSetVersion {
		return errors.New("normal entry changed ReplicaSetVersion")
	}
	if noop && returned.DataChainDigest != previous.DataChainDigest {
		return errors.New("no-op entry changed data-chain digest")
	}
	// Publication.ConfState is state-machine-owned immutable data. Normal
	// entries cannot replace it, so retain the borrowed identity instead of
	// reflect-cloning the same membership on every apply batch.
	n.published = returned
	n.digests.applied(n, returned.Applied, [][32]byte{returned.DataChainDigest})
	return nil
}

func (n *Node) acceptNormalBatchPublication(
	entries []NormalApply,
	witnesses [][32]byte,
	applied int,
	returned Publication,
) error {
	previous := n.published
	final := entries[applied-1].Meta
	if err := n.validateObservedPublication(final.Index, returned); err != nil {
		return err
	}
	if !EqualConfState(returned.ConfState, previous.ConfState) {
		return errors.New("normal batch changed ConfState")
	}
	if returned.ReplicaSetVersion != previous.ReplicaSetVersion {
		return errors.New("normal batch changed ReplicaSetVersion")
	}
	if err := validateNormalBatchDataChainWitnesses(
		previous.DataChainDigest, entries, applied, witnesses, returned,
	); err != nil {
		return err
	}
	for index := applied; index < len(entries); index++ {
		if witnesses[index] != ([32]byte{}) {
			return fmt.Errorf("normal-batch unselected witness %d is nonzero", index)
		}
	}
	n.published = returned
	n.digests.applied(n, returned.Applied, witnesses[:applied])
	return nil
}

func (n *Node) acceptConfigurationPublication(meta ApplyMeta, state *pb.ConfState, returned Publication) error {
	previous := n.published
	if err := n.validateObservedPublication(meta.Index, returned); err != nil {
		return err
	}
	if !EqualConfState(returned.ConfState, state) {
		return errors.New("configuration publication differs from core ConfState")
	}
	if returned.ConfState.GetAutoLeave() {
		return &UnsupportedError{Feature: "automatic joint consensus publication"}
	}
	if returned.ReplicaSetVersion != meta.Index {
		return fmt.Errorf("ReplicaSetVersion %d differs from configuration index %d", returned.ReplicaSetVersion, meta.Index)
	}
	if returned.DataChainDigest != previous.DataChainDigest {
		return errors.New("configuration entry changed data-chain digest")
	}
	n.published = returned
	n.digests.applied(n, returned.Applied, [][32]byte{returned.DataChainDigest})
	return nil
}

func (n *Node) acceptSnapshotPublication(index uint64, state *pb.ConfState, returned Publication) error {
	previous := n.published
	if err := n.validateObservedPublication(index, returned); err != nil {
		return err
	}
	if returned.ConfState == nil || returned.ConfState.Equivalent(state) != nil {
		return errors.New("snapshot publication differs from snapshot ConfState")
	}
	if returned.ReplicaSetVersion < previous.ReplicaSetVersion {
		return errors.New("snapshot regressed ReplicaSetVersion")
	}
	if returned.ReplicaSetVersion == 0 && confStateHasMembers(returned.ConfState) {
		return errors.New("snapshot published a nonempty ConfState with zero ReplicaSetVersion")
	}
	if returned.ReplicaSetVersion > index {
		return errors.New("snapshot ReplicaSetVersion exceeds snapshot index")
	}
	n.published = returned
	n.digests.applied(n, returned.Applied, [][32]byte{returned.DataChainDigest})
	return nil
}

func (n *Node) validateObservedPublication(index uint64, returned Publication) error {
	if returned.CommitClock.Less(n.published.CommitClock) {
		return fmt.Errorf("returned commit clock %s regresses %s", returned.CommitClock, n.published.CommitClock)
	}
	if returned.ClosedTimestamp.Less(n.published.ClosedTimestamp) {
		return fmt.Errorf("returned closed timestamp %s regresses %s",
			returned.ClosedTimestamp, n.published.ClosedTimestamp)
	}
	if returned.CommitClock.Less(returned.ClosedTimestamp) {
		return fmt.Errorf("returned closed timestamp %s exceeds commit clock %s",
			returned.ClosedTimestamp, returned.CommitClock)
	}
	if returned.Applied != index {
		return fmt.Errorf("returned publication index %d, want %d", returned.Applied, index)
	}
	if applied := n.machine.Applied(); applied != index {
		return fmt.Errorf("state machine applied index %d, want %d", applied, index)
	}
	observed := n.machine.Published()
	if !equalPublication(returned, observed) {
		return errors.New("returned publication differs from reader-visible publication")
	}
	return nil
}

func clonePublication(publication Publication) Publication {
	publication.ConfState = cloneConfState(publication.ConfState)
	return publication
}

func cloneConfState(state *pb.ConfState) *pb.ConfState {
	return CloneConfState(state)
}

func confStateHasMembers(state *pb.ConfState) bool {
	return state != nil && (len(state.GetVoters()) != 0 || len(state.GetVotersOutgoing()) != 0 ||
		len(state.GetLearners()) != 0 || len(state.GetLearnersNext()) != 0)
}

func equalPublication(left, right Publication) bool {
	return left.Applied == right.Applied &&
		left.DataChainDigest == right.DataChainDigest &&
		left.ReplicaSetVersion == right.ReplicaSetVersion &&
		left.CommitClock == right.CommitClock &&
		left.ClosedTimestamp == right.ClosedTimestamp &&
		EqualConfState(left.ConfState, right.ConfState)
}
