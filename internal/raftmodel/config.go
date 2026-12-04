// Package raftmodel defines VibeDB's executable Raft integration model.
package raftmodel

import raft "go.etcd.io/raft/v3"

// These limits are deliberately finite per Raft group. They are admission and
// batching limits, not wire-format validation: the command codec and transport
// must independently reject oversized input before it reaches the Raft core.
const (
	HeartbeatTick = 1
	ElectionTick  = 10

	MaxSizePerMsg             = 1 << 20
	MaxCommittedSizePerReady  = 4 << 20
	MaxUncommittedEntriesSize = 64 << 20
	MaxInflightMsgs           = 64
	MaxInflightBytes          = 8 << 20

	// GroupBaseBytes is the baseline Raft group state reservation charged when
	// a group opens on a node with a finite memory plan (recovery-safe via
	// ReserveAtLeast). Dynamic inflight proposal batches are additionally
	// reserved from ShareRaft via TryReserve while buffered in Raft.
	GroupBaseBytes = 512 << 10

	// GroupWorstCaseBytes is the memory one RF3 group's Raft buffers can hold
	// at once under these limits, as its leader: the uncommitted log tail,
	// one committed Ready batch, and a full inflight window to each of two
	// followers.
	GroupWorstCaseBytes = MaxUncommittedEntriesSize + MaxCommittedSizePerReady + 2*MaxInflightBytes
)

// NewConfig returns the audited baseline configuration for one Raft member.
// ID, storage, and the durable applied index are member state; changing any
// other field is a core-selection change and must update the field-locking
// tests and docs/operations/distributed.md together.
//
// raft.NewRawNode validates ID, storage, and the relationships between these
// settings. Keeping validation at that boundary avoids duplicating upstream's
// reserved-ID and configuration rules here.
func NewConfig(id uint64, storage raft.Storage, applied uint64) raft.Config {
	return newConfig(id, storage, applied, false)
}

// newAsyncConfig selects upstream's ordered local-storage message protocol.
// It is kept private so callers cannot accidentally combine the asynchronous
// Ready contract with the synchronous Node lifecycle.
func newAsyncConfig(id uint64, storage raft.Storage, applied uint64) raft.Config {
	return newConfig(id, storage, applied, true)
}

func newConfig(id uint64, storage raft.Storage, applied uint64, async bool) raft.Config {
	return raft.Config{
		ID:                          id,
		ElectionTick:                ElectionTick,
		HeartbeatTick:               HeartbeatTick,
		Storage:                     storage,
		Applied:                     applied,
		AsyncStorageWrites:          async,
		MaxSizePerMsg:               MaxSizePerMsg,
		MaxCommittedSizePerReady:    MaxCommittedSizePerReady,
		MaxUncommittedEntriesSize:   MaxUncommittedEntriesSize,
		MaxInflightMsgs:             MaxInflightMsgs,
		MaxInflightBytes:            MaxInflightBytes,
		CheckQuorum:                 true,
		PreVote:                     true,
		ReadOnlyOption:              raft.ReadOnlySafe,
		Logger:                      raftLogger,
		DisableProposalForwarding:   true,
		DisableConfChangeValidation: false,
		StepDownOnRemoval:           true,
		TraceLogger:                 nil,
	}
}
