package main

import (
	"context"
	"encoding/hex"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

// rf3TransportStatsProvider is intentionally narrower than the peer runtime:
// diagnostics can observe detached transport counters without gaining a
// queueing or lifecycle capability.
type rf3TransportStatsProvider interface {
	TransportStats(rafttransport.NodeID) (rafttransport.PeerStats, error)
}

// rf3DiagnosticTransportFailure is the JSON-safe projection of one transport
// worker's last failure. It retains routing and Raft progress metadata plus a
// stable cause class, never an error string, endpoint, payload, or credential.
type rf3DiagnosticTransportFailure struct {
	NodeID      string                              `json:"node_id"`
	Phase       string                              `json:"phase"`
	Cause       string                              `json:"cause"`
	Group       rf3DiagnosticAuthorityGroupIdentity `json:"group"`
	From        uint64                              `json:"from"`
	To          uint64                              `json:"to"`
	Version     uint64                              `json:"version"`
	Kind        string                              `json:"kind"`
	MessageType int32                               `json:"message_type"`
	Index       uint64                              `json:"index"`
	Term        uint64                              `json:"term"`
}

type rf3DiagnosticPeerTransport struct {
	NodeID         string `json:"node_id"`
	QueuedFrames   int    `json:"queued_frames"`
	QueuedBytes    int64  `json:"queued_bytes"`
	ReservedFrames int    `json:"reserved_frames"`
	ReservedBytes  int64  `json:"reserved_bytes"`
	DialAttempts   uint64 `json:"dial_attempts"`
	DialFailures   uint64 `json:"dial_failures"`
	WriteFailures  uint64 `json:"write_failures"`
	Connections    uint64 `json:"connections"`
	SentFrames     uint64 `json:"sent_frames"`
	SentBytes      uint64 `json:"sent_bytes"`
}

type rf3DiagnosticMemberProgress struct {
	MemberID        uint64 `json:"member_id"`
	Found           bool   `json:"found"`
	Match           uint64 `json:"match"`
	Next            uint64 `json:"next"`
	PendingSnapshot uint64 `json:"pending_snapshot"`
	State           string `json:"state,omitempty"`
	InflightCount   int    `json:"inflight_count,omitempty"`
	InflightFull    bool   `json:"inflight_full,omitempty"`
	Learner         bool   `json:"learner"`
	RecentActive    bool   `json:"recent_active"`
	FlowPaused      bool   `json:"flow_paused"`
}

type rf3DiagnosticRaftGroup struct {
	Identity             rf3DiagnosticAuthorityRuntimeIdentity `json:"identity"`
	StatusAvailable      bool                                  `json:"status_available"`
	MemberID             uint64                                `json:"member_id"`
	LeaderID             uint64                                `json:"leader_id"`
	Term                 uint64                                `json:"term"`
	Commit               uint64                                `json:"commit"`
	Applied              uint64                                `json:"applied"`
	CheckpointApplied    uint64                                `json:"checkpoint_applied"`
	RaftState            uint64                                `json:"raft_state"`
	PublicationAvailable bool                                  `json:"publication_available"`
	ReplicaSetVersion    uint64                                `json:"replica_set_version"`
	Voters               []uint64                              `json:"voters,omitempty"`
	VotersOutgoing       []uint64                              `json:"voters_outgoing,omitempty"`
	Learners             []uint64                              `json:"learners,omitempty"`
	LearnersNext         []uint64                              `json:"learners_next,omitempty"`
	AutoLeave            bool                                  `json:"auto_leave"`
	Progress             []rf3DiagnosticMemberProgress         `json:"progress,omitempty"`
}

// rf3RaftDiagnosticObserver reads one group's Raft state through the
// group's serialized owner, never by touching a Runtime the Host is stepping.
type rf3RaftDiagnosticObserver interface {
	ObserveRaftDiagnostics(context.Context, raftmember.GroupKey) (raftservice.RaftGroupDiagnostics, error)
}

// rf3RaftDiagnosticSource names the groups one execution peer owns and the
// observer that serves them.
type rf3RaftDiagnosticSource struct {
	observer rf3RaftDiagnosticObserver
	runtimes []*raftmember.Runtime
}

// rf3RaftDiagnosticTimeout bounds the whole Raft section of one diagnostic
// snapshot; a busy or stopped owner leaves its groups marked unavailable.
const rf3RaftDiagnosticTimeout = 2 * time.Second

func rf3DiagnosticRaftGroups(sources ...rf3RaftDiagnosticSource) []rf3DiagnosticRaftGroup {
	count := 0
	for _, source := range sources {
		count += len(source.runtimes)
	}
	groups := make([]rf3DiagnosticRaftGroup, 0, count)
	ctx, cancel := context.WithTimeout(context.Background(), rf3RaftDiagnosticTimeout)
	defer cancel()
	for _, source := range sources {
		for _, runtime := range source.runtimes {
			if runtime == nil {
				continue
			}
			// Identity is fixed when the Runtime is built; the rest is read by
			// the group's owner.
			identity := runtime.Identity()
			group := rf3DiagnosticRaftGroup{Identity: rf3DiagnosticAuthorityRuntimeIdentityJSON(identity)}
			if source.observer != nil {
				if observed, err := source.observer.ObserveRaftDiagnostics(ctx, identity.Group); err == nil {
					applyRF3DiagnosticRaftGroup(&group, observed)
				}
			}
			groups = append(groups, group)
		}
	}
	return groups
}

func applyRF3DiagnosticRaftGroup(group *rf3DiagnosticRaftGroup, observed raftservice.RaftGroupDiagnostics) {
	if observed.StatusAvailable {
		status := observed.Status
		group.StatusAvailable = true
		group.MemberID = status.MemberID
		group.LeaderID = status.LeaderID
		group.Term = status.Term
		group.Commit = status.Commit
		group.Applied = status.Applied
		group.CheckpointApplied = status.CheckpointApplied
		group.RaftState = uint64(status.RaftState)
	}
	if !observed.PublicationAvailable {
		return
	}
	group.PublicationAvailable = true
	group.ReplicaSetVersion = observed.Publication.ReplicaSetVersion
	conf := observed.Publication.ConfState
	if conf == nil {
		return
	}
	group.Voters = append([]uint64(nil), conf.GetVoters()...)
	group.VotersOutgoing = append([]uint64(nil), conf.GetVotersOutgoing()...)
	group.Learners = append([]uint64(nil), conf.GetLearners()...)
	group.LearnersNext = append([]uint64(nil), conf.GetLearnersNext()...)
	group.AutoLeave = conf.GetAutoLeave()
	progress := make([]rf3DiagnosticMemberProgress, 0, len(observed.Progress))
	for _, member := range observed.Progress {
		entry := rf3DiagnosticMemberProgress{MemberID: member.MemberID, Found: member.Found}
		if member.Found {
			observed := member.Progress
			entry.Match = observed.Match
			entry.Next = observed.Next
			entry.PendingSnapshot = observed.PendingSnapshot
			entry.State = observed.State
			entry.InflightCount = observed.InflightCount
			entry.InflightFull = observed.InflightFull
			entry.Learner = observed.Learner
			entry.RecentActive = observed.RecentActive
			entry.FlowPaused = observed.FlowPaused
		}
		progress = append(progress, entry)
	}
	group.Progress = progress
}

func bindRF3TransportFailureDiagnostics(
	owner *rf3NodeOwner,
	provider rf3TransportStatsProvider,
	registry *rafttransport.StaticRegistry,
) {
	if owner == nil || provider == nil || registry == nil {
		return
	}
	owner.controlMu.Lock()
	owner.transportFailures = func() []rf3DiagnosticTransportFailure {
		peers := registry.PeerDirectory()
		failures := make([]rf3DiagnosticTransportFailure, 0, len(peers))
		for _, physical := range peers {
			node := physical.NodeID
			if node == (rafttransport.NodeID{}) {
				node = physical.Node
			}
			if node == (rafttransport.NodeID{}) {
				continue
			}
			stats, err := provider.TransportStats(node)
			if err != nil || stats.LastFailure.Phase == "" {
				continue
			}
			failure := stats.LastFailure
			failures = append(failures, rf3DiagnosticTransportFailure{
				NodeID: hex.EncodeToString(failure.Node[:]), Phase: failure.Phase,
				Cause: failure.Cause, Group: rf3DiagnosticAuthorityGroupIdentityJSON(authorityGroupIdentity(failure.Group)),
				From: failure.From, To: failure.To, Version: failure.Version,
				Kind: failure.Kind, MessageType: failure.MessageType,
				Index: failure.Index, Term: failure.Term,
			})
		}
		return failures
	}
	owner.transportPeerStats = func() []rf3DiagnosticPeerTransport {
		peers := registry.PeerDirectory()
		statsByPeer := make([]rf3DiagnosticPeerTransport, 0, len(peers))
		for _, physical := range peers {
			node := physical.NodeID
			if node == (rafttransport.NodeID{}) {
				node = physical.Node
			}
			if node == (rafttransport.NodeID{}) {
				continue
			}
			stats, err := provider.TransportStats(node)
			if err != nil {
				continue
			}
			statsByPeer = append(statsByPeer, rf3DiagnosticPeerTransport{
				NodeID: hex.EncodeToString(node[:]), QueuedFrames: stats.QueuedFrames,
				QueuedBytes: stats.QueuedBytes, ReservedFrames: stats.ReservedFrames,
				ReservedBytes: stats.ReservedBytes, DialAttempts: stats.DialAttempts,
				DialFailures: stats.DialFailures, WriteFailures: stats.WriteFailures,
				Connections: stats.Connections, SentFrames: stats.SentFrames, SentBytes: stats.SentBytes,
			})
		}
		return statsByPeer
	}
	if inbound, ok := provider.(interface {
		InboundStats() raftservice.PeerServerStats
	}); ok {
		owner.peerInboundStats = inbound.InboundStats
	}
	owner.controlMu.Unlock()
}
