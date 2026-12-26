package raftmodel

import (
	"errors"
	"fmt"
	"math"

	core "github.com/thesyncim/vibedb/internal/raftcore"
	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/confchange"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
	"google.golang.org/protobuf/proto"
)

func decodeConfChange(entry *pb.Entry) (pb.ConfChangeI, error) {
	switch entry.GetType() {
	case pb.EntryType_EntryConfChange:
		change := new(pb.ConfChange)
		if err := proto.Unmarshal(entry.GetData(), change); err != nil {
			return nil, fmt.Errorf("decode ConfChange: %w", err)
		}
		return change, nil
	case pb.EntryType_EntryConfChangeV2:
		change := new(pb.ConfChangeV2)
		if err := proto.Unmarshal(entry.GetData(), change); err != nil {
			return nil, fmt.Errorf("decode ConfChangeV2: %w", err)
		}
		return change, nil
	default:
		return nil, fmt.Errorf("entry type %d is not a configuration change", entry.GetType())
	}
}

func (n *Node) validateConfChange(change pb.ConfChangeI) error {
	var v2 *pb.ConfChangeV2
	var contextBytes int
	switch typed := change.(type) {
	case *pb.ConfChange:
		if typed == nil {
			return errors.New("raftmodel: nil ConfChange")
		}
		contextBytes = len(typed.GetContext())
		v2 = typed.AsV2()
	case *pb.ConfChangeV2:
		if typed == nil {
			return errors.New("raftmodel: nil ConfChangeV2")
		}
		contextBytes = len(typed.GetContext())
		v2 = typed
	default:
		return &UnsupportedError{Feature: "unknown configuration change representation"}
	}
	if n.membershipTransitionContext {
		if contextBytes != MembershipTransitionContextBytes {
			return fmt.Errorf("%w: membership transition context bytes %d differs from %d",
				ErrAdmissionBound, contextBytes, MembershipTransitionContextBytes)
		}
	} else if contextBytes != 0 {
		return &UnsupportedError{Feature: "configuration-change context before topology apply binding"}
	}

	switch v2.GetTransition() {
	case pb.ConfChangeTransition_ConfChangeTransitionAuto:
		if len(v2.GetChanges()) > 1 {
			return &UnsupportedError{Feature: "automatic joint consensus exit"}
		}
	case pb.ConfChangeTransition_ConfChangeTransitionJointImplicit:
		return &UnsupportedError{Feature: "implicit joint consensus exit"}
	case pb.ConfChangeTransition_ConfChangeTransitionJointExplicit:
		if len(v2.GetChanges()) == 0 {
			return &UnsupportedError{Feature: "empty explicit joint transition"}
		}
	default:
		return &UnsupportedError{Feature: "unknown joint-consensus transition"}
	}
	if len(v2.GetChanges()) > MaxConfStateMembers {
		return fmt.Errorf("%w: configuration change count %d exceeds %d", ErrAdmissionBound, len(v2.GetChanges()), MaxConfStateMembers)
	}

	for _, single := range v2.GetChanges() {
		if single == nil || single.GetNodeId() == raft.None || raft.IsLocalMsgTarget(single.GetNodeId()) {
			return errors.New("raftmodel: configuration change has invalid member ID")
		}
		switch single.GetType() {
		case pb.ConfChangeType_ConfChangeAddNode,
			pb.ConfChangeType_ConfChangeAddLearnerNode,
			pb.ConfChangeType_ConfChangeRemoveNode:
		case pb.ConfChangeType_ConfChangeUpdateNode:
			return &UnsupportedError{Feature: "configuration metadata update before context-aware apply"}
		default:
			return &UnsupportedError{Feature: "unknown configuration change type"}
		}
	}
	return nil
}

// preflightConfChange runs the same upstream Changer transition against the
// last atomically published membership before a proposal enters the log and
// again before a committed entry mutates RawNode. RawNode.ApplyConfChange
// panics when Changer rejects a transition, so this is both an admission fence
// and a deterministic fail-stop boundary for malformed committed input.
func (n *Node) preflightConfChange(change pb.ConfChangeI, lastIndex uint64) (*pb.ConfState, error) {
	progress := tracker.MakeProgressTracker(MaxInflightMsgs, MaxInflightBytes)
	config, members, err := confchange.Restore(confchange.Changer{
		Tracker:   progress,
		LastIndex: lastIndex,
	}, n.published.ConfState)
	if err != nil {
		return nil, fmt.Errorf("raftmodel: restore published configuration: %w", err)
	}
	progress.Config = config
	progress.Progress = members
	changer := confchange.Changer{Tracker: progress, LastIndex: lastIndex}
	v2 := change.AsV2()
	var nextConfig tracker.Config
	var nextMembers tracker.ProgressMap
	if v2.LeaveJoint() {
		nextConfig, nextMembers, err = changer.LeaveJoint()
	} else if autoLeave, joint := v2.EnterJoint(); joint {
		nextConfig, nextMembers, err = changer.EnterJoint(autoLeave, v2.GetChanges()...)
	} else {
		nextConfig, nextMembers, err = changer.Simple(v2.GetChanges()...)
	}
	if err != nil {
		return nil, fmt.Errorf("raftmodel: configuration change invalid for published state: %w", err)
	}
	progress.Config = nextConfig
	progress.Progress = nextMembers
	predicted := progress.ConfState()
	if err := ValidateConfState(predicted, lastIndex); err != nil {
		return nil, fmt.Errorf("raftmodel: resulting configuration is invalid: %w", err)
	}
	return predicted, nil
}

func applyConfChangeChecked(raw *core.RawNode, change pb.ConfChangeI) (state *pb.ConfState, err error) {
	defer func() {
		if recovered := recover(); recovered != nil {
			state = nil
			err = fmt.Errorf("raftmodel: ApplyConfChange panic: %v", recovered)
		}
	}()
	return raw.ApplyConfChange(change), nil
}

func (n *Node) validateSnapshot(snapshot *pb.Snapshot) error {
	if err := validateSnapshotEnvelope(snapshot); err != nil {
		return err
	}
	metadata := snapshot.GetMetadata()
	if metadata.GetIndex() <= n.published.Applied {
		return fmt.Errorf("snapshot index %d does not advance published index %d", metadata.GetIndex(), n.published.Applied)
	}
	return nil
}

func validateSnapshotEnvelope(snapshot *pb.Snapshot) error {
	if snapshot == nil || snapshot.GetMetadata() == nil {
		return errors.New("snapshot or metadata is nil")
	}
	metadata := snapshot.GetMetadata()
	if len(snapshot.ProtoReflect().GetUnknown()) != 0 || len(metadata.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("snapshot has unknown protobuf fields")
	}
	if metadata.GetIndex() == 0 || metadata.GetIndex() == math.MaxUint64 {
		return fmt.Errorf("snapshot index %d is invalid", metadata.GetIndex())
	}
	if metadata.GetTerm() == 0 || metadata.GetTerm() == math.MaxUint64 {
		return fmt.Errorf("snapshot term %d is invalid", metadata.GetTerm())
	}
	if len(snapshot.GetData()) > MaxSnapshotBytes {
		return fmt.Errorf("%w: snapshot bytes %d exceed %d", ErrAdmissionBound, len(snapshot.GetData()), MaxSnapshotBytes)
	}
	if err := ValidateConfState(metadata.GetConfState(), metadata.GetIndex()); err != nil {
		return fmt.Errorf("snapshot ConfState: %w", err)
	}
	return nil
}

// ValidateConfState proves that state is one bounded, canonical configuration
// that the synchronous RawNode integration can restore at lastIndex. State is
// borrowed and is never mutated or retained. State-machine codecs call this
// before persistence so a durable publication can never become unrecoverable
// only when a later Node is constructed.
func ValidateConfState(state *pb.ConfState, lastIndex uint64) error {
	if state == nil {
		return errors.New("ConfState is nil")
	}
	if len(state.ProtoReflect().GetUnknown()) != 0 {
		return errors.New("ConfState has unknown protobuf fields")
	}
	if state.GetAutoLeave() {
		return &UnsupportedError{Feature: "automatic joint consensus ConfState"}
	}
	if len(state.GetVoters()) == 0 {
		return errors.New("ConfState has no incoming voter")
	}
	memberCount := 0
	voters := state.GetVoters()
	votersOutgoing := state.GetVotersOutgoing()
	learners := state.GetLearners()
	learnersNext := state.GetLearnersNext()
	memberSets := [4][]uint64{voters, votersOutgoing, learners, learnersNext}
	for _, members := range memberSets {
		if len(members) > MaxConfStateMembers-memberCount {
			return fmt.Errorf("%w: ConfState members exceed %d", ErrAdmissionBound, MaxConfStateMembers)
		}
		memberCount += len(members)
		for i, id := range members {
			if id == raft.None || raft.IsLocalMsgTarget(id) {
				return errors.New("ConfState has invalid member ID")
			}
			if i > 0 {
				if id < members[i-1] {
					return errors.New("ConfState member lists are not canonically sorted")
				}
				if id == members[i-1] {
					return errors.New("noncanonical ConfState: duplicate member ID")
				}
			}
		}
	}
	// Zero-alloc fast path for non-joint ConfStates: voters and learners are
	// already verified non-empty (voters), valid IDs, strictly ascending, and
	// within MaxConfStateMembers. They form a valid canonical ProgressTracker
	// configuration iff they are disjoint.
	if len(votersOutgoing) == 0 && len(learnersNext) == 0 {
		for vi, li := 0, 0; vi < len(voters) && li < len(learners); {
			if voters[vi] == learners[li] {
				return errors.New("restore ConfState: member is both voter and learner")
			}
			if voters[vi] < learners[li] {
				vi++
			} else {
				li++
			}
		}
		return nil
	}
	progress := tracker.MakeProgressTracker(MaxInflightMsgs, MaxInflightBytes)
	config, members, err := confchange.Restore(confchange.Changer{
		Tracker: progress, LastIndex: lastIndex,
	}, state)
	if err != nil {
		return fmt.Errorf("restore ConfState: %w", err)
	}
	progress.Config = config
	progress.Progress = members
	if err := state.Equivalent(progress.ConfState()); err != nil {
		return fmt.Errorf("noncanonical ConfState: %w", err)
	}
	return nil
}

type recoveryStorage struct {
	StableStore
	confState   *pb.ConfState
	commitFloor uint64
	frozen      *frozenStorage
}

// Snapshot advertises a metadata-only snapshot describing the live immutable
// base (StableStore's current FirstIndex-1 and its Term), with no Data.
// This lets Raft's internal sendAppend proceed past ErrSnapshotTemporarilyUnavailable
// when a peer's progress falls below FirstIndex (for example after a restart or
// when a partitioned follower bumps term and triggers a probe below FirstIndex).
// Both synchronous Node.SendNextMessage and pipelined
// Node.SendPipelinedSnapshotBaseProbe locally intercept the resulting MsgSnap,
// verify it is solely the metadata-only base, convert it into an ordinary
// empty MsgApp probe, and report SnapshotFailure without transferring snapshot
// bytes or ConfState. Without this, a peer whose progress regresses below the
// base can permanently wedge replication.
func (s recoveryStorage) Snapshot() (*pb.Snapshot, error) {
	first, err := s.FirstIndex()
	if err != nil || first == 0 {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	base := first - 1
	if base == 0 {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	term, err := s.Term(base)
	if err != nil || term == 0 || term == math.MaxUint64 {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	confState := cloneConfState(s.confState)
	if err := ValidateConfState(confState, base); err != nil {
		return nil, raft.ErrSnapshotTemporarilyUnavailable
	}
	index := base
	return &pb.Snapshot{Metadata: &pb.SnapshotMetadata{Index: &index, Term: &term, ConfState: confState}}, nil
}

func (s recoveryStorage) InitialState() (*pb.HardState, *pb.ConfState, error) {
	hardState, _, err := s.StableStore.InitialState()
	if err == nil && hardState != nil && hardState.GetCommit() < s.commitFloor {
		commit := s.commitFloor
		hardState.Commit = &commit
	}
	return hardState, cloneConfState(s.confState), err
}
