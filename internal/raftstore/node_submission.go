package raftstore

import (
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	submissionUnprepared uint32 = iota
	submissionIdle
	submissionQueued
	submissionWaiting
	submissionComplete
)

type submissionKind uint8

const (
	submissionReady submissionKind = iota + 1
	submissionBeginIncarnations
	submissionPersistIncarnations
	submissionRegisterGroup
	submissionRetireGroup
	submissionDescriptorCatalog
	submissionCheckpoint
	submissionTruncateDeadGroup
)

// Submission is caller-owned storage for one immutable group Ready and its
// completion. Prepare may be called again only after completion. Ready and all
// values reachable through it remain immutable from successful TrySubmit until
// Poll or Wait reports completion.
type Submission struct {
	Ready NodeReady
	// readySeries is fixed caller-owned storage. PrepareReadySeries copies
	// descriptors here and leaves their reachable protobuf values borrowed until
	// completion, matching the ordinary Prepare ownership contract.
	readySeries  [MaxReadySeries]raftmodel.PersistBatch
	seriesGroup  uint64
	seriesCount  uint8
	kind         submissionKind
	count        uint8
	groups       [MaxPersistGroupBatches]uint64
	incarnations [MaxPersistGroupBatches]GroupIncarnation
	descriptor   GroupDescriptor
	replaces     *GroupDescriptor
	// registerIncarnation is the exact node incarnation reserved by a
	// dynamically enrolled group. Zero keeps the historical registration
	// grammar, which starts a fresh group at incarnation one.
	registerIncarnation uint64
	catalog             descriptorCatalogCandidate
	snapshot            *pb.Snapshot
	// queuedAt is published before the ring sequence as monotonic nanoseconds
	// since q.monoEpoch (biased by +1 so 0 means unset). It is diagnostic only;
	// no ordering or durability decision depends on it.
	queuedAt time.Duration
	state    atomic.Uint32
	ticket   atomic.Uint64
	err      error
	done     chan struct{}
	wake     atomic.Pointer[nodeSequencerWake]
}

// Initialize allocates the cold-path wait edge. The Submission itself remains
// caller-owned and can be reused without allocation through Prepare. Exactly
// one goroutine may call Wait for each successful submission.
func (s *Submission) Initialize() error {
	if s == nil || s.state.Load() == submissionQueued || s.state.Load() == submissionWaiting {
		return ErrSubmissionPending
	}
	if s.done == nil {
		s.done = make(chan struct{}, 1)
	}
	return nil
}

func (s *Submission) Prepare(ready NodeReady) error {
	if s == nil || s.done == nil {
		return ErrInvalid
	}
	if state := s.state.Load(); state == submissionQueued || state == submissionWaiting {
		return ErrSubmissionPending
	}
	if s.seriesCount != 0 {
		clear(s.readySeries[:])
	}
	s.Ready, s.seriesGroup, s.seriesCount = ready, 0, 0
	s.err, s.kind, s.count, s.catalog, s.snapshot = nil, submissionReady, 0, descriptorCatalogCandidate{}, nil
	s.ticket.Store(0)
	s.state.Store(submissionIdle)
	return nil
}

func (s *Submission) invalidatePrepare() {
	if s.seriesCount != 0 {
		clear(s.readySeries[:])
	}
	s.Ready, s.seriesGroup, s.seriesCount = NodeReady{}, 0, 0
	s.err, s.kind, s.count, s.registerIncarnation, s.catalog, s.snapshot = nil, 0, 0, 0, descriptorCatalogCandidate{}, nil
	s.ticket.Store(0)
	s.state.Store(submissionUnprepared)
}

func (s *Submission) prepareControl(kind submissionKind, count int) error {
	if s == nil || s.done == nil {
		return ErrInvalid
	}
	if state := s.state.Load(); state == submissionQueued || state == submissionWaiting {
		return ErrSubmissionPending
	}
	if count < 1 || count > MaxPersistGroupBatches {
		s.invalidatePrepare()
		return ErrInvalid
	}
	if s.seriesCount != 0 {
		clear(s.readySeries[:])
	}
	s.Ready, s.seriesGroup, s.seriesCount = NodeReady{}, 0, 0
	s.err, s.kind, s.count, s.registerIncarnation, s.catalog, s.snapshot = nil, kind, uint8(count), 0, descriptorCatalogCandidate{}, nil
	s.ticket.Store(0)
	s.state.Store(submissionIdle)
	return nil
}

// PrepareReadySeries copies a same-group series' fixed PersistBatch
// descriptors into this caller-owned submission. The pointed-to Entries,
// HardState and Snapshot values remain borrowed until completion. Unsupported
// multi-Ready snapshots are rejected before a ticket can be published; callers
// can submit those values as ordinary singleton Readies.
func (s *Submission) PrepareReadySeries(group uint64, batches []raftmodel.PersistBatch) error {
	if s == nil || s.done == nil {
		return ErrInvalid
	}
	if state := s.state.Load(); state == submissionQueued || state == submissionWaiting {
		return ErrSubmissionPending
	}
	if err := validateReadySeriesDescriptors(group, batches); err != nil {
		s.invalidatePrepare()
		return err
	}
	clear(s.readySeries[:])
	copy(s.readySeries[:], batches)
	// Keep the first logical Ready visible through the long-standing Ready
	// field for callers which inspect a completed Submission; the fixed series
	// storage is the authoritative value consumed by the worker.
	s.Ready, s.err, s.kind, s.count = NodeReady{GroupID: group, Batch: batches[0]}, nil, submissionReady, 0
	s.seriesGroup, s.seriesCount = group, uint8(len(batches))
	s.catalog, s.snapshot = descriptorCatalogCandidate{}, nil
	s.ticket.Store(0)
	s.state.Store(submissionIdle)
	return nil
}

// ReadySeriesLen reports the number of logical Readies represented by this
// submission. Ordinary Prepare submissions report one.
func (s *Submission) ReadySeriesLen() int {
	if s == nil || s.kind != submissionReady {
		return 0
	}
	if s.seriesCount == 0 {
		return 1
	}
	return int(s.seriesCount)
}

// nodeReady returns the immutable value published to the sequencer ring. A
// series copies its fixed descriptor array into the NodeReady envelope; the
// pointed-to protobuf values remain borrowed under the Submission ownership
// contract. It is called before publication by producers and after dequeue by
// the single worker, never while a caller may prepare the cell.
func (s *Submission) nodeReady() NodeReady {
	if s == nil || s.seriesCount == 0 {
		if s == nil {
			return NodeReady{}
		}
		return s.Ready
	}
	return NodeReady{GroupID: s.seriesGroup, series: s.readySeries, seriesCount: s.seriesCount}
}

func (s *Submission) nodeReadyGroup() uint64 {
	if s == nil {
		return 0
	}
	if s.seriesCount != 0 {
		return s.seriesGroup
	}
	return s.Ready.GroupID
}

// PrepareBeginIncarnations copies caller-sorted dense log keys into fixed
// caller-owned Submission storage. Results are available through Incarnations
// after completion and remain valid until the next Prepare call.
func (s *Submission) PrepareBeginIncarnations(groups []uint64) error {
	if err := s.prepareControl(submissionBeginIncarnations, len(groups)); err != nil {
		return err
	}
	for i, group := range groups {
		if group == 0 || i > 0 && groups[i-1] >= group {
			s.invalidatePrepare()
			return ErrInvalid
		}
		s.groups[i] = group
	}
	return nil
}

// PreparePersistIncarnations copies an exact unknown-outcome retry into fixed
// caller-owned storage. The control operation is ordered in the same ticket
// stream as Ready persistence and forms a durability-wave boundary.
func (s *Submission) PreparePersistIncarnations(requests []GroupIncarnation) error {
	if err := s.prepareControl(submissionPersistIncarnations, len(requests)); err != nil {
		return err
	}
	for i, request := range requests {
		if request.GroupID == 0 || request.Incarnation == 0 || i > 0 && requests[i-1].GroupID >= request.GroupID {
			s.invalidatePrepare()
			return ErrInvalid
		}
		s.incarnations[i] = request
	}
	return nil
}

func (s *Submission) Incarnations() []GroupIncarnation {
	if s == nil || s.kind != submissionBeginIncarnations || s.state.Load() != submissionComplete {
		return nil
	}
	return s.incarnations[:s.count]
}

// PrepareRegisterGroup keeps the caller's immutable strings borrowed until
// completion; the fixed descriptor value itself is copied into the cell.
func (s *Submission) PrepareRegisterGroup(descriptor GroupDescriptor) error {
	if err := s.prepareControl(submissionRegisterGroup, 1); err != nil {
		return err
	}
	if descriptor.LogKey != 0 || validateGroupDescriptor(descriptor, true) != nil {
		s.invalidatePrepare()
		return ErrInvalid
	}
	s.descriptor, s.replaces = descriptor, nil
	s.registerIncarnation = 1
	return nil
}

// PrepareRegisterGroupWithSnapshot borrows an immutable bootstrap snapshot
// until completion. This cold control operation fences the descriptor, initial
// term/commit and incarnation together; it must not be used for an existing
// group's normal checkpoint maintenance.
func (s *Submission) PrepareRegisterGroupWithSnapshot(descriptor GroupDescriptor, snapshot *pb.Snapshot) error {
	return s.PrepareRegisterGroupWithSnapshotAt(descriptor, snapshot, 1)
}

// PrepareRegisterGroupWithSnapshotAt is the exact dynamic-enrollment form of
// PrepareRegisterGroupWithSnapshot. The requested incarnation is part of the
// durable descriptor wave, so a controller-selected target identity cannot be
// silently replaced with the next local counter value after a crash.
func (s *Submission) PrepareRegisterGroupWithSnapshotAt(
	descriptor GroupDescriptor, snapshot *pb.Snapshot, incarnation uint64,
) error {
	if incarnation == 0 {
		return ErrInvalid
	}
	if err := s.PrepareRegisterGroup(descriptor); err != nil {
		return err
	}
	if err := validateSnapshotBase(snapshot, descriptor.MemberID); err != nil {
		s.invalidatePrepare()
		return err
	}
	s.snapshot, s.registerIncarnation = snapshot, incarnation
	return nil
}

// PrepareReplaceGroupWithSnapshotAt accepts a new replica only against the
// exact previous local descriptor. The caller proves durable source retirement;
// the store atomically fences its old log and installs the certified checkpoint.
func (s *Submission) PrepareReplaceGroupWithSnapshotAt(previous, descriptor GroupDescriptor, snapshot *pb.Snapshot, incarnation uint64) error {
	if previous.LogKey == 0 || !replacementDescriptor(previous, descriptor) {
		return ErrIdentityMismatch
	}
	if err := s.PrepareRegisterGroupWithSnapshotAt(descriptor, snapshot, incarnation); err != nil {
		return err
	}
	s.replaces = &previous
	return nil
}

// PrepareRetireGroup durably unregisters an active group from the node-wide
// log and fences its previous log key through the sequencer.
func (s *Submission) PrepareRetireGroup(groupID [16]byte) error {
	if err := s.prepareControl(submissionRetireGroup, 1); err != nil {
		return err
	}
	if groupID == ([16]byte{}) {
		s.invalidatePrepare()
		return ErrInvalid
	}
	s.descriptor = GroupDescriptor{GroupID: groupID}
	s.replaces = nil
	return nil
}

func (s *Submission) prepareDescriptorCatalog(candidate descriptorCatalogCandidate) error {
	if err := s.prepareControl(submissionDescriptorCatalog, 1); err != nil {
		return err
	}
	if candidate.id == ([16]byte{}) || candidate.through == 0 {
		s.invalidatePrepare()
		return ErrInvalid
	}
	s.catalog = candidate
	return nil
}

func (s *Submission) prepareTruncateDeadGroup(logKey uint64) error {
	if err := s.prepareControl(submissionTruncateDeadGroup, 1); err != nil {
		return err
	}
	if logKey == 0 || logKey >= nodeDescriptorGroup {
		s.invalidatePrepare()
		return ErrInvalid
	}
	s.groups[0] = logKey
	return nil
}

// PrepareCheckpoint borrows one immutable application snapshot until the
// submission completes. The checkpoint is ordered with Ready persistence and
// forms a durability-wave boundary, so its logical prefix truncation cannot
// overtake an earlier append or be overtaken by a later one.
func (s *Submission) PrepareCheckpoint(group uint64, snapshot *pb.Snapshot) error {
	if err := s.prepareControl(submissionCheckpoint, 1); err != nil {
		return err
	}
	if group == 0 || snapshot == nil || snapshot.GetMetadata() == nil || snapshot.GetMetadata().GetConfState() == nil ||
		snapshot.GetMetadata().GetIndex() == 0 || snapshot.GetMetadata().GetTerm() == 0 {
		s.invalidatePrepare()
		return ErrInvalid
	}
	s.groups[0], s.snapshot = group, snapshot
	return nil
}

func (s *Submission) RegisteredGroup() (GroupDescriptor, GroupIncarnation, bool) {
	if s == nil || s.kind != submissionRegisterGroup || s.state.Load() != submissionComplete || s.err != nil {
		return GroupDescriptor{}, GroupIncarnation{}, false
	}
	return s.descriptor, s.incarnations[0], true
}

func (s *Submission) Poll() (ticket uint64, done bool, err error) {
	if s == nil || s.state.Load() != submissionComplete {
		return 0, false, nil
	}
	return s.ticket.Load(), true, s.err
}

func (s *Submission) Wait() (uint64, error) {
	if s == nil || s.done == nil {
		return 0, ErrInvalid
	}
	for {
		switch state := s.state.Load(); state {
		case submissionComplete:
			return s.ticket.Load(), s.err
		case submissionQueued:
			if !s.state.CompareAndSwap(submissionQueued, submissionWaiting) {
				continue
			}
			<-s.done
		case submissionWaiting:
			return 0, ErrSubmissionPending
		default:
			return 0, ErrInvalid
		}
	}
}
