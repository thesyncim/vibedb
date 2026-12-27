package rangesplit

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

var ErrSourceCapture = errors.New("rangesplit: invalid source transition capture")

type sourceCapturePublication struct {
	applied         uint64
	term            uint64
	ownershipEpoch  uint64
	routingVersion  uint64
	routeGeneration uint64
	entryDigest     [sha256.Size]byte
	dataChainDigest [sha256.Size]byte
}

// SourceCapture stores every exact source transition in one private opaque
// durable table. Old documents are represented by fixed-size witnesses;
// after documents remain byte-exact for destination puts. The replicated state
// machine commits the record in the same transaction as source publication.
type SourceCapture struct {
	mu sync.Mutex

	partitioner  *Partitioner
	placement    [sha256.Size]byte
	target       replicatedstate.TransitionCaptureTarget
	base         ChildArtifactSourceCut
	current      sourceCapturePublication
	headerDigest [sha256.Size]byte
	encode       SourceCaptureWorkspace
	key          [8]byte
	pending      uint64
	begun        atomic.Bool
	stopped      atomic.Bool
	head         atomic.Uint64
}

// SourceCaptureWorkspace owns all raw read, transition, and SHA state. Reuse it
// serially. Returned TailEntry slices borrow its raw buffer and remain valid
// until the workspace's next use.
type SourceCaptureWorkspace struct {
	raw         []byte
	transitions []TailTransition
	record      sourceCaptureEntry
	hasher      hash.Hash
	digest      [sha256.Size]byte
	document    distribution.DocumentPointWorkspace
	fixed       [144]byte
	size        [8]byte
	key         [8]byte
}

// MaximumSourceCaptureRecordBytes returns the exact provisioning bound for one
// admitted replicated mutation batch of a single-relation source.
func MaximumSourceCaptureRecordBytes(
	maxMutations, maxKeyBytes, maxDocumentBytes, maxBatchBytes int,
) (int, error) {
	return maximumSourceCaptureRecordBytes(
		maxMutations, maxKeyBytes, maxDocumentBytes, maxBatchBytes,
		replicatedstate.MaxDistinctMutations,
	)
}

// MaximumBundleSourceCaptureRecordBytes returns the exact provisioning bound
// for one admitted command of a multi-relation source. Its inputs are the
// relation limits folded by replicatedstate.AccumulateBundleCaptureLimits: one
// command may mutate every relation, so its transition count is bounded by the
// replicated command rather than by one table's batch.
func MaximumBundleSourceCaptureRecordBytes(
	maxMutations, maxKeyBytes, maxDocumentBytes, maxBatchBytes int,
) (int, error) {
	return maximumSourceCaptureRecordBytes(
		maxMutations, maxKeyBytes, maxDocumentBytes, maxBatchBytes,
		replication.MaxMutations,
	)
}

func maximumSourceCaptureRecordBytes(
	maxMutations, maxKeyBytes, maxDocumentBytes, maxBatchBytes, mutationLimit int,
) (int, error) {
	if maxMutations <= 0 || maxKeyBytes <= 0 || maxDocumentBytes <= 0 || maxBatchBytes <= 0 ||
		maxMutations > mutationLimit ||
		uint64(maxMutations) > math.MaxUint32 || uint64(maxKeyBytes) > math.MaxUint32 ||
		uint64(maxDocumentBytes) > math.MaxUint32 || uint64(maxBatchBytes) > math.MaxUint32 {
		return 0, ErrSourceCapture
	}
	product := func(value int) (uint64, bool) {
		if uint64(maxMutations) > math.MaxUint32/uint64(value) {
			return 0, false
		}
		return uint64(maxMutations) * uint64(value), true
	}
	transitionBytes, ok := product(sourceCaptureTransitionHeaderBytes)
	if !ok {
		return 0, ErrSourceCapture
	}
	total := uint64(sourceCaptureEntryFixedBytes)
	// Every key and after image is already inside the canonical replicated
	// command envelope. Before images contribute only fixed-size witnesses.
	perMutationBytes := uint64(maxKeyBytes) + uint64(maxDocumentBytes)
	structuralPayloadBytes := uint64(maxMutations) * perMutationBytes
	payloadBytes := min(
		uint64(maxBatchBytes), uint64(replication.MaxCommandBytes), structuralPayloadBytes,
	)
	for _, addition := range [...]uint64{transitionBytes, payloadBytes} {
		if total > math.MaxUint32-addition {
			return 0, ErrSourceCapture
		}
		total += addition
	}
	return int(total), nil
}

// NewSourceCapture binds one private table to an exact split plan.
func NewSourceCapture(
	partitioner *Partitioner,
	name string,
	collection *durable.Table,
) (*SourceCapture, error) {
	if partitioner == nil || name == "" || collection == nil ||
		!collection.HasOpaqueValues() {
		return nil, ErrSourceCapture
	}
	return &SourceCapture{
		partitioner: partitioner,
		placement:   partitioner.program.Digest(),
		target:      replicatedstate.TransitionCaptureTarget{Name: name, Table: collection},
	}, nil
}

// Target implements replicatedstate.TransitionCapture.
func (c *SourceCapture) Target() replicatedstate.TransitionCaptureTarget {
	if c == nil {
		return replicatedstate.TransitionCaptureTarget{}
	}
	return c.target
}

// CaptureAllRelations implements replicatedstate.RelationTransitionCapture.
// Single-relation splits keep the base-relation-only stream; bound multi-relation
// bundles opt into all relations so global-index mutations are captured atomically.
func (c *SourceCapture) CaptureAllRelations() bool {
	return c != nil && c.partitioner != nil && c.partitioner.RelationCount() > 1
}

// CaptureStopped implements replicatedstate.StoppableTransitionCapture.
func (c *SourceCapture) CaptureStopped() bool {
	return c != nil && c.stopped.Load()
}

// VerifyCaptureHeaderDigest validates raw capture header bytes (key 0 of the
// reserved capture table) against this exact partitioner and returns its
// SHA-256 digest for fencing retired-capture reclamation after crash/reopen.
func (p *Partitioner) VerifyCaptureHeaderDigest(raw []byte) ([sha256.Size]byte, error) {
	if p == nil || p.program == nil {
		return [sha256.Size]byte{}, ErrSourceCapture
	}
	checker := SourceCapture{partitioner: p, placement: p.program.Digest()}
	var workspace SourceCaptureWorkspace
	if _, _, err := checker.decodeHeader(raw, &workspace); err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(raw), nil
}

// HeaderDigest returns the SHA-256 digest of the durable capture header record
// for fencing retired-capture reclamation.
func (c *SourceCapture) HeaderDigest() ([sha256.Size]byte, bool) {
	if c == nil || !c.begun.Load() {
		return [sha256.Size]byte{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.headerDigest == ([sha256.Size]byte{}) {
		return [sha256.Size]byte{}, false
	}
	return c.headerDigest, true
}

// Finish implements replicatedstate.FinishingTransitionCapture. It durably
// records capture termination at an exact post-seal publication so the shard
// can detach this capture and later begin a descendant split.
func (c *SourceCapture) Finish(
	state replicatedstate.State,
	publish func(key, value []byte) error,
) error {
	if c == nil || publish == nil {
		return ErrSourceCapture
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.begun.Load() || c.stopped.Load() || c.pending != 0 ||
		!publicationMatchesState(c.current, state) {
		return ErrSourceCapture
	}
	if !c.partitioner.matchesCaptureFinish(c.current) {
		return ErrSourceCapture
	}
	record := c.appendFinish(c.encode.raw[:0], c.current, &c.encode)
	if len(record) > c.target.Table.MaxDocumentBytes() {
		return ErrSourceCapture
	}
	binary.BigEndian.PutUint64(c.key[:], sourceCaptureFinishKey)
	if err := publish(c.key[:], record); err != nil {
		return err
	}
	c.encode.raw = record
	c.stopped.Store(true)
	return nil
}

func (p *Partitioner) matchesCaptureFinish(publication sourceCapturePublication) bool {
	return publication.ownershipEpoch == uint64(p.children[p.retained].OwnershipEpoch) &&
		publication.routingVersion == uint64(p.target) &&
		(p.targetGeneration == 0 || publication.routeGeneration == p.targetGeneration)
}

func (c *SourceCapture) maxTransitions() uint64 {
	if c.CaptureAllRelations() {
		return replication.MaxMutations
	}
	return replicatedstate.MaxDistinctMutations
}

// MaxEncodedBytes returns the exact raw-binary size implied by bounds.
func (c *SourceCapture) MaxEncodedBytes(
	bounds replicatedstate.TransitionCaptureBounds,
) (int, error) {
	if c == nil || bounds.Transitions > c.maxTransitions() {
		return 0, ErrSourceCapture
	}
	if bounds.KeyBytes > bounds.Transitions*replication.MaxMutationKeyBytes ||
		bounds.BeforeBytes > bounds.Transitions*replication.MaxMutationValueBytes ||
		bounds.AfterBytes > bounds.Transitions*replication.MaxMutationValueBytes {
		return 0, ErrSourceCapture
	}
	total := uint64(sourceCaptureEntryFixedBytes)
	for _, addition := range [...]uint64{
		bounds.Transitions * sourceCaptureTransitionHeaderBytes,
		bounds.KeyBytes,
		bounds.AfterBytes,
	} {
		if total > math.MaxUint32 || addition > math.MaxUint32-total {
			return 0, ErrSourceCapture
		}
		total += addition
	}
	if bounds.KeyBytes > replication.MaxCommandBytes ||
		bounds.AfterBytes > replication.MaxCommandBytes-bounds.KeyBytes {
		return 0, ErrSourceCapture
	}
	if total > uint64(math.MaxInt) {
		return 0, ErrSourceCapture
	}
	return int(total), nil
}

// Begin creates an exact capture base or recovers and verifies every retained
// record against the current replicated publication.
func (c *SourceCapture) Begin(
	state replicatedstate.State,
	publish func(key, value []byte) error,
) error {
	if c == nil {
		return ErrSourceCapture
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.begun.Load() {
		return ErrSourceCapture
	}
	if c.target.Table.Len() == 0 {
		if publish == nil || !c.partitioner.matchesSource(state) {
			return ErrSourceCapture
		}
		header, cut, err := c.appendHeader(c.encode.raw[:0], state, &c.encode)
		if err != nil || len(header) > c.target.Table.MaxDocumentBytes() {
			return errors.Join(ErrSourceCapture, err)
		}
		binary.BigEndian.PutUint64(c.key[:], sourceCaptureHeaderKey)
		if err := publish(c.key[:], header); err != nil {
			return err
		}
		c.encode.raw = header
		c.headerDigest = sha256.Sum256(header)
		c.base = cut
		c.current = publicationFromState(state)
		c.begun.Store(true)
		c.head.Store(state.Applied)
		return nil
	}
	if err := c.recover(state, &c.encode); err != nil {
		return err
	}
	c.begun.Store(true)
	c.head.Store(c.current.applied)
	return nil
}

// AppendTransition implements replicatedstate.TransitionCapture.
func (c *SourceCapture) AppendTransition(
	dst []byte,
	transition replicatedstate.CapturedTransition,
) ([]byte, error) {
	if c == nil {
		return dst, ErrSourceCapture
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.begun.Load() || c.stopped.Load() || c.pending != 0 || !c.transitionFollowsCurrent(transition) {
		return dst, ErrSourceCapture
	}
	record, err := c.appendEntry(dst, transition, &c.encode)
	if err != nil {
		return dst, err
	}
	c.pending = transition.Applied
	return record, nil
}

// Published advances the in-memory head after the atomic source transaction.
func (c *SourceCapture) Published(transition replicatedstate.CapturedTransition) error {
	if c == nil {
		return ErrSourceCapture
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.begun.Load() || c.stopped.Load() || c.pending != transition.Applied ||
		!c.transitionFollowsCurrent(transition) {
		return ErrSourceCapture
	}
	c.current = publicationFromTransition(transition)
	c.pending = 0
	c.head.Store(transition.Applied)
	return nil
}

// Head returns the latest source publication known to be atomically captured.
func (c *SourceCapture) Head() uint64 {
	if c == nil {
		return 0
	}
	return c.head.Load()
}

// PartitionerDigest identifies the immutable portable recipe recovered by this capture.
func (c *SourceCapture) PartitionerDigest() [sha256.Size]byte {
	if c == nil || c.partitioner == nil {
		return [sha256.Size]byte{}
	}
	return c.partitioner.Digest()
}

// ValidateDescriptorAncestor proves that descriptor names an exact published
// boundary in this capture's authenticated chain. It performs one bounded
// point read regardless of capture length. This lets a restarted controller
// advance a lagging control record without rescanning or trusting a merely
// monotonic applied index.
func (c *SourceCapture) ValidateDescriptorAncestor(
	descriptor SourceCaptureDescriptor,
	workspace *SourceCaptureWorkspace,
) error {
	if c == nil || workspace == nil || !c.begun.Load() ||
		c.partitioner.ValidateSourceCaptureDescriptor(descriptor) != nil {
		return ErrSourceCapture
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.pending != 0 || descriptor.Base != c.base ||
		descriptor.Head.BaseDigest != c.base.BaseDigest ||
		descriptor.Head.Applied < c.base.Applied ||
		descriptor.Head.Applied > c.current.applied {
		return ErrSourceCapture
	}
	key := descriptor.Head.Applied
	if descriptor.Head.Applied == c.base.Applied {
		key = sourceCaptureHeaderKey
	}
	binary.BigEndian.PutUint64(workspace.key[:], key)
	raw, found, err := c.target.Table.AppendRaw(workspace.raw[:0], workspace.key[:])
	if err != nil || !found {
		return errors.Join(ErrSourceCapture, err)
	}
	workspace.raw = raw
	publication := sourceCapturePublication{}
	if descriptor.Head.Applied == c.base.Applied {
		base, opened, decodeErr := c.decodeHeader(raw, workspace)
		if decodeErr != nil || base != c.base {
			return errors.Join(ErrSourceCapture, decodeErr)
		}
		publication = opened
	} else {
		record, decodeErr := c.decodeEntry(raw, workspace)
		if decodeErr != nil || record.Applied != descriptor.Head.Applied {
			return errors.Join(ErrSourceCapture, decodeErr)
		}
		publication = publicationFromEntry(record)
	}
	if descriptor.Head.DataChainDigest != publication.dataChainDigest ||
		descriptor.Head.EntryDigest != publication.entryDigest ||
		descriptor.Head.Term != publication.term ||
		descriptor.Head.RouteGeneration != publication.routeGeneration ||
		descriptor.Coordinates.OwnershipEpoch != publication.ownershipEpoch ||
		descriptor.Coordinates.RoutingVersion != publication.routingVersion ||
		descriptor.Coordinates.RouteGeneration != publication.routeGeneration {
		return ErrSourceCapture
	}
	return nil
}

// NextTailEntry reads and verifies the exact next record after cursor. false
// means that the capture currently has no newer committed publication.
func (c *SourceCapture) NextTailEntry(
	cursor TailCursor,
	workspace *SourceCaptureWorkspace,
) (TailEntry, bool, error) {
	if c == nil || workspace == nil || !c.begun.Load() ||
		cursor.planDigest != c.partitioner.digest ||
		cursor.placementDigest != c.placement ||
		cursor.applied < c.base.Applied || cursor.applied == math.MaxUint64 {
		return TailEntry{}, false, ErrSourceCapture
	}
	next := cursor.applied + 1
	if next > c.head.Load() {
		return TailEntry{}, false, nil
	}
	binary.BigEndian.PutUint64(workspace.key[:], next)
	raw, found, err := c.target.Table.AppendRaw(workspace.raw[:0], workspace.key[:])
	if err != nil || !found {
		return TailEntry{}, false, errors.Join(ErrSourceCapture, err)
	}
	workspace.raw = raw
	record, err := c.decodeEntry(raw, workspace)
	if err != nil || !record.follows(next, publicationFromTailCursor(cursor)) {
		return TailEntry{}, false, errors.Join(ErrSourceCapture, err)
	}
	return tailEntryFromCaptureRecord(record), true, nil
}

// follows checks the record at the expected table key against the entire
// previous publication. Recovery, tail reads and cutover all require this link.
func (record *sourceCaptureEntry) follows(applied uint64, previous sourceCapturePublication) bool {
	return record.Applied == applied && record.Term >= previous.term &&
		record.PreviousEntryDigest == previous.entryDigest &&
		record.BeforeDataChainDigest == previous.dataChainDigest &&
		record.BeforeOwnershipEpoch == previous.ownershipEpoch &&
		record.BeforeRoutingVersion == previous.routingVersion &&
		record.BeforeRouteGeneration == previous.routeGeneration
}

func (c *SourceCapture) recover(
	state replicatedstate.State,
	workspace *SourceCaptureWorkspace,
) error {
	publication := sourceCapturePublication{}
	var headerDigest [sha256.Size]byte
	seenHeader := false
	seenFinish := false
	err := c.target.Table.RangeRawCurrent(func(key, value []byte) error {
		if len(key) != 8 || seenFinish {
			return ErrSourceCapture
		}
		applied := binary.BigEndian.Uint64(key)
		if !seenHeader {
			if applied != sourceCaptureHeaderKey {
				return ErrSourceCapture
			}
			cut, initial, err := c.decodeHeader(value, workspace)
			if err != nil {
				return err
			}
			c.base, publication, headerDigest, seenHeader = cut, initial, sha256.Sum256(value), true
			return nil
		}
		if applied == sourceCaptureFinishKey {
			if err := c.decodeFinish(value, publication, workspace); err != nil {
				return err
			}
			seenFinish = true
			return nil
		}
		if applied == 0 || publication.applied == math.MaxUint64 ||
			applied != publication.applied+1 {
			return ErrSourceCapture
		}
		record, err := c.decodeEntry(value, workspace)
		if err != nil || !record.follows(applied, publication) {
			return errors.Join(ErrSourceCapture, err)
		}
		publication = publicationFromEntry(record)
		return nil
	})
	if err != nil || !seenHeader {
		return errors.Join(ErrSourceCapture, err)
	}
	if seenFinish {
		if state.Binding.Distribution != string(c.partitioner.source.Distribution) ||
			state.Binding.Shard != string(c.partitioner.source.Shard) ||
			state.Binding.AllocationGeneration != uint64(c.partitioner.source.AllocationGeneration) ||
			publication.applied > state.Applied ||
			publication.term > state.LastTerm ||
			publication.ownershipEpoch > state.Binding.OwnershipEpoch ||
			publication.routingVersion > state.Binding.RoutingVersion ||
			publication.routeGeneration > state.Binding.RouteGeneration ||
			(publication.applied == state.Applied && !publicationMatchesState(publication, state)) {
			return ErrSourceCapture
		}
	} else if !publicationMatchesState(publication, state) {
		return ErrSourceCapture
	}
	c.headerDigest = headerDigest
	c.current = publication
	if seenFinish {
		c.stopped.Store(true)
	}
	return nil
}

func (c *SourceCapture) transitionFollowsCurrent(
	transition replicatedstate.CapturedTransition,
) bool {
	current := c.current
	before := TailSourceCoordinates{OwnershipEpoch: transition.BeforeOwnershipEpoch, RoutingVersion: transition.BeforeRoutingVersion, RouteGeneration: transition.BeforeRouteGeneration}
	after := TailSourceCoordinates{OwnershipEpoch: transition.AfterOwnershipEpoch, RoutingVersion: transition.AfterRoutingVersion, RouteGeneration: transition.AfterRouteGeneration}
	if after != before && (after != c.partitioner.sealCoordinates(before) || transition.MutationCount() != 0 || transition.BeforeDataChainDigest != transition.AfterDataChainDigest) {
		return false
	}
	return current.applied != math.MaxUint64 && transition.Applied == current.applied+1 &&
		transition.Term >= current.term &&
		transition.PreviousEntryDigest == current.entryDigest &&
		transition.BeforeDataChainDigest == current.dataChainDigest &&
		transition.BeforeOwnershipEpoch == current.ownershipEpoch &&
		transition.BeforeRoutingVersion == current.routingVersion &&
		transition.BeforeRouteGeneration == current.routeGeneration
}

func publicationFromState(state replicatedstate.State) sourceCapturePublication {
	return sourceCapturePublication{
		applied: state.Applied, term: state.LastTerm,
		ownershipEpoch:  state.Binding.OwnershipEpoch,
		routingVersion:  state.Binding.RoutingVersion,
		routeGeneration: state.Binding.RouteGeneration,
		entryDigest:     state.LastEntryDigest, dataChainDigest: state.DataChainDigest,
	}
}

func publicationFromTransition(
	transition replicatedstate.CapturedTransition,
) sourceCapturePublication {
	return sourceCapturePublication{
		applied: transition.Applied, term: transition.Term,
		ownershipEpoch:  transition.AfterOwnershipEpoch,
		routingVersion:  transition.AfterRoutingVersion,
		routeGeneration: transition.AfterRouteGeneration,
		entryDigest:     transition.EntryDigest, dataChainDigest: transition.AfterDataChainDigest,
	}
}

func publicationFromEntry(record sourceCaptureEntry) sourceCapturePublication {
	return sourceCapturePublication{
		applied: record.Applied, term: record.Term,
		ownershipEpoch:  record.AfterOwnershipEpoch,
		routingVersion:  record.AfterRoutingVersion,
		routeGeneration: record.AfterRouteGeneration,
		entryDigest:     record.EntryDigest, dataChainDigest: record.AfterDataChainDigest,
	}
}

func publicationMatchesState(publication sourceCapturePublication, state replicatedstate.State) bool {
	return publication == publicationFromState(state)
}
