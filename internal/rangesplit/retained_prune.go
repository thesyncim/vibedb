package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

var (
	ErrRetainedPrune               = errors.New("rangesplit: invalid retained-range prune")
	ErrRetainedPruneOutcomeUnknown = errors.New(
		"rangesplit: retained-range prune cursor outcome unknown",
	)
)

var (
	retainedPruneBatchDomain = []byte("vibedb/range-split/retained-prune-batch\x00")
	retainedPruneProofDomain = []byte("vibedb/range-split/retained-prune-proof\x00")
)

const (
	// A retained prune deletes one relation's keys in one replicated command,
	// and the state machine refuses a relation batch above its distinct-
	// mutation limit. The default is that limit's ceiling: a larger batch
	// could be planned and persisted but never applied, and its retry would
	// replan the same batch forever.
	DefaultRetainedPruneKeys       = replicatedstate.MaxDistinctMutations
	DefaultRetainedPruneKeyBytes   = 1 << 20
	DefaultRetainedPruneBatchBytes = replication.MaxCommandBytes
	DefaultRetainedPruneScanRows   = 64 << 10
	// MaxRetainedPruneScanRows is the hard per-advance work ceiling. Callers
	// may lower it, but cannot turn one controller step into an unbounded scan.
	MaxRetainedPruneScanRows = 1 << 20
)

type RetainedPruneLimits struct {
	MaxKeys     int
	MaxKeyBytes int
	// MaxBatchBytes bounds persisted relation+key+old-value frames used for
	// exact conditional deletion after restart.
	MaxBatchBytes int
	MaxScanRows   uint64
}

type RetainedPruneCursorPersistence func(raw []byte) error

// RetainedPruner plans bounded replicated deletes and confirms their exact
// atomically captured transitions. It never mutates the user table
// directly, so every intermediate source data-chain digest remains reopen-safe.
// Concurrent published writes are advanced one captured entry per call and are
// accepted only when every changed row remains inside its retained child.
type RetainedPruner struct {
	mu sync.Mutex

	partitioner *Partitioner
	certificate CutoverCertificate
	cursor      RetainedPruneCursor
	scanAfter   []byte
	resumeAfter []byte
	pendingRaw  []byte
	cursorRaw   []byte
	cursorCodec RetainedPruneCursorWorkspace
}

// RetainedPruneAuthorityProof is an immutable, package-issued proof that the
// exact target manifest and cutover certificate authorize destructive cleanup.
// External control-plane certificates are verified before callers request this
// proof; unlike the legacy gateway capability, no concrete-type reflection or
// fabricated sealed interface is involved.
type RetainedPruneAuthorityProof struct {
	operation  [sha256.Size]byte
	generation uint64
	manifest   *distribution.Manifest
	cutover    [sha256.Size]byte
}

func NewRetainedPruneAuthorityProof(
	partitioner *Partitioner,
	certificate CutoverCertificate,
	manifest *distribution.Manifest,
	generation uint64,
	operation [sha256.Size]byte,
) (RetainedPruneAuthorityProof, error) {
	if partitioner == nil || manifest == nil || operation == ([sha256.Size]byte{}) ||
		partitioner.ValidateRetainedPruneAuthority(manifest, generation, certificate) != nil {
		return RetainedPruneAuthorityProof{}, ErrRetainedPrune
	}
	return RetainedPruneAuthorityProof{
		operation: operation, generation: generation, manifest: manifest,
		cutover: certificate.Digest(),
	}, nil
}

// NewCertifiedRetainedPruner consumes only a proof constructed by this
// package's exact manifest validator.
func NewCertifiedRetainedPruner(
	partitioner *Partitioner,
	certificate CutoverCertificate,
	authority RetainedPruneAuthorityProof,
	persistedCursor []byte,
) (*RetainedPruner, error) {
	if partitioner == nil || authority.manifest == nil ||
		partitioner.RelationCount() == 0 ||
		authority.operation == ([sha256.Size]byte{}) || authority.cutover != certificate.Digest() ||
		partitioner.ValidateRetainedPruneAuthority(
			authority.manifest, authority.generation, certificate,
		) != nil {
		return nil, ErrRetainedPrune
	}
	return newRetainedPruner(partitioner, certificate, authority.operation, persistedCursor)
}

// RetainedPruneWorkspace owns scan and serialization scratch. Reuse it
// serially. Consume the returned batch before advancing the pruner again.
type RetainedPruneWorkspace struct {
	document   distribution.DocumentPointWorkspace
	capture    SourceCaptureWorkspace
	keys       [][]byte
	documents  [][]byte
	arena      []byte
	docArena   []byte
	resume     []byte
	pendingRaw []byte
	scanRaw    []byte
	hasher     hash.Hash
	digest     [sha256.Size]byte
	size       [8]byte
	fixed      [40]byte
	scan       retainedPruneScan
	visit      func(key, document []byte) error
	bound      *retainedPruneScan
}

func newRetainedPruner(
	partitioner *Partitioner,
	certificate CutoverCertificate,
	operation [sha256.Size]byte,
	persistedCursor []byte,
) (*RetainedPruner, error) {
	if partitioner == nil || operation == ([sha256.Size]byte{}) {
		return nil, ErrRetainedPrune
	}
	pruner := &RetainedPruner{partitioner: partitioner, certificate: certificate}
	if len(persistedCursor) == 0 {
		cut := certificate.SourceCut()
		coordinates := certificate.SourceCoordinates()
		pruner.cursor = RetainedPruneCursor{
			phase: RetainedPruneScan, retained: partitioner.retained, operation: operation,
			relation: 1, relationCount: uint16(partitioner.RelationCount()),
			applied: cut.Applied, term: cut.Term, ownershipEpoch: coordinates.OwnershipEpoch,
			routingVersion: coordinates.RoutingVersion, routeGeneration: coordinates.RouteGeneration,
			plan: certificate.plan, placement: certificate.placement, cutover: certificate.digest,
			dataChain: cut.DataChainDigest, base: cut.BaseDigest, entry: cut.EntryDigest,
		}
		return pruner, nil
	}
	cursor, err := OpenRetainedPruneCursor(persistedCursor)
	if err != nil || cursor.operation != operation || !retainedPruneCursorMatches(partitioner, certificate, cursor) {
		return nil, ErrRetainedPrune
	}
	pruner.installCursor(*cursor)
	return pruner, nil
}

func (p *RetainedPruner) Cursor() RetainedPruneCursor {
	if p == nil {
		return RetainedPruneCursor{}
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	result := p.cursor
	result.scanAfter = bytes.Clone(p.cursor.scanAfter)
	result.resumeAfter = bytes.Clone(p.cursor.resumeAfter)
	result.pendingKeys = bytes.Clone(p.cursor.pendingKeys)
	return result
}

// VerifyRetainedPruneCompletion proves that cursor is the terminal retained
// image produced from certificate by this exact already-published split plan.
func (p *Partitioner) VerifyRetainedPruneCompletion(
	certificate CutoverCertificate,
	operation [sha256.Size]byte,
	cursor RetainedPruneCursor,
) error {
	if p == nil || p.VerifyCutoverCertificate(certificate) != nil ||
		operation == ([sha256.Size]byte{}) || cursor.operation != operation ||
		!validRetainedPruneCursor(&cursor) || cursor.phase != RetainedPruneComplete ||
		!retainedPruneCursorMatches(p, certificate, &cursor) {
		return ErrRetainedPrune
	}
	return nil
}

// Advance confirms an applied pending batch, retries a not-yet-applied pending
// batch, or plans and checkpoints the next batch. hasBatch means the caller
// should replicate the returned deletes before calling Advance again.
func (p *RetainedPruner) Advance(
	snapshot *replicatedstate.ReadSnapshot,
	capture *SourceCapture,
	limits RetainedPruneLimits,
	persist RetainedPruneCursorPersistence,
	workspace *RetainedPruneWorkspace,
) (batch RetainedPruneBatch, hasBatch bool, err error) {
	if p == nil || snapshot == nil || capture == nil || persist == nil || workspace == nil {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	if snapshot.RelationCount() != p.partitioner.RelationCount() ||
		(p.partitioner.SourceManifest() != ([sha256.Size]byte{}) &&
			!p.partitioner.MatchesSourceSchema(snapshot.Fence().Binding.SchemaGeneration, snapshot.Fence().RelationManifestDigest)) {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	limits, err = normalizeRetainedPruneLimits(limits)
	if err != nil {
		return RetainedPruneBatch{}, false, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	head := capture.Head()
	if head < p.cursor.applied {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	// Audit one captured entry before scanning, retrying a delete, or
	// certifying a newer cut. Each path persists its cursor before returning.
	if head > p.cursor.applied {
		switch p.cursor.phase {
		case RetainedPruneComplete:
			return RetainedPruneBatch{}, false, p.advanceCompletedRetainedEntry(snapshot, capture, persist, workspace)
		case RetainedPruneAwaitingApply:
			return RetainedPruneBatch{}, false, p.confirmOrAdvancePending(capture, persist, workspace)
		case RetainedPruneScan, RetainedPruneVerify:
			return RetainedPruneBatch{}, false, p.advanceRetainedEntry(capture, persist, workspace)
		default:
			return RetainedPruneBatch{}, false, ErrRetainedPrune
		}
	}
	switch p.cursor.phase {
	case RetainedPruneComplete:
		return RetainedPruneBatch{}, false, nil
	case RetainedPruneVerify:
		return p.advanceRetainedVerification(snapshot, capture, limits, persist, workspace)
	case RetainedPruneAwaitingApply:
		if !fenceMatchesRetainedCursor(snapshot.Fence(), &p.cursor) {
			return RetainedPruneBatch{}, false, ErrRetainedPrune
		}
		planned, planErr := p.openPendingBatch(workspace)
		if planErr != nil || planned.Digest != p.cursor.pending ||
			planned.Count != p.cursor.pendingCount ||
			planned.KeyBytes != p.cursor.pendingKeyBytes {
			return RetainedPruneBatch{}, false, errors.Join(ErrRetainedPrune, planErr)
		}
		return planned, true, nil
	case RetainedPruneScan:
	default:
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	if !fenceMatchesRetainedCursor(snapshot.Fence(), &p.cursor) ||
		!captureMatchesRetainedCursor(capture, &p.cursor) {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	planned, scanned, eof, err := p.scan(snapshot, limits, workspace)
	if err != nil {
		return RetainedPruneBatch{}, false, err
	}
	next := p.cursor
	if !addRetainedProgress(&next.scannedRows, scanned.rows) ||
		!addRetainedProgress(&next.scannedBytes, scanned.bytes) {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	if planned.Count != 0 {
		next.phase = RetainedPruneAwaitingApply
		next.pending = planned.Digest
		next.pendingCount = planned.Count
		next.pendingKeyBytes = planned.KeyBytes
		next.pendingApplied = p.cursor.applied
		next.pendingEntry = p.cursor.entry
		next.resumeAfter = workspace.resume
		workspace.pendingRaw = appendPendingPruneRows(
			workspace.pendingRaw[:0], p.cursor.relation, workspace.keys, workspace.documents,
		)
		// installCursor copies the pending frames only after persistence succeeds.
		next.pendingKeys = workspace.pendingRaw
		if len(next.pendingKeys) > replication.MaxCommandBytes {
			return RetainedPruneBatch{}, false, ErrRetainedPrune
		}
		if err := p.persistCursor(next, persist); err != nil {
			return RetainedPruneBatch{}, false, err
		}
		return planned, true, nil
	}
	next.scanAfter = workspace.resume
	if !eof {
		return RetainedPruneBatch{}, false, p.persistCursor(next, persist)
	}
	if uint16(next.relation) < next.relationCount {
		next.relation++
		next.scanAfter = nil
		return RetainedPruneBatch{}, false, p.persistCursor(next, persist)
	}
	collection, ok := snapshot.Relation(1)
	if !ok || collection == nil || !captureMatchesRetainedCursor(capture, &p.cursor) {
		return RetainedPruneBatch{}, false, ErrRetainedPrune
	}
	next.phase = RetainedPruneVerify
	next.relation = 1
	next.scanAfter = nil
	next.snapshotGeneration = collection.Generation()
	h := retainedPruneHasher(workspace)
	_, _ = h.Write(retainedPruneProofDomain)
	_, _ = h.Write(p.certificate.digest[:])
	_ = h.Sum(next.retainedDigest[:0])
	return RetainedPruneBatch{}, false, p.persistCursor(next, persist)
}

func (p *RetainedPruner) advanceRetainedEntry(
	capture *SourceCapture,
	persist RetainedPruneCursorPersistence,
	workspace *RetainedPruneWorkspace,
) error {
	entry, ok, err := p.nextCapturedEntry(capture, workspace)
	if err != nil || !ok || !p.retainedEntry(entry, workspace) {
		return errors.Join(ErrRetainedPrune, err)
	}
	next := p.cursor
	advanceRetainedCursorPublication(&next, entry)
	return p.persistCursor(next, persist)
}

func (p *RetainedPruner) advanceCompletedRetainedEntry(
	snapshot *replicatedstate.ReadSnapshot,
	capture *SourceCapture,
	persist RetainedPruneCursorPersistence,
	workspace *RetainedPruneWorkspace,
) error {
	entry, ok, err := p.nextCapturedEntry(capture, workspace)
	collection, collectionOK := snapshot.Relation(1)
	if err != nil || !ok || !collectionOK || collection == nil ||
		!p.retainedEntry(entry, workspace) {
		return errors.Join(ErrRetainedPrune, err)
	}
	next := p.cursor
	advanceRetainedCursorPublication(&next, entry)
	if !advanceCompletedRetainedCounts(&next, entry) {
		return ErrRetainedPrune
	}
	next.snapshotGeneration = collection.Generation()
	h := retainedPruneHasher(workspace)
	_, _ = h.Write(retainedPruneProofDomain)
	_, _ = h.Write(p.cursor.retainedDigest[:])
	_, _ = h.Write(entry.EntryDigest[:])
	_, _ = h.Write(entry.AfterDataChainDigest[:])
	workspace.fixed = [40]byte{}
	binary.LittleEndian.PutUint64(workspace.fixed[0:8], entry.Applied)
	binary.LittleEndian.PutUint64(workspace.fixed[8:16], entry.Term)
	_, _ = h.Write(workspace.fixed[:16])
	_ = h.Sum(next.retainedDigest[:0])
	return p.persistCursor(next, persist)
}

func advanceCompletedRetainedCounts(next *RetainedPruneCursor, entry TailEntry) bool {
	for index := range entry.Transitions {
		transition := &entry.Transitions[index]
		beforeBytes, afterBytes := uint64(0), uint64(0)
		if transition.BeforeWitness.Present {
			beforeBytes = uint64(len(transition.Key)) +
				uint64(transition.BeforeWitness.DocumentBytes)
		}
		if transition.After != nil {
			afterBytes = uint64(len(transition.Key) + len(transition.After))
		}
		switch {
		case !transition.BeforeWitness.Present:
			if next.remainingRows == math.MaxUint64 || next.remainingBytes > math.MaxUint64-afterBytes {
				return false
			}
			next.remainingRows++
			next.remainingBytes += afterBytes
		case transition.After == nil:
			if next.remainingRows == 0 || next.remainingBytes < beforeBytes {
				return false
			}
			next.remainingRows--
			next.remainingBytes -= beforeBytes
		case afterBytes >= beforeBytes:
			delta := afterBytes - beforeBytes
			if next.remainingBytes > math.MaxUint64-delta {
				return false
			}
			next.remainingBytes += delta
		default:
			delta := beforeBytes - afterBytes
			if next.remainingBytes < delta {
				return false
			}
			next.remainingBytes -= delta
		}
	}
	return true
}

func (p *RetainedPruner) nextCapturedEntry(
	capture *SourceCapture,
	workspace *RetainedPruneWorkspace,
) (TailEntry, bool, error) {
	tail := TailCursor{
		planDigest: p.cursor.plan, placementDigest: p.cursor.placement,
		dataChainDigest: p.cursor.dataChain, baseDigest: p.cursor.base,
		entryDigest: p.cursor.entry, applied: p.cursor.applied, term: p.cursor.term,
		ownershipEpoch: p.cursor.ownershipEpoch, routingVersion: p.cursor.routingVersion,
		routeGeneration: p.cursor.routeGeneration, sealed: true,
	}
	entry, ok, err := capture.NextTailEntry(tail, &workspace.capture)
	if err != nil || !ok || entry.beforeCoordinates() != tail.coordinates() ||
		entry.afterCoordinates() != tail.coordinates() {
		return TailEntry{}, false, errors.Join(ErrRetainedPrune, err)
	}
	return entry, true, nil
}

func (p *RetainedPruner) retainedEntry(
	entry TailEntry,
	workspace *RetainedPruneWorkspace,
) bool {
	for index := range entry.Transitions {
		transition := &entry.Transitions[index]
		relation, ok := p.partitioner.resolveTransitionRelation(transition.Relation)
		if !ok || (!transition.BeforeWitness.Present && transition.After == nil) {
			return false
		}
		if !p.retainedBefore(transition.BeforeWitness) ||
			!p.retainedRow(relation, transition.Key, transition.After, workspace) {
			return false
		}
	}
	return true
}

func (p *RetainedPruner) retainedBefore(witness TailBeforeWitness) bool {
	return !witness.Present ||
		p.partitioner.childFor(witness.Point) == int(p.partitioner.retained)
}

func (p *RetainedPruner) retainedRow(
	relation replication.RelationID,
	key []byte,
	document []byte,
	workspace *RetainedPruneWorkspace,
) bool {
	if document == nil {
		return true
	}
	point, err := p.partitioner.RelationPoint(relation, key, document, &workspace.document)
	return err == nil && p.partitioner.childFor(point) == int(p.partitioner.retained)
}

func advanceRetainedCursorPublication(next *RetainedPruneCursor, entry TailEntry) {
	next.applied, next.term = entry.Applied, entry.Term
	next.dataChain, next.entry = entry.AfterDataChainDigest, entry.EntryDigest
}

func retainedPruneHasher(workspace *RetainedPruneWorkspace) hash.Hash {
	if workspace.hasher == nil {
		workspace.hasher = sha256.New()
	}
	workspace.hasher.Reset()
	return workspace.hasher
}

func (p *RetainedPruner) persistCursor(
	next RetainedPruneCursor,
	persist RetainedPruneCursorPersistence,
) error {
	raw, err := AppendRetainedPruneCursorWithWorkspace(
		p.cursorRaw[:0], &next, &p.cursorCodec,
	)
	if err != nil {
		return err
	}
	p.cursorRaw = raw
	if err := persist(raw); err != nil {
		return errors.Join(ErrRetainedPruneOutcomeUnknown, err)
	}
	p.installCursor(next)
	return nil
}

func (p *RetainedPruner) installCursor(next RetainedPruneCursor) {
	p.scanAfter = append(p.scanAfter[:0], next.scanAfter...)
	p.resumeAfter = append(p.resumeAfter[:0], next.resumeAfter...)
	p.pendingRaw = append(p.pendingRaw[:0], next.pendingKeys...)
	next.scanAfter = p.scanAfter
	next.resumeAfter = p.resumeAfter
	next.pendingKeys = p.pendingRaw
	p.cursor = next
}

func fenceMatchesRetainedCursor(
	fence replicatedstate.SnapshotFence,
	cursor *RetainedPruneCursor,
) bool {
	return cursor != nil && fence.Applied == cursor.applied && fence.LastTerm == cursor.term &&
		fence.DataChainDigest == cursor.dataChain && fence.SnapshotBaseDigest == cursor.base &&
		fence.LastEntryDigest == cursor.entry &&
		fence.Binding.OwnershipEpoch == cursor.ownershipEpoch &&
		fence.Binding.RoutingVersion == cursor.routingVersion &&
		fence.Binding.RouteGeneration == cursor.routeGeneration
}

func captureMatchesRetainedCursor(capture *SourceCapture, cursor *RetainedPruneCursor) bool {
	if capture == nil || cursor == nil {
		return false
	}
	capture.mu.Lock()
	defer capture.mu.Unlock()
	return capture.begun.Load() && capture.pending == 0 &&
		capture.head.Load() == cursor.applied &&
		capture.current == sourceCapturePublication{
			applied: cursor.applied, term: cursor.term,
			ownershipEpoch: cursor.ownershipEpoch, routingVersion: cursor.routingVersion,
			routeGeneration: cursor.routeGeneration,
			entryDigest:     cursor.entry, dataChainDigest: cursor.dataChain,
		}
}

func retainedPruneCursorMatches(
	partitioner *Partitioner,
	certificate CutoverCertificate,
	cursor *RetainedPruneCursor,
) bool {
	cut := certificate.SourceCut()
	coordinates := certificate.SourceCoordinates()
	return cursor != nil && cursor.retained == partitioner.retained &&
		int(cursor.relationCount) == partitioner.RelationCount() &&
		cursor.plan == certificate.plan && cursor.placement == certificate.placement &&
		cursor.cutover == certificate.digest && cursor.base == cut.BaseDigest &&
		cursor.applied >= cut.Applied && cursor.ownershipEpoch == coordinates.OwnershipEpoch &&
		cursor.routingVersion == coordinates.RoutingVersion &&
		cursor.routeGeneration == coordinates.RouteGeneration
}

func addRetainedProgress(target *uint64, value uint64) bool {
	if *target > math.MaxUint64-value {
		return false
	}
	*target += value
	return true
}
