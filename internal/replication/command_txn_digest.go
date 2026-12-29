package replication

import (
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

func writeMutationToDigest(
	h hash.Hash,
	hdr *[mutationHeaderBytes]byte,
	cmp *[mutationDigestCompareBytes]byte,
	mutation Mutation,
) {
	putDigestMutationHeader(hdr, mutation)
	_, _ = h.Write(hdr[:])
	_, _ = h.Write(mutation.Key)
	if mutation.Kind.carriesCompare() {
		putDigestCompare(cmp, mutation)
		_, _ = h.Write(cmp[:])
	}
	if !mutation.Kind.compareOnly() {
		_, _ = h.Write(mutation.Value)
	}
	if mutation.Times != nil {
		_, _ = h.Write(mutation.Times[:])
	}
}

func putDigestMutationHeader(hdr *[mutationHeaderBytes]byte, mutation Mutation) {
	clear(hdr[:])
	hdr[0] = byte(mutation.Kind)
	hdr[1] = mutationFlags(mutation)
	binary.LittleEndian.PutUint16(hdr[2:4], uint16(len(mutation.Key)))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(mutationWireValueBytes(mutation)))
}

func putDigestCompare(cmp *[mutationDigestCompareBytes]byte, mutation Mutation) {
	binary.LittleEndian.PutUint64(cmp[:8], mutation.ExpectedValueLength)
	copy(cmp[8:], mutation.ExpectedValueDigest[:])
}

func prepareDigestFraming(batches []RelationMutationBatch) ([8]byte, error) {
	if err := validateRelationBatches(batches); err != nil {
		return [8]byte{}, err
	}
	var framing [8]byte
	binary.LittleEndian.PutUint16(framing[0:2], uint16(len(batches)))
	if len(batches) == 1 {
		binary.LittleEndian.PutUint16(framing[2:4], uint16(batches[0].Relation))
	}
	binary.LittleEndian.PutUint32(framing[4:8], uint32(commandMutationCount(Command{Batches: batches})))
	return framing, nil
}

func validateAndSumDigestBatch(batch *RelationMutationBatch, canonicalBytes uint64, multi bool) (uint64, uint64, error) {
	payloadBytes := uint64(0)
	for mutationIndex := range batch.Mutations {
		mutation := &batch.Mutations[mutationIndex]
		if err := validateMutation(*mutation); err != nil {
			return 0, 0, err
		}
		var ok bool
		payloadBytes, ok = checkedAdd(
			payloadBytes,
			uint64(mutationHeaderBytes+len(mutation.Key)+mutationWireValueBytes(*mutation)),
			MaxCommandBytes,
		)
		if !ok {
			return 0, 0, ErrEnvelopeTooLarge
		}
	}
	addBytes := payloadBytes
	if multi {
		addBytes += relationBatchHeaderBytes
	}
	next, ok := checkedAdd(canonicalBytes, addBytes, MaxCommandBytes)
	if !ok {
		return 0, 0, ErrEnvelopeTooLarge
	}
	return payloadBytes, next, nil
}

func putDigestBatchHeader(relHdr *[relationBatchHeaderBytes]byte, batch *RelationMutationBatch, payloadBytes uint64) {
	clear(relHdr[:])
	binary.LittleEndian.PutUint16(relHdr[0:2], uint16(batch.Relation))
	binary.LittleEndian.PutUint16(relHdr[2:4], uint16(len(batch.Mutations)))
	binary.LittleEndian.PutUint32(relHdr[4:8], uint32(payloadBytes))
}

// TransactionMutationDigest returns the domain-separated SHA-256 identity of
// canonical native relation batches. The fixed framing prefix binds the
// compact singleton relation ID and the batch/mutation counts, which otherwise
// live in the outer command header rather than singleton relation bytes.
func TransactionMutationDigest(batches []RelationMutationBatch) (distributedtxn.Digest, error) {
	framing, err := prepareDigestFraming(batches)
	if err != nil {
		return distributedtxn.Digest{}, err
	}
	h := sha256.New()
	multi := len(batches) > 1
	canonicalBytes := uint64(0)
	var relHdr [relationBatchHeaderBytes]byte
	var mutHdr [mutationHeaderBytes]byte
	var cmp [mutationDigestCompareBytes]byte
	for batchIndex := range batches {
		batch := &batches[batchIndex]
		var payloadBytes uint64
		payloadBytes, canonicalBytes, err = validateAndSumDigestBatch(batch, canonicalBytes, multi)
		if err != nil {
			return distributedtxn.Digest{}, err
		}
		if multi {
			putDigestBatchHeader(&relHdr, batch, payloadBytes)
			_, _ = h.Write(relHdr[:])
		}
		for mutationIndex := range batch.Mutations {
			mutation := batch.Mutations[mutationIndex]
			putDigestMutationHeader(&mutHdr, mutation)
			_, _ = h.Write(mutHdr[:])
			_, _ = h.Write(mutation.Key)
			if mutation.Kind.carriesCompare() {
				putDigestCompare(&cmp, mutation)
				_, _ = h.Write(cmp[:])
			}
			if !mutation.Kind.compareOnly() {
				_, _ = h.Write(mutation.Value)
			}
			if mutation.Times != nil {
				_, _ = h.Write(mutation.Times[:])
			}
		}
	}
	var canonicalDigest [sha256.Size]byte
	h.Sum(canonicalDigest[:0])
	return finishTransactionMutationDigest(framing, canonicalDigest), nil
}

// TransactionMutationDigester reuses one SHA-256 state across an ordered
// target stream. It is not safe for concurrent calls. Reset is implicit
// in Digest, and the result is byte-identical to TransactionMutationDigest.
type TransactionMutationDigester struct {
	hash            hash.Hash
	relationHeader  [relationBatchHeaderBytes]byte
	mutationHeader  [mutationHeaderBytes]byte
	compare         [mutationDigestCompareBytes]byte
	canonicalDigest [sha256.Size]byte
}

// Digest returns the canonical native relation-batch identity while retaining
// only reusable fixed hash state between calls.
func (digester *TransactionMutationDigester) Digest(batches []RelationMutationBatch) (distributedtxn.Digest, error) {
	if digester == nil {
		return distributedtxn.Digest{}, ErrEnvelopeSemantic
	}
	framing, err := prepareDigestFraming(batches)
	if err != nil {
		return distributedtxn.Digest{}, err
	}
	if digester.hash == nil {
		digester.hash = sha256.New()
	} else {
		digester.hash.Reset()
	}
	multi := len(batches) > 1
	canonicalBytes := uint64(0)
	for batchIndex := range batches {
		batch := &batches[batchIndex]
		var payloadBytes uint64
		payloadBytes, canonicalBytes, err = validateAndSumDigestBatch(batch, canonicalBytes, multi)
		if err != nil {
			return distributedtxn.Digest{}, err
		}
		if multi {
			putDigestBatchHeader(&digester.relationHeader, batch, payloadBytes)
			_, _ = digester.hash.Write(digester.relationHeader[:])
		}
		for mutationIndex := range batch.Mutations {
			writeMutationToDigest(digester.hash, &digester.mutationHeader, &digester.compare, batch.Mutations[mutationIndex])
		}
	}
	digester.hash.Sum(digester.canonicalDigest[:0])
	return finishTransactionMutationDigest(framing, digester.canonicalDigest), nil
}

// RelationMutationDigest recomputes the canonical mutation digest of the
// command's relation batches. A paged target's state machine uses it to
// extend the page chain, since a paged header carries only the chain root.
func (v CommandView) RelationMutationDigest() distributedtxn.Digest {
	return transactionMutationDigestFromBytes(
		v.relationBytes, v.mutationCount, v.relationCount, v.inlineRelationID,
	)
}

func transactionMutationDigestFromBytes(
	relationBytes []byte,
	totalMutations uint32,
	relationCount uint16,
	inlineRelationID RelationID,
) distributedtxn.Digest {
	var framing [8]byte
	binary.LittleEndian.PutUint16(framing[0:2], relationCount)
	binary.LittleEndian.PutUint16(framing[2:4], uint16(inlineRelationID))
	binary.LittleEndian.PutUint32(framing[4:8], totalMutations)
	canonicalDigest := sha256.Sum256(relationBytes)
	return finishTransactionMutationDigest(framing, canonicalDigest)
}

func finishTransactionMutationDigest(
	framing [8]byte,
	canonicalDigest [sha256.Size]byte,
) distributedtxn.Digest {
	var material [len(transactionMutationDigestDomain) + 8 + sha256.Size]byte
	cursor := copy(material[:], transactionMutationDigestDomain[:])
	cursor += copy(material[cursor:], framing[:])
	copy(material[cursor:], canonicalDigest[:])
	return distributedtxn.Digest(sha256.Sum256(material[:]))
}

type transactionControlMetadata struct {
	role             distributedtxn.ReplicatedRole
	operation        distributedtxn.ReplicatedOperation
	id               distributedtxn.ID
	expectedRevision uint64
	mutationDigest   distributedtxn.Digest
	manifestIndex    uint32
	// paged marks a paged target's command. Its header digest is the page
	// chain root, which no single command's batches hash to; the state
	// machine extends the chain from each page's own digest instead.
	paged bool
	// rangeChecks marks a single-target apply that carries range checks.
	// Such a command may carry no relation batch: it then only validates,
	// and its mutation digest is TransactionEmptyMutationDigest.
	rangeChecks bool
}

// TransactionEmptyMutationDigest is the mutation digest of a transaction
// command that carries no relation batch: a single-target apply made only of
// range checks.
func TransactionEmptyMutationDigest() distributedtxn.Digest {
	return transactionMutationDigestFromBytes(nil, 0, 0, 0)
}

func validatedTransactionControl(raw []byte) (transactionControlMetadata, error) {
	if err := distributedtxn.ValidateReplicatedCommand(raw); err != nil {
		return transactionControlMetadata{}, err
	}
	control := transactionControlMetadata{
		role:             distributedtxn.ReplicatedRole(raw[5]),
		operation:        distributedtxn.ReplicatedOperation(raw[6]),
		expectedRevision: binary.LittleEndian.Uint64(raw[24:32]),
	}
	copy(control.id[:], raw[32:48])
	copy(control.mutationDigest[:], raw[88:120])
	control.paged = raw[10] == 1
	control.rangeChecks = control.operation == distributedtxn.ReplicatedApplySingleTarget &&
		binary.LittleEndian.Uint32(raw[16:20]) != 0
	headerBytes := int(binary.LittleEndian.Uint16(raw[8:10]))
	if control.operation == distributedtxn.ReplicatedAppendManifestSegments {
		segments, openErr := distributedtxn.OpenManifestSegmentSequence(
			raw[headerBytes : len(raw)-4],
		)
		if openErr != nil {
			return transactionControlMetadata{}, openErr
		}
		control.manifestIndex = segments.FirstIndex()
	}
	return control, nil
}

// TransactionClientSequence derives the sole legal replicated retry sequence
// for an exact canonical transaction control body. Coordinator decisions use
// disjoint high-bit namespaces; target CAS transitions at one revision
// intentionally share a sequence and therefore cannot alias as distinct work.
func TransactionClientSequence(control []byte) (uint64, error) {
	view, err := validatedTransactionControl(control)
	if err != nil {
		return 0, semantic("transaction control")
	}
	return transactionClientSequence(view)
}

func transactionClientSequence(control transactionControlMetadata) (uint64, error) {
	if control.paged && control.role == distributedtxn.ReplicatedRoleTarget {
		// Every paged target command advances the control revision by at
		// least one, so ExpectedRevision+1 is unique and increasing. Page 0
		// (revision 0) takes sequence 1, like an unpaged stage.
		if control.expectedRevision == ^uint64(0) {
			return 0, semantic("transaction participant revision")
		}
		return control.expectedRevision + 1, nil
	}
	switch control.operation {
	case distributedtxn.ReplicatedBeginPrepareCoordinator,
		distributedtxn.ReplicatedBeginPrepareManifestCoordinator,
		distributedtxn.ReplicatedBeginInteractiveCoordinator,
		distributedtxn.ReplicatedStagePrepareTarget:
		return 1, nil
	case distributedtxn.ReplicatedHeartbeatInteractiveCoordinator:
		// An interactive coordinator never appends manifest pages, so the
		// heartbeat at revision r owns sequence r+1 (begin owns 1).
		if control.expectedRevision >= transactionCoordinatorRevisionMax-1 {
			return 0, semantic("transaction coordinator revision")
		}
		return control.expectedRevision + 1, nil
	case distributedtxn.ReplicatedApplySingleTarget:
		if control.expectedRevision == 0 {
			return 0, semantic("direct participant issuer sequence")
		}
		return control.expectedRevision, nil
	case distributedtxn.ReplicatedAppendManifestSegments:
		// Page zero follows the atomic coordinator begin at sequence two.
		return 2 + uint64(control.manifestIndex), nil
	case distributedtxn.ReplicatedCommitCoordinator,
		distributedtxn.ReplicatedAbortCoordinator,
		distributedtxn.ReplicatedPushAbortCoordinator:
		// A push-abort is a decision at its revision and competes for the
		// same slot as the owner's commit or abort.
		if control.expectedRevision >= transactionCoordinatorRevisionMax {
			return 0, semantic("transaction coordinator revision")
		}
		return transactionCoordinatorDecisionTag | control.expectedRevision, nil
	case distributedtxn.ReplicatedRetireCoordinator:
		if control.expectedRevision >= transactionCoordinatorRevisionMax {
			return 0, semantic("transaction coordinator revision")
		}
		return transactionCoordinatorRetireTag | control.expectedRevision, nil
	case distributedtxn.ReplicatedApplyReleaseTarget,
		distributedtxn.ReplicatedAbortReleaseTarget:
		if control.expectedRevision == ^uint64(0) {
			return 0, semantic("transaction participant revision")
		}
		return control.expectedRevision + 1, nil
	default:
		return 0, semantic("transaction operation")
	}
}

func validateTransactionClientIdentity(
	clientID ID128,
	clientEpoch, clientSequence, ackThrough uint64,
	control transactionControlMetadata,
) error {
	wantEpoch := transactionCoordinatorEpoch
	if control.role == distributedtxn.ReplicatedRoleTarget {
		wantEpoch = transactionTargetEpoch
	}
	wantSequence, err := transactionClientSequence(control)
	if err != nil {
		return err
	}
	if clientID != ID128(control.id) || clientEpoch != wantEpoch ||
		clientSequence != wantSequence || ackThrough != 0 {
		return semantic("transaction client identity")
	}
	return nil
}
