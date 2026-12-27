package rangesplit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
)

// One witnessed operation is the source capture's 56-byte row grammar with
// an explicit dense relation ID in the reserved word. Old values never cross
// the wire: their exact length, placement point and digest suffice.
const tailBatchOperationHeaderBytes = sourceCaptureTransitionHeaderBytes

func tailOperationForChild(transition *TailTransition, route tailRoute, child uint8) (TailOperation, bool) {
	relation := transition.Relation
	if relation == 0 {
		relation = 1
	}
	operation := TailOperation{Relation: relation, Key: transition.Key}
	if route.before == child {
		operation.BeforeWitness = route.witness
	}
	if route.after == child {
		operation.Kind, operation.Value = replication.MutationPut, transition.After
		return operation, true
	}
	if route.before == child {
		operation.Kind = replication.MutationDelete
		return operation, true
	}
	return TailOperation{}, false
}

func validTailOperation(operation, previous TailOperation) bool {
	if operation.Relation == 0 || operation.Relation > replication.MaxRelationID ||
		len(operation.Key) == 0 || len(operation.Key) > replication.MaxMutationKeyBytes ||
		len(operation.Value) > replication.MaxMutationValueBytes ||
		previous.Key != nil && !relationKeyFollows(previous.Relation, previous.Key, operation.Relation, operation.Key) {
		return false
	}
	if !operation.BeforeWitness.valid() {
		return false
	}
	switch operation.Kind {
	case replication.MutationPut:
		return len(operation.Value) != 0
	case replication.MutationDelete:
		return operation.Value == nil && operation.BeforeWitness.Present
	default:
		return false
	}
}

func relationKeyFollows(previousRelation replication.RelationID, previous []byte, relation replication.RelationID, key []byte) bool {
	return relation > previousRelation || relation == previousRelation && bytes.Compare(previous, key) < 0
}

func (before *TailBeforeWitness) valid() bool {
	if !before.Present {
		return *before == (TailBeforeWitness{})
	}
	return before.DocumentBytes != 0 && before.DocumentBytes <= replication.MaxMutationValueBytes &&
		before.Digest != ([sha256.Size]byte{})
}

func beforeWitnessFromHeader(header []byte) TailBeforeWitness {
	return TailBeforeWitness{
		Present:       header[0]&sourceCaptureBeforePresent != 0,
		DocumentBytes: binary.LittleEndian.Uint32(header[8:12]),
		Point:         distribution.KeyspacePoint(header[16:24]),
		Digest:        [sha256.Size]byte(header[24:56]),
	}
}

// Captures and tail operations share the row header. Only their encoding
// of the relation word differs for a single-relation split.
func putWitnessedRowHeader(
	header []byte, relation replication.RelationID, keyBytes, valueBytes int,
	before *TailBeforeWitness, after bool,
) {
	var flags uint32
	if before.Present {
		flags |= uint32(sourceCaptureBeforePresent)
	}
	if after {
		flags |= uint32(sourceCaptureAfterPresent)
	}
	// Flags, one reserved zero byte and the two-byte relation.
	binary.LittleEndian.PutUint32(header, flags|uint32(relation)<<16)
	binary.LittleEndian.PutUint32(header[4:], uint32(keyBytes))
	binary.LittleEndian.PutUint32(header[8:], before.DocumentBytes)
	binary.LittleEndian.PutUint32(header[12:], uint32(valueBytes))
	copy(header[16:24], before.Point[:])
	copy(header[24:], before.Digest[:])
}

func putTailOperationHeader(header []byte, operation TailOperation) {
	putWitnessedRowHeader(header, operation.Relation, len(operation.Key), len(operation.Value),
		&operation.BeforeWitness, operation.Kind == replication.MutationPut)
}

func hashWitnessedTailOperation(h hash.Hash, scratch []byte, operation TailOperation) {
	putTailOperationHeader(scratch, operation)
	_, _ = h.Write(scratch[:tailBatchOperationHeaderBytes])
	_, _ = h.Write(operation.Key)
	_, _ = h.Write(operation.Value)
}

func openTailWireOperation(raw []byte) (TailOperation, []byte, bool) {
	if len(raw) < tailBatchOperationHeaderBytes || raw[0] == 0 || raw[0]&^sourceCapturePresenceMask != 0 || raw[1] != 0 {
		return TailOperation{}, nil, false
	}
	keyBytes := uint64(binary.LittleEndian.Uint32(raw[4:8]))
	valueBytes := uint64(binary.LittleEndian.Uint32(raw[12:16]))
	if keyBytes == 0 || keyBytes > replication.MaxMutationKeyBytes || valueBytes > replication.MaxMutationValueBytes ||
		keyBytes+valueBytes > uint64(len(raw)-tailBatchOperationHeaderBytes) ||
		(raw[0]&sourceCaptureAfterPresent != 0) != (valueBytes != 0) {
		return TailOperation{}, nil, false
	}
	operation := TailOperation{
		Relation: replication.RelationID(binary.LittleEndian.Uint16(raw[2:4])),
		Kind:     replication.MutationDelete, BeforeWitness: beforeWitnessFromHeader(raw),
	}
	keyEnd := tailBatchOperationHeaderBytes + int(keyBytes)
	valueEnd := keyEnd + int(valueBytes)
	operation.Key = raw[tailBatchOperationHeaderBytes:keyEnd:keyEnd]
	if valueBytes != 0 {
		operation.Kind, operation.Value = replication.MutationPut, raw[keyEnd:valueEnd:valueEnd]
	}
	if !validTailOperation(operation, TailOperation{}) {
		return TailOperation{}, nil, false
	}
	return operation, raw[valueEnd:], true
}
