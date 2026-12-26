package replication

import (
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/hlc"
)

// RelationBatchView is one borrowed relation batch. Its mutation bytes alias
// the validated command envelope and remain read-only for the view's lifetime.
type RelationBatchView struct {
	Relation      RelationID
	mutationBytes []byte
	mutationCount uint32
	compact       bool
}

// IsCompact reports whether MutationBytes contains a validated RMB1 frame.
func (v RelationBatchView) IsCompact() bool { return v.compact }

// MutationCount reports the number of mutations in this relation batch.
func (v RelationBatchView) MutationCount() int { return int(v.mutationCount) }

// MutationBytes returns the exact canonical mutation-frame payload for this
// relation. The result aliases the validated command and is capacity-clamped.
func (v RelationBatchView) MutationBytes() []byte {
	return v.mutationBytes[:len(v.mutationBytes):len(v.mutationBytes)]
}

// OpenRelationMutationBytes validates one detached canonical mutation-frame
// payload and returns a borrowed relation view without outer command framing.
func OpenRelationMutationBytes(
	relation RelationID,
	mutationCount uint32,
	raw []byte,
) (RelationBatchView, error) {
	if relation == 0 || relation > MaxRelationID || mutationCount == 0 ||
		mutationCount > MaxMutations || len(raw) > MaxCommandBytes {
		return RelationBatchView{}, ErrEnvelopeSemantic
	}
	if err := validateMutationBytes(raw, mutationCount); err != nil {
		return RelationBatchView{}, err
	}
	return RelationBatchView{
		Relation: relation, mutationBytes: raw[:len(raw):len(raw)], mutationCount: mutationCount,
	}, nil
}

// MutationView is one borrowed, validated mutation. Key and Value are
// capacity-clamped, read-only aliases into the command envelope.
type MutationView struct {
	Kind      MutationKind
	Key       []byte
	Value     []byte
	ReturnDoc bool
	// Times borrows the writing statement's times, or is nil.
	Times *hlc.StatementTimes
	// Compare aliases the canonical fixed compare payload for
	// digest-equal mutations and is empty for every other mutation.
	Compare []byte

	ExpectedValueLength uint64
	ExpectedValueDigest Digest
}

// MutationIterator walks a validated command without materializing a slice.
type MutationIterator struct {
	remaining uint32
	b         []byte
	current   MutationView
}

// Mutations returns a fresh iterator positioned before the first mutation in
// this relation batch.
func (v RelationBatchView) Mutations() MutationIterator {
	b := v.mutationBytes
	return MutationIterator{
		remaining: v.mutationCount,
		b:         b[:len(b):len(b)],
	}
}

// RelationBatchIterator walks validated relation batches without materializing
// a slice. Multi-relation framing carries exact payload lengths, so advancing
// between batches is constant time and does not rescan mutation frames.
type RelationBatchIterator struct {
	remaining uint16
	b         []byte
	inlineID  RelationID
	inlineN   uint32
	compact   bool
	current   RelationBatchView
}

// RelationBatches returns a fresh iterator positioned before the first batch.
func (v CommandView) RelationBatches() RelationBatchIterator {
	b := v.relationBytes
	return RelationBatchIterator{
		remaining: v.relationCount,
		b:         b[:len(b):len(b)],
		inlineID:  v.inlineRelationID,
		inlineN:   v.mutationCount,
		compact:   v.compactBatches,
	}
}

// Next advances and reports whether one relation batch is available.
func (i *RelationBatchIterator) Next() bool {
	if i == nil || i.remaining == 0 {
		return false
	}
	if i.inlineID != 0 {
		i.current = RelationBatchView{
			Relation: i.inlineID, mutationBytes: i.b, mutationCount: i.inlineN, compact: i.compact,
		}
		i.b = i.b[len(i.b):len(i.b):len(i.b)]
		i.inlineID = 0
		i.inlineN = 0
		i.remaining--
		return true
	}
	header := i.b[:relationBatchHeaderBytes]
	count := binary.LittleEndian.Uint16(header[2:4])
	payloadBytes := int(binary.LittleEndian.Uint32(header[4:8]))
	start := relationBatchHeaderBytes
	end := start + payloadBytes
	i.current = RelationBatchView{
		Relation:      RelationID(binary.LittleEndian.Uint16(header[0:2])),
		mutationBytes: i.b[start:end:end],
		mutationCount: uint32(count),
		compact:       i.compact,
	}
	i.b = i.b[end:len(i.b):len(i.b)]
	i.remaining--
	return true
}

// Batch returns the current relation batch. It is zero before the first
// successful Next and remains the final batch after exhaustion.
func (i *RelationBatchIterator) Batch() RelationBatchView {
	if i == nil {
		return RelationBatchView{}
	}
	return i.current
}

// Next advances and reports whether one mutation is available.
func (i *MutationIterator) Next() bool {
	if i == nil || i.remaining == 0 {
		return false
	}
	kind := MutationKind(i.b[0])
	keyLen := int(binary.LittleEndian.Uint16(i.b[2:4]))
	valueLen := int(binary.LittleEndian.Uint32(i.b[4:8]))
	keyStart := mutationHeaderBytes
	valueStart := keyStart + keyLen
	end := valueStart + valueLen
	next := end
	var times *hlc.StatementTimes
	flags := i.b[1]
	if flags&mutationFlagTimed != 0 {
		end -= hlc.StatementTimesBytes
		times = (*hlc.StatementTimes)(i.b[end:next])
	}
	i.current = MutationView{
		Kind:      kind,
		ReturnDoc: flags&mutationFlagReturnDoc != 0,
		Times:     times,
		Key:       i.b[keyStart:valueStart:valueStart],
		Value:     i.b[valueStart:end:end],
	}
	if kind.carriesCompare() {
		i.current.Compare = i.b[valueStart:end:end]
		i.current.ExpectedValueLength = binary.LittleEndian.Uint64(i.b[valueStart : valueStart+8])
		copy(i.current.ExpectedValueDigest[:], i.b[valueStart+8:valueStart+mutationDigestCompareBytes])
		if kind.compareOnly() {
			i.current.Value = nil
		} else {
			i.current.Compare = i.b[valueStart : valueStart+mutationDigestCompareBytes : valueStart+mutationDigestCompareBytes]
			i.current.Value = i.b[valueStart+mutationDigestCompareBytes : end : end]
		}
	}
	i.b = i.b[next:len(i.b):len(i.b)]
	i.remaining--
	return true
}

// Mutation returns the current mutation. It is zero before the first successful
// Next and remains the final mutation after exhaustion.
func (i *MutationIterator) Mutation() MutationView {
	if i == nil {
		return MutationView{}
	}
	return i.current
}
