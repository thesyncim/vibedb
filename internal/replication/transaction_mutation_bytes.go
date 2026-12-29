package replication

import (
	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

// TransactionMutationBytesLayout is the complete framing metadata for one
// detached canonical relation-mutation payload. A singleton uses the same
// compact inline relation identity as Command; multiple relations carry their
// existing ordered eight-byte headers in Bytes.
type TransactionMutationBytesLayout struct {
	Bytes            int
	MutationCount    uint32
	RelationCount    uint16
	InlineRelationID RelationID
}

// MeasureTransactionMutationBytes validates and measures the exact canonical
// relation bytes used by replicated transaction commands without constructing
// a physical command envelope.
func MeasureTransactionMutationBytes(
	batches []RelationMutationBatch,
) (TransactionMutationBytesLayout, error) {
	if err := validateRelationBatches(batches); err != nil {
		return TransactionMutationBytesLayout{}, err
	}
	layout := TransactionMutationBytesLayout{RelationCount: uint16(len(batches))}
	if len(batches) == 1 {
		layout.InlineRelationID = batches[0].Relation
	}
	total, count, err := measureRelationBatches(batches, 0)
	if err != nil {
		return TransactionMutationBytesLayout{}, err
	}
	layout.Bytes = int(total)
	layout.MutationCount = count
	return layout, nil
}

// AppendTransactionMutationBytes appends exactly the native relation bytes
// measured by MeasureTransactionMutationBytes. On failure dst is unchanged.
func AppendTransactionMutationBytes(
	dst []byte,
	batches []RelationMutationBatch,
) ([]byte, TransactionMutationBytesLayout, error) {
	layout, err := MeasureTransactionMutationBytes(batches)
	if err != nil {
		return dst, TransactionMutationBytesLayout{}, err
	}
	if commandOverlapsAppendRegion(dst, layout.Bytes, Command{Batches: batches}) {
		return dst, TransactionMutationBytesLayout{}, semantic("mutation input aliases destination append region")
	}
	start := len(dst)
	dst = extendZeroed(dst, layout.Bytes)
	if appendRelationBatches(dst[start:], batches) != layout.Bytes {
		return dst[:start], TransactionMutationBytesLayout{}, ErrEnvelopeCorrupt
	}
	return dst, layout, nil
}

// TransactionMutationBytesView is a validated borrowed detached payload.
type TransactionMutationBytesView struct {
	raw    []byte
	layout TransactionMutationBytesLayout
}

// OpenTransactionMutationBytes validates detached bytes and their exact outer
// framing metadata without allocating or constructing a command envelope.
func OpenTransactionMutationBytes(
	raw []byte,
	layout TransactionMutationBytesLayout,
) (TransactionMutationBytesView, error) {
	if layout.Bytes != len(raw) || layout.Bytes <= 0 || layout.Bytes > MaxCommandBytes ||
		layout.MutationCount == 0 || layout.MutationCount > MaxMutations ||
		layout.RelationCount == 0 || layout.RelationCount > MaxRelationBatches {
		return TransactionMutationBytesView{}, ErrEnvelopeSemantic
	}
	if err := validateRelationBytes(
		raw, layout.MutationCount, layout.RelationCount, layout.InlineRelationID,
	); err != nil {
		return TransactionMutationBytesView{}, err
	}
	return TransactionMutationBytesView{
		raw: raw[:len(raw):len(raw)], layout: layout,
	}, nil
}

// RelationBatches walks the detached payload without materialization.
func (view TransactionMutationBytesView) RelationBatches() RelationBatchIterator {
	return RelationBatchIterator{
		remaining: view.layout.RelationCount,
		b:         view.raw,
		inlineID:  view.layout.InlineRelationID,
		inlineN:   view.layout.MutationCount,
	}
}

// Digest returns the same semantic mutation digest as
// TransactionMutationDigest over the decoded batches.
func (view TransactionMutationBytesView) Digest() distributedtxn.Digest {
	return transactionMutationDigestFromBytes(
		view.raw, view.layout.MutationCount,
		view.layout.RelationCount, view.layout.InlineRelationID,
	)
}
