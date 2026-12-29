package rangesplit

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"hash"
	"math"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/internal/replication"
)

var ErrTailBatchWire = errors.New("rangesplit: invalid canonical tail batch")

const (
	tailBatchWireFormat      = uint16(0)
	tailBatchWireHeaderBytes = 440
	// MaxTailBatchWireBytes is an exact aggregate ceiling: one admitted source
	// command, one fixed operation header per maximum mutation, the authenticated
	// identity header, and the frame digest. Decoders reject the length before
	// allocating or reading a payload.
	MaxTailBatchWireBytes = tailBatchWireHeaderBytes + replication.MaxCommandBytes +
		replication.MaxMutations*tailBatchOperationHeaderBytes + sha256.Size
)

var (
	tailBatchWireMagic  = [8]byte{'V', 'D', 'B', 'S', 'T', 'A', 'I', 'L'}
	tailBatchWireDomain = []byte("vibedb/range-split/tail-batch-wire\x00")
)

// TailBatchCodecWorkspace retains one SHA-256 state. It is serial and keeps
// warmed encode/decode allocation independent of mutation count and bytes.
type TailBatchCodecWorkspace struct {
	hasher hash.Hash
	digest [sha256.Size]byte
}

func AppendTailBatch(dst []byte, batch TailBatch) ([]byte, error) {
	return AppendTailBatchWithWorkspace(dst, batch, &TailBatchCodecWorkspace{})
}

func visitTailBatchHeader(c *frameCodec, batch *TailBatch) {
	c.at(16)
	c.u8(&batch.Child)
	c.zero(7)
	c.u64(&batch.Applied)
	c.u64(&batch.Term)
	c.u64(&batch.TransitionCount)
	c.u64(&batch.Operations)
	c.u64(&batch.Bytes)
	c.u64(&batch.BeforeOwnershipEpoch)
	c.u64(&batch.AfterOwnershipEpoch)
	c.u64(&batch.BeforeRoutingVersion)
	c.u64(&batch.AfterRoutingVersion)
	c.u64(&batch.BeforeRouteGeneration)
	c.u64(&batch.AfterRouteGeneration)
	c.digest(&batch.PlanDigest)
	c.digest(&batch.PlacementDigest)
	c.digest(&batch.TranslationDigest)
	c.digest(&batch.Digest)
	c.digest(&batch.PreviousEntryDigest)
	c.digest(&batch.EntryDigest)
	c.digest(&batch.BeforeDataChainDigest)
	c.digest(&batch.AfterDataChainDigest)
	c.digest(&batch.SourceBaseDigest)
	c.digest(&batch.ChildBaseDigest)
}

// AppendTailBatchWithWorkspace appends one canonical child-local batch. Only
// the operations for this child cross the wire; TransitionCount and the global
// TranslationDigest retain the exact source-entry proof without duplicating
// unrelated child documents.
func AppendTailBatchWithWorkspace(
	dst []byte,
	batch TailBatch,
	workspace *TailBatchCodecWorkspace,
) ([]byte, error) {
	if workspace == nil || !validTailBatchWireIdentity(batch) {
		return dst, ErrTailBatchWire
	}
	operationBytes, err := measureTailBatchOperations(batch)
	if err != nil || operationBytes > MaxTailBatchWireBytes-tailBatchWireHeaderBytes-sha256.Size {
		return dst, errors.Join(ErrTailBatchWire, err)
	}
	total := tailBatchWireHeaderBytes + operationBytes + sha256.Size
	if total > MaxTailBatchWireBytes || uint64(total) > math.MaxUint32 {
		return dst, ErrTailBatchWire
	}
	start := len(dst)
	dst, frame := allocFrame(dst, total)
	putFrameHeader(frame, tailBatchWireMagic, tailBatchWireFormat, tailBatchWireHeaderBytes, uint32(total))
	c := newEncoder(frame)
	visitTailBatchHeader(&c, &batch)
	binary.LittleEndian.PutUint32(frame[432:436], uint32(operationBytes))
	clear(frame[436:440])
	at := tailBatchWireHeaderBytes
	iterator := batch.Iterator()
	for iterator.Next() {
		operation := iterator.Operation()
		header := frame[at : at+tailBatchOperationHeaderBytes]
		putTailOperationHeader(header, operation)
		at += tailBatchOperationHeaderBytes
		copy(frame[at:], operation.Key)
		at += len(operation.Key)
		copy(frame[at:], operation.Value)
		at += len(operation.Value)
	}
	if iterator.wireInvalid || at != len(frame)-sha256.Size {
		return dst[:start], ErrTailBatchWire
	}
	sealFrameDigest(&workspace.hasher, &workspace.digest, tailBatchWireDomain, frame[:at])
	copy(frame[at:], workspace.digest[:])
	return dst, nil
}

func OpenTailBatch(raw []byte) (TailBatch, error) {
	return OpenTailBatchWithWorkspace(raw, &TailBatchCodecWorkspace{})
}

// OpenTailBatchWithWorkspace verifies the whole frame before exposing a lazy
// zero-copy operation iterator. raw must remain immutable while the batch is
// consumed.
func OpenTailBatchWithWorkspace(
	raw []byte,
	workspace *TailBatchCodecWorkspace,
) (TailBatch, error) {
	if workspace == nil || !validFrameHeader(raw, tailBatchWireMagic, tailBatchWireFormat, tailBatchWireHeaderBytes,
		tailBatchWireHeaderBytes+sha256.Size, MaxTailBatchWireBytes) ||
		!allChildArtifactZero(raw[436:440]) ||
		!verifyFrameDigest(&workspace.hasher, &workspace.digest, tailBatchWireDomain, raw) {
		return TailBatch{}, ErrTailBatchWire
	}
	operationBytes := uint64(binary.LittleEndian.Uint32(raw[432:436]))
	if operationBytes != uint64(len(raw)-tailBatchWireHeaderBytes-sha256.Size) {
		return TailBatch{}, ErrTailBatchWire
	}
	batch := TailBatch{
		wireOperations: raw[tailBatchWireHeaderBytes : len(raw)-sha256.Size : len(raw)-sha256.Size],
		wireEncoded:    true, translated: true,
	}
	c := newDecoder(raw)
	visitTailBatchHeader(&c, &batch)
	if !c.ok || !validTailBatchWireIdentity(batch) {
		return TailBatch{}, ErrTailBatchWire
	}
	if measured, err := measureTailBatchOperations(batch); err != nil || measured != int(operationBytes) {
		return TailBatch{}, errors.Join(ErrTailBatchWire, err)
	}
	return batch, nil
}

func (workspace *TailBatchCodecWorkspace) wireDigest(raw []byte) {
	sealFrameDigest(&workspace.hasher, &workspace.digest, tailBatchWireDomain, raw)
}

func validTailBatchWireIdentity(batch TailBatch) bool {
	return batch.translated && batch.Child < autosplit.MaxSplitChildren &&
		batch.PlanDigest != ([sha256.Size]byte{}) &&
		batch.PlacementDigest != ([sha256.Size]byte{}) &&
		batch.TranslationDigest != ([sha256.Size]byte{}) && batch.Digest != ([sha256.Size]byte{}) &&
		batch.PreviousEntryDigest != ([sha256.Size]byte{}) && batch.EntryDigest != ([sha256.Size]byte{}) &&
		batch.BeforeDataChainDigest != ([sha256.Size]byte{}) &&
		batch.AfterDataChainDigest != ([sha256.Size]byte{}) &&
		batch.SourceBaseDigest != ([sha256.Size]byte{}) && batch.ChildBaseDigest != ([sha256.Size]byte{}) &&
		validAppliedTerm(batch.Applied, batch.Term) &&
		batch.TransitionCount <= replication.MaxMutations && batch.Operations <= batch.TransitionCount &&
		batch.Bytes <= replication.MaxCommandBytes && validTailBatchCoordinates(batch)
}

func measureTailBatchOperations(batch TailBatch) (int, error) {
	iterator := batch.Iterator()
	count, bytesCount, encoded := uint64(0), uint64(0), uint64(0)
	var previous TailOperation
	for iterator.Next() {
		operation := iterator.Operation()
		if !validTailOperation(operation, previous) {
			return 0, ErrTailBatchWire
		}
		payload := uint64(len(operation.Key) + len(operation.Value))
		if count == math.MaxUint64 || bytesCount > math.MaxUint64-payload ||
			encoded > math.MaxUint64-tailBatchOperationHeaderBytes-payload {
			return 0, ErrTailBatchWire
		}
		count++
		bytesCount += payload
		encoded += tailBatchOperationHeaderBytes + payload
		previous = operation
	}
	if iterator.wireInvalid || count != batch.Operations || bytesCount != batch.Bytes ||
		encoded > math.MaxInt {
		return 0, ErrTailBatchWire
	}
	return int(encoded), nil
}
