package storeio

import (
	"fmt"
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/structuralfsst"
	"github.com/thesyncim/vibekit/txnmarker"
	"os"
)

func encodeStructuralBestInto(dst []byte, rows [][]byte, limit int, scratch *StructuralScratch) ([]byte, StructuralKind) {
	if scratch == nil {
		return structural.EncodeBestInto(dst, rows, limit, nil)
	}
	return structural.EncodeBestInto(dst, rows, limit, &scratch.inner)
}

func (c *StructuralColumn) rowLen(row int) (int, bool) {
	return c.inner.RowLen(row)
}

func appendStructuralHeader(dst []byte, kind StructuralKind, rows int) []byte {
	return structural.AppendHeader(dst, kind, rows)
}

func tryEncodeALP(dst []byte, rows [][]byte, sc *ALPScratch) ([]byte, bool) {
	return structural.TryEncodeALP(dst, rows, sc)
}

// readGenerationMigrationRetirementListPage reads and authenticates ref and,
// when it is the tail, checks it against the manifest's head.
func readGenerationMigrationRetirementListPage(
	file *os.File, manifest GenerationMigrationManifest, ref PageRef, scratch []byte,
) (GenerationMigrationRetirementListPage, error) {
	pageSize := manifest.RetirementList.Tail.Length
	if file == nil || !validPhysicalPageSize(pageSize) || len(scratch) < int(pageSize) {
		return GenerationMigrationRetirementListPage{}, fmt.Errorf("%w: retirement list read", ErrInvalidWrite)
	}
	image := scratch[:pageSize]
	if _, err := file.ReadAt(image, int64(ref.Offset)); err != nil {
		return GenerationMigrationRetirementListPage{}, err
	}
	view, err := OpenGenerationMigrationRetirementListPage(image, ref, manifest, pageSize)
	if err != nil {
		return view, err
	}
	if ref == manifest.RetirementList.Tail &&
		(view.Sequence != manifest.RetirementList.Pages ||
			view.CumulativeEntries != manifest.RetirementList.Entries) {
		return GenerationMigrationRetirementListPage{}, ErrGenerationMigrationManifestCorrupt
	}
	return view, nil
}

func checkedRecoveryBatchBodyAdd(body, keyLen, valueLen uint64) (uint64, bool) {
	const wireLimit = uint64(^uint32(0))
	if keyLen == 0 || keyLen > wireLimit || valueLen > wireLimit {
		return 0, false
	}
	next, ok := checkedSizeAdd(body, RecoveryBatchEntryHeaderSize, wireLimit)
	if ok {
		next, ok = checkedSizeAdd(next, keyLen, wireLimit)
	}
	if ok {
		next, ok = checkedSizeAdd(next, valueLen, wireLimit)
	}
	return next, ok
}

func prepareRecoveryBatch(sectorSize uint32, entries []RecoveryBatchEntry) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(recoveryRecordKindBatch, sectorSize, entries)
}

func prepareRecoveryDeltaBatch(sectorSize uint32, entries []RecoveryBatchEntry) (RecoveryBatchPlan, bool) {
	return prepareRecoveryBatchForKind(recoveryRecordKindDeltaBatch, sectorSize, entries)
}

// tryEncodeStructuralVRT1 delegates VRT1 byte-plane transposition encoding to
// github.com/thesyncim/vibecodec/structural.TryEncodeVRT1.
func (s *compactStreamScratch) tryEncodeStructuralVRT1(values [][]byte, limit int) (compactStreamEncoding, bool) {
	if s.structural == nil {
		s.structural = new(StructuralScratch)
	}
	dst, rows, ok := structural.TryEncodeVRT1(
		s.structuralBuf[:0], values, limit, s.skipFSST, &s.structural.inner, s.structuralRows,
	)
	s.structuralBuf = dst
	s.structuralRows = rows
	if !ok {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncoding{
		kind:  compactStreamStructural,
		count: len(values),
		data:  dst,
	}, true
}

func scanBlitSmall(dst, src []byte) int {
	return compactprimary.ScanBlitSmall(dst, src)
}

func scanWriteFixedUint8(dst []byte, v uint32) {
	compactprimary.ScanWriteFixedUint8(dst, v)
}

func scanWriteCanonicalUint6(dst []byte, v uint64) int {
	return compactprimary.ScanWriteCanonicalUint6(dst, v)
}

func scanWriteCanonicalInt(dst []byte, v int64) int {
	return compactprimary.ScanWriteCanonicalInt(dst, v)
}

func checkedTxnDecisionPaddedSize(targetCount int) (int, bool) {
	return txnmarker.CheckedDecisionPaddedSize(targetCount)
}

func encodeTxnDecisionRecord(dst []byte, sequence, txnID uint64, targets []TxnTableRef) (int, error) {
	n, err := txnmarker.EncodeDecisionRecord(dst, sequence, txnID, targets)
	return n, mapTxnMarkerErr(err)
}

func encodeTxnRetirementRecord(dst []byte, sequence uint64, storeID [16]byte) (int, error) {
	n, err := txnmarker.EncodeRetirementRecord(dst, sequence, storeID)
	return n, mapTxnMarkerErr(err)
}

func decodeTxnMarkerRecord(src []byte, expectedSequence uint64) (txnMarkerRecord, int, error) {
	r, n, err := txnmarker.DecodeRecord(src, expectedSequence)
	return r, n, mapTxnMarkerErr(err)
}

func (t *fsstTable) parseFromBody(src []byte) bool {
	if !t.inner.ParseFromBody(src) {
		return false
	}
	t.syncFromInner()
	return true
}

func (t *fsstTable) encodeRow(dst, src []byte) []byte {
	return t.inner.EncodeRow(dst, src)
}

func trainFSSTInto(sample [][]byte, sc *fsstScratch) *fsstTable {
	trained := sc.inner.TrainTable(sample)
	sc.table.reset()
	for i := range trained.Count() {
		sc.table.add(fsstSymbol{val: trained.Val(i), len: trained.Len(i)})
	}
	return &sc.table
}

func tryEncodeFSST(dst []byte, rows [][]byte, sc *fsstScratch) ([]byte, bool) {
	if sc == nil {
		return structuralfsst.TryEncodeInto(dst, rows, nil)
	}
	sc.inner.SetHintBody(sc.hintBody)
	out, ok := structuralfsst.TryEncodeInto(dst, rows, &sc.inner)
	sc.inner.SetHintBody(nil)
	return out, ok
}

func (e compactStreamEncoding) encodedBytes() int {
	if e.stored != nil {
		return e.stored.encoded
	}
	return e.toCodec().EncodedBytes()
}

func (v compactStreamView) prefixInteger(row int) (int64, bool) {
	return v.toCodec().PrefixInteger(row)
}

func (s *compactStreamScratch) encodeAlphabet(slot int, values [][]byte, limit int) (compactStreamEncoding, bool) {
	enc, ok := s.syncInner().EncodeAlphabet(slot, values, limit)
	return compactStreamEncodingFromCodec(enc), ok
}

func (s *compactStreamScratch) encodeDelta(slot int, values []int64) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeDelta(slot, values))
}
