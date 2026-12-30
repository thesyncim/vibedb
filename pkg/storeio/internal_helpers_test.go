package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/structuralfsst"
	"github.com/thesyncim/vibekit/freeext"
	"github.com/thesyncim/vibekit/txnmarker"
	"github.com/thesyncim/vibetin/termleaf"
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
		return int(e.stored.encoded)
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

// checkedSizeInt admits a byte count only when both the serialized format and
// the current architecture can represent it.
func checkedSizeInt(size, formatLimit uint64) (int, bool) {
	limit := formatLimit
	if intLimit := uint64(maxIntValue); intLimit < limit {
		limit = intLimit
	}
	if size > limit {
		return 0, false
	}
	return int(size), true
}

func tryEncodeFSSTBounded(dst []byte, rows [][]byte, maxBytes int, sc *fsstScratch) ([]byte, bool) {
	if sc == nil {
		return structuralfsst.EncodeBoundedInto(dst, rows, maxBytes, nil)
	}
	sc.inner.SetHintBody(sc.hintBody)
	out, ok := structuralfsst.EncodeBoundedInto(dst, rows, maxBytes, &sc.inner)
	sc.inner.SetHintBody(nil)
	return out, ok
}

// planCompactPrimaryLeaves packs records into the largest compact stripe that
// fits the configured row and extent bounds. There is no fallback format.
func planCompactPrimaryLeaves(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	maxRows, maxExtent int,
) ([]primaryLeafPlan, error) {
	return planCompactPrimaryLeavesSummarized(
		storeID, records, maxRows, maxExtent, nil,
	)
}

func newIndexPool(count int) *indexPool {
	p := &indexPool{}
	initIndexPool(p, count)
	return p
}

func compactPrimaryStampLayout(raw []byte, rows int) (view compactPrimaryStampView, size int, ok bool) {
	if len(raw) < compactPrimaryStampHeader || rows <= 0 {
		return compactPrimaryStampView{}, 0, false
	}
	view = compactPrimaryStampView{
		base: RowStamp{
			Wall:    int64(binary.LittleEndian.Uint64(raw[0:])),
			Logical: int32(binary.LittleEndian.Uint32(raw[8:])),
		},
		wallWidth: raw[12], logicalWidth: raw[13], indexWidth: raw[15],
	}
	mode := raw[14]
	if view.base.Wall < 0 || view.base.Logical < 0 || view.wallWidth > 63 || view.logicalWidth > 31 {
		return compactPrimaryStampView{}, 0, false
	}
	body, count := compactPrimaryStampHeader, rows
	switch mode {
	case compactPrimaryStampDirect:
		if view.indexWidth != 0 {
			return compactPrimaryStampView{}, 0, false
		}
	case compactPrimaryStampDictionary:
		if len(raw) < body+compactPrimaryStampCountBytes || view.indexWidth < 1 || view.indexWidth > 16 {
			return compactPrimaryStampView{}, 0, false
		}
		count = int(binary.LittleEndian.Uint16(raw[body:]))
		body += compactPrimaryStampCountBytes
		if count < 2 || count >= rows || count > 1<<view.indexWidth {
			return compactPrimaryStampView{}, 0, false
		}
		view.entries = int32(count)
	default:
		return compactPrimaryStampView{}, 0, false
	}
	wallBytes, logicalBytes := packedBytes(count, int(view.wallWidth)), packedBytes(count, int(view.logicalWidth))
	var indexBytes int
	if view.entries != 0 {
		indexBytes = packedBytes(rows, int(view.indexWidth))
	}
	size = body + wallBytes + logicalBytes + indexBytes
	if len(raw) < size {
		return compactPrimaryStampView{}, 0, false
	}
	view.walls = raw[body : body+wallBytes]
	view.logicals = raw[body+wallBytes : body+wallBytes+logicalBytes]
	view.indexes = raw[body+wallBytes+logicalBytes : size]
	return view, size, true
}

func termPostingToTermLeaf(p TermPosting) IndexTermPosting {
	return IndexTermPosting{
		TileID:       p.TileID,
		Rows:         p.Rows,
		EncodedBytes: p.EncodedBytes,
		Codec:        termleaf.PostingCodec(p.Codec),
		Placement:    termleaf.PostingPlacement(p.Placement),
		Inline:       p.Inline,
		ComponentID:  termleaf.ComponentID(p.ComponentID),
	}
}

func (v *CompactPrimaryStripeView) validateUnionShape(shape, expectedRows int) error {
	raw, ok := v.shapeRawSlice(shape)
	if !ok {
		return ErrCommonPrimaryLeafCorrupt
	}
	err := compactprimary.ValidateUnionShape(raw, expectedRows, v.payload[11], v.dict.rawTableDict())
	if errors.Is(err, compactprimary.ErrCorrupt) && !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
		return errors.Join(ErrCommonPrimaryLeafCorrupt, err)
	}
	return err
}

func (cache *PageCache) replayExternalFreeLog(
	head PageRef, bounds FreeLogBounds, dst []FreeExtent, limit, segmentBudget int,
) ([]FreeExtent, FreeLogPages, error) {
	var store freeext.PageStore
	if cache != nil {
		store = freeextCacheAdapter{c: cache}
	}
	out, fp, err := freeext.ReplayExternalFreeLog(store, toFreeextPageRef(head), bounds, dst, limit, segmentBudget)
	return out, fromFreeextPages(fp), mapFreeextErr(err)
}

// drainLeaf drains [startRow, limit) of a zero-overflow compact leaf. On
// fallback the first unhandled row is still pending. A callback error consumes
// its row, so a caller can resume at the returned position in either case.
// When shapeBlock and shapeSeen are non-nil, they are read and kept exact for
// the returned row (or set to -1 on fallback/error) so mixed overlay scans do
// not re-scan the restart block on every span.
func (f *CompactPrimaryScanFast) drainLeaf(
	d *CompactPrimaryScanDecoder,
	dst []byte,
	v *CompactPrimaryStripeView,
	bucket BucketID,
	startRow, limit int,
	fn func(key, value []byte) error,
) ([]byte, int, bool, error) {
	return f.drainLeafWithBlock(d, dst, v, bucket, startRow, limit, nil, nil, fn)
}

// compactProjectionStreamAt resolves one scalar hole in a compact shape.
func compactProjectionStreamAt(
	entry compactPrimaryShapeView, hole, leafRows int,
) (compactStreamView, bool) {
	stream, ok := compactprimary.ProjectionStreamAt(entry.toCodec(), hole, leafRows)
	if !ok {
		return compactStreamView{}, false
	}
	return compactStreamViewFromCodec(stream, entry.dict), true
}

func (v *CompactPrimaryStripeView) findAlphabetKey(key []byte) (int, bool) {
	if rank, found, handled := v.findAlphabetKeyFast(key, nil); handled {
		return rank, found
	}
	return v.findRestartKey(key)
}

func (s *compactStreamScratch) encodePrefixIntShape(slot int, values [][]byte, ranks []uint16, leafRows int) (compactStreamEncoding, bool) {
	enc, ok := s.syncInner().EncodePrefixIntShape(slot, values, ranks, leafRows)
	return compactStreamEncodingFromCodec(enc), ok
}

func (s *compactStreamSequentialState) appendDictionary(dst []byte, v *compactStreamView, row int, bounds []uint16) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendDictionary(dst, &cv, row, bounds)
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

func scanCanonicalObjectMembers(src []byte, out []unionMember) ([]unionMember, bool) {
	var tmp [32]compactprimary.UnionMember
	ms, ok := compactprimary.ScanCanonicalObjectMembers(src, tmp[:0])
	if !ok {
		return out, false
	}
	for _, m := range ms {
		out = append(out, unionMember{keyStart: m.KeyStart, keyEnd: m.KeyEnd, valStart: m.ValStart, valEnd: m.ValEnd})
	}
	return out, true
}
