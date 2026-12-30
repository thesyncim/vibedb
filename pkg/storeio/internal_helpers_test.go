package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net/netip"
	"os"

	"github.com/thesyncim/vibecodec/alp"
	"github.com/thesyncim/vibecodec/compactprimary"
	"github.com/thesyncim/vibecodec/compactstream"
	"github.com/thesyncim/vibecodec/primaryleaf"
	"github.com/thesyncim/vibecodec/structural"
	"github.com/thesyncim/vibecodec/vcd1"
	"github.com/thesyncim/vibecodec/vjw1"
	"github.com/thesyncim/vibecodec/vxp1"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/txnmarker"
	"github.com/thesyncim/vibemem/genmigrate"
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
func (t *fsstTable) encodeRow(dst, src []byte) []byte {
	return t.inner.EncodeRow(dst, src)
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

func planCompactPrimaryLeavesSummarized(
	storeID [16]byte,
	records []PrimaryGraphRecord,
	maxRows, maxExtent int,
	summaries []vibejson.CompiledPointer,
) ([]primaryLeafPlan, error) {
	plans, _, err := planCompactPrimaryLeavesSummarizedSlab(
		storeID, records, maxRows, maxExtent, summaries, false,
	)
	return plans, err
}

func (v *CompactPrimaryStripeView) findAlphabetKeyFast(key []byte, sc *CompactPointScratch) (rank int, found bool, handled bool) {
	k := v.cpKeyIndex()
	var cpScratch *compactprimary.PointLookupScratch
	if sc != nil {
		cpScratch = &sc.lookup
	}
	return k.FindAlphabetKeyFast(key, cpScratch)
}

func (v *CompactPrimaryStripeView) findRestartKey(key []byte) (int, bool) {
	k := v.cpKeyIndex()
	return k.FindRestartKey(key)
}

func decodeCompactStripe(payload []byte, pageHeader PageHeader, storeID [16]byte, bucket BucketID, bounds CommonPrimaryLeafBounds, validate, validateOverflowBounds, checked bool) (CompactPrimaryStripeView, error) {
	return decodeCompactStripeWithDict(payload, pageHeader, storeID, bucket, bounds, validate, validateOverflowBounds, checked, nil)
}

func compactCommonPrefix(a, b []byte) int { return compactstream.CompactCommonPrefix(a, b) }

func (s *compactStreamScratch) measureDictionary(values [][]byte) int {
	return s.syncInner().MeasureDictionary(values)
}

func (s *compactStreamScratch) encodeFront(slot int, values [][]byte) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeFront(slot, values))
}

func (s *compactStreamScratch) encodeDeltaPack(slot int, values []int64) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeDeltaPack(slot, values))
}

func parseUUIDStrict(dst, src []byte) (upper bool, ok bool) {
	return structural.ParseUUIDStrict(dst, src)
}

func parseTimestampStrict(b []byte) (nanos int64, sep byte, frac uint8, suffix []byte, ok bool) {
	return structural.ParseTimestampStrict(b)
}

func parseIPv4Strict(b []byte) ([4]byte, bool) {
	return structural.ParseIPv4Strict(b)
}

func parseIPStrict(b []byte) (netip.Addr, bool) {
	return structural.ParseIPStrict(b)
}

func formatUUID(dst, src []byte, upper bool) []byte {
	return structural.FormatUUID(dst, src, upper)
}

func encodeRawOffsetsFromLens(dst []byte, lens []int) []byte {
	return structural.EncodeRawOffsetsFromLens(dst, lens)
}

func countStructuralRangeU32Scalar(data []byte, rows int, lo, hi uint32) int {
	return structural.CountRangeU32Scalar(data, rows, lo, hi)
}

func recoveryRecordPadded(sectorSize uint32, keyLen, valueLen int) int {
	return vjw1.RecordPaddedSize(sectorSize, keyLen, valueLen)
}

func recoveryJournalHeaderAuthenticated(src []byte) bool {
	return sectorHeaderAuthenticated(src, RecoveryJournalHeaderSize)
}

func encodeRecoveryConditionalHeader(dst []byte, h RecoveryConditionalHeader) {
	vjw1.EncodeConditionalHeader(dst, h)
}

func encodeRecoveryConditionalBatchRecordPrepared(dst []byte, sectorSize uint32, rec RecoveryRecord, plan RecoveryBatchPlan) (int, error) {
	return encodeRecoveryBatchFrame(dst, sectorSize, rec, plan, true)
}

func validPrimaryExactPackFraming(pack []byte) bool {
	return vxp1.ValidFraming(pack)
}

func compareGenerationMigrationExactRunRecord(a, b GenerationMigrationExactRunRecord) int {
	return genmigrate.CompareExactRunRecord(a, b)
}

func compactPrimaryStampSectionCeiling(rows int) int {
	return compactprimary.StampSectionCeiling(rows)
}

func scanWriteCompactDate12(dst []byte, ordinal int32) {
	compactprimary.ScanWriteCompactDate12(dst, ordinal)
}

func scanReadBitsAt(data []byte, bitPos, width int) (uint64, bool) {
	return compactprimary.ScanReadBitsAt(data, bitPos, width)
}

func unifiedCompactIntegerValue(v compactStreamView, row int) (int64, bool) {
	return compactprimary.IntegerStreamValue(v.toCodec(), row)
}

func compactUnpackFOR4x32SIMD(dst *[32]int64, src *[16]uint8, base int64) {
	compactprimary.UnpackFOR4x32(dst, src, base)
}

func compactUnpackFOR8x32SIMD(dst *[32]int64, src *[32]uint8, base int64) {
	compactprimary.UnpackFOR8x32(dst, src, base)
}

func compactUnpackFOR10x32SIMD(dst *[32]int64, src *[40]uint8, base int64) {
	compactprimary.UnpackFOR10x32(dst, src, base)
}

func compactUnpackFOR16x32SIMD(dst *[32]int64, src *[64]uint8, base int64) {
	compactprimary.UnpackFOR16x32(dst, src, base)
}

func conservativeIntegerStreamBytes(rows int) (int, bool) {
	return compactprimary.ConservativeIntegerStreamBytes(rows)
}

func commonPrimaryLeafHash(seed [16]byte, key []byte) uint64 {
	return primaryleaf.LeafHash(seed, key)
}

func commonPrimaryLeafGroups(hash uint64) (uint8, uint8) {
	return primaryleaf.LeafGroups(hash)
}

func commonPrimaryLeafCandidate(hash uint64, ordinal int) uint8 {
	return primaryleaf.LeafCandidate(hash, ordinal)
}

func formatCanonicalDecimal(dst []byte, mant int64, scale uint8) []byte {
	return alp.FormatCanonicalDecimal(dst, mant, scale)
}

func alpCountRangeInt64SIMD(src []int64, loU, span uint64) int {
	return alp.CountRangeInt64(src, loU, span)
}

func vccAddDeltaImpl(dst, colA, delta []int64, minDelta int64) {
	vcd1.AddDelta(dst, colA, delta, minDelta)
}

func vccAddConstImpl(dst, colA []int64, offset int64) {
	vcd1.AddConst(dst, colA, offset)
}
