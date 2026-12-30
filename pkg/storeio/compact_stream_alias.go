package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibecodec/compactstream"
	"github.com/thesyncim/vibecodec/tabledict"
)

const (
	compactStreamRestart = compactstream.RestartRows
	compactStreamHeader  = compactstream.HeaderBytes

	compactStreamDictionary = compactstream.KindDictionary
	compactStreamFront      = compactstream.KindFront
	compactStreamFOR        = compactstream.KindFOR
	compactStreamDelta      = compactstream.KindDelta
	compactStreamDate       = compactstream.KindDate
	compactStreamPrefixInt  = compactstream.KindPrefixInt
	compactStreamDeltaPack  = compactstream.KindDeltaPack
	compactStreamAlphabet   = compactstream.KindAlphabet
	compactStreamRankAffine = compactstream.KindRankAffine
	compactStreamStructural = compactstream.KindStructural
	compactStreamDictFSST   = compactstream.KindDictFSST
	compactStreamCrossDelta = compactstream.KindCrossDelta
	compactStreamCrossFD    = compactstream.KindCrossFD
	compactStreamKindLimit  = compactstream.KindLimit

	vccCrossDeltaHdrBytes = compactstream.VCCCrossDeltaHeaderBytes
	vccCrossDeltaExcBytes = compactstream.VCCCrossDeltaExcBytes
	vccStreamFlagDate     = compactstream.VCCStreamFlagDate
	vccCrossFDHdrBytes    = compactstream.VCCCrossFDHeaderBytes
	vccMaxRefHoles        = compactstream.VCCMaxRefHoles
	vccMinShapeRows       = compactstream.VCCMinShapeRows
)

// UnifiedIntegerOrder names the four exact signed-integer predicates accepted
// by the storage-native ordered COUNT lane.
type UnifiedIntegerOrder = compactstream.UnifiedIntegerOrder

const (
	UnifiedIntegerLess         = compactstream.UnifiedIntegerLess
	UnifiedIntegerLessEqual    = compactstream.UnifiedIntegerLessEqual
	UnifiedIntegerGreater      = compactstream.UnifiedIntegerGreater
	UnifiedIntegerGreaterEqual = compactstream.UnifiedIntegerGreaterEqual
)

// UnifiedIntegerInterval is the normalized form of two ordered integer comparisons.
type UnifiedIntegerInterval = compactstream.UnifiedIntegerInterval

func validUnifiedIntegerOrder(op UnifiedIntegerOrder) bool {
	return compactstream.ValidUnifiedIntegerOrder(op)
}

func mapCompactStreamErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, compactstream.ErrFull):
		return ErrCommonPrimaryLeafFull
	case errors.Is(err, compactstream.ErrInvalidEncoding):
		return fmt.Errorf("%w: %v", ErrInvalidWrite, err)
	case errors.Is(err, compactstream.ErrCorrupt):
		return fmt.Errorf("%w: %v", ErrCommonPrimaryLeafCorrupt, err)
	default:
		return err
	}
}

func (d *TableDict) rawTableDict() *tabledict.TableDict {
	if d == nil {
		return nil
	}
	return &d.inner
}

// compactStreamEncoding mirrors compactstream.Encoding while keeping stored
// pointing at storeio's *compactStreamView wrapper.
type compactStreamEncoding struct {
	kind   uint8
	width  uint8
	count  int
	data   []byte
	dict   [][]byte
	stored *compactStreamView
}

func (e compactStreamEncoding) toCodec() compactstream.Encoding {
	return compactstream.NewEncoding(e.kind, e.width, e.count, e.data, e.dict)
}

func compactStreamEncodingFromCodec(e compactstream.Encoding) compactStreamEncoding {
	return compactStreamEncoding{
		kind:  e.Kind(),
		width: e.Width(),
		count: e.Count(),
		data:  e.Data(),
		dict:  e.Dict(),
	}
}

func (e compactStreamEncoding) appendBinary(dst []byte) ([]byte, error) {
	if e.stored != nil {
		return e.stored.appendBinary(dst), nil
	}
	out, err := e.toCodec().AppendBinary(dst)
	return out, mapCompactStreamErr(err)
}

// compactStreamView preserves a compact 96-byte layout while delegating
// grammar, scanning, and decoding to github.com/thesyncim/vibecodec/compactstream.
type compactStreamView struct {
	kind      uint8
	width     uint8
	count     int32
	dictCount int32
	encoded   int32
	dictDir   []byte
	dictData  []byte
	data      []byte
	dict      *TableDict
}

func (v compactStreamView) toCodec() compactstream.View {
	return compactstream.NewView(
		v.kind, v.width, int(v.count), int(v.dictCount),
		v.dictDir, v.dictData, v.data, int(v.encoded), v.dict.rawTableDict(),
	)
}

func compactStreamViewFromCodec(c compactstream.View, dict *TableDict) compactStreamView {
	return compactStreamView{
		kind:      c.Kind(),
		width:     c.Width(),
		count:     int32(c.Count()),
		dictCount: int32(c.DictCount()),
		dictDir:   c.DictDir(),
		dictData:  c.DictData(),
		data:      c.Data(),
		encoded:   int32(c.Encoded()),
		dict:      dict,
	}
}

func compactStreamBounds(src []byte) (int, int, int, int) { return compactstream.Bounds(src) }
func compactStreamEncodedLen(src []byte) (int, bool)      { return compactstream.EncodedLen(src) }
func openCompactStream(src []byte) (compactStreamView, error) {
	return openCompactStreamWithDict(src, nil)
}
func openCompactStreamWithDict(src []byte, dict *TableDict) (compactStreamView, error) {
	v, err := compactstream.OpenWithDict(src, dict.rawTableDict())
	if err != nil {
		return compactStreamView{}, mapCompactStreamErr(err)
	}
	return compactStreamViewFromCodec(v, dict), nil
}
func admittedCompactStream(src []byte) (compactStreamView, bool) {
	return admittedCompactStreamWithDict(src, nil)
}
func admittedCompactStreamWithDict(src []byte, dict *TableDict) (compactStreamView, bool) {
	v, ok := compactstream.AdmittedWithDict(src, dict.rawTableDict())
	if !ok {
		return compactStreamView{}, false
	}
	return compactStreamViewFromCodec(v, dict), true
}

func (v *compactStreamView) encoding() compactStreamEncoding {
	return compactStreamEncoding{
		kind:   v.kind,
		width:  v.width,
		count:  int(v.count),
		data:   v.data,
		stored: v,
	}
}

func (v compactStreamView) appendBinary(dst []byte) []byte { return v.toCodec().AppendBinary(dst) }
func (v compactStreamView) appendValue(dst []byte, row int) ([]byte, bool) {
	return v.toCodec().AppendValue(dst, row)
}
func (v compactStreamView) validate() error { return mapCompactStreamErr(v.toCodec().Validate()) }
func (v compactStreamView) validateCrossDeltaSyntax() bool {
	return v.toCodec().ValidateCrossDeltaSyntax()
}
func (v compactStreamView) validateCrossFDSyntax() bool { return v.toCodec().ValidateCrossFDSyntax() }

func (v compactStreamView) validateCrossDeltaRef(hole int, ref *compactStreamView) bool {
	var cr *compactstream.View
	if ref != nil {
		tmp := ref.toCodec()
		cr = &tmp
	}
	return v.toCodec().ValidateCrossDeltaRef(hole, cr)
}

func (v compactStreamView) validateCrossFDRef(hole int, ref *compactStreamView) bool {
	var cr *compactstream.View
	if ref != nil {
		tmp := ref.toCodec()
		cr = &tmp
	}
	return v.toCodec().ValidateCrossFDRef(hole, cr)
}

func (v *compactStreamView) shapeCoordinate(rank, ordinal int) int {
	c := v.toCodec()
	return c.ShapeCoordinate(rank, ordinal)
}
func (v *compactStreamView) matchesShapeRows(shapeRows, leafRows int) bool {
	c := v.toCodec()
	return c.MatchesShapeRows(shapeRows, leafRows)
}
func (v compactStreamView) dictionaryEntry(id int) ([]byte, bool) {
	return v.toCodec().DictionaryEntry(id)
}
func (v compactStreamView) alphabetBlock(block int) (base uint64, lengths []byte, packedBit, rows, width int) {
	return v.toCodec().AlphabetBlock(block)
}
func (v compactStreamView) alphabetParts() (alphabet, prefix, suffix []byte, ok bool) {
	return v.toCodec().AlphabetParts()
}
func (v *compactStreamView) appendPrefixInteger(dst []byte, value int64) ([]byte, bool) {
	c := v.toCodec()
	return c.AppendPrefixInteger(dst, value)
}
func (v compactStreamView) barePrefixIntegerArithmetic() (first, step int64, ok bool) {
	return v.toCodec().BarePrefixIntegerArithmetic()
}
func (v compactStreamView) countDictionaryEqual(needle []byte) (int, bool) {
	return v.toCodec().CountDictionaryEqual(needle)
}
func (v compactStreamView) countIntegerEqual(needle int64) (int, bool) {
	return v.toCodec().IntegerEqual(needle)
}
func (v compactStreamView) countIntegerOrdered(needle int64, op UnifiedIntegerOrder) (int, bool) {
	return v.toCodec().IntegerOrdered(needle, op)
}
func (v compactStreamView) countIntegerInterval(interval UnifiedIntegerInterval) (int, bool) {
	return v.toCodec().IntegerInterval(interval)
}
func (v compactStreamView) countIntegerExtrema() (int64, int64, bool, bool) {
	return v.toCodec().CountIntegerExtrema()
}
func (v compactStreamView) countNumberEqual(needle []byte, needleInt int64, needleIsInt bool, scratch []byte, ids []uint64) (int, []byte, []uint64, bool) {
	return v.toCodec().NumberEqual(needle, needleInt, needleIsInt, scratch, ids)
}
func (v compactStreamView) countSpellingEqual(needle, scratch []byte) (int, []byte, bool) {
	return v.toCodec().SpellingEqual(needle, scratch)
}
func (v compactStreamView) restartInteger(prefix, row int) (int64, bool) {
	return v.toCodec().RestartInteger(prefix, row)
}
func (v compactStreamView) rankAffineIsNumber() bool { return v.toCodec().RankAffineIsNumber() }
func (v compactStreamView) rankAffineInteger(rank int) (int64, bool) {
	return v.toCodec().RankAffineInteger(rank)
}
func (v compactStreamView) vccIntAt(ordinal int) (int64, bool) { return v.toCodec().IntegerAt(ordinal) }
func (v compactStreamView) vccDictIDAt(ordinal int) (uint32, bool) {
	return v.toCodec().DictionaryIDAt(ordinal)
}
func (v compactStreamView) decodeCrossDeltaAt(ordinal int, refVal int64) (int64, bool, bool) {
	return v.toCodec().DecodeCrossDeltaAt(ordinal, refVal)
}
func (v compactStreamView) appendCrossDeltaAt(dst []byte, ordinal int, refVal int64) ([]byte, bool) {
	return v.toCodec().AppendCrossDeltaAt(dst, ordinal, refVal)
}
func (v compactStreamView) decodeCrossDeltaBatchInto(dst, colA, unpackTmp []int64) bool {
	return v.toCodec().DecodeCrossDeltaBatchInto(dst, colA, unpackTmp)
}
func (v compactStreamView) crossFDIDAt(ordinal int, refID uint32) (int, bool) {
	return v.toCodec().CrossFDIDAt(ordinal, refID)
}
func (v compactStreamView) appendCrossFDAt(dst []byte, ordinal int, refID uint32) ([]byte, bool) {
	return v.toCodec().AppendCrossFDAt(dst, ordinal, refID)
}

func (v compactStreamView) packedDeltaIntegerAt(row, prefix int) (int64, bool) {
	if row < 0 || row >= int(v.count) {
		return 0, false
	}
	block := row / compactStreamRestart
	cursor := int(binary.LittleEndian.Uint32(v.data[prefix+block*4:]))
	value := int64(binary.LittleEndian.Uint64(v.data[cursor:]))
	width := int(v.data[cursor+8])
	steps := row - block*compactStreamRestart
	if steps == 0 || width == 0 {
		return value, true
	}
	return decodePackedDeltaSteps(value, v.data[cursor+9:], width, steps), true
}

// compactRankLayout adapts *CompactPrimaryStripeView to compactstream.RankLayout.
type compactRankLayout struct{ v *CompactPrimaryStripeView }

func (l compactRankLayout) Rows() int       { return l.v.rows }
func (l compactRankLayout) ShapeCount() int { return l.v.ShapeCount() }
func (l compactRankLayout) ShapeRows(shape int) (int, bool) {
	e, ok := l.v.shapeEntry(shape)
	return e.rows, ok
}
func (l compactRankLayout) RowShape(rank int) int           { return l.v.rowShape(rank) }
func (l compactRankLayout) ShapeOrdinal(end, shape int) int { return l.v.shapeOrdinal(end, shape) }

type compactRankContext struct {
	shape     int
	shapeRows int
	storage   []uint16
	ranks     []uint16
	resolved  bool
	inner     compactstream.RankContext
}

func (c *compactRankContext) resolve(v *CompactPrimaryStripeView) {
	if c == nil || c.resolved || v == nil {
		return
	}
	c.inner = compactstream.NewRankContext(c.shape, c.shapeRows, c.storage)
	c.inner.Resolve(compactRankLayout{v})
	c.ranks = c.inner.Ranks()
	c.resolved = true
}

func (v *CompactPrimaryStripeView) countShapeBefore(shape, end int) int {
	if end <= 0 {
		return 0
	}
	if end >= v.rows {
		e, ok := v.shapeEntry(shape)
		if !ok {
			return 0
		}
		return e.rows
	}
	return v.shapeOrdinal(end, shape)
}

func (v *CompactPrimaryStripeView) shapeRank(shape, ordinal int) (int, bool) {
	total := v.countShapeBefore(shape, v.rows)
	if ordinal < 0 || ordinal >= total {
		return 0, false
	}
	lo, hi := 0, (v.rows+compactStreamRestart-1)/compactStreamRestart
	for lo < hi {
		mid := (lo + hi) / 2
		if v.countShapeBefore(shape, mid*compactStreamRestart) <= ordinal {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	start := (lo - 1) * compactStreamRestart
	seen := v.countShapeBefore(shape, start)
	for rank := start; rank < min(start+compactStreamRestart, v.rows); rank++ {
		if v.rowShape(rank) == shape {
			if seen == ordinal {
				return rank, true
			}
			seen++
		}
	}
	return 0, false
}

func (v *CompactPrimaryStripeView) rankAffineShapeEqual(stream compactStreamView, shape int, value int64) int {
	if rank, found := stream.toCodec().RankAffineFindInteger(value); found && v.rowShape(rank) == shape {
		return 1
	}
	return 0
}

func (v *CompactPrimaryStripeView) rankAffineShapeSpelling(stream compactStreamView, shape int, value []byte) int {
	if rank, found := stream.toCodec().RankAffineFindSpelling(value); found && v.rowShape(rank) == shape {
		return 1
	}
	return 0
}

func (v *CompactPrimaryStripeView) rankAffineShapeOrdered(stream compactStreamView, shape int, needle int64, op UnifiedIntegerOrder) (int, bool) {
	lo, hi, ok := stream.toCodec().RankAffineOrderedRange(v.rows, needle, op)
	if !ok {
		return 0, false
	}
	return v.countShapeBefore(shape, hi) - v.countShapeBefore(shape, lo), true
}

func (v *CompactPrimaryStripeView) rankAffineShapeInterval(stream compactStreamView, shape int, interval UnifiedIntegerInterval) (int, bool) {
	if !stream.toCodec().RankAffineIsNumber() {
		return 0, false
	}
	if !interval.UpperUnbounded && interval.Upper <= interval.Lower {
		return 0, true
	}
	lower, _ := v.rankAffineShapeOrdered(stream, shape, interval.Lower, UnifiedIntegerGreaterEqual)
	if interval.UpperUnbounded {
		return lower, true
	}
	upper, _ := v.rankAffineShapeOrdered(stream, shape, interval.Upper, UnifiedIntegerGreaterEqual)
	return lower - upper, true
}

func (v *CompactPrimaryStripeView) rankAffineShapeExtrema(stream compactStreamView, shape int) (minimum, maximum int64, found, supported bool) {
	cs := stream.toCodec()
	if !cs.RankAffineIsNumber() {
		return 0, 0, false, false
	}
	total := v.countShapeBefore(shape, v.rows)
	if total == 0 {
		return 0, 0, false, true
	}
	first, ok1 := v.shapeRank(shape, 0)
	last, ok2 := v.shapeRank(shape, total-1)
	if !ok1 || !ok2 {
		return 0, 0, false, false
	}
	a, _ := cs.RankAffineInteger(first)
	b, _ := cs.RankAffineInteger(last)
	return min(a, b), max(a, b), true, true
}

type vccShapeScratch struct {
	inner compactstream.VCCShapeScratch
}

func (s *vccShapeScratch) reset() { s.inner.Reset() }

func (s *vccShapeScratch) maybeEncodeShapeVCC1(hole int, indep compactStreamEncoding) (compactStreamEncoding, bool) {
	enc, ok := s.inner.MaybeEncodeShapeVCC1(hole, indep.toCodec())
	if !ok {
		return compactStreamEncoding{}, false
	}
	return compactStreamEncodingFromCodec(enc), true
}

type compactStreamScratch struct {
	inner            compactstream.Scratch
	data             [4][]byte
	dict             [4][][]byte
	dictRowIDs       []uint32
	integers         []int64
	dates            []int32
	noStructural     bool
	skipFSST         bool
	skipHighCardDict bool
	fsstHintView     *CompactPrimaryStripeView
	fsstHintBody     []byte
	structural       *StructuralScratch
	structuralBuf    []byte
	structuralRows   [][]byte
	tableDict        *TableDict
}

func (s *compactStreamScratch) syncInner() *compactstream.Scratch {
	s.inner.SetTableDict(s.tableDict.rawTableDict())
	s.inner.SetFSSTHintBody(s.fsstHintBody)
	s.inner.SetSkipFSST(s.skipFSST)
	s.inner.SetNoStructural(s.noStructural)
	s.inner.SetSkipHighCardDict(s.skipHighCardDict)
	return &s.inner
}

func (s *compactStreamScratch) encode(values [][]byte) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeInto(values))
}
func (s *compactStreamScratch) encodeKeys(values [][]byte) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeKeysInto(values))
}
func (s *compactStreamScratch) encodeShape(values [][]byte, ranks []uint16, leafRows int) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeShapeInto(values, ranks, leafRows))
}
func (s *compactStreamScratch) encodeShapeWithRankContext(
	values [][]byte,
	ranks []uint16,
	leafRows int,
	rankContext *compactRankContext,
	rankView *CompactPrimaryStripeView,
) compactStreamEncoding {
	var rc *compactstream.RankContext
	if rankContext != nil {
		rankContext.inner = compactstream.NewRankContext(rankContext.shape, rankContext.shapeRows, rankContext.storage)
		rc = &rankContext.inner
	}
	var rl compactstream.RankLayout
	if rankView != nil {
		rl = compactRankLayout{rankView}
	}
	enc := compactStreamEncodingFromCodec(s.syncInner().EncodeShapeWithRankContext(values, ranks, leafRows, rc, rl))
	if rankContext != nil {
		rankContext.ranks = rankContext.inner.Ranks()
		rankContext.resolved = rankContext.ranks != nil
	}
	return enc
}
func (s *compactStreamScratch) encodeDate(slot int, values []int32) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeDate(slot, values))
}
func (s *compactStreamScratch) encodeDeltaPack(slot int, values []int64) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeDeltaPack(slot, values))
}
func (s *compactStreamScratch) encodeFront(slot int, values [][]byte) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().EncodeFront(slot, values))
}
func (s *compactStreamScratch) encodePrefixIntShape(slot int, values [][]byte, ranks []uint16, leafRows int) (compactStreamEncoding, bool) {
	enc, ok := s.syncInner().EncodePrefixIntShape(slot, values, ranks, leafRows)
	return compactStreamEncodingFromCodec(enc), ok
}
func (s *compactStreamScratch) finishDictionary(values [][]byte) compactStreamEncoding {
	return compactStreamEncodingFromCodec(s.syncInner().FinishDictionary(values))
}
func (s *compactStreamScratch) measureDictionary(values [][]byte) int {
	return s.syncInner().MeasureDictionary(values)
}
func (s *compactStreamScratch) measureDictionaryWithLimit(values [][]byte, limit int) int {
	return s.syncInner().MeasureDictionaryWithLimit(values, limit)
}

func compactCommonPrefix(a, b []byte) int           { return compactstream.CompactCommonPrefix(a, b) }
func compactPutBits(dst []byte, b, w int, v uint64) { compactstream.CompactPutBits(dst, b, w, v) }
func compactReadBits(data []byte, b, w int) uint64  { return compactstream.ReadBits(data, b, w) }
func readCompactUvarint(src []byte) (uint64, int, bool) {
	return compactstream.ReadUvarint(src)
}
func decodePackedDeltaSteps(value int64, packed []byte, width, steps int) int64 {
	return compactstream.DecodePackedDeltaSteps(value, packed, width, steps)
}
func appendCompactDateArithmetic(dst []byte, ordinal int32) []byte {
	return compactstream.AppendCompactDateArithmetic(dst, ordinal)
}
func compactDateOrdinal(needle []byte) (int32, bool) { return compactstream.DateOrdinal(needle) }
func compactDaysBeforeYear(year int) int             { return compactstream.DaysBeforeYear(year) }
func isVCCIntBaseKind(kind uint8) bool               { return compactstream.IsVCCIntBaseKind(kind) }
func vccCrossDeltaPackedBytes(rows int, bw uint8) int {
	return compactstream.VCCPackedBytes(rows, bw)
}
func compactSpreadAlphabet5(packed uint64) uint64 {
	return compactstream.SpreadAlphabet5(packed)
}

func compactScanAlphabetSIMD(dst, data []byte, bit, width, cardinality int, base byte) (int, bool) {
	return compactstream.ScanAlphabetSIMD(dst, data, bit, width, cardinality, base)
}

type compactStreamSequentialState struct {
	inner compactstream.SeqState
}

func newCompactSeqState(next int) compactStreamSequentialState {
	var s compactStreamSequentialState
	s.inner.SetNext(next)
	return s
}

func (s *compactStreamSequentialState) appendArithmeticPrefixKey(dst []byte, v *compactStreamView, row int) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendArithmeticPrefixKey(dst, &cv, row)
}
func (s *compactStreamSequentialState) appendDictionary(dst []byte, v *compactStreamView, row int, bounds []uint16) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendDictionary(dst, &cv, row, bounds)
}
func (s *compactStreamSequentialState) appendFrontKey(dst []byte, v *compactStreamView, row int, previous []byte) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendFrontKey(dst, &cv, row, previous)
}
func (s *compactStreamSequentialState) appendValue(dst []byte, v *compactStreamView, row int) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendValue(dst, &cv, row)
}
func (s *compactStreamSequentialState) appendRankAffine(dst []byte, v *compactStreamView, row int) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendRankAffine(dst, &cv, row)
}
func (s *compactStreamSequentialState) appendAlphabet(dst []byte, v *compactStreamView, row int) ([]byte, bool) {
	cv := v.toCodec()
	return s.inner.AppendAlphabet(dst, &cv, row)
}
func (s *compactStreamSequentialState) seek(v *compactStreamView, row int) {
	cv := v.toCodec()
	s.inner.Seek(&cv, row)
}
func (s *compactStreamSequentialState) skipAlphabet(v *compactStreamView, row int) bool {
	cv := v.toCodec()
	return s.inner.SkipAlphabet(&cv, row)

}

// A March-based four-year cycle ends with leap day. Gregorian centuries omit
// that final day except every 400 years; the era adjustment skips those three
// missing days before indexing this 2,922-byte read-only table.
var compactDateFourYear = func() (days [1461]uint16) {
	monthDays := [12]int{31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31}
	year, month, day := 0, 3, 1
	for i := range days {
		days[i] = uint16(year<<9 | month<<5 | day)
		limit := monthDays[month-1]
		if month == 2 && year%4 == 0 {
			limit++
		}
		day++
		if day > limit {
			day = 1
			month++
			if month > 12 {
				month = 1
				year++
			}
		}
	}
	return
}()

func appendCompactDate(dst []byte, ordinal int32) []byte {
	return compactstream.AppendCompactDate(dst, ordinal)
}
