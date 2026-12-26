package query

import (
	"bufio"
	"container/heap"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Flat binary spill codec: zero-reflection length-prefixed framing with magic
// headers and fail-closed validation on every record.
var (
	spillRowsMagic   = [4]byte{'V', 'S', 'R', 1}
	spillGroupsMagic = [4]byte{'V', 'S', 'G', 1}
)

const (
	spillScalarKindMask       byte = 0x0f
	spillScalarBoolTrue       byte = 0x10
	spillScalarIsInt          byte = 0x20
	spillScalarRawIsNum       byte = 0x40
	spillScalarHasRaw         byte = 0x80
	spillAggModeNone          byte = 0
	spillAggModeInline        byte = 1
	spillAggModeNumber        byte = 2
	spillAggModeInlineExtreme byte = 3
	spillAggModeFloat8        byte = 4
	spillNumFlagSumSet        byte = 1 << 0
	spillNumFlagSumIsBig      byte = 1 << 1
)

func appendSpillBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func appendSpillString(dst []byte, s string) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func appendSpillScalar(dst []byte, s scalar) []byte {
	tag := byte(s.kind)
	switch s.kind {
	case kindNull:
		return append(dst, tag)
	case kindBool:
		if s.bval {
			tag |= spillScalarBoolTrue
		}
		return append(dst, tag)
	case kindNumber:
		if s.isInt {
			tag |= spillScalarIsInt
		}
		if len(s.raw) > 0 && equalBytes(s.raw, s.num) {
			tag |= spillScalarRawIsNum
		} else if len(s.raw) > 0 {
			tag |= spillScalarHasRaw
		}
		var digits [20]byte
		if s.isInt && len(s.num) == 0 {
			// An integer read from a column has no spelling of its own.
			s.num = strconv.AppendInt(digits[:0], s.ival, 10)
			tag |= spillScalarRawIsNum
		}
		dst = append(dst, tag)
		if s.isInt {
			dst = binary.AppendVarint(dst, s.ival)
		}
		dst = appendSpillBytes(dst, s.num)
		if tag&spillScalarHasRaw != 0 {
			dst = appendSpillBytes(dst, s.raw)
		}
		return dst
	case kindString:
		if len(s.raw) > 0 {
			tag |= spillScalarHasRaw
		}
		dst = append(dst, tag)
		dst = appendSpillString(dst, s.sval)
		if tag&spillScalarHasRaw != 0 {
			dst = appendSpillBytes(dst, s.raw)
		}
		return dst
	case kindContainer:
		dst = append(dst, tag)
		return appendSpillBytes(dst, s.raw)
	default:
		return append(dst, tag)
	}
}

func appendSpillRow(dst []byte, r fileRow) []byte {
	dst = binary.AppendUvarint(dst, r.ordinal)
	dst = binary.AppendUvarint(dst, uint64(len(r.values)))
	for i := range r.values {
		dst = appendSpillScalar(dst, r.values[i])
	}
	dst = binary.AppendUvarint(dst, uint64(len(r.order)))
	for i := range r.order {
		dst = appendSpillScalar(dst, r.order[i])
	}
	return dst
}

func appendSpillAgg(dst []byte, a aggAcc, numScratch *[]byte) []byte {
	dst = binary.AppendVarint(dst, int64(a.count))
	dst = binary.AppendUvarint(dst, uint64(a.dscale))
	if a.flags&aggFlagFloat8 != 0 {
		dst = append(dst, spillAggModeFloat8)
		dst = binary.AppendVarint(dst, int64(a.numN))
		return binary.AppendVarint(dst, a.smallCoeff)
	}
	if a.flags&aggFlagOverflow == 0 {
		if a.flags&aggFlagInlineSum != 0 {
			dst = append(dst, spillAggModeInline)
			dst = binary.AppendVarint(dst, int64(a.numN))
			dst = binary.AppendVarint(dst, a.smallCoeff)
			dst = binary.AppendVarint(dst, a.smallScale)
			return dst
		}
		if a.flags&aggFlagInlineExtreme != 0 {
			dst = append(dst, spillAggModeInlineExtreme)
			dst = binary.AppendVarint(dst, int64(a.numN))
			dst = binary.AppendVarint(dst, a.smallCoeff)
			return dst
		}
		if a.num == nil {
			return append(dst, spillAggModeNone)
		}
	}
	if a.num == nil {
		return append(dst, spillAggModeNone)
	}
	dst = append(dst, spillAggModeNumber)
	dst = binary.AppendVarint(dst, int64(a.num.n))
	var nf byte
	if a.num.sum.set {
		nf |= spillNumFlagSumSet
		if a.num.sum.big {
			nf |= spillNumFlagSumIsBig
		}
	}
	dst = append(dst, nf)
	if a.num.sum.set {
		if a.num.sum.big {
			*numScratch = a.num.sum.coeff.Append((*numScratch)[:0], 10)
			dst = appendSpillBytes(dst, *numScratch)
			*numScratch = a.num.sum.scale.Append((*numScratch)[:0], 10)
			dst = appendSpillBytes(dst, *numScratch)
		} else {
			dst = binary.AppendVarint(dst, a.num.sum.smallCoeff)
			dst = binary.AppendVarint(dst, a.num.sum.smallScale)
		}
	}
	return appendSpillScalar(dst, a.num.extreme)
}

func appendSpillGroup(dst []byte, g fileGroup, numScratch *[]byte) []byte {
	dst = appendSpillString(dst, g.key)
	dst = binary.AppendUvarint(dst, g.first)
	dst = binary.AppendVarint(dst, g.bytes)
	dst = binary.AppendUvarint(dst, uint64(len(g.scalars)))
	for i := range g.scalars {
		dst = appendSpillScalar(dst, g.scalars[i])
	}
	dst = binary.AppendUvarint(dst, uint64(len(g.accs)))
	for i := range g.accs {
		dst = appendSpillAgg(dst, g.accs[i], numScratch)
	}
	return dst
}

func writeSpillFrame(w *bufio.Writer, buf []byte) error {
	payloadLen := len(buf) - 4
	if uint64(payloadLen) > uint64(^uint32(0)) {
		return fmt.Errorf("query: spill record exceeds 4GiB frame limit")
	}
	binary.LittleEndian.PutUint32(buf[:4], uint32(payloadLen))
	_, err := w.Write(buf)
	return err
}

type spillFrameReader struct {
	r         *bufio.Reader
	remaining int64
	hdr       [4]byte
	buf       []byte
}

func openSpillFrameReader(f *os.File, wantMagic [4]byte) (spillFrameReader, error) {
	info, err := f.Stat()
	if err != nil {
		return spillFrameReader{}, err
	}
	// Group merges hold one reader per input run concurrently.
	size := 64 << 10
	if wantMagic == spillGroupsMagic {
		size = 8 << 10
	}
	fr := spillFrameReader{
		r:         bufio.NewReaderSize(f, size),
		remaining: info.Size(),
	}
	if fr.remaining < 4 {
		return spillFrameReader{}, fmt.Errorf("%w: truncated spill header", ErrSpillCorrupt)
	}
	var magic [4]byte
	if _, err := io.ReadFull(fr.r, magic[:]); err != nil {
		return spillFrameReader{}, fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
	}
	if magic != wantMagic {
		return spillFrameReader{}, fmt.Errorf("%w: invalid spill stream header", ErrSpillCorrupt)
	}
	fr.remaining -= 4
	return fr, nil
}

func (fr *spillFrameReader) readFrame() ([]byte, error) {
	_, err := io.ReadFull(fr.r, fr.hdr[:])
	if err == io.EOF {
		return nil, io.EOF
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
	}
	fr.remaining -= 4
	frameLen := int64(binary.LittleEndian.Uint32(fr.hdr[:]))
	if frameLen > fr.remaining || frameLen > int64(math.MaxInt) {
		return nil, fmt.Errorf(
			"%w: frame length %d exceeds remaining %d bytes",
			ErrSpillCorrupt, frameLen, fr.remaining,
		)
	}
	n := int(frameLen)
	if cap(fr.buf) < n {
		// Varints often grow by one byte as the merge advances. Readers
		// exchange frames, so round small capacities to a shared size.
		size := n
		if n < 1024 {
			size = (n + 63) &^ 63
		}
		fr.buf = make([]byte, n, size)
	} else {
		fr.buf = fr.buf[:n]
	}
	if _, err := io.ReadFull(fr.r, fr.buf); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
	}
	fr.remaining -= frameLen
	return fr.buf, nil
}

type spillDecoder struct {
	b   []byte
	pos int
}

func (d *spillDecoder) readByte() (byte, error) {
	if d.pos >= len(d.b) {
		return 0, fmt.Errorf("%w: unexpected end of spill record", ErrSpillCorrupt)
	}
	v := d.b[d.pos]
	d.pos++
	return v, nil
}

func (d *spillDecoder) readUvarint() (uint64, error) {
	v, n := binary.Uvarint(d.b[d.pos:])
	if n <= 0 {
		return 0, fmt.Errorf("%w: invalid uvarint in spill record", ErrSpillCorrupt)
	}
	d.pos += n
	return v, nil
}

func (d *spillDecoder) readVarint() (int64, error) {
	v, n := binary.Varint(d.b[d.pos:])
	if n <= 0 {
		return 0, fmt.Errorf("%w: invalid varint in spill record", ErrSpillCorrupt)
	}
	d.pos += n
	return v, nil
}

func (d *spillDecoder) readBytes() ([]byte, error) {
	length, err := d.readUvarint()
	if err != nil {
		return nil, err
	}
	rem := uint64(len(d.b) - d.pos)
	if length > rem {
		return nil, fmt.Errorf("%w: truncated byte slice in spill record", ErrSpillCorrupt)
	}
	if length == 0 {
		return nil, nil
	}
	start := d.pos
	end := d.pos + int(length)
	d.pos = end
	return d.b[start:end:end], nil
}

func (d *spillDecoder) readString() (string, error) {
	b, err := d.readBytes()
	if err != nil || len(b) == 0 {
		return "", err
	}
	return byteview.String(b), nil
}

func (d *spillDecoder) readScalar() (scalar, error) {
	tag, err := d.readByte()
	if err != nil {
		return scalar{}, err
	}
	kind := scalarKind(tag & spillScalarKindMask)
	if kind > kindContainer {
		return scalar{}, fmt.Errorf("%w: invalid scalar kind %d", ErrSpillCorrupt, kind)
	}
	switch kind {
	case kindNull:
		if tag != byte(kindNull) {
			return scalar{}, fmt.Errorf("%w: invalid null scalar flags", ErrSpillCorrupt)
		}
		return scalar{kind: kindNull}, nil
	case kindBool:
		if tag&^(spillScalarKindMask|spillScalarBoolTrue) != 0 {
			return scalar{}, fmt.Errorf("%w: invalid bool scalar flags", ErrSpillCorrupt)
		}
		return scalar{kind: kindBool, bval: tag&spillScalarBoolTrue != 0}, nil
	case kindNumber:
		if tag&spillScalarBoolTrue != 0 || (tag&spillScalarRawIsNum != 0 && tag&spillScalarHasRaw != 0) {
			return scalar{}, fmt.Errorf("%w: invalid number scalar flags", ErrSpillCorrupt)
		}
		s := scalar{kind: kindNumber, isInt: tag&spillScalarIsInt != 0}
		if s.isInt {
			ival, err := d.readVarint()
			if err != nil {
				return scalar{}, err
			}
			s.ival = ival
		}
		num, err := d.readBytes()
		if err != nil {
			return scalar{}, err
		}
		if !validJSONNumber(byteview.String(num)) {
			return scalar{}, fmt.Errorf("%w: invalid JSON number", ErrSpillCorrupt)
		}
		s.num = num
		if tag&spillScalarRawIsNum != 0 {
			s.raw = num
		} else if tag&spillScalarHasRaw != 0 {
			raw, err := d.readBytes()
			if err != nil {
				return scalar{}, err
			}
			s.raw = raw
		}
		return s, nil
	case kindString:
		if tag&^(spillScalarKindMask|spillScalarHasRaw) != 0 {
			return scalar{}, fmt.Errorf("%w: invalid string scalar flags", ErrSpillCorrupt)
		}
		sval, err := d.readString()
		if err != nil {
			return scalar{}, err
		}
		s := scalar{kind: kindString, sval: sval}
		if tag&spillScalarHasRaw != 0 {
			raw, err := d.readBytes()
			if err != nil {
				return scalar{}, err
			}
			s.raw = raw
		}
		return s, nil
	case kindContainer:
		if tag != byte(kindContainer) {
			return scalar{}, fmt.Errorf("%w: invalid container scalar flags", ErrSpillCorrupt)
		}
		raw, err := d.readBytes()
		if err != nil {
			return scalar{}, err
		}
		return scalar{kind: kindContainer, raw: raw}, nil
	default:
		return scalar{}, fmt.Errorf("%w: invalid scalar kind %d", ErrSpillCorrupt, kind)
	}
}

func (d *spillDecoder) readAgg(kind aggKind, budget *aggregateBudget) (aggAcc, error) {
	count, err := d.readVarint()
	if err != nil {
		return aggAcc{}, err
	}
	if count < 0 || int64(int(count)) != count {
		return aggAcc{}, fmt.Errorf("%w: negative aggregate count", ErrSpillCorrupt)
	}
	dscale, err := d.readUvarint()
	if err != nil {
		return aggAcc{}, err
	}
	if dscale > math.MaxInt32 {
		return aggAcc{}, fmt.Errorf("%w: aggregate display scale out of range", ErrSpillCorrupt)
	}
	out := aggAcc{count: int(count), dscale: int32(dscale)}
	mode, err := d.readByte()
	if err != nil {
		return aggAcc{}, err
	}
	switch mode {
	case spillAggModeNone:
		return out, nil
	case spillAggModeInline:
		if kind != aggSum && kind != aggAvg {
			return aggAcc{}, fmt.Errorf("%w: inline numeric aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		smallCoeff, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		smallScale, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if err := out.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
			return aggAcc{}, err
		}
		out.numN = int(numN)
		out.smallCoeff = smallCoeff
		out.smallScale = smallScale
		out.flags = aggFlagInlineSum
		return out, nil
	case spillAggModeFloat8:
		if kind != aggSum && kind != aggAvg {
			return aggAcc{}, fmt.Errorf("%w: float8 aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		bits, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		out.numN = int(numN)
		out.smallCoeff = bits
		out.flags = aggFlagFloat8
		return out, nil
	case spillAggModeInlineExtreme:
		if kind != aggMin && kind != aggMax {
			return aggAcc{}, fmt.Errorf("%w: inline extreme aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		extremeVal, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if err := out.lease.reserve(budget, aggregateAccBaseBytes); err != nil {
			return aggAcc{}, err
		}
		out.numN = int(numN)
		out.smallCoeff = extremeVal
		out.flags = aggFlagInlineExtreme
		return out, nil
	case spillAggModeNumber:
		if kind != aggSum && kind != aggAvg && kind != aggMin && kind != aggMax {
			return aggAcc{}, fmt.Errorf("%w: numeric aggregate invalid for kind %d", ErrSpillCorrupt, kind)
		}
		numN, err := d.readVarint()
		if err != nil {
			return aggAcc{}, err
		}
		if numN < 0 || int64(int(numN)) != numN {
			return aggAcc{}, fmt.Errorf("%w: negative numeric aggregate count", ErrSpillCorrupt)
		}
		nf, err := d.readByte()
		if err != nil {
			return aggAcc{}, err
		}
		if nf&^(spillNumFlagSumSet|spillNumFlagSumIsBig) != 0 {
			return aggAcc{}, fmt.Errorf("%w: invalid numeric aggregate flags", ErrSpillCorrupt)
		}
		var coeffBytes, scaleBytes []byte
		var smallCoeff, smallScale int64
		sumSet := nf&spillNumFlagSumSet != 0
		sumBig := nf&spillNumFlagSumIsBig != 0
		if sumBig && !sumSet {
			return aggAcc{}, fmt.Errorf("%w: big flag without sum set", ErrSpillCorrupt)
		}
		if (kind == aggSum || kind == aggAvg) && numN > 0 && !sumSet {
			return aggAcc{}, fmt.Errorf("%w: missing sum for numeric aggregate", ErrSpillCorrupt)
		}
		if sumSet {
			if sumBig {
				coeffBytes, err = d.readBytes()
				if err != nil {
					return aggAcc{}, err
				}
				scaleBytes, err = d.readBytes()
				if err != nil {
					return aggAcc{}, err
				}
			} else {
				smallCoeff, err = d.readVarint()
				if err != nil {
					return aggAcc{}, err
				}
				smallScale, err = d.readVarint()
				if err != nil {
					return aggAcc{}, err
				}
			}
		}
		extreme, err := d.readScalar()
		if err != nil {
			return aggAcc{}, err
		}
		if (kind == aggMin || kind == aggMax) && numN > 0 && extreme.kind != kindNumber && extreme.kind != kindString {
			return aggAcc{}, fmt.Errorf("%w: min/max extreme of kind %d", ErrSpillCorrupt, extreme.kind)
		}
		payload := saturatedBytes(int64(len(coeffBytes)), int64(len(scaleBytes)))
		payload = saturatedBytes(payload, int64(len(extreme.num)+len(extreme.sval)))
		payload = saturatedBytes(payload, 32)
		need := saturatedBytes(aggregateAccBaseBytes, saturatedProduct(8, payload))
		if err := out.lease.reserve(budget, need); err != nil {
			return aggAcc{}, err
		}
		out.flags = aggFlagOverflow
		out.num = &numberAcc{n: int(numN)}
		if kind == aggMin || kind == aggMax {
			// The decoded extreme borrows the spill frame; the state owns a copy.
			copyAggregateExtreme(out.num, extreme)
		}
		if !sumSet {
			return out, nil
		}
		out.num.sum.set = true
		if !sumBig {
			out.num.sum.smallCoeff = smallCoeff
			out.num.sum.smallScale = smallScale
			out.num.sum.digits = intDigits64(smallCoeff)
			return out, nil
		}
		if _, ok := out.num.sum.coeff.SetString(byteview.String(coeffBytes), 10); !ok {
			return aggAcc{}, fmt.Errorf(
				"%w: invalid exact aggregate coefficient", ErrSpillCorrupt)
		}
		if _, ok := out.num.sum.scale.SetString(byteview.String(scaleBytes), 10); !ok {
			return aggAcc{}, fmt.Errorf(
				"%w: invalid exact aggregate exponent", ErrSpillCorrupt)
		}
		out.num.sum.big = true
		out.num.sum.normalizeBig()
		return out, nil
	default:
		return aggAcc{}, fmt.Errorf("%w: invalid aggregate mode %d", ErrSpillCorrupt, mode)
	}
}

func decodeSpillRow(frame []byte, wantCols, wantOrder int) (fileRow, error) {
	return decodeSpillRowInto(append([]byte(nil), frame...), make([]scalar, wantCols+wantOrder), wantCols, wantOrder)
}

// decodeSpillRowInto borrows the frame and caller-provided scalar storage.
func decodeSpillRowInto(frame []byte, scalars []scalar, wantCols, wantOrder int) (fileRow, error) {
	d := spillDecoder{b: frame}
	ordinal, err := d.readUvarint()
	if err != nil {
		return fileRow{}, err
	}
	nVals, err := d.readUvarint()
	if err != nil {
		return fileRow{}, err
	}
	if nVals != uint64(wantCols) {
		return fileRow{}, fmt.Errorf(
			"%w: row shape has %d values, want %d",
			ErrSpillCorrupt, nVals, wantCols,
		)
	}
	values := scalars[:wantCols]
	order := scalars[wantCols:]
	for i := range values {
		values[i], err = d.readScalar()
		if err != nil {
			return fileRow{}, err
		}
	}
	nOrder, err := d.readUvarint()
	if err != nil {
		return fileRow{}, err
	}
	if nOrder != uint64(wantOrder) {
		return fileRow{}, fmt.Errorf(
			"%w: row shape is %d values/%d order keys, want %d/%d",
			ErrSpillCorrupt, nVals, nOrder, wantCols, wantOrder,
		)
	}
	for i := range order {
		order[i], err = d.readScalar()
		if err != nil {
			return fileRow{}, err
		}
	}
	if d.pos != len(d.b) {
		return fileRow{}, fmt.Errorf("%w: trailing bytes in spill row", ErrSpillCorrupt)
	}
	return fileRow{values: values, order: order, ordinal: ordinal}, nil
}

// decodeSpillGroupInto borrows the frame and reuses the supplied headers.
func decodeSpillGroupInto(frame []byte, budget *aggregateBudget, columns []planColumn, wantScalars int, dst fileGroup) (fileGroup, error) {
	d := spillDecoder{b: frame}
	key, err := d.readString()
	if err != nil {
		return fileGroup{}, err
	}
	first, err := d.readUvarint()
	if err != nil {
		return fileGroup{}, err
	}
	bytes, err := d.readVarint()
	if err != nil {
		return fileGroup{}, err
	}
	if bytes < 0 {
		return fileGroup{}, fmt.Errorf("%w: negative group bytes", ErrSpillCorrupt)
	}
	nScalars, err := d.readUvarint()
	if err != nil {
		return fileGroup{}, err
	}
	if nScalars != uint64(wantScalars) {
		return fileGroup{}, fmt.Errorf(
			"%w: group shape has %d scalars, want %d",
			ErrSpillCorrupt, nScalars, wantScalars,
		)
	}
	scalars := dst.scalars
	if len(scalars) != wantScalars {
		scalars = make([]scalar, wantScalars)
	}
	for i := range scalars {
		scalars[i], err = d.readScalar()
		if err != nil {
			return fileGroup{}, err
		}
	}
	nAccs, err := d.readUvarint()
	if err != nil {
		return fileGroup{}, err
	}
	if nAccs != uint64(len(columns)) {
		return fileGroup{}, fmt.Errorf(
			"%w: group shape is %d scalars/%d accumulators, want %d/%d",
			ErrSpillCorrupt, nScalars, nAccs, wantScalars, len(columns),
		)
	}
	accs := dst.accs
	if len(accs) != len(columns) {
		accs = make([]aggAcc, len(columns))
	}
	for i := range accs {
		accs[i], err = d.readAgg(columns[i].agg, budget)
		if err != nil {
			return fileGroup{}, err
		}
	}
	if d.pos != len(d.b) {
		return fileGroup{}, fmt.Errorf("%w: trailing bytes in spill group", ErrSpillCorrupt)
	}
	return fileGroup{key: key, scalars: scalars, accs: accs, first: first, bytes: bytes}, nil
}

type spillRun struct {
	section *groupSection
	path    string
	size    int64
}

type spillManager struct {
	batch        [2]*groupBatch
	phase        int
	output       *spillOutput
	dir          string
	files        *bytemap.Set
	columns      []planColumn
	groupScalars int
	budget       *aggregateBudget
	limit        int64
	live         int64
	cancel       *CancelFlag
	// removeFile is a test seam for hostile-filesystem cleanup failures. A nil
	// hook is the production fast path and calls os.Remove directly.
	removeFile func(string) error
	// runs and size tally what this execution spilled, and are folded into
	// ExecStats when it ends. The manager counts into itself rather than
	// through a pointer to the caller's ExecStats because that pointer was the
	// last thing forcing a warm execution to allocate: an ExecStats is a
	// quarter-kilobyte struct, and addressing the local one made escape
	// analysis move it to the heap on every single call, spilling or not.
	runs uint64
	size int64
}

// newSpillManager reuses files as its live-run set. An execution that never
// spills — the overwhelming majority — must not pay for a map it never writes
// to, so the set is created on the first create and handed back by cleanup for
// the next execution to reuse.
func newSpillManager(
	dir string,
	files *bytemap.Set,
	columns []planColumn,
	groupScalars int,
	budget *aggregateBudget,
	limit int64,
	cancel *CancelFlag,
) spillManager {
	manager := spillManager{
		dir: dir, files: files, columns: columns, groupScalars: groupScalars,
		budget: budget, limit: limit, cancel: cancel,
	}
	if files != nil && files.Len() > 0 {
		var missing []string
		files.Iterate(func(key []byte) bool {
			path := string(key)
			info, err := os.Stat(path)
			switch {
			case err == nil:
				manager.live = saturatedBytes(manager.live, info.Size())
			case errors.Is(err, os.ErrNotExist):
				missing = append(missing, path)
			default:
				// An unstatable leftover still consumes unknown storage. Charge
				// the whole quota so another run cannot be admitted on the
				// assumption that it disappeared.
				if limit >= 0 {
					manager.live = limit
				}
			}
			return true
		})
		for _, path := range missing {
			files.DeleteString(path)
		}
	}
	return manager
}

type spillQuotaWriter struct {
	dst       io.Writer
	remaining int64
	limit     int64
	cancel    *CancelFlag
}

func (w *spillQuotaWriter) Write(src []byte) (int, error) {
	if err := cancellationError(w.cancel); err != nil {
		return 0, err
	}
	if w.limit >= 0 && int64(len(src)) > w.remaining {
		return 0, &SpillBudgetError{
			Bytes: saturatedBytes(w.limit, 1),
			Limit: w.limit,
		}
	}
	n, err := w.dst.Write(src)
	if w.limit >= 0 {
		w.remaining -= int64(n)
	}
	return n, err
}

// A manager writes one run at a time. Allocate the writer only on first
// spill and reset its budget after each merge changes the live byte count.
type spillOutput struct {
	buf   *bufio.Writer
	quota spillQuotaWriter
}

func (s *spillManager) writer(file *os.File) io.Writer {
	if s.limit < 0 && s.cancel == nil {
		return file
	}
	if s.output == nil {
		s.output = new(spillOutput)
	}
	s.output.quota = spillQuotaWriter{
		dst: file, remaining: max(s.limit-s.live, 0), limit: s.limit,
		cancel: s.cancel,
	}
	return &s.output.quota
}

func (s *spillManager) runWriter(f *os.File, size int) *bufio.Writer {
	if s.output == nil {
		s.output = new(spillOutput)
	}
	dst := s.writer(f)
	if s.output.buf == nil {
		s.output.buf = bufio.NewWriterSize(dst, size)
	} else {
		s.output.buf.Reset(dst)
	}
	return s.output.buf
}

func (s *spillManager) create(pattern string) (*os.File, error) {
	if err := cancellationError(s.cancel); err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(s.dir, pattern)
	if err == nil {
		if s.files == nil {
			s.files = bytemap.NewSet(8)
		}
		s.files.AddString(f.Name())
	}
	return f, err
}

func (s *spillManager) unlink(path string) error {
	if s.removeFile != nil {
		return s.removeFile(path)
	}
	return os.Remove(path)
}

func (s *spillManager) finish(f *os.File) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	// A run is scratch that dies with the statement: it is never synced.
	info, err := f.Stat()
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return spillRun{}, err
	}
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	run := spillRun{path: f.Name(), size: info.Size()}
	if s.limit >= 0 && (run.size > s.limit-s.live) {
		budgetErr := &SpillBudgetError{
			Bytes: saturatedBytes(s.live, run.size),
			Limit: s.limit,
		}
		if removeErr := s.unlink(run.path); removeErr != nil &&
			!errors.Is(removeErr, os.ErrNotExist) {
			// The rejected run still occupies disk. Keep it tracked and charge
			// its actual size so cleanup and the next execution cannot pretend
			// the quota was reclaimed.
			s.live = saturatedBytes(s.live, run.size)
			return spillRun{}, errors.Join(budgetErr, removeErr)
		}
		if s.files != nil {
			s.files.DeleteString(run.path)
		}
		return spillRun{}, budgetErr
	}
	s.runs++
	s.size = saturatedBytes(s.size, run.size)
	s.live = saturatedBytes(s.live, run.size)
	return run, nil
}

func (s *spillManager) remove(run spillRun) error {
	if run.section != nil {
		b := run.section.batch
		b.live--
		if b.live == 0 {
			s.live = max(0, s.live-b.file.offset)
			return b.file.close()
		}
		return nil
	}
	if err := s.unlink(run.path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if s.files != nil {
		s.files.DeleteString(run.path)
	}
	s.live = max(s.live-run.size, 0)
	return nil
}

// cleanup removes every run this execution left behind and returns the emptied
// set so the next execution can reuse its buckets.
func (s *spillManager) cleanup() (*bytemap.Set, error) {
	var cleanupErr error
	for phase, b := range s.batch {
		if b != nil {
			if err := b.release(phase); err != nil {
				cleanupErr = errors.Join(cleanupErr, err)
			}
			s.batch[phase] = nil
		}
	}
	if s.files != nil && s.files.Len() > 0 {
		var removed []string
		s.files.Iterate(func(key []byte) bool {
			path := string(key)
			if err := s.unlink(path); err != nil && !errors.Is(err, os.ErrNotExist) {
				cleanupErr = errors.Join(cleanupErr, err)
				return true
			}
			removed = append(removed, path)
			return true
		})
		if cleanupErr == nil {
			s.files.Reset()
		} else {
			for _, path := range removed {
				s.files.DeleteString(path)
			}
		}
	}
	if cleanupErr == nil {
		s.live = 0
	}
	return s.files, cleanupErr
}

func (s *spillManager) writeRows(p *plan, rows []fileRow) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	slices.SortStableFunc(rows, p.compareFileRows)
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	f, err := s.create("vibejson-query-rows-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 64<<10)
	if _, err := w.Write(spillRowsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	for i := range rows {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = appendSpillRow(buf[:4], rows[i])
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

// writeGroups sorts the group frontier by key and streams it to a run file.
//
// The sort is in place, which invalidates the caller's key-to-position index —
// so every caller either clears that index immediately after a success or is
// abandoning the execution on a failure. Sorting a copy instead would cost one
// allocation per spill for a frontier the caller is about to drop anyway.
func (s *spillManager) writeGroups(groups []fileGroup) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.heap.order != nil {
		slices.SortFunc(groups, b.heap.order.compareFileGroups)
	} else {
		slices.SortFunc(groups, func(a, b fileGroup) int { return strings.Compare(a.key, b.key) })
	}
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	if b := s.batch[s.phase]; b != nil && b.used < maxSpillFanIn {
		return b.write(s, groups)
	}
	f, err := s.create("vibejson-query-groups-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 16<<10)
	if _, err := w.Write(spillGroupsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	var numScratch []byte
	for i := range groups {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		buf = appendSpillGroup(buf[:4], groups[i], &numScratch)
		if err := writeSpillFrame(w, buf); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

type rowCursor struct {
	file *os.File
	fr   spillFrameReader
	row  fileRow
	p    *plan
}

func openRowCursor(p *plan, run spillRun) (*rowCursor, error) {
	f, err := os.Open(run.path)
	if err != nil {
		return nil, err
	}
	fr, err := openSpillFrameReader(f, spillRowsMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c := &rowCursor{
		file: f,
		fr:   fr,
		p:    p,
	}
	if err := c.next(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

// A materialized result owns its frames and scalar headers. Carve them
// from bounded chunks so a single wide row cannot resize the next chunk.
type spillResultStorage struct {
	frames []byte
	heads  []scalar
	accs   []aggAcc
}

// Keep only the selected result, independently of the input frame. An
// overflow accumulator owns its number and its extremum.
func (s *spillResultStorage) ownGroup(g fileGroup, columns []planColumn) fileGroup {
	key := takeSpillSpan(&s.frames, len(g.key), 16<<10)
	copy(key, g.key)
	g.key = byteview.String(key)
	heads := takeSpillSpan(&s.heads, len(g.scalars), 256)
	for i, v := range g.scalars {
		buf := takeSpillSpan(&s.frames, scalarOwnBytes(v), 16<<10)
		_, heads[i] = ownScalarInto(buf[:0], v)
	}
	g.scalars = heads
	accs := takeSpillSpan(&s.accs, len(g.accs), 256)
	copy(accs, g.accs)
	g.accs = accs
	return g
}

func takeSpillSpan[T any](tail *[]T, n, size int) []T {
	if len(*tail) < n {
		if n > size {
			return make([]T, n)
		}
		*tail = make([]T, size)
	}
	out := (*tail)[:n:n]
	*tail = (*tail)[n:]
	return out
}

func (c *rowCursor) next() error { return c.advance(false) }

func (c *rowCursor) advance(borrow bool) error {
	frame, err := c.fr.readFrame()
	if err != nil {
		return spillDecodeError(err)
	}
	cols, order := len(c.p.columns), len(c.p.order)
	if borrow {
		// The merge consumed the previous frame before advancing.
		c.row, err = decodeSpillRowInto(frame, c.row.values[:cols+order], cols, order)
	} else {
		c.row, err = decodeSpillRow(frame, cols, order)
	}
	return err
}

func spillDecodeError(err error) error {
	if errors.Is(err, io.EOF) {
		return err
	}
	return fmt.Errorf("%w: %v", ErrSpillCorrupt, err)
}

type rowHeap struct {
	p     *plan
	items []*rowCursor
}

func (h rowHeap) Len() int           { return len(h.items) }
func (h rowHeap) Less(i, j int) bool { return h.p.compareFileRows(h.items[i].row, h.items[j].row) < 0 }
func (h rowHeap) Swap(i, j int)      { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *rowHeap) Push(x any)        { h.items = append(h.items, x.(*rowCursor)) }
func (h *rowHeap) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items = h.items[:n]
	return x
}

func openRowHeap(p *plan, runs []spillRun) (*rowHeap, error) {
	h := &rowHeap{p: p}
	for _, run := range runs {
		c, err := openRowCursor(p, run)
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			closeRowHeap(h)
			return nil, err
		}
		heap.Push(h, c)
	}
	return h, nil
}

func closeRowHeap(h *rowHeap) {
	for _, c := range h.items {
		_ = c.file.Close()
	}
}

func (s *spillManager) mergeRowRuns(p *plan, runs []spillRun) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	h, err := openRowHeap(p, runs)
	if err != nil {
		return spillRun{}, err
	}
	defer closeRowHeap(h)
	f, err := s.create("vibejson-query-rowmerge-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 64<<10)
	if _, err := w.Write(spillRowsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	at := 0
	for h.Len() != 0 {
		if err := cancellationCheckpoint(s.cancel, at); err != nil {
			_ = f.Close()
			return spillRun{}, err
		}
		at++
		c := heap.Pop(h).(*rowCursor)
		// The row was validated on input. Forward its original encoding.
		_, err := w.Write(c.fr.hdr[:])
		if err == nil {
			_, err = w.Write(c.fr.buf)
		}
		if err != nil {
			_ = c.file.Close()
			_ = f.Close()
			return spillRun{}, err
		}
		if err := c.advance(true); err == nil {
			heap.Push(h, c)
		} else if errors.Is(err, io.EOF) {
			_ = c.file.Close()
		} else {
			_ = c.file.Close()
			_ = f.Close()
			return spillRun{}, err
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

func (s *spillManager) reduceRowRuns(p *plan, runs []spillRun) ([]spillRun, error) {
	return s.reduceRuns(runs, func(batch []spillRun) (spillRun, error) { return s.mergeRowRuns(p, batch) })
}

// Own each projected cell before advancing the input. The row count
// comes from the source batches, never from untrusted spill bytes.
func (s *spillManager) readMergedRows(p *plan, result *Result, runs []spillRun, count int) error {
	if err := cancellationError(s.cancel); err != nil {
		return err
	}
	n := count
	if p.hasLimit {
		n = min(n, p.limit)
	}
	if err := prepareResult(result, p, n); err != nil {
		return err
	}
	h, err := openRowHeap(p, runs)
	if err != nil {
		return err
	}
	defer closeRowHeap(h)
	for i := 0; i < n; i++ {
		if err := cancellationCheckpoint(s.cancel, i); err != nil {
			return err
		}
		if h.Len() == 0 {
			return ErrSpillCorrupt
		}
		c := h.items[0]
		if err := result.fillFileRow(i, c.row); err != nil {
			return err
		}
		if i+1 == n && n < count {
			return nil
		}
		if err := c.advance(true); err == nil {
			heap.Fix(h, 0)
		} else if errors.Is(err, io.EOF) {
			heap.Pop(h)
			_ = c.file.Close()
		} else {
			return err
		}
	}
	if n == count && h.Len() != 0 {
		return ErrSpillCorrupt
	}
	return nil
}

type groupCursor struct {
	file         *os.File
	fr           spillFrameReader
	group        fileGroup
	budget       *aggregateBudget
	columns      []planColumn
	groupScalars int
}

func (c *groupCursor) close() {
	if c.file != nil {
		_ = c.file.Close()
	}
}

func openGroupCursor(
	run spillRun,
	budget *aggregateBudget,
	columns []planColumn,
	groupScalars int,
) (*groupCursor, error) {
	if run.section != nil {
		return run.section.open(budget, columns, groupScalars)
	}
	f, err := os.Open(run.path)
	if err != nil {
		return nil, err
	}
	fr, err := openSpillFrameReader(f, spillGroupsMagic)
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	c := &groupCursor{
		file: f, fr: fr,
		budget: budget, columns: columns, groupScalars: groupScalars,
	}
	if err := c.next(); err != nil {
		_ = f.Close()
		return nil, err
	}
	return c, nil
}

func (c *groupCursor) next() error {
	frame, err := c.fr.readFrame()
	if err != nil {
		return spillDecodeError(err)
	}
	c.group, err = decodeSpillGroupInto(frame, c.budget, c.columns, c.groupScalars, c.group)
	return err
}

type groupHeap struct {
	items []*groupCursor
	order *plan
}

func (h groupHeap) Len() int { return len(h.items) }
func (h groupHeap) Less(i, j int) bool {
	if h.order != nil {
		return h.order.compareFileGroups(h.items[i].group, h.items[j].group) < 0
	}
	return h.items[i].group.key < h.items[j].group.key
}
func (h groupHeap) Swap(i, j int) { h.items[i], h.items[j] = h.items[j], h.items[i] }
func (h *groupHeap) Push(x any)   { h.items = append(h.items, x.(*groupCursor)) }
func (h *groupHeap) Pop() any {
	n := len(h.items) - 1
	x := h.items[n]
	h.items = h.items[:n]
	return x
}

func openGroupHeap(
	runs []spillRun,
	budget *aggregateBudget,
	columns []planColumn,
	groupScalars int,
) (*groupHeap, error) {
	var h *groupHeap
	if len(runs) > 0 && runs[0].section != nil {
		b := runs[0].section.batch
		h = &b.heap
		h.items = b.heads[:0]
	} else {
		h = &groupHeap{}
	}
	for _, run := range runs {
		c, err := openGroupCursor(run, budget, columns, groupScalars)
		if errors.Is(err, io.EOF) {
			continue
		}
		if err != nil {
			closeGroupHeap(h)
			return nil, err
		}
		heap.Push(h, c)
	}
	return h, nil
}

func closeGroupHeap(h *groupHeap) {
	for _, c := range h.items {
		c.close()
	}
}

// mergeGroups lends each group to emit until the callback returns.
// Synchronous writers and page builders consume or copy the group there.
func (s *spillManager) mergeGroups(runs []spillRun, emit func(fileGroup) error) error {
	if err := cancellationError(s.cancel); err != nil {
		return err
	}
	h, err := openGroupHeap(
		runs, s.budget, s.columns, s.groupScalars,
	)
	if err != nil {
		return err
	}
	defer closeGroupHeap(h)
	var current fileGroup
	var carry []byte
	if len(runs) > 0 && runs[0].section != nil {
		b := runs[0].section.batch
		current, carry = b.spare, b.carry
		defer func() { b.spare, b.carry = current, carry }()
	}
	have := false
	at := 0
	for h.Len() != 0 {
		if err := cancellationCheckpoint(s.cancel, at); err != nil {
			return err
		}
		at++
		c := heap.Pop(h).(*groupCursor)
		g := c.group
		if !have || current.key != g.key {
			if have {
				if err := emit(current); err != nil {
					c.close()
					return err
				}
			}
			// Keep the incoming frame alive while advancing its reader.
			// Recycle only storage the previous consumer has released.
			c.group = current
			carry, c.fr.buf = c.fr.buf, carry
			current = g
			have = true
		} else {
			if err := mergeAggs(current.accs, g.accs, s.columns, s.budget); err != nil {
				c.close()
				return err
			}
			if s.budget != nil {
				releasePageGroup(s.budget, g)
			}
			if g.first < current.first {
				current.first = g.first
			}
		}

		if err := c.next(); err == nil {
			heap.Push(h, c)
		} else if errors.Is(err, io.EOF) {
			c.close()
		} else {
			c.close()
			return err
		}
	}
	if have {
		return emit(current)
	}
	return nil
}

func (s *spillManager) mergeGroupRuns(runs []spillRun) (spillRun, error) {
	if err := cancellationError(s.cancel); err != nil {
		return spillRun{}, err
	}
	f, err := s.create("vibejson-query-groupmerge-*")
	if err != nil {
		return spillRun{}, err
	}
	w := s.runWriter(f, 16<<10)
	if _, err := w.Write(spillGroupsMagic[:]); err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	buf := make([]byte, 4, 4096)
	var numScratch []byte
	err = s.mergeGroups(runs, func(g fileGroup) error {
		buf = appendSpillGroup(buf[:4], g, &numScratch)
		if s.budget != nil {
			releasePageGroup(s.budget, g)
		}
		return writeSpillFrame(w, buf)
	})
	if err == nil {
		err = w.Flush()
	}
	if err != nil {
		_ = f.Close()
		return spillRun{}, err
	}
	return s.finish(f)
}

func (s *spillManager) reduceGroupRuns(runs []spillRun) ([]spillRun, error) {
	return s.reduceRuns(runs, s.mergeGroupRuns)
}

// reduceRuns consumes runs. Each output replaces an already consumed input
// so later batches remain intact. A singleton needs no rewrite or extra quota.
func (s *spillManager) reduceRuns(runs []spillRun, merge func([]spillRun) (spillRun, error)) ([]spillRun, error) {
	for len(runs) > maxSpillFanIn {
		next := runs[:0]
		for start := 0; start < len(runs); start += maxSpillFanIn {
			if err := cancellationError(s.cancel); err != nil {
				return nil, err
			}
			batch := runs[start:min(start+maxSpillFanIn, len(runs))]
			if len(batch) == 1 {
				next = append(next, batch[0])
				break
			}
			merged, err := merge(batch)
			if err != nil {
				return nil, err
			}
			for _, run := range batch {
				if err := s.remove(run); err != nil {
					return nil, err
				}
			}
			next = append(next, merged)
		}
		clear(runs[len(next):])
		runs = next
	}
	return runs, nil
}

type resultGroupHeap struct {
	p      *plan
	groups []fileGroup
}

func (h resultGroupHeap) Len() int { return len(h.groups) }
func (h resultGroupHeap) Less(i, j int) bool {
	// The worst retained group is the root, so a better candidate can replace
	// it in O(log LIMIT) while the merged key stream is read once.
	return h.p.compareResultGroups(h.groups[i], h.groups[j]) > 0
}
func (h resultGroupHeap) Swap(i, j int) { h.groups[i], h.groups[j] = h.groups[j], h.groups[i] }
func (h *resultGroupHeap) Push(value any) {
	h.groups = append(h.groups, value.(fileGroup))
}
func (h *resultGroupHeap) Pop() any {
	last := len(h.groups) - 1
	value := h.groups[last]
	h.groups[last] = fileGroup{}
	h.groups = h.groups[:last]
	return value
}

func retainedGroupBytes(group fileGroup) int64 {
	return max(group.bytes, 64)
}

func saturatedBytes(a, b int64) int64 {
	if a < 0 || b < 0 || a > int64(^uint64(0)>>1)-b {
		return int64(^uint64(0) >> 1)
	}
	return a + b
}

func (s *spillManager) readMergedGroups(
	p *plan,
	result *Result,
	groups []fileGroup,
	runs []spillRun,
	memoryBytes int64,
) ([]fileGroup, error) {
	if err := cancellationError(s.cancel); err != nil {
		return groups, err
	}
	h := resultGroupHeap{p: p, groups: groups}
	// Merged groups are the immediate representation of the final output, not
	// an independent hash/sort workspace: fileGroupResultInto consumes them
	// directly into Result. Let that frontier use the finite result allowance
	// in addition to work memory. This preserves work_mem-style semantics for
	// results larger than MemoryBytes while keeping hostile executions bounded.
	// When ResultBytes is explicitly disabled, the frontier remains strictly
	// capped by MemoryBytes.
	frontierBytes := memoryBytes
	if result.resultBytesLimit >= 0 {
		frontierBytes = saturatedBytes(frontierBytes, result.resultBytesLimit)
	}

	keep := -1
	if p.hasLimit {
		keep = p.limit
	}
	hardRows := -1
	if result.resultRowsLimit >= 0 &&
		(!p.hasLimit || p.limit > result.resultRowsLimit) {
		hardRows = result.resultRowsLimit
		if keep < 0 || hardRows < keep {
			keep = hardRows
		}
	}
	if keep >= 0 {
		heap.Init(&h)
	}

	total := 0
	var retained int64
	var storage spillResultStorage
	err := s.mergeGroups(runs, func(group fileGroup) error {
		if cancelErr := cancellationCheckpoint(s.cancel, total); cancelErr != nil {
			return cancelErr
		}
		total++
		if hardRows >= 0 && total > hardRows {
			return &ResultBudgetError{
				Rows: total, RowLimit: result.resultRowsLimit,
			}
		}
		if keep == 0 {
			if s.budget != nil {
				releasePageGroup(s.budget, group)
			}
			return nil
		}

		groupBytes := retainedGroupBytes(group)
		switch {
		case keep < 0 || len(h.groups) < keep:
			next := saturatedBytes(retained, groupBytes)
			if next > frontierBytes {
				return &WorkBudgetError{
					Resource: "merged group frontier",
					Bytes:    next,
					Limit:    frontierBytes,
				}
			}
			retained = next
			h.groups = append(h.groups, storage.ownGroup(group, s.columns))
			if keep >= 0 {
				heap.Fix(&h, len(h.groups)-1)
			}
		case p.compareResultGroups(group, h.groups[0]) < 0:
			next := retained - retainedGroupBytes(h.groups[0])
			next = saturatedBytes(next, groupBytes)
			if next > frontierBytes {
				return &WorkBudgetError{
					Resource: "merged group frontier",
					Bytes:    next,
					Limit:    frontierBytes,
				}
			}
			retained = next
			if s.budget != nil {
				releasePageGroup(s.budget, h.groups[0])
			}
			h.groups[0] = storage.ownGroup(group, s.columns)
			heap.Fix(&h, 0)
		default:
			if s.budget != nil {
				releasePageGroup(s.budget, group)
			}
		}
		return nil
	})
	return h.groups, err
}
