package query

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"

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
