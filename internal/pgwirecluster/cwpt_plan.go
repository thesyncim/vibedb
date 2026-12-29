package pgwirecluster

import (
	"bytes"
	"github.com/thesyncim/vibedb/pgwire"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// cwptEmitOp resolves (RawStreamKind, StructuralKind, pgwire.WireOp) once per column
// per batch so the per-row loop executes a single flat switch.
type cwptEmitOp uint8

const (
	cwptOpAbsent cwptEmitOp = iota
	cwptOpIntText
	cwptOpInt8Bin
	cwptOpInt4Bin
	cwptOpInt2Bin
	cwptOpIntJSONBBin
	cwptOpIntFloat8Text
	cwptOpIntFloat8Bin
	cwptOpIntNumericBin
	cwptOpDictWire // pre-framed 4-byte BE length + exact bytes (null = -1)
	cwptOpDictSlow
	cwptOpTSMicrosText // pre-unpacked UTC µs -> fastconv.DigitPairs table
	cwptOpTSMicrosTZText
	cwptOpTSRowSlow
	cwptOpUUIDBin // direct 16-byte raw copy
	cwptOpIPv4Text
	cwptOpIPv4JSON
	cwptOpIPv4JSONBBin
	cwptOpFSSTText // pre-decoded sequential FSST batch
	cwptOpFSSTJSON
	cwptOpFSSTJSONBBin
	cwptOpALPNumericBinFast // pre-unpacked int64 mantissa -> base-10000 int16
	cwptOpALPNumericTextFast
	cwptOpALPJSONBBinFast
	cwptOpALPSlow
	cwptOpStructDirectText
	cwptOpStructDirectJSON
	cwptOpStructDirectJSONBBin
	cwptOpRawJSONBBin
	cwptOpRawDictSlow
)

type cwptSpan struct {
	start uint32
	end   uint32
}

// cwptColPlan holds per-column decoded scratch reused across CWPT frames so
// warm CWPTDataRowWriter calls perform zero heap allocations.
type cwptColPlan struct {
	emit      cwptEmitOp
	op        pgwire.WireOp
	maskMode  storeio.RawColMaskMode
	alpScale  uint8
	raw       *storeio.RawStreamView
	st        *storeio.StructuralColumn
	mask      []byte
	ints      []int64
	entries   [][]byte
	dictText  [][]byte
	dictNull  []bool
	dictBuf   []byte
	dictWire  []byte
	dictSpans []cwptSpan
	fsstBuf   []byte
	fsstEnds  []uint32
	denseIdx  int
	lastRow   int
	lastRank  int
	timestamp timestampTextCache
}

func (p *cwptColPlan) reset() {
	p.emit = cwptOpAbsent
	p.raw = nil
	p.st = nil
	p.maskMode = storeio.RawColAllPresent
	p.mask = nil
	p.alpScale = 0
	p.denseIdx = 0
	p.lastRow = -1
	p.lastRank = 0
	p.timestamp.second = math.MinInt64
}

func (w *CWPTDataRowWriter) preparePlans(
	plansPtr *[]cwptColPlan,
	shape int,
	dec *colwire.PassthroughDecoder,
	oids []int32,
	formats []int16,
) error {
	ncols := len(oids)
	plans := slices.Grow((*plansPtr)[:0], ncols)[:ncols]
	*plansPtr = plans
	var pending [256]bool
	remaining := 0
	for c := range ncols {
		p := &plans[c]
		p.reset()
		oid, fmtCode := oids[c], pgwire.FormatFor(formats, c)&1
		p.op = pgwire.FastWireOp(oid, fmtCode)
		if p.op == pgwire.OpUnknown {
			return pgwire.NewInternalError("unhandled CWPT result column type")
		}
		var raw *storeio.RawStreamView
		var mode storeio.RawColMaskMode
		var mask []byte
		if shape >= 0 {
			raw, mode, mask = dec.ShapeColumn(shape, c)
		} else {
			raw = dec.Column(c)
			mode = dec.ColumnMaskMode(c)
			mask = dec.ColumnPresentMask(c)
		}
		p.raw = raw
		p.maskMode = mode
		p.mask = mask
		if mode == storeio.RawColAbsent {
			p.emit = cwptOpAbsent
			continue
		}
		switch raw.Kind() {
		case storeio.RawStreamFOR, storeio.RawStreamDelta, storeio.RawStreamDeltaPack,
			storeio.RawStreamPrefixInt, storeio.RawStreamRankAffine:
			ints, err := raw.DecodeInts(p.ints)
			if err != nil {
				return colwire.ErrCorrupt
			}
			p.ints = ints
			if err := p.planInt(); err != nil {
				return err
			}
		case storeio.RawStreamDictionary:
			entries, err := raw.DecodeDictionaryEntries(p.entries)
			if err != nil {
				return colwire.ErrCorrupt
			}
			codes, err := raw.DecodeDictionaryCodes(p.ints)
			if err != nil {
				return colwire.ErrCorrupt
			}
			p.entries = entries
			p.ints = codes
			if err := p.prepareDict(entries); err != nil {
				return err
			}
		case storeio.RawStreamStructural:
			p.st = raw.Structural()
			if p.st == nil {
				return colwire.ErrCorrupt
			}
			if err := p.prepareStructural(raw); err != nil {
				return err
			}
		case storeio.RawStreamAlphabet:
			buf, ends, ok := raw.DecodeAlphabetAll(p.fsstBuf, p.fsstEnds)
			if !ok {
				return colwire.ErrCorrupt
			}
			p.fsstBuf = buf
			p.fsstEnds = ends
			p.planRawJSON()
		case storeio.RawStreamCrossDelta, storeio.RawStreamCrossFD:
			// A referenced column can appear later in the frame.
			if c < len(pending) {
				pending[c] = true
			}
			remaining++
		default:
			return colwire.ErrCorrupt
		}
	}
	if remaining == 0 {
		return nil
	}
	if ncols > len(pending) {
		return colwire.ErrCorrupt
	}
	for remaining > 0 {
		before := remaining
		for c := range plans {
			if !pending[c] {
				continue
			}
			p := &plans[c]
			ref := int(p.raw.SubKind())
			if ref >= ncols || pending[ref] {
				continue
			}
			if err := p.prepareCross(plans[ref].ints); err != nil {
				return err
			}
			pending[c] = false
			remaining--
		}
		if remaining == before {
			return colwire.ErrCorrupt
		}
	}
	return nil
}

func (p *cwptColPlan) planInt() error {
	switch p.op {
	case pgwire.OpInt8, pgwire.OpInt4, pgwire.OpInt2, pgwire.OpJSON, pgwire.OpNumeric:
		p.emit = cwptOpIntText
	case pgwire.OpInt8Binary:
		p.emit = cwptOpInt8Bin
	case pgwire.OpInt4Binary:
		p.emit = cwptOpInt4Bin
	case pgwire.OpInt2Binary:
		p.emit = cwptOpInt2Bin
	case pgwire.OpJSONBBinary:
		p.emit = cwptOpIntJSONBBin
	case pgwire.OpFloat8:
		p.emit = cwptOpIntFloat8Text
	case pgwire.OpFloat8Binary:
		p.emit = cwptOpIntFloat8Bin
	case pgwire.OpNumericBinary:
		p.emit = cwptOpIntNumericBin
	default:
		return pgwire.CellTypeMismatch()
	}
	return nil
}

// Alphabet and compact date streams already contain canonical JSON tokens.
func (p *cwptColPlan) planRawJSON() {
	switch p.op {
	case pgwire.OpJSON:
		p.emit = cwptOpFSSTText
	case pgwire.OpJSONBBinary:
		p.emit = cwptOpRawJSONBBin
	default:
		p.emit = cwptOpRawDictSlow
	}
}

func (p *cwptColPlan) prepareCross(ref []int64) error {
	switch p.raw.Kind() {
	case storeio.RawStreamCrossDelta:
		ints, isDate, err := storeio.DecodeCrossDeltaIntsInto(p.ints, p.raw, ref)
		if err != nil {
			return colwire.ErrCorrupt
		}
		p.ints = ints
		if !isDate {
			return p.planInt()
		}
		p.fsstBuf = p.fsstBuf[:0]
		p.fsstEnds = slices.Grow(p.fsstEnds[:0], len(ints))[:len(ints)]
		for r, v := range ints {
			var ok bool
			p.fsstBuf, ok = storeio.FormatCompactDateAppend(p.fsstBuf, int32(v))
			if !ok {
				return colwire.ErrCorrupt
			}
			p.fsstEnds[r] = uint32(len(p.fsstBuf))
		}
		p.planRawJSON()
		return nil
	case storeio.RawStreamCrossFD:
		entries, err := p.raw.DecodeCrossFDDictionaryEntries(p.entries)
		if err != nil {
			return colwire.ErrCorrupt
		}
		codes, err := storeio.DecodeCrossFDCodesInto(p.ints, p.raw, ref)
		if err != nil {
			return colwire.ErrCorrupt
		}
		p.entries = entries
		p.ints = codes
		return p.prepareDict(entries)
	default:
		return colwire.ErrCorrupt
	}
}

func (p *cwptColPlan) prepareDict(entries [][]byte) error {
	n := len(entries)
	p.dictNull = slices.Grow(p.dictNull[:0], n)[:n]
	p.dictBuf = p.dictBuf[:0]
	switch p.op {
	case pgwire.OpJSON, pgwire.OpJSONBBinary, pgwire.OpString, pgwire.OpBool, pgwire.OpBoolBinary:
		p.dictWire = p.dictWire[:0]
		p.dictSpans = slices.Grow(p.dictSpans[:0], n)[:n]
		p.emit = cwptOpDictWire
	default:
		p.dictText = slices.Grow(p.dictText[:0], n)[:n]
		p.emit = cwptOpDictSlow
	}

	for i, entry := range entries {
		p.dictNull[i] = isJSONNullBytes(entry)
		if p.emit == cwptOpDictSlow {
			if p.dictNull[i] {
				p.dictText[i] = nil
				continue
			}
			text, err := p.entryText(entry)
			if err != nil {
				return err
			}
			p.dictText[i] = text
			continue
		}
		if p.dictNull[i] {
			p.dictSpans[i] = cwptSpan{}
			continue
		}
		start := len(p.dictWire)
		switch p.op {
		case pgwire.OpJSON:
			p.dictWire = pgwire.AppendField(p.dictWire, entry)
		case pgwire.OpJSONBBinary:
			p.dictWire = pgwire.AppendUint32(p.dictWire, uint32(1+len(entry)))
			p.dictWire = append(p.dictWire, 1)
			p.dictWire = append(p.dictWire, entry...)
		case pgwire.OpString:
			text, err := p.entryText(entry)
			if err != nil {
				return err
			}
			p.dictWire = pgwire.AppendField(p.dictWire, text)
		case pgwire.OpBool, pgwire.OpBoolBinary:
			var value byte
			switch string(entry) {
			case "true":
				value = 't'
				if p.op == pgwire.OpBoolBinary {
					value = 1
				}
			case "false":
				value = 'f'
				if p.op == pgwire.OpBoolBinary {
					value = 0
				}
			default:
				return pgwire.CellTypeMismatch()
			}
			p.dictWire = append(p.dictWire, 0, 0, 0, 1, value)
		}
		p.dictSpans[i] = cwptSpan{uint32(start), uint32(len(p.dictWire))}
	}
	return nil
}

func (p *cwptColPlan) entryText(entry []byte) ([]byte, error) {
	if len(entry) < 2 || entry[0] != '"' || entry[len(entry)-1] != '"' {
		return entry, nil
	}
	inner := entry[1 : len(entry)-1]
	if bytes.IndexByte(inner, '\\') < 0 {
		return inner, nil
	}
	start := len(p.dictBuf)
	var ok bool
	p.dictBuf, ok = appendUnescapedJSONString(p.dictBuf, inner)
	if !ok {
		return nil, colwire.ErrCorrupt
	}
	return p.dictBuf[start:], nil
}

func (p *cwptColPlan) prepareStructural(raw *storeio.RawStreamView) error {
	switch p.st.Kind() {
	case storeio.StructuralALP:
		if sc, ok, ints := raw.DecodeALPMantissas(p.ints); ok {
			p.ints = ints
			p.alpScale = sc
			switch p.op {
			case pgwire.OpNumericBinary:
				p.emit = cwptOpALPNumericBinFast
				return nil
			case pgwire.OpNumeric, pgwire.OpJSON:
				p.emit = cwptOpALPNumericTextFast
				return nil
			case pgwire.OpJSONBBinary:
				p.emit = cwptOpALPJSONBBinFast
				return nil
			}
		}
		p.emit = cwptOpALPSlow
		return nil

	case storeio.StructuralTimestamp:
		switch p.op {
		case pgwire.OpTimestampBinary, pgwire.OpTimestampTZBinary:
			if ints, _, ok := raw.DecodeTimestampMicros(p.ints, pgwire.PGEpochUnix*1_000_000); ok {
				p.ints = ints
				p.emit = cwptOpInt8Bin
				return nil
			}
			p.emit = cwptOpTSRowSlow
			return nil
		case pgwire.OpTimestamp, pgwire.OpTimestampTZ:
			if ints, isUTC, ok := raw.DecodeTimestampMicros(p.ints, pgwire.PGEpochUnix*1_000_000); ok && isUTC {
				p.ints = ints
				if p.op == pgwire.OpTimestampTZ {
					p.emit = cwptOpTSMicrosTZText
				} else {
					p.emit = cwptOpTSMicrosText
				}
				return nil
			}
			p.emit = cwptOpTSRowSlow
			return nil
		}

	case storeio.StructuralUUID:
		if p.op == pgwire.OpUUIDBinary {
			p.emit = cwptOpUUIDBin
			return nil
		}

	case storeio.StructuralIP:
		if _, isV4 := raw.IPv4Bytes(0); isV4 {
			return p.planString(cwptOpIPv4Text, cwptOpIPv4JSON, cwptOpIPv4JSONBBin)
		}

	case storeio.StructuralFSST:
		if buf, ends, ok := raw.DecodeFSSTAll(p.fsstBuf, p.fsstEnds); ok {
			p.fsstBuf = buf
			p.fsstEnds = ends
			return p.planString(cwptOpFSSTText, cwptOpFSSTJSON, cwptOpFSSTJSONBBin)
		}
	default:
		return colwire.ErrCorrupt
	}
	return p.planString(cwptOpStructDirectText, cwptOpStructDirectJSON, cwptOpStructDirectJSONBBin)
}

func (p *cwptColPlan) planString(text, json, jsonb cwptEmitOp) error {
	switch p.op {
	case pgwire.OpString:
		p.emit = text
	case pgwire.OpJSON:
		p.emit = json
	case pgwire.OpJSONBBinary:
		p.emit = jsonb
	default:
		return pgwire.CellTypeMismatch()
	}
	return nil
}

func isJSONNullBytes(b []byte) bool {
	return len(b) == 4 && b[0] == 'n' && b[1] == 'u' && b[2] == 'l' && b[3] == 'l'
}

func appendUnescapedJSONString(dst, src []byte) ([]byte, bool) {
	for i := 0; i < len(src); i++ {
		c := src[i]
		if c != '\\' {
			dst = append(dst, c)
			continue
		}
		i++
		if i >= len(src) {
			return dst, false
		}
		switch src[i] {
		case '"', '\\', '/':
			dst = append(dst, src[i])
		case 'b':
			dst = append(dst, '\b')
		case 'f':
			dst = append(dst, '\f')
		case 'n':
			dst = append(dst, '\n')
		case 'r':
			dst = append(dst, '\r')
		case 't':
			dst = append(dst, '\t')
		default:
			return dst, false
		}
	}
	return dst, true
}
