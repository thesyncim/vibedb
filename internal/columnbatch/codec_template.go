package columnbatch

import (
	"bytes"
	"encoding/binary"
	"math/bits"
	"strconv"

	"github.com/thesyncim/vibedb/internal/memlife"
)

// EncTemplate stores literal fragments interleaved with typed slot columns.
const (
	tplMaxTemplates = 16
	tplMaxSlots     = 16
	tplMaxSamples   = 64
	tplSlotInt64    = uint8(1)
	tplSlotBytes    = uint8(2)
)

func isTplDelim(b byte) bool {
	switch b {
	case ' ', '=', ':', '/', '?', '&', ',', ';', '"', '\'', '[', ']', '(', ')', '{', '}', '\t', '\n', '\r':
		return true
	default:
		return false
	}
}

func isASCIIHexOrDash(b byte) bool {
	return (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F') || b == '-'
}

func isCanonicalNonNegInt64(s []byte) (int64, bool) {
	if len(s) == 0 || len(s) > 19 {
		return 0, false
	}
	if len(s) > 1 && s[0] == '0' {
		return 0, false
	}
	var v uint64
	for _, b := range s {
		if b < '0' || b > '9' {
			return 0, false
		}
		d := uint64(b - '0')
		if v > (uint64(9223372036854775807)-d)/10 {
			return 0, false
		}
		v = v*10 + d
	}
	return int64(v), true
}

func isIPv4Token(s []byte) bool {
	if len(s) < 7 || len(s) > 15 {
		return false
	}
	dots := 0
	octVal := 0
	octLen := 0
	for i := 0; i < len(s); i++ {
		b := s[i]
		if b == '.' {
			if octLen == 0 || dots == 3 {
				return false
			}
			dots++
			octVal = 0
			octLen = 0
			continue
		}
		if b < '0' || b > '9' {
			return false
		}
		if octLen == 1 && octVal == 0 {
			return false
		}
		octVal = octVal*10 + int(b-'0')
		if octVal > 255 {
			return false
		}
		octLen++
	}
	return dots == 3 && octLen > 0
}

func isUUIDToken(tok []byte) bool {
	if len(tok) != 36 {
		return false
	}
	if tok[8] != '-' || tok[13] != '-' || tok[18] != '-' || tok[23] != '-' {
		return false
	}
	for _, b := range tok {
		if !isASCIIHexOrDash(b) {
			return false
		}
	}
	return true
}

func isTplVariableToken(tok []byte) bool {
	if len(tok) == 0 {
		return false
	}
	for _, b := range tok {
		if b >= '0' && b <= '9' {
			return true
		}
	}
	if isUUIDToken(tok) || isIPv4Token(tok) {
		return true
	}
	return false
}

// Both the encoder and the matcher use the same static fragments.
type tplParts struct {
	numSlots int
	parts    [tplMaxSlots + 1][]byte
}

type tplPattern struct {
	tplParts
	count int
	hash  uint64
}

func extractTemplateSkeleton(s []byte, backing []byte) (tpl tplPattern, outBacking []byte, ok bool) {
	if len(s) < 8 {
		return tpl, backing, false
	}
	outBacking = backing[:0]
	var partStart [tplMaxSlots + 1]int
	var partLen [tplMaxSlots + 1]int
	curPart := 0
	partStart[0] = 0
	slots := 0
	staticBytes := 0

	i := 0
	n := len(s)
	for i < n {
		// Copy delimiters verbatim into current static part.
		if isTplDelim(s[i]) {
			outBacking = append(outBacking, s[i])
			partLen[curPart]++
			staticBytes++
			i++
			continue
		}
		// Scan non-delimiter token.
		tokStart := i
		for i < n && !isTplDelim(s[i]) {
			i++
		}
		tok := s[tokStart:i]
		// Check for embedded trailing numeric suffix after '-' (e.g., "segment-000123", "req-42").
		if isTplVariableToken(tok) && slots < tplMaxSlots {
			// Preserve static prefix ending in '-' or '_' if present!
			splitAt := -1
			for j := len(tok) - 1; j > 0; j-- {
				if tok[j] == '-' || tok[j] == '_' {
					prefix := tok[:j+1]
					if !isTplVariableToken(prefix) {
						splitAt = j + 1
						break
					}
				}
			}
			if splitAt > 0 {
				outBacking = append(outBacking, tok[:splitAt]...)
				partLen[curPart] += splitAt
				staticBytes += splitAt
			}
			// End current static part and start a new one after this slot.
			slots++
			curPart++
			partStart[curPart] = len(outBacking)
			partLen[curPart] = 0
			continue
		}
		outBacking = append(outBacking, tok...)
		partLen[curPart] += len(tok)
		staticBytes += len(tok)
	}
	if slots == 0 || staticBytes < 4 || slots > tplMaxSlots {
		return tpl, outBacking, false
	}
	tpl.numSlots = slots
	var h uint64 = 14695981039346656037
	for p := 0; p <= slots; p++ {
		pb := outBacking[partStart[p] : partStart[p]+partLen[p]]
		tpl.parts[p] = pb
		h = bits.RotateLeft64(h^uint64(len(pb)), 7) * 1099511628211
		h = bits.RotateLeft64(h^CanonicalHash64(pb), 13) * 1099511628211
	}
	tpl.hash = h
	return tpl, outBacking, true
}

func (t *tplPattern) equal(o *tplPattern) bool {
	if t.numSlots != o.numSlots || t.hash != o.hash {
		return false
	}
	for p := 0; p <= t.numSlots; p++ {
		if !bytes.Equal(t.parts[p], o.parts[p]) {
			return false
		}
	}
	return true
}

// match checks the static fragments and extracts the slots into slotOut.
func (t *tplParts) match(row []byte, slotOut [][]byte) bool {
	k := t.numSlots
	p0 := t.parts[0]
	if k == 0 {
		return bytes.Equal(row, p0)
	}
	if !bytes.HasPrefix(row, p0) {
		return false
	}
	pos := len(p0)
	pk := t.parts[k]
	if !bytes.HasSuffix(row[pos:], pk) {
		return false
	}
	end := len(row) - len(pk)
	if pos > end {
		return false
	}
	for s := 0; s < k-1; s++ {
		sep := t.parts[s+1]
		if len(sep) == 0 {
			slotOut[s] = row[pos:pos]
			continue
		}
		idx := bytes.Index(row[pos:end], sep)
		if idx < 0 {
			return false
		}
		slotOut[s] = row[pos : pos+idx]
		pos += idx + len(sep)
	}
	slotOut[k-1] = row[pos:end]
	return true
}

// tplEncoderScratch owns reusable buffers for zero-alloc warm EncTemplate encoding.
type tplEncoderScratch struct {
	sampleBacking []byte
	tplIDs        []uint32
	tplRowLists   [tplMaxTemplates][]int
	residualList  []int
	buf           []byte
	slotI64       []int64
	slotCol       Column
	iCol          Column
	resCol        Column
	subEnc        StripeEncoder
}

func (e *StripeEncoder) tryEncodeTemplate(col *Column, rows int, sizeLimit int) ([]byte, bool, error) {
	if rows < 8 || len(col.Refs) < rows || len(col.Arena) < 64 {
		return nil, false, nil
	}
	if e.tpl == nil {
		e.tpl = &tplEncoderScratch{}
	}
	ts := e.tpl
	refs := col.Refs[:rows]
	arena := col.Arena
	hasNulls := col.hasNulls
	nulls := col.Nulls

	// Sample up to tplMaxSamples non-null rows to discover dominant templates.
	step := rows / tplMaxSamples
	if step < 1 {
		step = 1
	}
	var templates [tplMaxTemplates]tplPattern
	numTemplates, repeats := 0, false
	sampleBacking := ts.sampleBacking[:0]
	var tmpBack [1024]byte

	for i := 0; i < rows; i += step {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			continue
		}
		ref := refs[i]
		off, l := int(ref>>refOffBits), int(ref&refLenMask)
		if l == 0 || l > 4096 {
			continue
		}
		row := arena[off : off+l]
		var back []byte
		if l <= len(tmpBack) {
			back = tmpBack[:0]
		} else {
			back = make([]byte, 0, l)
		}
		cand, usedBack, ok := extractTemplateSkeleton(row, back)
		if !ok {
			continue
		}
		matched := false
		for t := 0; t < numTemplates; t++ {
			if templates[t].equal(&cand) {
				templates[t].count++
				matched, repeats = true, true
				break
			}
		}
		if !matched && numTemplates < tplMaxTemplates {
			// Copy part bytes into sampleBacking so they stay alive.
			var stored tplPattern
			stored.numSlots = cand.numSlots
			stored.hash = cand.hash
			stored.count = 1
			baseOff := len(sampleBacking)
			sampleBacking = append(sampleBacking, usedBack...)
			cur := baseOff
			for p := 0; p <= cand.numSlots; p++ {
				pl := len(cand.parts[p])
				stored.parts[p] = sampleBacking[cur : cur+pl]
				cur += pl
			}
			templates[numTemplates] = stored
			numTemplates++
			if numTemplates == tplMaxTemplates && !repeats {
				// Every row so far has its own pattern.
				ts.sampleBacking = sampleBacking
				return nil, false, nil
			}
		}
	}
	ts.sampleBacking = sampleBacking

	// Keep templates seen at least twice (sorted descending count).
	kept := 0
	for t := 0; t < numTemplates; t++ {
		if templates[t].count >= 2 {
			templates[kept] = templates[t]
			kept++
		}
	}
	numTemplates = kept
	if numTemplates == 0 {
		return nil, false, nil
	}
	for i := 1; i < numTemplates; i++ {
		key := templates[i]
		j := i - 1
		for j >= 0 && templates[j].count < key.count {
			templates[j+1] = templates[j]
			j--
		}
		templates[j+1] = key
	}

	// Assign every non-null row to the first matching template (or residual).
	var slotSlice [tplMaxSlots][]byte
	if cap(ts.tplIDs) < rows {
		ts.tplIDs = make([]uint32, rows)
	} else {
		ts.tplIDs = ts.tplIDs[:rows]
	}
	tplIDs := ts.tplIDs
	var tplRowCounts [tplMaxTemplates]int
	for t := 0; t < numTemplates; t++ {
		ts.tplRowLists[t] = ts.tplRowLists[t][:0]
	}
	ts.residualList = ts.residualList[:0]
	nonNullCount := 0

	for i := 0; i < rows; i++ {
		if hasNulls && (nulls[i>>6]>>(uint(i)&63))&1 != 0 {
			tplIDs[i] = 0
			continue
		}
		nonNullCount++
		ref := refs[i]
		off, l := int(ref>>refOffBits), int(ref&refLenMask)
		row := arena[off : off+l]
		assigned := -1
		for t := 0; t < numTemplates; t++ {
			if templates[t].match(row, slotSlice[:templates[t].numSlots]) {
				assigned = t
				break
			}
		}
		if assigned >= 0 {
			tplIDs[i] = uint32(assigned)
			tplRowCounts[assigned]++
			ts.tplRowLists[assigned] = append(ts.tplRowLists[assigned], i)
		} else {
			tplIDs[i] = uint32(numTemplates)
			ts.residualList = append(ts.residualList, i)
		}
	}

	if nonNullCount == 0 || len(ts.residualList)*2 > nonNullCount {
		return nil, false, nil
	}

	// Drop unused templates and compact IDs.
	active := 0
	for t := 0; t < numTemplates; t++ {
		if tplRowCounts[t] > 0 {
			templates[active] = templates[t]
			tplRowCounts[active] = tplRowCounts[t]
			ts.tplRowLists[active] = ts.tplRowLists[t]
			active++
		}
	}
	numTemplates = active
	if numTemplates == 0 {
		return nil, false, nil
	}
	hasResidual := len(ts.residualList) > 0
	// Populate exact final tplIDs directly from tplRowLists and residualList.
	clear(tplIDs)
	for t := 0; t < numTemplates; t++ {
		for _, r := range ts.tplRowLists[t] {
			tplIDs[r] = uint32(t)
		}
	}
	for _, r := range ts.residualList {
		tplIDs[r] = uint32(numTemplates)
	}

	maxID := numTemplates - 1
	if hasResidual {
		maxID = numTemplates
	}
	idBW := bits.Len32(uint32(maxID))

	// Encode payload into reusable buffer.
	buf := ts.buf[:0]
	buf = append(buf, uint8(numTemplates))
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(ts.residualList)))
	buf = append(buf, uint8(idBW))
	buf = packUint32(buf, tplIDs, idBW)
	if len(buf) >= sizeLimit {
		ts.buf = buf
		return nil, false, nil
	}

	subEnc := &ts.subEnc
	for t := 0; t < numTemplates; t++ {
		tpl := &templates[t]
		tRows := tplRowCounts[t]
		buf = binary.LittleEndian.AppendUint32(buf, uint32(tRows))
		buf = append(buf, uint8(tpl.numSlots))
		for p := 0; p <= tpl.numSlots; p++ {
			if len(tpl.parts[p]) > 0xFFFF {
				ts.buf = buf
				return nil, false, nil
			}
			buf = binary.LittleEndian.AppendUint16(buf, uint16(len(tpl.parts[p])))
		}
		for p := 0; p <= tpl.numSlots; p++ {
			buf = append(buf, tpl.parts[p]...)
		}

		// Encode each slot sub-stripe.
		for s := 0; s < tpl.numSlots; s++ {
			allInt := true
			slotI64 := ts.slotI64[:0]
			ts.slotCol.Reset()
			ts.slotCol.Type = TypeBytes
			ts.slotCol.Rows = tRows
			for _, r := range ts.tplRowLists[t] {
				ref := refs[r]
				off, l := int(ref>>refOffBits), int(ref&refLenMask)
				row := arena[off : off+l]
				tpl.match(row, slotSlice[:tpl.numSlots])
				sv := slotSlice[s]
				if allInt {
					iv, ok := isCanonicalNonNegInt64(sv)
					if ok {
						slotI64 = append(slotI64, iv)
					} else {
						allInt = false
					}
				}
				ts.slotCol.Refs = append(ts.slotCol.Refs, PackRef(len(ts.slotCol.Arena), len(sv)))
				ts.slotCol.Arena = append(ts.slotCol.Arena, sv...)
			}
			ts.slotI64 = slotI64
			var slotKind uint8
			var slotEncoding Encoding
			var err error
			lenPos := len(buf)
			buf = append(buf, 0, 0, 0, 0, 0, 0) // slotKind, slotEnc, slotLen(4)
			dataStart := len(buf)
			if allInt && len(slotI64) == tRows {
				slotKind = tplSlotInt64
				ts.iCol.Reset()
				ts.iCol.Type = TypeInt64
				ts.iCol.Rows = tRows
				ts.iCol.I64 = slotI64
				buf, slotEncoding, err = subEnc.encodeInt64Column(buf, &ts.iCol, tRows)
			} else {
				slotKind = tplSlotBytes
				buf, slotEncoding, err = subEnc.encodeBytesSubStripe(buf, &ts.slotCol, tRows)
			}
			if err != nil {
				ts.buf = buf
				return nil, false, err
			}
			buf[lenPos] = slotKind
			buf[lenPos+1] = uint8(slotEncoding)
			binary.LittleEndian.PutUint32(buf[lenPos+2:lenPos+6], uint32(len(buf)-dataStart))
			if len(buf) >= sizeLimit {
				ts.buf = buf
				return nil, false, nil
			}
		}
	}

	if hasResidual {
		ts.resCol.Reset()
		ts.resCol.Type = TypeBytes
		ts.resCol.Rows = len(ts.residualList)
		for _, r := range ts.residualList {
			ref := refs[r]
			off, l := int(ref>>refOffBits), int(ref&refLenMask)
			ts.resCol.Refs = append(ts.resCol.Refs, PackRef(len(ts.resCol.Arena), l))
			ts.resCol.Arena = append(ts.resCol.Arena, arena[off:off+l]...)
		}
		lenPos := len(buf)
		buf = append(buf, 0, 0, 0, 0, 0) // resEnc, resLen(4)
		dataStart := len(buf)
		var resEncoding Encoding
		var err error
		buf, resEncoding, err = subEnc.encodeBytesSubStripe(buf, &ts.resCol, len(ts.residualList))
		if err != nil {
			ts.buf = buf
			return nil, false, err
		}
		buf[lenPos] = uint8(resEncoding)
		binary.LittleEndian.PutUint32(buf[lenPos+1:lenPos+5], uint32(len(buf)-dataStart))
	}

	ts.buf = buf
	if len(buf) >= sizeLimit {
		return nil, false, nil
	}
	return ts.buf, true, nil
}

// encodeBytesSubStripe encodes a TypeBytes slice without recursive EncTemplate.
func (e *StripeEncoder) encodeBytesSubStripe(dst []byte, col *Column, rows int) ([]byte, Encoding, error) {
	return e.encodeBytesColumnWithTemplate(dst, col, rows, false)
}

type tplSlotMeta struct {
	colType ColType
	enc     Encoding
	data    []byte
}

type tplDef struct {
	rows int
	tplParts
	slots [tplMaxSlots]tplSlotMeta
}

type tplView struct {
	numTemplates int
	residualRows int
	idBW         int
	idsPacked    []byte
	tpls         [tplMaxTemplates]tplDef
	resEnc       Encoding
	resData      []byte
}

func parseTemplateMeta(data []byte, rows int, nonNull uint64) (tplView, error) {
	var v tplView
	if rows <= 0 || len(data) < 6 {
		return v, ErrCorruptStream
	}
	numTemplates := int(data[0])
	residualRowsU32 := binary.LittleEndian.Uint32(data[1:5])
	idBW := int(data[5])
	if numTemplates == 0 || numTemplates > tplMaxTemplates || residualRowsU32 > uint32(rows) || idBW > 5 {
		return v, ErrCorruptStream
	}
	v.numTemplates = numTemplates
	v.residualRows = int(residualRowsU32)
	v.idBW = idBW
	pos := 6
	idPackedLen := packedByteLen(rows, idBW)
	if pos+idPackedLen > len(data) {
		return v, ErrCorruptStream
	}
	v.idsPacked = data[pos : pos+idPackedLen]
	pos += idPackedLen

	sumTplRows := uint64(0)
	for t := 0; t < numTemplates; t++ {
		if pos+5 > len(data) {
			return v, ErrCorruptStream
		}
		tRowsU32 := binary.LittleEndian.Uint32(data[pos : pos+4])
		numSlots := int(data[pos+4])
		pos += 5
		if tRowsU32 == 0 || tRowsU32 > uint32(rows) || numSlots > tplMaxSlots {
			return v, ErrCorruptStream
		}
		sumTplRows += uint64(tRowsU32)
		if sumTplRows > uint64(rows) {
			return v, ErrCorruptStream
		}
		td := &v.tpls[t]
		td.rows = int(tRowsU32)
		td.numSlots = numSlots

		partLensBytes := (numSlots + 1) * 2
		if pos+partLensBytes > len(data) {
			return v, ErrCorruptStream
		}
		var pLens [tplMaxSlots + 1]int
		for p := 0; p <= numSlots; p++ {
			pLens[p] = int(binary.LittleEndian.Uint16(data[pos : pos+2]))
			pos += 2
		}
		for p := 0; p <= numSlots; p++ {
			if pos+pLens[p] > len(data) {
				return v, ErrCorruptStream
			}
			td.parts[p] = data[pos : pos+pLens[p]]
			pos += pLens[p]
		}
		for s := 0; s < numSlots; s++ {
			if pos+6 > len(data) {
				return v, ErrCorruptStream
			}
			sk := data[pos]
			se := Encoding(data[pos+1])
			slU32 := binary.LittleEndian.Uint32(data[pos+2 : pos+6])
			pos += 6
			if (sk != tplSlotInt64 && sk != tplSlotBytes) || !se.valid() || se == EncTemplate {
				return v, ErrCorruptStream
			}
			if uint64(slU32) > uint64(len(data)-pos) {
				return v, ErrCorruptStream
			}
			ct := TypeBytes
			if sk == tplSlotInt64 {
				ct = TypeInt64
			}
			td.slots[s] = tplSlotMeta{
				colType: ct,
				enc:     se,
				data:    data[pos : pos+int(slU32)],
			}
			pos += int(slU32)
		}
	}

	if v.residualRows > 0 {
		if pos+5 > len(data) {
			return v, ErrCorruptStream
		}
		re := Encoding(data[pos])
		rlU32 := binary.LittleEndian.Uint32(data[pos+1 : pos+5])
		pos += 5
		if !re.valid() || re == EncTemplate {
			return v, ErrCorruptStream
		}
		if uint64(rlU32) != uint64(len(data)-pos) {
			return v, ErrCorruptStream
		}
		v.resEnc = re
		v.resData = data[pos:]
		pos += int(rlU32)
	}
	if pos != len(data) {
		return v, ErrCorruptStream
	}

	if sumTplRows+uint64(v.residualRows) != nonNull {
		return v, ErrCorruptStream
	}
	return v, nil
}

func (td *tplDef) decodeSlots(batch *Batch, cols []Column) error {
	for i := range td.numSlots {
		slot, col := &td.slots[i], &cols[i]
		col.Reset()
		col.Type, col.Rows = slot.colType, td.rows
		if err := batch.decodeColumn(col, slot.enc, colFlagAllValid, td.rows, slot.data); err != nil {
			return err
		}
	}
	return nil
}

// Check the arena limit before growing the destination, including for
// repeated static fragments and decimal expansions of integer slots.
func appendTemplateBytes(dst, b []byte) ([]byte, error) {
	if len(b) > stripeMaxArenaSize-len(dst) {
		return dst, ErrBoundsExceeded
	}
	return append(dst, b...), nil
}

func (col *Column) appendTemplateValue(dst []byte, row int) ([]byte, error) {
	if col.Type == TypeInt64 {
		var buf [24]byte
		return appendTemplateBytes(dst, strconv.AppendInt(buf[:0], col.I64[row], 10))
	}
	return appendTemplateBytes(dst, col.Bytes(row))
}

const tplDecodeScratchMaxBytes = 512 << 10

type tplDecodeScratch struct {
	batch  Batch
	resCol Column
	cols   []Column
}

var tplDecodeScratchPool = memlife.NewPool[tplDecodeScratch](nil, (*tplDecodeScratch).reset)

func columnOwnedBytes(c *Column) int {
	return cap(c.Arena) + cap(c.Kinds) + 4*cap(c.DictCodes) +
		8*(cap(c.Nulls)+cap(c.I64)+cap(c.F64)+cap(c.Bools)+cap(c.Refs)+cap(c.DictRefs)+cap(c.Words))
}

func (sc *tplDecodeScratch) reset() bool {
	sc.batch.ResetWorkspace(tplDecodeScratchMaxBytes, false)
	if cap(sc.cols) > tplMaxTemplates*tplMaxSlots {
		*sc = tplDecodeScratch{}
		return false
	}
	total := cap(sc.batch.scratch) + 4*cap(sc.batch.dictIndices) + cap(sc.batch.auxBytes) +
		8*cap(sc.batch.auxI64) + 4*cap(sc.batch.auxU32) + 8*cap(sc.batch.auxRefs)
	total += columnOwnedBytes(&sc.resCol)
	sc.resCol.Name = ""
	sc.resCol.detachView()
	sc.resCol.Reset()
	sc.resCol.Arena = memlife.ReuseBytes(sc.resCol.Arena, -1)
	sc.cols = sc.cols[:cap(sc.cols)]
	for i := range sc.cols {
		c := &sc.cols[i]
		total += columnOwnedBytes(c)
		c.Name = ""
		c.detachView()
		c.Reset()
		c.Arena = memlife.ReuseBytes(c.Arena, -1)
	}
	sc.cols = sc.cols[:0]
	sc.batch.scratch = memlife.ReuseBytes(sc.batch.scratch, -1)
	if total > tplDecodeScratchMaxBytes {
		*sc = tplDecodeScratch{}
		return false
	}
	return true
}

func (batch *Batch) decodeTemplateColumn(col *Column, rows int, data []byte) error {
	// decodeColumn has validated the bitmap, including padding in the last
	// word. The caller sets col.Rows only after a successful decode.
	nonNull := rows
	if col.hasNulls {
		for _, word := range col.Nulls {
			nonNull -= bits.OnesCount64(word)
		}
	}
	v, err := parseTemplateMeta(data, rows, uint64(nonNull))
	if err != nil {
		return err
	}
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]

	ids := batch.resizeDictIndices(rows)
	unpackUint32(ids, v.idsPacked, v.idBW)

	totalSlots := 0
	for t := range v.numTemplates {
		totalSlots += v.tpls[t].numSlots
	}
	sc := tplDecodeScratchPool.Get()
	defer tplDecodeScratchPool.Put(sc)
	if cap(sc.cols) < totalSlots {
		sc.cols = make([]Column, totalSlots)
	} else {
		sc.cols = sc.cols[:totalSlots]
	}
	var tplCols [tplMaxTemplates][]Column
	slotOff := 0
	for t := range v.numTemplates {
		ns := v.tpls[t].numSlots
		tplCols[t] = sc.cols[slotOff : slotOff+ns]
		slotOff += ns
		if err := v.tpls[t].decodeSlots(&sc.batch, tplCols[t]); err != nil {
			return err
		}
	}
	resCol := &sc.resCol
	resCol.Reset()
	resCol.Type = TypeBytes
	resCol.Rows = v.residualRows
	if v.residualRows > 0 {
		if err := sc.batch.decodeColumn(resCol, v.resEnc, colFlagAllValid, v.residualRows, v.resData); err != nil {
			return err
		}
	}

	col.resizeRefs(rows)
	arena := col.Arena[:0]
	var tplCursor [tplMaxTemplates]int
	resCursor := 0

	for i := 0; i < rows; i++ {
		if col.IsNull(i) {
			col.Refs[i] = 0
			continue
		}
		id := int(ids[i])
		start := len(arena)
		if id < v.numTemplates {
			td := &v.tpls[id]
			idx := tplCursor[id]
			if idx >= td.rows {
				return ErrCorruptStream
			}
			tplCursor[id]++
			for s := range td.numSlots {
				arena, err = appendTemplateBytes(arena, td.parts[s])
				if err != nil {
					return err
				}
				arena, err = tplCols[id][s].appendTemplateValue(arena, idx)
				if err != nil {
					return err
				}
			}
			arena, err = appendTemplateBytes(arena, td.parts[td.numSlots])
		} else if id == v.numTemplates && resCursor < v.residualRows {
			arena, err = appendTemplateBytes(arena, resCol.Bytes(resCursor))
			resCursor++
		} else {
			return ErrCorruptStream
		}
		if err != nil {
			return err
		}
		cellLen := len(arena) - start
		if cellLen > MaxCellLen {
			return ErrBoundsExceeded
		}
		col.Refs[i] = PackRef(start, cellLen)
	}
	for t := 0; t < v.numTemplates; t++ {
		if tplCursor[t] != v.tpls[t].rows {
			return ErrCorruptStream
		}
	}
	if resCursor != v.residualRows {
		return ErrCorruptStream
	}
	col.Arena = arena
	return nil
}

// appendRow reads a single row from the residual column or the given
// template's slot columns. subIdx excludes nulls and other templates.
func (v *tplView) appendRow(dst []byte, id, subIdx int, batch *Batch, col *Column) ([]byte, error) {
	if id == v.numTemplates {
		if subIdx >= v.residualRows {
			return dst, ErrCorruptStream
		}
		col.Type = TypeBytes
		if err := batch.decodeColumnRow(col, v.resEnc, colFlagAllValid, v.residualRows, subIdx, v.resData); err != nil {
			return dst, err
		}
		return appendTemplateBytes(dst, col.Bytes(0))
	}
	td := &v.tpls[id]
	if subIdx >= td.rows {
		return dst, ErrCorruptStream
	}
	for i := range td.numSlots {
		var err error
		dst, err = appendTemplateBytes(dst, td.parts[i])
		if err != nil {
			return dst, err
		}
		slot := &td.slots[i]
		col.Type = slot.colType
		if err := batch.decodeColumnRow(col, slot.enc, colFlagAllValid, td.rows, subIdx, slot.data); err != nil {
			return dst, err
		}
		dst, err = col.appendTemplateValue(dst, 0)
		if err != nil {
			return dst, err
		}
	}
	return appendTemplateBytes(dst, td.parts[td.numSlots])
}

func (col *Column) decodeTemplateRow(colFlags uint8, nullBytes []byte, rows, rowIdx int, data []byte) error {
	ci := stripeColInfo{hasNulls: colFlags == 0, nullData: nullBytes}
	if ci.hasNulls && len(nullBytes) < NullWords(rows)*8 {
		return ErrCorruptStream
	}
	v, err := parseTemplateMeta(data, rows, ci.nonNullInRange(0, rows))
	if err != nil {
		return err
	}
	id := int(unpackBitWidthAt(v.idsPacked, rowIdx, v.idBW))
	if id > v.numTemplates || (id == v.numTemplates && v.residualRows == 0) {
		return ErrCorruptStream
	}
	// Count how many non-null rows with this same id precede rowIdx.
	subIdx := 0
	for r := 0; r < rowIdx; r++ {
		if ci.isNull(r) {
			continue
		}
		if int(unpackBitWidthAt(v.idsPacked, r, v.idBW)) == id {
			subIdx++
		}
	}
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	sc := tplDecodeScratchPool.Get()
	defer tplDecodeScratchPool.Put(sc)
	sc.resCol.Reset()
	arena, err := v.appendRow(col.Arena[:0], id, subIdx, &sc.batch, &sc.resCol)
	if err != nil {
		return err
	}
	if len(arena) > MaxCellLen {
		return ErrBoundsExceeded
	}
	col.Arena = arena
	col.resizeRefs(1)
	col.Refs[0] = PackRef(0, len(arena))
	col.Rows = 1
	return nil
}

// decodeTemplateSelectedRows tracks a separate sub-stripe cursor per
// template, plus one for residuals. Selection indexes must increase strictly.
func (col *Column) decodeTemplateSelectedRows(ci *stripeColInfo, sel []uint32, sc *CompressedOpScratch) error {
	v, err := parseTemplateMeta(ci.data, ci.rows, ci.nonNullInRange(0, ci.rows))
	if err != nil {
		return err
	}
	n := len(sel)
	col.DictRefs = col.DictRefs[:0]
	col.DictCodes = col.DictCodes[:0]
	col.resizeRefs(n)
	col.resizeNulls(n)
	clear(col.Nulls)
	col.hasNulls = false
	arena := col.Arena[:0]
	var tplCursor [tplMaxTemplates + 1]int
	curRow := 0
	for i, rU32 := range sel {
		r := int(rU32)
		if r >= ci.rows || r < curRow {
			return ErrBoundsExceeded
		}
		for curRow < r {
			if !ci.isNull(curRow) {
				pid := int(unpackBitWidthAt(v.idsPacked, curRow, v.idBW))
				if pid > v.numTemplates {
					return ErrCorruptStream
				}
				tplCursor[pid]++
			}
			curRow++
		}
		if ci.isNull(r) {
			col.SetNull(i)
			col.Refs[i] = 0
			curRow = r + 1
			continue
		}
		id := int(unpackBitWidthAt(v.idsPacked, r, v.idBW))
		if id > v.numTemplates || (id == v.numTemplates && v.residualRows == 0) {
			return ErrCorruptStream
		}
		subIdx := tplCursor[id]
		tplCursor[id]++
		curRow = r + 1

		start := len(arena)
		arena, err = v.appendRow(arena, id, subIdx, &sc.wideBatch, &sc.wideCol)
		if err != nil {
			return err
		}
		cellLen := len(arena) - start
		if cellLen > MaxCellLen {
			return ErrBoundsExceeded
		}
		col.Refs[i] = PackRef(start, cellLen)
	}
	col.Arena = arena
	col.Rows = n
	return nil
}
