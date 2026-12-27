package pgwire

import (
	"encoding/binary"
	"slices"
)

func decodeVBPStatelessU64(body []byte, pos, n int, sc *VBPScratch) ([]uint64, int, error) {
	if n == 0 {
		return nil, pos, nil
	}
	if pos >= len(body) {
		return nil, pos, ErrVBPCorrupt
	}
	mode := body[pos]
	pos++
	start := len(sc.u64Pool)
	sc.u64Pool = slices.Grow(sc.u64Pool, n)[:start+n]
	out := sc.u64Pool[start : start+n]
	next, err := decodeVBPU64Body(body, pos, n, mode, vbpColAnchor{}, out)
	if err != nil {
		return nil, pos, err
	}
	return out, next, nil
}

func decodeVBPU64Body(body []byte, pos, n int, mode uint8, anc vbpColAnchor, vals []uint64) (int, error) {
	switch mode {
	case vbpEncIntSameAnchor:
		if !anc.hasInt {
			return pos, ErrVBPDesync
		}
		for i := range n {
			vals[i] = anc.intVal
		}
		return pos, nil
	case vbpEncIntAnchorConstStep:
		if !anc.hasInt || !anc.hasStep {
			return pos, ErrVBPDesync
		}
		cur := anc.intVal
		for i := range n {
			cur += anc.intStep
			vals[i] = cur
		}
		return pos, nil
	case vbpEncIntAnchorFOR:
		if !anc.hasInt {
			return pos, ErrVBPDesync
		}
		zz, zn := binary.Uvarint(body[pos:])
		if zn <= 0 || pos+zn >= len(body) {
			return pos, ErrVBPCorrupt
		}
		pos += zn
		base := uint64(vbpZigzagDecode(zz))
		bw := body[pos]
		pos++
		need, ok := vbpPackedBytes(n, bw)
		if !ok || need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		vbpUnpackU64(vals, body[pos:pos+need], bw)
		pos += need
		for i := range n {
			vals[i] += anc.intVal + base
		}
		return pos, nil
	case vbpEncIntConst:
		v, vn := binary.Uvarint(body[pos:])
		if vn <= 0 {
			return pos, ErrVBPCorrupt
		}
		pos += vn
		for i := range n {
			vals[i] = v
		}
		return pos, nil
	case vbpEncIntFOR:
		base, bn := binary.Uvarint(body[pos:])
		if bn <= 0 || pos+bn >= len(body) {
			return pos, ErrVBPCorrupt
		}
		pos += bn
		bw := body[pos]
		pos++
		need, ok := vbpPackedBytes(n, bw)
		if !ok || need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		vbpUnpackU64(vals, body[pos:pos+need], bw)
		pos += need
		for i := range n {
			vals[i] += base
		}
		return pos, nil
	case vbpEncIntDelta:
		if len(body)-pos < 17 {
			return pos, ErrVBPCorrupt
		}
		first := binary.LittleEndian.Uint64(body[pos : pos+8])
		baseStep := binary.LittleEndian.Uint64(body[pos+8 : pos+16])
		bw := body[pos+16]
		pos += 17
		need, ok := vbpPackedBytes(n-1, bw)
		if !ok || need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		vals[0] = first
		if n > 1 {
			vbpUnpackU64(vals[1:], body[pos:pos+need], bw)
			pos += need
			cur := first
			for i := 1; i < n; i++ {
				cur += baseStep + vals[i]
				vals[i] = cur
			}
		}
		return pos, nil
	case vbpEncIntRaw64:
		need := n * 8
		if need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		for i := range n {
			vals[i] = binary.LittleEndian.Uint64(body[pos+i*8:])
		}
		return pos + need, nil
	default:
		return pos, ErrVBPCorrupt
	}
}

func (sc *VBPScratch) decodeCodes(body []byte, pos, count int) ([]uint64, int, error) {
	if pos >= len(body) {
		return nil, pos, ErrVBPCorrupt
	}
	bw := body[pos]
	pos++
	need, ok := vbpPackedBytes(count, bw)
	if !ok || need > len(body)-pos {
		return nil, pos, ErrVBPCorrupt
	}
	if cap(sc.dictCodes) < count {
		sc.dictCodes = make([]uint64, count)
	} else {
		sc.dictCodes = sc.dictCodes[:count]
	}
	vbpUnpackU64(sc.dictCodes, body[pos:pos+need], bw)
	return sc.dictCodes, pos + need, nil
}

func decodeVBPColumn(
	body []byte,
	pos, total, colIdx int,
	s *VBPSession,
	resetPending bool,
	simLoaded *bool,
	col *VBPColumn,
	sc *VBPScratch,
) (int, error) {
	if len(body)-pos < 2 {
		return pos, ErrVBPCorrupt
	}
	kind := VBPColKind(body[pos])
	nullFlag := body[pos+1]
	pos += 2
	if nullFlag > 1 {
		return pos, ErrVBPCorrupt
	}
	var nulls []byte
	nullCount := 0
	if nullFlag == 1 {
		need := vbpNullBitmapBytes(total)
		if need > len(body)-pos {
			return pos, ErrVBPCorrupt
		}
		bm := body[pos : pos+need]
		var err error
		nullCount, err = vbpValidateNullBitmap(bm, total)
		if err != nil {
			return pos, err
		}
		nulls = bm
		pos += need
	}
	nonNull := total - nullCount
	col.Kind = kind
	col.Nulls = nulls
	if nonNull == 0 {
		switch kind {
		case VBPColInt64:
			start := len(sc.i64Pool)
			sc.i64Pool = slices.Grow(sc.i64Pool, total)[:start+total]
			clear(sc.i64Pool[start : start+total])
			col.Int64 = sc.i64Pool[start : start+total]
		case VBPColUint64:
			start := len(sc.u64Pool)
			sc.u64Pool = slices.Grow(sc.u64Pool, total)[:start+total]
			clear(sc.u64Pool[start : start+total])
			col.Uint64 = sc.u64Pool[start : start+total]
		case VBPColBytes:
			start := len(sc.bytePool)
			sc.bytePool = slices.Grow(sc.bytePool, total)[:start+total]
			clear(sc.bytePool[start : start+total])
			col.Bytes = sc.bytePool[start : start+total]
		default:
			return pos, ErrVBPCorrupt
		}
		return pos, nil
	}
	if pos >= len(body) {
		return pos, ErrVBPCorrupt
	}
	mode := body[pos]
	pos++

	switch kind {
	case VBPColInt64, VBPColUint64:
		var anc vbpColAnchor
		if s != nil && !resetPending && colIdx < len(s.anchors) {
			anc = s.anchors[colIdx]
		}
		var vals []uint64
		if kind == VBPColUint64 && nulls == nil {
			start := len(sc.u64Pool)
			sc.u64Pool = slices.Grow(sc.u64Pool, nonNull)[:start+nonNull]
			vals = sc.u64Pool[start : start+nonNull]
		} else {
			start := len(sc.u64Tmp)
			sc.u64Tmp = slices.Grow(sc.u64Tmp, nonNull)[:start+nonNull]
			vals = sc.u64Tmp[start : start+nonNull]
		}
		next, err := decodeVBPU64Body(body, pos, nonNull, mode, anc, vals)
		if err != nil {
			return pos, err
		}
		pos = next
		if s != nil {
			lastVal := vals[nonNull-1]
			hasLastStep := false
			var lastStep uint64
			if nonNull > 1 {
				hasLastStep = true
				lastStep = vals[nonNull-1] - vals[nonNull-2]
			} else if anc.hasInt {
				hasLastStep = true
				lastStep = lastVal - anc.intVal
			}
			sc.pendingAnch = append(sc.pendingAnch, vbpPendingAnchor{
				col:     colIdx,
				kind:    kind,
				missEnd: len(sc.pendingMiss),
				hasStep: hasLastStep,
				intVal:  lastVal,
				intStep: lastStep,
			})
		}
		if kind == VBPColInt64 {
			start := len(sc.i64Pool)
			sc.i64Pool = slices.Grow(sc.i64Pool, total)[:start+total]
			out := sc.i64Pool[start : start+total]
			if nulls == nil {
				for i := range total {
					out[i] = int64(vals[i])
				}
			} else {
				k := 0
				for i := range total {
					if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
						out[i] = 0
						continue
					}
					out[i] = int64(vals[k])
					k++
				}
			}
			col.Int64 = out
		} else if nulls == nil {
			col.Uint64 = vals
		} else {
			start := len(sc.u64Pool)
			sc.u64Pool = slices.Grow(sc.u64Pool, total)[:start+total]
			out := sc.u64Pool[start : start+total]
			k := 0
			for i := range total {
				if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
					out[i] = 0
					continue
				}
				out[i] = vals[k]
				k++
			}
			col.Uint64 = out
		}
		return pos, nil

	case VBPColBytes:
		start := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, nonNull)[:start+nonNull]
		vals := sc.bytePool[start : start+nonNull]
		lastRID := int32(-1)
		var lastHash uint64
		hasLastHash := false

		switch mode {
		case vbpEncBytesSameAnchor:
			if s == nil || resetPending || colIdx >= len(s.anchors) {
				return pos, ErrVBPDesync
			}
			pv, ok := s.anchorBytes(colIdx)
			if !ok {
				return pos, ErrVBPDesync
			}
			for i := range nonNull {
				vals[i] = pv
			}
			lastRID = s.anchors[colIdx].bytesID
			if lastRID >= 0 {
				lastHash = s.slots[lastRID].hash
				hasLastHash = true
			}

		case vbpEncBytesRingConst:
			if s == nil {
				return pos, ErrVBPDesync
			}
			rid, rn := binary.Uvarint(body[pos:])
			if rn <= 0 || rid >= vbpRingCap {
				return pos, ErrVBPCorrupt
			}
			pos += rn
			val, ok := vbpSimRingGet(s, uint32(rid), *simLoaded, resetPending, sc)
			if !ok {
				return pos, ErrVBPDesync
			}
			for i := range nonNull {
				vals[i] = val
			}
			lastRID = int32(rid)
			if (!*simLoaded || !sc.simSlots[rid].fromNew) && !resetPending && s.slots[rid].live {
				lastHash = s.slots[rid].hash
				hasLastHash = true
			}

		case vbpEncBytesRingPalette:
			if s == nil {
				return pos, ErrVBPDesync
			}
			pc, pn := binary.Uvarint(body[pos:])
			if pn <= 0 || pc == 0 || pc > vbpMaxPalette {
				return pos, ErrVBPCorrupt
			}
			pos += pn
			for i := range int(pc) {
				rid, rn := binary.Uvarint(body[pos:])
				if rn <= 0 || rid >= vbpRingCap {
					return pos, ErrVBPCorrupt
				}
				pos += rn
				sc.palRingIDs[i] = uint32(rid)
			}
			var codes []uint64
			var codeErr error
			codes, pos, codeErr = sc.decodeCodes(body, pos, nonNull)
			if codeErr != nil {
				return pos, codeErr
			}
			for i, c := range codes {
				if c >= pc {
					return pos, ErrVBPCorrupt
				}
				v, ok := vbpSimRingGet(s, sc.palRingIDs[c], *simLoaded, resetPending, sc)
				if !ok {
					return pos, ErrVBPDesync
				}
				vals[i] = v
			}
			lastRID = int32(sc.palRingIDs[codes[nonNull-1]])
			if (!*simLoaded || !sc.simSlots[lastRID].fromNew) && !resetPending && s.slots[lastRID].live {
				lastHash = s.slots[lastRID].hash
				hasLastHash = true
			}

		case vbpEncBytesRingMix:
			if s == nil {
				return pos, ErrVBPDesync
			}
			needBM := vbpNullBitmapBytes(nonNull)
			if needBM > len(body)-pos {
				return pos, ErrVBPCorrupt
			}
			bm := body[pos : pos+needBM]
			missCount, err := vbpValidateNullBitmap(bm, nonNull)
			if err != nil {
				return pos, err
			}
			pos += needBM
			vbpSimEnsureLoaded(s, resetPending, simLoaded, sc)

			missPos := pos
			for range missCount {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > vbpMaxDictVal || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn + int(sz)
			}
			hitCount := nonNull - missCount
			var codes []uint64
			var codeErr error
			codes, pos, codeErr = sc.decodeCodes(body, pos, hitCount)
			if codeErr != nil {
				return pos, codeErr
			}
			hk := 0
			for i := range nonNull {
				if (bm[i>>3]>>(uint(i)&7))&1 != 0 {
					sz, sn := binary.Uvarint(body[missPos:])
					missPos += sn
					raw := body[missPos : missPos+int(sz)]
					missPos += int(sz)
					if sz == 0 {
						vals[i] = body[missPos:missPos]
						continue
					}
					mOff := uint32(len(sc.missArena))
					sc.missArena = append(sc.missArena, raw...)
					missIdx := int32(len(sc.pendingMiss))
					sc.pendingMiss = append(sc.pendingMiss, vbpPendingMiss{off: mOff, len: uint32(sz)})
					vbpSimRingInsert(sc, missIdx, uint32(sz))
					vals[i] = sc.missArena[mOff : mOff+uint32(sz)]
					continue
				}
				rid := uint32(codes[hk])
				hk++
				v, ok := vbpSimRingGet(s, rid, *simLoaded, resetPending, sc)
				if !ok {
					return pos, ErrVBPDesync
				}
				vOff := uint32(len(sc.valArena))
				sc.valArena = append(sc.valArena, v...)
				vals[i] = sc.valArena[vOff : vOff+uint32(len(v))]
			}

		case vbpEncBytesConst:
			sz, sn := binary.Uvarint(body[pos:])
			if sn <= 0 || sz > uint64(len(body)-pos-sn) {
				return pos, ErrVBPCorrupt
			}
			pos += sn
			val := body[pos : pos+int(sz)]
			pos += int(sz)
			for i := range nonNull {
				vals[i] = val
			}

		case vbpEncBytesDict:
			dc, dn := binary.Uvarint(body[pos:])
			if dn <= 0 || dc == 0 || dc > vbpMaxDictEntries {
				return pos, ErrVBPCorrupt
			}
			pos += dn
			dStart := len(sc.dictEntries)
			sc.dictEntries = slices.Grow(sc.dictEntries, int(dc))[:dStart+int(dc)]
			dict := sc.dictEntries[dStart : dStart+int(dc)]
			for i := range int(dc) {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn
				dict[i] = body[pos : pos+int(sz)]
				pos += int(sz)
			}
			var codes []uint64
			var codeErr error
			codes, pos, codeErr = sc.decodeCodes(body, pos, nonNull)
			if codeErr != nil {
				return pos, codeErr
			}
			for i, c := range codes {
				if c >= dc {
					return pos, ErrVBPCorrupt
				}
				vals[i] = dict[c]
			}

		case vbpEncBytesRLE:
			runs, rn := binary.Uvarint(body[pos:])
			if rn <= 0 || runs == 0 || runs > uint64(nonNull) {
				return pos, ErrVBPCorrupt
			}
			pos += rn
			at := 0
			for range int(runs) {
				rlm1, rln := binary.Uvarint(body[pos:])
				if rln <= 0 || rlm1 >= uint64(nonNull-at) {
					return pos, ErrVBPCorrupt
				}
				pos += rln
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn
				val := body[pos : pos+int(sz)]
				pos += int(sz)
				end := at + int(rlm1) + 1
				for i := at; i < end; i++ {
					vals[i] = val
				}
				at = end
			}
			if at != nonNull {
				return pos, ErrVBPCorrupt
			}

		case vbpEncBytesRaw:
			for i := range nonNull {
				sz, sn := binary.Uvarint(body[pos:])
				if sn <= 0 || sz > uint64(len(body)-pos-sn) {
					return pos, ErrVBPCorrupt
				}
				pos += sn
				vals[i] = body[pos : pos+int(sz)]
				pos += int(sz)
			}

		default:
			return pos, ErrVBPCorrupt
		}

		if s != nil {
			sc.pendingAnch = append(sc.pendingAnch, vbpPendingAnchor{
				col:          colIdx,
				kind:         VBPColBytes,
				missEnd:      len(sc.pendingMiss),
				hasBytesHash: hasLastHash,
				bytesHash:    lastHash,
				bytesVal:     vals[nonNull-1],
				bytesID:      lastRID,
			})
		}
		if nulls == nil {
			col.Bytes = vals
			return pos, nil
		}
		oStart := len(sc.bytePool)
		sc.bytePool = slices.Grow(sc.bytePool, total)[:oStart+total]
		out := sc.bytePool[oStart : oStart+total]
		k := 0
		for i := range total {
			if (nulls[i>>3]>>(uint(i)&7))&1 != 0 {
				out[i] = nil
				continue
			}
			out[i] = vals[k]
			k++
		}
		col.Bytes = out
		return pos, nil

	default:
		return pos, ErrVBPCorrupt
	}
}
