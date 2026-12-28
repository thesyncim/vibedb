package columnbatch

import (
	"bytes"
	"encoding/binary"
)

// JoinSmallDimBytesToEncodedFact probes a small dimension key list (bytes)
// against an EncDict, EncRLE, or EncConst fact stripe with ONE header+CRC32C
// validation. When hasSel is true, only rows in sel (strictly ascending) are
// probed; for EncRLE, runs are intersected directly with sel in O(runs + |sel|).
// Emits (BuildRow, ProbeRow) pairs in strictly ascending ProbeRow order.
func JoinSmallDimBytesToEncodedFact(
	factStripe []byte,
	factCol int,
	dimKeys [][]byte,
	dimBuildRows []uint32,
	sel []uint32,
	hasSel bool,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	return sc.joinSmallDimToEncodedFact(factStripe, factCol, TypeBytes, dimKeys, nil, dimBuildRows, sel, hasSel, dst)
}

// JoinSmallDimInt64ToEncodedFact is the int64/decimal counterpart to JoinSmallDimBytesToEncodedFact.
func JoinSmallDimInt64ToEncodedFact(
	factStripe []byte,
	factCol int,
	dimKeys []int64,
	dimBuildRows []uint32,
	sel []uint32,
	hasSel bool,
	dst []JoinPair,
	sc *CompressedOpScratch,
) ([]JoinPair, bool, error) {
	return sc.joinSmallDimToEncodedFact(factStripe, factCol, TypeInt64, nil, dimKeys, dimBuildRows, sel, hasSel, dst)
}

func (sc *CompressedOpScratch) joinSmallDimToEncodedFact(
	factStripe []byte,
	factCol int,
	wantType ColType,
	dimBytes [][]byte,
	dimI64 []int64,
	dimBuildRows []uint32,
	sel []uint32,
	hasSel bool,
	dst []JoinPair,
) ([]JoinPair, bool, error) {
	dst = dst[:0]
	nDim := len(dimBuildRows)
	if nDim == 0 || (hasSel && len(sel) == 0) {
		return dst, true, nil
	}
	if sc == nil {
		sc = &CompressedOpScratch{}
	}
	pci, err := locateStripeCol(factStripe, factCol)
	if err != nil {
		return dst, false, err
	}
	if wantType == TypeBytes {
		if pci.colType != TypeBytes {
			return dst, false, nil
		}
	} else {
		if pci.colType != TypeInt64 && pci.colType != TypeDecimal {
			return dst, false, nil
		}
	}
	if pci.rows == 0 || pci.allNull || pci.enc == EncAllNull {
		return dst, true, nil
	}
	pv, pOffs, pOK, err := pci.parseDictLikeMeta(sc.dictOffs)
	sc.dictOffs = pOffs
	if err != nil {
		return dst, false, err
	}
	if !pOK {
		return dst, false, nil
	}
	dc := pv.dictCount
	sc.joinDimOff = growScratch(sc.joinDimOff, dc)
	sc.joinDimCnt = growScratch(sc.joinDimCnt, dc)
	clear(sc.joinDimCnt)
	sc.joinDimIdx = sc.joinDimIdx[:0]
	// Map each fact dictionary entry to matching dim build rows (handles duplicates too).
	anyMatch := false
	for d := 0; d < dc; d++ {
		sc.joinDimOff[d] = uint32(len(sc.joinDimIdx))
		var cnt uint32
		if wantType == TypeBytes {
			entry := pv.bytesAt(d)
			for i := 0; i < nDim; i++ {
				if bytes.Equal(entry, dimBytes[i]) {
					sc.joinDimIdx = append(sc.joinDimIdx, dimBuildRows[i])
					cnt++
				}
			}
		} else {
			entry := pv.int64At(d)
			for i := 0; i < nDim; i++ {
				if entry == dimI64[i] {
					sc.joinDimIdx = append(sc.joinDimIdx, dimBuildRows[i])
					cnt++
				}
			}
		}
		sc.joinDimCnt[d] = cnt
		if cnt > 0 {
			anyMatch = true
		}
	}
	if !anyMatch {
		return dst, true, nil
	}

	dimOff := sc.joinDimOff
	dimCnt := sc.joinDimCnt
	dimIdx := sc.joinDimIdx

	emitRange := func(dst []JoinPair, code uint32, pr uint32) []JoinPair {
		cnt := dimCnt[code]
		if cnt == 0 {
			return dst
		}
		start := dimOff[code]
		for k := start; k < start+cnt; k++ {
			dst = append(dst, JoinPair{BuildRow: dimIdx[k], ProbeRow: pr})
		}
		return dst
	}

	switch pci.enc {
	case EncConst:
		if dimCnt[0] == 0 {
			return dst, true, nil
		}
		if hasSel {
			for _, prU32 := range sel {
				pr := int(prU32)
				if pr >= pci.rows {
					return dst, false, ErrBoundsExceeded
				}
				if !pci.isNull(pr) {
					dst = emitRange(dst, 0, prU32)
				}
			}
		} else {
			for pr := range pci.rows {
				if !pci.isNull(pr) {
					dst = emitRange(dst, 0, uint32(pr))
				}
			}
		}
		return dst, true, nil

	case EncRLE:
		row, off, si, selLen := 0, 0, 0, len(sel)
		for range pv.rleRuns {
			runLen := int(binary.LittleEndian.Uint16(pv.rleData[off : off+2]))
			code := uint32(binary.LittleEndian.Uint16(pv.rleData[off+2 : off+4]))
			off += 4
			if runLen == 0 || row+runLen > pci.rows || code >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			runEnd := row + runLen
			if hasSel {
				if si >= selLen {
					break
				}
				for si < selLen && int(sel[si]) < runEnd {
					if !pci.isNull(int(sel[si])) {
						dst = emitRange(dst, code, sel[si])
					}
					si++
				}
			} else if dimCnt[code] > 0 {
				for pr := row; pr < runEnd; pr++ {
					if !pci.isNull(pr) {
						dst = emitRange(dst, code, uint32(pr))
					}
				}
			}
			row = runEnd
		}
		return dst, true, nil

	default: // EncDict
		pBW, pPacked := pv.dictPacked()
		unpackDirect := hasSel && len(sel)*4 <= pci.rows
		var pCodes []uint32
		if !unpackDirect {
			pCodes = sc.ensureU32(pci.rows)
			unpackUint32(pCodes, pPacked, pBW)
		}
		codeAt := func(pr int) uint32 {
			if unpackDirect {
				return uint32(unpackBitWidthAt(pPacked, pr, pBW))
			}
			return pCodes[pr]
		}
		if hasSel {
			for _, prU32 := range sel {
				pr := int(prU32)
				if pr >= pci.rows {
					return dst, false, ErrBoundsExceeded
				}
				if pci.isNull(pr) {
					continue
				}
				pc := codeAt(pr)
				if pc >= uint32(dc) {
					return dst, false, ErrCorruptStream
				}
				dst = emitRange(dst, pc, prU32)
			}
			return dst, true, nil
		}
		for pr := range pci.rows {
			if pci.isNull(pr) {
				continue
			}
			pc := pCodes[pr]
			if pc >= uint32(dc) {
				return dst, false, ErrCorruptStream
			}
			dst = emitRange(dst, pc, uint32(pr))
		}
		return dst, true, nil
	}
}
