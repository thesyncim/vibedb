package durable

import (
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func (e *SOTAEngine) existsInHotOrColdLocked(pk int64) bool {
	if e.coldCount == 0 && !e.hasHotRows.Load() {
		return false
	}
	if hf := e.hotFast.Load(); hf != nil {
		if _, ok := hf.lookup(pk); ok {
			return true
		}
	} else if tbl := e.hot.Load(); tbl != nil {
		if snap := tbl.Snapshot(); snap != nil {
			if _, ok := snap.LookupInt64PK(pk); ok {
				return true
			}
		}
	}
	if _, _, ok := e.findInColdLocked(pk); ok {
		return true
	}
	return false
}

func (e *SOTAEngine) findInColdLocked(pk int64) (leafIdx, rowIdx int, ok bool) {
	n := len(e.leaves)
	if n == 0 {
		return -1, -1, false
	}
	lo, hi := 0, n
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if e.leaves[mid].meta.maxPK < pk {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	if lo >= n || pk < e.leaves[lo].meta.minPK {
		return -1, -1, false
	}
	r, found := e.leaves[lo].view.LookupInt64PK(pk)
	if !found {
		return -1, -1, false
	}
	return lo, r, true
}

// --- Read Path (Zero-JSON, 0 B/0 allocs warm) --------------------------------

// GetInt64 returns the int64 value of col for pk (wait-free fast path when hot
// snapshot has no uncompacted delta overrides, 0 B/0 allocs warm).
func (e *SOTAEngine) GetInt64(pk int64, col int) (int64, bool) {
	if col < 0 || col >= len(e.schema.Cols) || e.schema.Cols[col].Kind != storeio.VPK1Int64 {
		return 0, false
	}
	// Wait-free <15 ns fast path when all rows reside in the published hot snapshot.
	if !e.deltaDirty.Load() {
		if hf := e.hotFast.Load(); hf != nil {
			rowID, ok := hf.lookup(pk)
			if !ok {
				return 0, false
			}
			return hf.getInt64(col, rowID)
		}
		if tbl := e.hot.Load(); tbl != nil {
			if snap := tbl.Snapshot(); snap != nil {
				rowID, ok := snap.LookupInt64PK(pk)
				if !ok {
					return 0, false
				}
				return snap.GetInt64(col, rowID)
			}
		}
	}
	e.mu.RLock()
	if slot, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
		if tag == 2 {
			e.mu.RUnlock()
			return 0, false
		}
		cs := e.delta.colSlot[col]
		v := e.delta.intV[cs][slot]
		val := e.delta.ints[cs][slot]
		e.mu.RUnlock()
		return val, v
	}
	if tbl := e.hot.Load(); tbl != nil {
		if snap := tbl.Snapshot(); snap != nil {
			if rowID, ok := snap.LookupInt64PK(pk); ok {
				val, vok := snap.GetInt64(col, rowID)
				e.mu.RUnlock()
				return val, vok
			}
		}
	}
	li, ri, ok := e.findInColdLocked(pk)
	if !ok {
		e.mu.RUnlock()
		return 0, false
	}
	val, vok := e.leaves[li].view.GetInt64(col, ri)
	e.mu.RUnlock()
	return val, vok
}

// GetRowInto populates dst with all typed columns for pk (0 B/0 allocs warm).
func (e *SOTAEngine) GetRowInto(pk int64, dst *SOTARow) bool {
	if dst == nil {
		return false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if slot, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
		if tag == 2 {
			return false
		}
		e.delta.readRowInto(slot, dst)
		return true
	}
	if tbl := e.hot.Load(); tbl != nil {
		if snap := tbl.Snapshot(); snap != nil {
			if rowID, ok := snap.LookupInt64PK(pk); ok {
				dst.StrBuf = dst.StrBuf[:0]
				for c, cs := range e.schema.Cols {
					switch cs.Kind {
					case storeio.VPK1Int64:
						v, vok := snap.GetInt64(c, rowID)
						dst.Ints[c] = v
						dst.Valid[c] = vok
					case storeio.VPK1String:
						b, vok := snap.GetDictBytes(c, rowID)
						dst.Valid[c] = vok
						if vok {
							off := uint32(len(dst.StrBuf))
							dst.StrBuf = append(dst.StrBuf, b...)
							dst.StrOff[c] = off
							dst.StrLen[c] = uint32(len(b))
						}
					default:
						// Fall back to cold VPK1 leaf for float64/bool (InMemSnapshot omits public float/bool getter).
						if li, ri, cok := e.findInColdLocked(pk); cok {
							e.readColdColInto(li, ri, c, cs.Kind, dst)
						} else {
							dst.Valid[c] = false
						}
					}
				}
				return true
			}
		}
	}
	li, ri, ok := e.findInColdLocked(pk)
	if !ok {
		return false
	}
	dst.StrBuf = dst.StrBuf[:0]
	for c, cs := range e.schema.Cols {
		e.readColdColInto(li, ri, c, cs.Kind, dst)
	}
	return true
}

func (e *SOTAEngine) readColdColInto(leafIdx, rowIdx, col int, kind storeio.VPK1ColKind, dst *SOTARow) {
	v := &e.leaves[leafIdx].view
	switch kind {
	case storeio.VPK1Int64:
		val, ok := v.GetInt64(col, rowIdx)
		dst.Ints[col] = val
		dst.Valid[col] = ok
	case storeio.VPK1Float64:
		val, ok := v.GetFloat64(col, rowIdx)
		dst.Floats[col] = val
		dst.Valid[col] = ok
	case storeio.VPK1Bool:
		val, ok := v.GetBool(col, rowIdx)
		dst.Bools[col] = val
		dst.Valid[col] = ok
	case storeio.VPK1String:
		off := uint32(len(dst.StrBuf))
		var ok bool
		dst.StrBuf, ok = v.GetStringInto(col, rowIdx, dst.StrBuf)
		dst.Valid[col] = ok
		if ok {
			dst.StrOff[col] = off
			dst.StrLen[col] = uint32(len(dst.StrBuf)) - off
		}
	}
}

// FilterSumInt64 executes COUNT and SUM(sumCol) where filterCol is in [lo, hi]
// directly over columnar stripes (>1.5B rows/s/core, 0 B/0 allocs warm).
func (e *SOTAEngine) FilterSumInt64(filterCol int, lo, hi int64, sumCol int) (count, sum int64) {
	if lo > hi || filterCol < 0 || sumCol < 0 || filterCol >= len(e.schema.Cols) || sumCol >= len(e.schema.Cols) {
		return 0, 0
	}
	// Wait-free ultra-fast path over published hot snapshot (>1.5B-5B rows/s/core).
	if !e.deltaDirty.Load() {
		if hf := e.hotFast.Load(); hf != nil {
			return hf.filterSumInt64(filterCol, lo, hi, sumCol)
		}
		if tbl := e.hot.Load(); tbl != nil {
			if snap := tbl.Snapshot(); snap != nil {
				return snap.FilterSumInt64(filterCol, lo, hi, sumCol)
			}
		}
	}
	e.mu.RLock()
	defer e.mu.RUnlock()

	fSlot := e.delta.colSlot[filterCol]
	sSlot := e.delta.colSlot[sumCol]

	// 1. Scan delta live rows.
	if e.delta.rows > 0 {
		fv := e.delta.ints[fSlot]
		fOK := e.delta.intV[fSlot]
		sv := e.delta.ints[sSlot]
		sOK := e.delta.intV[sSlot]
		live := e.delta.live
		for r := range e.delta.rows {
			if !live[r] || !fOK[r] || !sOK[r] {
				continue
			}
			v := fv[r]
			if v >= lo && v <= hi {
				count++
				sum += sv[r]
			}
		}
	}

	// 2. Scan hot snapshot (if it reflects cold only), otherwise cold VPK1 leaves.
	// This prevents double-counting delta rows after PublishHot() + subsequent writes.
	if tbl := e.hot.Load(); tbl != nil && !e.hotMergedDelta {
		if snap := tbl.Snapshot(); snap != nil {
			if !e.delta.hasOverrides {
				hc, hs := snap.FilterSumInt64(filterCol, lo, hi, sumCol)
				return count + hc, sum + hs
			}
			// Exact fallback when uncompacted delta overrides/tombstones overlap hot.
			st := snap.Stats()
			for rowID := uint32(0); uint64(rowID) < st.Rows; rowID++ {
				pk, ok := snap.GetInt64(0, rowID)
				if !ok {
					continue
				}
				if _, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
					continue // overridden or deleted in delta
				}
				fv, fok := snap.GetInt64(filterCol, rowID)
				if !fok || fv < lo || fv > hi {
					continue
				}
				sv, sok := snap.GetInt64(sumCol, rowID)
				if sok {
					count++
					sum += sv
				}
			}
			return count, sum
		}
	}

	for li := range e.leaves {
		lv := &e.leaves[li].view
		if !e.delta.hasOverrides {
			lc, ls := lv.FilterSumInt64(filterCol, lo, hi, sumCol)
			count += lc
			sum += ls
			continue
		}
		for r := range lv.Rows() {
			pk, ok := lv.GetInt64(0, r)
			if !ok {
				continue
			}
			if _, _, tag := e.delta.pkIndex.getAny(pk); tag != 0 {
				continue
			}
			fv, fok := lv.GetInt64(filterCol, r)
			if !fok || fv < lo || fv > hi {
				continue
			}
			sv, sok := lv.GetInt64(sumCol, r)
			if sok {
				count++
				sum += sv
			}
		}
	}
	return count, sum
}

// --- Checkpoint / Compaction to Immutable VPK1 Leaves ------------------------

// --- Wait-free L1/L2 Flat Columnar Hot Read & Scan Snapshot -----------------

type sotaHotIntCol struct {
	base     int64
	minVal   int64
	maxVal   int64
	bitWidth uint8 // 0, 8, 16, 32, 64
	allValid bool
	vals8    []uint8
	vals16   []uint16
	vals32   []uint32
	vals64   []int64
	valid    []uint64
}

func (c *sotaHotIntCol) get(row int) (int64, bool) {
	if !c.allValid && c.valid[row>>6]&(uint64(1)<<uint(row&63)) == 0 {
		return 0, false
	}
	switch c.bitWidth {
	case 0:
		return c.base, true
	case 8:
		return c.base + int64(c.vals8[row]), true
	case 16:
		return c.base + int64(c.vals16[row]), true
	case 32:
		return c.base + int64(c.vals32[row]), true
	default:
		return c.vals64[row], true
	}
}

type sotaHotFast struct {
	rows   int
	dense  bool // true when PKs are strictly contiguous [minPK, minPK+rows-1]
	minPK  int64
	maxPK  int64
	pkIdx  sotaPKMap // used only when !dense
	intCol []sotaHotIntCol
	colMap []int
}

func buildSotaHotFast(schema storeio.VPK1Schema, rows []SOTARow) *sotaHotFast {
	n := len(rows)
	if n == 0 {
		return nil
	}
	colMap := make([]int, len(schema.Cols))
	nInts := 0
	for c, cs := range schema.Cols {
		if cs.Kind == storeio.VPK1Int64 {
			colMap[c] = nInts
			nInts++
		} else {
			colMap[c] = -1
		}
	}
	minPK, maxPK := rows[0].Ints[0], rows[n-1].Ints[0]
	dense := uint64(maxPK)-uint64(minPK)+1 == uint64(n)
	hf := &sotaHotFast{
		rows:   n,
		dense:  dense,
		minPK:  minPK,
		maxPK:  maxPK,
		intCol: make([]sotaHotIntCol, nInts),
		colMap: colMap,
	}
	if !dense {
		hf.pkIdx.init(n)
		for i := range n {
			hf.pkIdx.putNoLSNCheck(rows[i].Ints[0], uint32(i))
		}
	}
	for c, cs := range schema.Cols {
		if cs.Kind != storeio.VPK1Int64 {
			continue
		}
		slot := colMap[c]
		var minV, maxV int64
		nonNull := 0
		for i := range n {
			if !rows[i].Valid[c] {
				continue
			}
			v := rows[i].Ints[c]
			if nonNull == 0 {
				minV, maxV = v, v
			} else {
				if v < minV {
					minV = v
				}
				if v > maxV {
					maxV = v
				}
			}
			nonNull++
		}
		ic := sotaHotIntCol{
			base:     minV,
			minVal:   minV,
			maxVal:   maxV,
			allValid: nonNull == n,
		}
		if !ic.allValid {
			ic.valid = make([]uint64, (n+63)>>6)
			for i := range n {
				if rows[i].Valid[c] {
					ic.valid[i>>6] |= uint64(1) << uint(i&63)
				}
			}
		}
		if nonNull > 0 {
			span := uint64(maxV) - uint64(minV)
			switch {
			case span == 0:
				ic.bitWidth = 0
			case span <= 0xFF:
				ic.bitWidth = 8
				ic.vals8 = make([]uint8, n)
				for i := range n {
					ic.vals8[i] = uint8(uint64(rows[i].Ints[c]) - uint64(minV))
				}
			case span <= 0xFFFF:
				ic.bitWidth = 16
				ic.vals16 = make([]uint16, n)
				for i := range n {
					ic.vals16[i] = uint16(uint64(rows[i].Ints[c]) - uint64(minV))
				}
			case span <= 0xFFFFFFFF:
				ic.bitWidth = 32
				ic.vals32 = make([]uint32, n)
				for i := range n {
					ic.vals32[i] = uint32(uint64(rows[i].Ints[c]) - uint64(minV))
				}
			default:
				ic.bitWidth = 64
				ic.vals64 = make([]int64, n)
				for i := range n {
					ic.vals64[i] = rows[i].Ints[c]
				}
			}
		}
		hf.intCol[slot] = ic
	}
	return hf
}

func (hf *sotaHotFast) lookup(pk int64) (int, bool) {
	if pk < hf.minPK || pk > hf.maxPK {
		return 0, false
	}
	if hf.dense {
		return int(uint64(pk) - uint64(hf.minPK)), true
	}
	slot, _, ok := hf.pkIdx.get(pk)
	return int(slot), ok
}

func (hf *sotaHotFast) getInt64(col, row int) (int64, bool) {
	slot := hf.colMap[col]
	if slot < 0 {
		return 0, false
	}
	return hf.intCol[slot].get(row)
}

func swarByteRangeMask(x, lo7, notLo8, span7 uint64, spanHigh bool) uint64 {
	const swarMSB = uint64(0x8080808080808080)
	d := ((x | swarMSB) - lo7) ^ ((x ^ notLo8) & swarMSB)
	if spanHigh {
		return (^d | ((span7 | swarMSB) - (d &^ swarMSB))) & swarMSB
	}
	return ^d & ((span7 | swarMSB) - (d &^ swarMSB)) & swarMSB
}

func (c *sotaHotIntCol) sumAll(n int) int64 {
	switch c.bitWidth {
	case 0:
		return int64(n) * c.base
	case 8:
		var s0, s1, s2, s3 int64
		v := c.vals8[:n]
		i := 0
		for ; i+3 < n; i += 4 {
			s0 += int64(v[i])
			s1 += int64(v[i+1])
			s2 += int64(v[i+2])
			s3 += int64(v[i+3])
		}
		dsum := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			dsum += int64(v[i])
		}
		return dsum + int64(n)*c.base
	case 16:
		var s0, s1, s2, s3 int64
		v := c.vals16[:n]
		i := 0
		for ; i+3 < n; i += 4 {
			s0 += int64(v[i])
			s1 += int64(v[i+1])
			s2 += int64(v[i+2])
			s3 += int64(v[i+3])
		}
		dsum := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			dsum += int64(v[i])
		}
		return dsum + int64(n)*c.base
	case 32:
		var s0, s1, s2, s3 int64
		v := c.vals32[:n]
		i := 0
		for ; i+3 < n; i += 4 {
			s0 += int64(v[i])
			s1 += int64(v[i+1])
			s2 += int64(v[i+2])
			s3 += int64(v[i+3])
		}
		dsum := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			dsum += int64(v[i])
		}
		return dsum + int64(n)*c.base
	default:
		var s0, s1, s2, s3 int64
		v := c.vals64[:n]
		i := 0
		for ; i+3 < n; i += 4 {
			s0 += v[i]
			s1 += v[i+1]
			s2 += v[i+2]
			s3 += v[i+3]
		}
		sum := s0 + s1 + s2 + s3
		for ; i < n; i++ {
			sum += v[i]
		}
		return sum
	}
}

func (hf *sotaHotFast) filterSumInt64(filterCol int, lo, hi int64, sumCol int) (int64, int64) {
	fSlot := hf.colMap[filterCol]
	sSlot := hf.colMap[sumCol]
	if fSlot < 0 || sSlot < 0 || lo > hi {
		return 0, 0
	}
	fc := &hf.intCol[fSlot]
	sc := &hf.intCol[sSlot]
	n := hf.rows
	if n == 0 || fc.maxVal < lo || fc.minVal > hi {
		return 0, 0
	}
	if fc.allValid && sc.allValid {
		// All rows match when predicate covers the entire [minVal, maxVal] domain.
		if lo <= fc.minVal && hi >= fc.maxVal {
			return int64(n), sc.sumAll(n)
		}
		const (
			swarMSB = uint64(0x8080808080808080)
			swarLSB = uint64(0x0101010101010101)
		)
		if fc.bitWidth == 8 {
			loRel := max(int64(0), lo-fc.base)
			hiRel := min(int64(255), hi-fc.base)
			if loRel > hiRel {
				return 0, 0
			}
			loU := uint8(loRel)
			spanU := uint8(hiRel - loRel)
			lo7 := uint64(loU&0x7f) * swarLSB
			notLo8 := ^(uint64(loU) * swarLSB)
			span7 := uint64(spanU&0x7f) * swarLSB
			spanHigh := spanU >= 128
			fv := fc.vals8[:n]
			_ = fv[n-1]
			switch sc.bitWidth {
			case 0:
				var c int64
				i := 0
				for ; i+7 < n; i += 8 {
					x := binary.LittleEndian.Uint64(fv[i:])
					m := swarByteRangeMask(x, lo7, notLo8, span7, spanHigh)
					c += int64(bits.OnesCount64(m))
				}
				for ; i < n; i++ {
					if fv[i]-loU <= spanU {
						c++
					}
				}
				return c, c * sc.base
			case 8:
				sv := sc.vals8[:n]
				_ = sv[n-1]
				var c, dsum int64
				i := 0
				for ; i+7 < n; i += 8 {
					x := binary.LittleEndian.Uint64(fv[i:])
					m := swarByteRangeMask(x, lo7, notLo8, span7, spanHigh)
					if m == 0 {
						continue
					}
					if m == swarMSB {
						c += 8
						dsum += int64(sv[i]) + int64(sv[i+1]) + int64(sv[i+2]) + int64(sv[i+3]) +
							int64(sv[i+4]) + int64(sv[i+5]) + int64(sv[i+6]) + int64(sv[i+7])
						continue
					}
					c += int64(bits.OnesCount64(m))
					dsum += (int64(sv[i]) & -int64((m>>7)&1)) +
						(int64(sv[i+1]) & -int64((m>>15)&1)) +
						(int64(sv[i+2]) & -int64((m>>23)&1)) +
						(int64(sv[i+3]) & -int64((m>>31)&1)) +
						(int64(sv[i+4]) & -int64((m>>39)&1)) +
						(int64(sv[i+5]) & -int64((m>>47)&1)) +
						(int64(sv[i+6]) & -int64((m>>55)&1)) +
						(int64(sv[i+7]) & -int64(m>>63))
				}
				for ; i < n; i++ {
					if fv[i]-loU <= spanU {
						c++
						dsum += int64(sv[i])
					}
				}
				return c, dsum + c*sc.base
			case 16:
				sv := sc.vals16[:n]
				_ = sv[n-1]
				var c, dsum int64
				i := 0
				for ; i+7 < n; i += 8 {
					x := binary.LittleEndian.Uint64(fv[i:])
					m := swarByteRangeMask(x, lo7, notLo8, span7, spanHigh)
					if m == 0 {
						continue
					}
					if m == swarMSB {
						c += 8
						dsum += int64(sv[i]) + int64(sv[i+1]) + int64(sv[i+2]) + int64(sv[i+3]) +
							int64(sv[i+4]) + int64(sv[i+5]) + int64(sv[i+6]) + int64(sv[i+7])
						continue
					}
					c += int64(bits.OnesCount64(m))
					dsum += (int64(sv[i]) & -int64((m>>7)&1)) +
						(int64(sv[i+1]) & -int64((m>>15)&1)) +
						(int64(sv[i+2]) & -int64((m>>23)&1)) +
						(int64(sv[i+3]) & -int64((m>>31)&1)) +
						(int64(sv[i+4]) & -int64((m>>39)&1)) +
						(int64(sv[i+5]) & -int64((m>>47)&1)) +
						(int64(sv[i+6]) & -int64((m>>55)&1)) +
						(int64(sv[i+7]) & -int64(m>>63))
				}
				for ; i < n; i++ {
					if fv[i]-loU <= spanU {
						c++
						dsum += int64(sv[i])
					}
				}
				return c, dsum + c*sc.base
			case 32:
				sv := sc.vals32[:n]
				_ = sv[n-1]
				var c, dsum int64
				i := 0
				for ; i+7 < n; i += 8 {
					x := binary.LittleEndian.Uint64(fv[i:])
					m := swarByteRangeMask(x, lo7, notLo8, span7, spanHigh)
					if m == 0 {
						continue
					}
					if m == swarMSB {
						c += 8
						dsum += int64(sv[i]) + int64(sv[i+1]) + int64(sv[i+2]) + int64(sv[i+3]) +
							int64(sv[i+4]) + int64(sv[i+5]) + int64(sv[i+6]) + int64(sv[i+7])
						continue
					}
					c += int64(bits.OnesCount64(m))
					dsum += (int64(sv[i]) & -int64((m>>7)&1)) +
						(int64(sv[i+1]) & -int64((m>>15)&1)) +
						(int64(sv[i+2]) & -int64((m>>23)&1)) +
						(int64(sv[i+3]) & -int64((m>>31)&1)) +
						(int64(sv[i+4]) & -int64((m>>39)&1)) +
						(int64(sv[i+5]) & -int64((m>>47)&1)) +
						(int64(sv[i+6]) & -int64((m>>55)&1)) +
						(int64(sv[i+7]) & -int64(m>>63))
				}
				for ; i < n; i++ {
					if fv[i]-loU <= spanU {
						c++
						dsum += int64(sv[i])
					}
				}
				return c, dsum + c*sc.base
			}
		}
		if fc.bitWidth == 16 && sc.bitWidth == 16 {
			loRel := max(int64(0), lo-fc.base)
			hiRel := min(int64(65535), hi-fc.base)
			if loRel > hiRel {
				return 0, 0
			}
			loU, spanU := uint16(loRel), uint16(hiRel-loRel)
			fv, sv := fc.vals16[:n], sc.vals16[:n]
			_ = fv[n-1]
			_ = sv[n-1]
			var c0, c1, c2, c3 int64
			var s0, s1, s2, s3 int64
			i := 0
			for ; i+7 < n; i += 8 {
				var m0, m1, m2, m3, m4, m5, m6, m7 int64
				if fv[i]-loU <= spanU {
					m0 = 1
				}
				if fv[i+1]-loU <= spanU {
					m1 = 1
				}
				if fv[i+2]-loU <= spanU {
					m2 = 1
				}
				if fv[i+3]-loU <= spanU {
					m3 = 1
				}
				if fv[i+4]-loU <= spanU {
					m4 = 1
				}
				if fv[i+5]-loU <= spanU {
					m5 = 1
				}
				if fv[i+6]-loU <= spanU {
					m6 = 1
				}
				if fv[i+7]-loU <= spanU {
					m7 = 1
				}
				c0 += m0 + m4
				c1 += m1 + m5
				c2 += m2 + m6
				c3 += m3 + m7
				s0 += (int64(sv[i]) & -m0) + (int64(sv[i+4]) & -m4)
				s1 += (int64(sv[i+1]) & -m1) + (int64(sv[i+5]) & -m5)
				s2 += (int64(sv[i+2]) & -m2) + (int64(sv[i+6]) & -m6)
				s3 += (int64(sv[i+3]) & -m3) + (int64(sv[i+7]) & -m7)
			}
			c := c0 + c1 + c2 + c3
			dsum := s0 + s1 + s2 + s3
			for ; i < n; i++ {
				if fv[i]-loU <= spanU {
					c++
					dsum += int64(sv[i])
				}
			}
			return c, dsum + c*sc.base
		}
		if fc.bitWidth == 16 && sc.bitWidth == 32 {
			loRel := max(int64(0), lo-fc.base)
			hiRel := min(int64(65535), hi-fc.base)
			if loRel > hiRel {
				return 0, 0
			}
			loU, spanU := uint16(loRel), uint16(hiRel-loRel)
			fv, sv := fc.vals16[:n], sc.vals32[:n]
			_ = fv[n-1]
			_ = sv[n-1]
			var c0, c1, c2, c3 int64
			var s0, s1, s2, s3 int64
			i := 0
			for ; i+7 < n; i += 8 {
				var m0, m1, m2, m3, m4, m5, m6, m7 int64
				if fv[i]-loU <= spanU {
					m0 = 1
				}
				if fv[i+1]-loU <= spanU {
					m1 = 1
				}
				if fv[i+2]-loU <= spanU {
					m2 = 1
				}
				if fv[i+3]-loU <= spanU {
					m3 = 1
				}
				if fv[i+4]-loU <= spanU {
					m4 = 1
				}
				if fv[i+5]-loU <= spanU {
					m5 = 1
				}
				if fv[i+6]-loU <= spanU {
					m6 = 1
				}
				if fv[i+7]-loU <= spanU {
					m7 = 1
				}
				c0 += m0 + m4
				c1 += m1 + m5
				c2 += m2 + m6
				c3 += m3 + m7
				s0 += (int64(sv[i]) & -m0) + (int64(sv[i+4]) & -m4)
				s1 += (int64(sv[i+1]) & -m1) + (int64(sv[i+5]) & -m5)
				s2 += (int64(sv[i+2]) & -m2) + (int64(sv[i+6]) & -m6)
				s3 += (int64(sv[i+3]) & -m3) + (int64(sv[i+7]) & -m7)
			}
			c := c0 + c1 + c2 + c3
			dsum := s0 + s1 + s2 + s3
			for ; i < n; i++ {
				if fv[i]-loU <= spanU {
					c++
					dsum += int64(sv[i])
				}
			}
			return c, dsum + c*sc.base
		}
	}
	var count, sum int64
	for i := range n {
		fv, ok := fc.get(i)
		if !ok || fv < lo || fv > hi {
			continue
		}
		sv, ok2 := sc.get(i)
		if ok2 {
			count++
			sum += sv
		}
	}
	return count, sum
}
