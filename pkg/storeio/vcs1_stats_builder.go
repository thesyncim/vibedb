package storeio

import (
	"encoding/binary"
	"fmt"
	"slices"
)

// VCS1ColSpec holds caller-owned input data for building one VST1 column.
// Reuse across builds via Reset to avoid allocations.
type VCS1ColSpec struct {
	ColID     uint32
	Kind      VCS1Kind
	NullCount uint64
	WidthSum  uint64
	Values    []uint64 // order-preserving keys for non-null values (sorted in place during encode)
	MCVKeys   []uint64 // parallel to Values for string columns (FNV-1a hashes); nil reuses Values
	UseHLL    bool
	HLL       VCS1HLL
}

// Reset clears the column builder while retaining backing capacity.
func (s *VCS1ColSpec) Reset(colID uint32, kind VCS1Kind) {
	s.ColID = colID
	s.Kind = kind
	s.NullCount = 0
	s.WidthSum = 0
	s.Values = s.Values[:0]
	s.MCVKeys = s.MCVKeys[:0]
	s.UseHLL = false
	s.HLL.Reset()
}

// AddInt64 records one int64 observation.
func (s *VCS1ColSpec) AddInt64(v int64) {
	k := VCS1OrderKeyInt64(v)
	s.Values = append(s.Values, k)
	s.WidthSum += 8
	s.HLL.AddUint64(k)
}

// AddFloat64 records one float64 observation.
func (s *VCS1ColSpec) AddFloat64(v float64) {
	k := VCS1OrderKeyFloat64(v)
	s.Values = append(s.Values, k)
	s.WidthSum += 8
	s.HLL.AddUint64(k)
}

// AddBool records one bool observation.
func (s *VCS1ColSpec) AddBool(v bool) {
	k := VCS1OrderKeyBool(v)
	s.Values = append(s.Values, k)
	s.WidthSum += 1
	s.HLL.AddUint64(k)
}

// AddString records one string observation.
func (s *VCS1ColSpec) AddString(v string) {
	ok := VCS1OrderKeyString(v)
	hk := VCS1HashString(v)
	s.Values = append(s.Values, ok)
	s.MCVKeys = append(s.MCVKeys, hk)
	s.WidthSum += uint64(len(v))
	s.HLL.AddHash(vcs1Mix64(hk))
}

// AddNull records a NULL observation.
func (s *VCS1ColSpec) AddNull() {
	s.NullCount++
}

// VCS1Builder encodes a complete VST1 block into caller-owned dst.
type VCS1Builder struct {
	Generation uint64
	RowCount   uint64
	Cols       []VCS1ColSpec
	Corrs      []VCS1CorrEntry
	orderTmp   []uint64
	mcvKeysTmp []uint64
	mcvTmp     []VCS1MCV
	dirTmp     []byte
	bodyTmp    []byte
}

// Reset clears the builder while retaining backing storage.
func (b *VCS1Builder) Reset(generation, rowCount uint64) {
	b.Generation = generation
	b.RowCount = rowCount
	clear(b.Cols)
	b.Cols = b.Cols[:0]
	b.Corrs = b.Corrs[:0]
}

// AppendInto encodes all columns and correlations into a CRC32C-verified VST1
// block appended to dst.
func (b *VCS1Builder) AppendInto(dst []byte) ([]byte, error) {
	if len(b.Cols) > vcs1MaxCols || len(b.Corrs) > vcs1MaxCorrs {
		return dst, ErrVCS1Corrupt
	}
	// Sort in place so the directory has strictly increasing column IDs.
	slices.SortFunc(b.Cols, func(a, c VCS1ColSpec) int {
		if a.ColID < c.ColID {
			return -1
		}
		if a.ColID > c.ColID {
			return 1
		}
		return 0
	})
	for i := 1; i < len(b.Cols); i++ {
		if b.Cols[i].ColID == b.Cols[i-1].ColID {
			return dst, ErrVCS1Corrupt
		}
	}
	for i := range b.Corrs {
		if b.Corrs[i].ColA == b.Corrs[i].ColB {
			return dst, ErrVCS1Corrupt
		}
		if b.Corrs[i].ColA > b.Corrs[i].ColB {
			b.Corrs[i].ColA, b.Corrs[i].ColB = b.Corrs[i].ColB, b.Corrs[i].ColA
			b.Corrs[i].FDABMilli, b.Corrs[i].FDBAMilli = b.Corrs[i].FDBAMilli, b.Corrs[i].FDABMilli
		}
		if b.Corrs[i].CorrMilli < -1000 || b.Corrs[i].CorrMilli > 1000 ||
			b.Corrs[i].FDABMilli > 1000 || b.Corrs[i].FDBAMilli > 1000 {
			return dst, ErrVCS1Corrupt
		}
	}
	slices.SortFunc(b.Corrs, func(a, c VCS1CorrEntry) int {
		if a.ColA != c.ColA {
			if a.ColA < c.ColA {
				return -1
			}
			return 1
		}
		if a.ColB < c.ColB {
			return -1
		}
		if a.ColB > c.ColB {
			return 1
		}
		return 0
	})
	for i := 1; i < len(b.Corrs); i++ {
		if b.Corrs[i].ColA == b.Corrs[i-1].ColA && b.Corrs[i].ColB == b.Corrs[i-1].ColB {
			return dst, ErrVCS1Corrupt
		}
	}

	b.dirTmp = b.dirTmp[:0]
	b.bodyTmp = b.bodyTmp[:0]

	for i := range b.Cols {
		col := &b.Cols[i]
		nonNull := uint64(len(col.Values))
		if nonNull > b.RowCount || col.NullCount != b.RowCount-nonNull || !validVCS1Kind(col.Kind) {
			return dst, ErrVCS1Corrupt
		}
		colOff := uint32(len(b.bodyTmp))

		var flags uint8
		var minVal, maxVal uint64
		var avgWidth uint32
		var ndv uint64
		var bucketCount uint8

		b.orderTmp = append(b.orderTmp[:0], col.Values...)
		slices.Sort(b.orderTmp)

		if nonNull > 0 {
			flags |= VCS1FlagHasMinMax
			minVal = b.orderTmp[0]
			maxVal = b.orderTmp[len(b.orderTmp)-1]
			avgWidth = uint32(col.WidthSum / nonNull)
		}

		// Compute exact NDV on sorted orderTmp.
		var exactNDV uint64
		if len(b.orderTmp) > 0 {
			exactNDV = 1
			for j := 1; j < len(b.orderTmp); j++ {
				if b.orderTmp[j] != b.orderTmp[j-1] {
					exactNDV++
				}
			}
		}
		if exactNDV <= VCS1ExactNDVCap && !col.UseHLL {
			flags |= VCS1FlagExactNDV
			ndv = exactNDV
		} else {
			flags |= VCS1FlagHasHLL
			ndv = col.HLL.Estimate()
			if ndv == 0 && exactNDV > 0 {
				ndv = exactNDV
			}
			if ndv > nonNull {
				ndv = nonNull
			}
		}

		b.collectMCVs(col, exactNDV)

		// Build up to 64 equi-depth histogram buckets over sorted orderTmp.
		var hist [VCS1MaxBuckets]VCS1Bucket
		if nonNull > 0 {
			nb := VCS1MaxBuckets
			if int(nonNull) < nb {
				nb = int(nonNull)
			}
			bucketCount = uint8(nb)
			flags |= VCS1FlagHasHist
			base := int(nonNull) / nb
			rem := int(nonNull) % nb
			pos := 0
			for bi := 0; bi < nb; bi++ {
				sz := base
				if bi < rem {
					sz++
				}
				end := pos + sz
				upper := b.orderTmp[end-1]
				dist := uint32(1)
				for j := pos + 1; j < end; j++ {
					if b.orderTmp[j] != b.orderTmp[j-1] {
						dist++
					}
				}
				hist[bi] = VCS1Bucket{
					Upper:    upper,
					Count:    uint32(sz),
					Distinct: dist,
				}
				pos = end
			}
		}

		var chdr [vcs1ColHdrLen]byte
		binary.LittleEndian.PutUint64(chdr[0:8], nonNull)
		binary.LittleEndian.PutUint64(chdr[8:16], col.NullCount)
		binary.LittleEndian.PutUint64(chdr[16:24], ndv)
		binary.LittleEndian.PutUint64(chdr[24:32], minVal)
		binary.LittleEndian.PutUint64(chdr[32:40], maxVal)
		binary.LittleEndian.PutUint32(chdr[40:44], avgWidth)
		binary.LittleEndian.PutUint16(chdr[44:46], uint16(len(b.mcvTmp)))
		b.bodyTmp = append(b.bodyTmp, chdr[:]...)
		if flags&VCS1FlagHasHLL != 0 {
			b.bodyTmp = append(b.bodyTmp, col.HLL.Regs[:]...)
		}
		var bbuf [16]byte
		for bi := 0; bi < int(bucketCount); bi++ {
			binary.LittleEndian.PutUint64(bbuf[0:8], hist[bi].Upper)
			binary.LittleEndian.PutUint32(bbuf[8:12], hist[bi].Count)
			binary.LittleEndian.PutUint32(bbuf[12:16], hist[bi].Distinct)
			b.bodyTmp = append(b.bodyTmp, bbuf[:]...)
		}
		for _, m := range b.mcvTmp {
			binary.LittleEndian.PutUint64(bbuf[0:8], m.Key)
			binary.LittleEndian.PutUint64(bbuf[8:16], m.Count)
			b.bodyTmp = append(b.bodyTmp, bbuf[:]...)
		}
		colLen := uint32(len(b.bodyTmp)) - colOff

		var dent [vcs1DirLen]byte
		binary.LittleEndian.PutUint32(dent[0:4], col.ColID)
		binary.LittleEndian.PutUint32(dent[4:8], colOff)
		binary.LittleEndian.PutUint32(dent[8:12], colLen)
		dent[12] = byte(col.Kind)
		dent[13] = flags
		dent[14] = bucketCount
		b.dirTmp = append(b.dirTmp, dent[:]...)
	}

	payloadLen := uint64(len(b.bodyTmp))
	total := uint64(vcs1HdrLen) + uint64(len(b.dirTmp)) + payloadLen + uint64(len(b.Corrs)*vcs1CorrLen) + uint64(vcs1CRCLen)
	if total > uint64(vcs1MaxFileLen) {
		return dst, fmt.Errorf("storeio: VST1 stats size %d exceeds limit %d", total, uint64(vcs1MaxFileLen))
	}

	start := len(dst)
	var hdr [vcs1HdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vcs1Magic0, vcs1Magic1, vcs1Magic2, vcs1Magic3
	hdr[4] = vcs1Ver
	binary.LittleEndian.PutUint16(hdr[6:8], uint16(len(b.Cols)))
	binary.LittleEndian.PutUint64(hdr[8:16], b.RowCount)
	binary.LittleEndian.PutUint16(hdr[16:18], uint16(len(b.Corrs)))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(payloadLen))
	binary.LittleEndian.PutUint64(hdr[24:32], b.Generation)
	dst = append(dst, hdr[:]...)
	dst = append(dst, b.dirTmp...)
	dst = append(dst, b.bodyTmp...)

	var cbuf [vcs1CorrLen]byte
	for _, ce := range b.Corrs {
		binary.LittleEndian.PutUint32(cbuf[0:4], ce.ColA)
		binary.LittleEndian.PutUint32(cbuf[4:8], ce.ColB)
		binary.LittleEndian.PutUint16(cbuf[8:10], uint16(ce.CorrMilli))
		binary.LittleEndian.PutUint16(cbuf[10:12], ce.FDABMilli)
		binary.LittleEndian.PutUint16(cbuf[12:14], ce.FDBAMilli)
		binary.LittleEndian.PutUint16(cbuf[14:16], ce.Flags)
		binary.LittleEndian.PutUint64(cbuf[16:24], ce.JointNDV)
		dst = append(dst, cbuf[:]...)
	}

	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

func (b *VCS1Builder) collectMCVs(col *VCS1ColSpec, exactNDV uint64) {
	// Compute top-K MCVs from MCVKeys (if provided for strings) or orderTmp.
	b.mcvTmp = b.mcvTmp[:0]
	mcvSrc := b.orderTmp
	if len(col.MCVKeys) == len(col.Values) && len(col.MCVKeys) > 0 {
		b.mcvKeysTmp = append(b.mcvKeysTmp[:0], col.MCVKeys...)
		slices.Sort(b.mcvKeysTmp)
		mcvSrc = b.mcvKeysTmp
	}
	if len(mcvSrc) > 0 {
		// Keep up to VCS1MaxMCV highest-frequency keys with count >= 2
		// (or all keys when exact NDV <= VCS1MaxMCV).
		minCount := uint64(2)
		if exactNDV <= VCS1MaxMCV {
			minCount = 1
		}
		runKey := mcvSrc[0]
		runCnt := uint64(1)
		pushMCV := func(k, cnt uint64) {
			if cnt < minCount {
				return
			}
			if len(b.mcvTmp) < VCS1MaxMCV {
				b.mcvTmp = append(b.mcvTmp, VCS1MCV{Key: k, Count: cnt})
				return
			}
			minIdx := 0
			for j := 1; j < len(b.mcvTmp); j++ {
				if b.mcvTmp[j].Count < b.mcvTmp[minIdx].Count {
					minIdx = j
				}
			}
			if cnt > b.mcvTmp[minIdx].Count {
				b.mcvTmp[minIdx] = VCS1MCV{Key: k, Count: cnt}
			}
		}
		for j := 1; j < len(mcvSrc); j++ {
			if mcvSrc[j] == runKey {
				runCnt++
			} else {
				pushMCV(runKey, runCnt)
				runKey = mcvSrc[j]
				runCnt = 1
			}
		}
		pushMCV(runKey, runCnt)
		slices.SortFunc(b.mcvTmp, func(a, c VCS1MCV) int {
			if a.Count != c.Count {
				if a.Count > c.Count {
					return -1
				}
				return 1
			}
			if a.Key < c.Key {
				return -1
			}
			if a.Key > c.Key {
				return 1
			}
			return 0
		})
	}
}
