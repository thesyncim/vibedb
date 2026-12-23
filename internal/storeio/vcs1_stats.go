package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
)

// VCS1 is a compact, pointer-free (noscan), Castagnoli CRC32C-verified
// table and column statistics format designed to embed directly inside VSB1.
//
// Layout (little-endian):
//
//	Header (32 B):
//	  magic("VCS1", 4B) | ver(u8=1) | flags(u8=0) | colCount(u16) |
//	  rowCount(u64) |
//	  corrCount(u16) | reserved(u16=0) | payloadLen(u32) |
//	  generation(u64)
//	Column directory (colCount * 16 B, strictly increasing colID):
//	  colID(u32) | offset(u32) | length(u32) |
//	  kind(u8) | flags(u8) | bucketCount(u8) | reserved(u8=0)
//	Column payloads (contiguous, exact payloadLen - corrCount*24):
//	  Fixed header (48 B):
//	    nonNullCount(u64) | nullCount(u64) | ndv(u64) |
//	    minVal(u64) | maxVal(u64) |
//	    avgWidth(u32) | mcvCount(u16) | reserved(u16=0)
//	  Optional HLL sketch (1024 B when VCS1FlagHasHLL is set)
//	  Optional equi-depth histogram (bucketCount * 16 B: upper u64, count u32, distinct u32)
//	  Optional MCV table (mcvCount * 16 B: key u64, count u64)
//	Correlation table (corrCount * 24 B, strictly increasing (colA, colB), colA < colB):
//	  colA(u32) | colB(u32) | corrMilli(i16) | fdABMilli(u16) | fdBAMilli(u16) | flags(u16) |
//	  jointNDV(u64)
//	Trailer (4 B):
//	  Castagnoli CRC32C over header + directory + payloads + correlations.
const (
	vcs1Magic0     = 'V'
	vcs1Magic1     = 'C'
	vcs1Magic2     = 'S'
	vcs1Magic3     = '1'
	vcs1Ver        = 1
	vcs1HdrLen     = 32
	vcs1DirLen     = 16
	vcs1ColHdrLen  = 48
	vcs1BucketLen  = 16
	vcs1MCVLen     = 16
	vcs1CorrLen    = 24
	vcs1CRCLen     = 4
	vcs1MaxCols    = 1024
	vcs1MaxCorrs   = 4096
	vcs1MaxFileLen = vsbMaxFileBytes

	// VCS1HLLPrecision is the HyperLogLog register index bit width (10 -> 1024 regs, ~3.25% SE).
	VCS1HLLPrecision = 10
	// VCS1HLLRegs is the number of 1-byte HyperLogLog registers.
	VCS1HLLRegs = 1 << VCS1HLLPrecision
	// VCS1ExactNDVCap is the maximum cardinality tracked exactly before switching to HLL.
	VCS1ExactNDVCap = 64
	// VCS1MaxBuckets is the maximum number of equi-depth histogram buckets per column.
	VCS1MaxBuckets = 64
	// VCS1MaxMCV is the maximum number of most-common-value entries stored per column.
	VCS1MaxMCV = 8

	// Column flags.
	VCS1FlagHasMinMax uint8 = 1 << 0
	VCS1FlagHasHLL    uint8 = 1 << 1
	VCS1FlagHasHist   uint8 = 1 << 2
	VCS1FlagExactNDV  uint8 = 1 << 3

	// Correlation flags.
	VCS1CorrFlagVCD1 uint16 = 1 << 0
	VCS1CorrFlagVFD1 uint16 = 1 << 1
)

// VCS1Kind identifies the logical ordering domain of a column's statistics.
type VCS1Kind uint8

const (
	VCS1KindInt64   VCS1Kind = 1
	VCS1KindFloat64 VCS1Kind = 2
	VCS1KindString  VCS1Kind = 3
	VCS1KindBool    VCS1Kind = 4
)

func validVCS1Kind(k VCS1Kind) bool {
	return k >= VCS1KindInt64 && k <= VCS1KindBool
}

// ErrVCS1Corrupt is returned when a VCS1 stats block fails framing, CRC32C,
// bounds, ordering, consistency, or trailing-byte checks.
var ErrVCS1Corrupt = errors.New("storeio: corrupt VCS1 stats block")

// VCS1Bucket is a single equi-depth histogram bucket.
type VCS1Bucket struct {
	Upper    uint64
	Count    uint32
	Distinct uint32
}

// VCS1MCV is a single most-common-value entry (key is the exact value key or
// FNV-1a 64-bit hash for strings).
type VCS1MCV struct {
	Key   uint64
	Count uint64
}

// VCS1CorrEntry summarizes pairwise correlation and functional dependency
// strength between two columns (always stored with ColA < ColB).
type VCS1CorrEntry struct {
	ColA      uint32
	ColB      uint32
	CorrMilli int16  // [-1000, +1000]
	FDABMilli uint16 // [0, 1000] strength of ColA -> ColB
	FDBAMilli uint16 // [0, 1000] strength of ColB -> ColA
	Flags     uint16
	JointNDV  uint64
}

// VCS1StatsView is a zero-copy, pointer-free validated view over VCS1 bytes.
type VCS1StatsView struct {
	Raw        []byte
	Generation uint64
	RowCount   uint64
	ColCount   int
	CorrCount  int
	corrOff    int
	payloadOff int
	Verified   bool
}

// VCS1ColumnView is a zero-copy validated view over a single VCS1 column.
type VCS1ColumnView struct {
	ColID        uint32
	Kind         VCS1Kind
	Flags        uint8
	RowCount     uint64
	NonNullCount uint64
	NullCount    uint64
	NDV          uint64
	MinVal       uint64
	MaxVal       uint64
	AvgWidth     uint32
	BucketCount  uint8
	MCVCount     uint16
	HLL          []byte
	HistRaw      []byte
	MCVRaw       []byte
}

// VCS1OrderKeyInt64 maps a signed int64 into an order-preserving uint64.
func VCS1OrderKeyInt64(v int64) uint64 {
	return uint64(v) ^ (1 << 63)
}

// VCS1OrderKeyFloat64 maps an IEEE-754 float64 into an order-preserving uint64
// (normalizing -0 to +0).
func VCS1OrderKeyFloat64(v float64) uint64 {
	if v == 0 {
		v = 0
	}
	b := math.Float64bits(v)
	if b&(1<<63) != 0 {
		return ^b
	}
	return b ^ (1 << 63)
}

// VCS1OrderKeyBool maps a bool into an order-preserving uint64.
func VCS1OrderKeyBool(v bool) uint64 {
	if v {
		return 1
	}
	return 0
}

// VCS1OrderKeyString maps the first 8 bytes of s into an order-preserving
// big-endian uint64 prefix (zero-padded on the right).
func VCS1OrderKeyString(s string) uint64 {
	var b [8]byte
	copy(b[:], s)
	return binary.BigEndian.Uint64(b[:])
}

// VCS1PrefixBounds returns the inclusive order-preserving [lo, hi] prefix
// bounds covering all strings starting with pfx. hasHi is false if the prefix
// overflows uint64 (all bytes 0xFF within the first 8 bytes).
func VCS1PrefixBounds(pfx string) (lo, hi uint64, hasHi bool) {
	if len(pfx) == 0 {
		return 0, math.MaxUint64, true
	}
	n := len(pfx)
	if n > 8 {
		n = 8
	}
	var buf [8]byte
	copy(buf[:], pfx[:n])
	lo = binary.BigEndian.Uint64(buf[:])
	if n == 8 {
		return lo, lo, true
	}
	// Increment the prefix at byte n-1 to get the exclusive upper prefix,
	// or fill remaining bytes with 0xFF for an inclusive upper bound.
	for i := n; i < 8; i++ {
		buf[i] = 0xFF
	}
	return lo, binary.BigEndian.Uint64(buf[:]), true
}

// VCS1HashString computes a deterministic FNV-1a 64-bit hash without allocating.
func VCS1HashString(s string) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime64
	}
	return h
}

func vcs1Mix64(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// VCS1HLL is a fixed-size, pointer-free HyperLogLog estimator (p=10, 1024 B).
type VCS1HLL struct {
	Regs [VCS1HLLRegs]uint8
}

// Reset zeroes all HLL registers.
func (h *VCS1HLL) Reset() {
	clear(h.Regs[:])
}

// AddHash inserts a pre-hashed 64-bit value into the HLL sketch.
func (h *VCS1HLL) AddHash(hash uint64) {
	idx := hash >> (64 - VCS1HLLPrecision)
	w := (hash << VCS1HLLPrecision) | (1 << (VCS1HLLPrecision - 1))
	rho := uint8(bits.LeadingZeros64(w) + 1)
	if rho > h.Regs[idx] {
		h.Regs[idx] = rho
	}
}

// AddUint64 hashes and inserts v into the HLL sketch.
func (h *VCS1HLL) AddUint64(v uint64) {
	h.AddHash(vcs1Mix64(v))
}

// Merge folds another HLL sketch into h via bytewise maximum.
func (h *VCS1HLL) Merge(other *VCS1HLL) {
	for i := range h.Regs {
		if other.Regs[i] > h.Regs[i] {
			h.Regs[i] = other.Regs[i]
		}
	}
}

// Estimate returns the approximate distinct count from the HLL registers.
func (h *VCS1HLL) Estimate() uint64 {
	return vcs1EstimateHLLRegs(h.Regs[:])
}

func vcs1EstimateHLLRegs(regs []byte) uint64 {
	if len(regs) != VCS1HLLRegs {
		return 0
	}
	const (
		m     = float64(VCS1HLLRegs)
		alpha = 0.7213 / (1.0 + 1.079/m)
	)
	var sum float64
	zeros := 0
	for _, r := range regs {
		if r == 0 {
			zeros++
			sum += 1.0
		} else if r < 64 {
			sum += math.Ldexp(1.0, -int(r))
		}
	}
	est := alpha * m * m / sum
	if est <= 2.5*m && zeros > 0 {
		// Linear counting for small cardinalities.
		est = m * math.Log(m/float64(zeros))
	}
	if est < 0 {
		return 0
	}
	return uint64(math.Round(est))
}

// OpenVCS1Into validates raw fail-closed (magic, version, reserved bytes,
// Castagnoli CRC32C, exact section offsets, ordering invariants, no trailing
// bytes) and populates a zero-copy view in dst.
func OpenVCS1Into(raw []byte, dst *VCS1StatsView) error {
	if dst == nil || len(raw) < vcs1HdrLen+vcs1CRCLen || int64(len(raw)) > int64(vcs1MaxFileLen) {
		return ErrVCS1Corrupt
	}
	if raw[0] != vcs1Magic0 || raw[1] != vcs1Magic1 || raw[2] != vcs1Magic2 || raw[3] != vcs1Magic3 {
		return ErrVCS1Corrupt
	}
	if raw[4] != vcs1Ver || raw[5] != 0 {
		return ErrVCS1Corrupt
	}
	colCount := int(binary.LittleEndian.Uint16(raw[6:8]))
	rowCount := binary.LittleEndian.Uint64(raw[8:16])
	corrCount := int(binary.LittleEndian.Uint16(raw[16:18]))
	reserved := binary.LittleEndian.Uint16(raw[18:20])
	payloadLen := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	generation := binary.LittleEndian.Uint64(raw[24:32])
	if reserved != 0 || colCount > vcs1MaxCols || corrCount > vcs1MaxCorrs {
		return ErrVCS1Corrupt
	}

	dirBytes := uint64(colCount) * uint64(vcs1DirLen)
	corrBytes := uint64(corrCount) * uint64(vcs1CorrLen)
	expectedTotal := uint64(vcs1HdrLen) + dirBytes + payloadLen + corrBytes + uint64(vcs1CRCLen)
	if expectedTotal != uint64(len(raw)) {
		return ErrVCS1Corrupt
	}
	wantCRC := binary.LittleEndian.Uint32(raw[len(raw)-vcs1CRCLen:])
	if PageChecksum(raw[:len(raw)-vcs1CRCLen]) != wantCRC {
		return ErrVCS1Corrupt
	}

	payloadOff := vcs1HdrLen + int(dirBytes)
	corrOff := payloadOff + int(payloadLen)

	var prevColID uint32
	var cursor uint64
	for i := 0; i < colCount; i++ {
		d := raw[vcs1HdrLen+i*vcs1DirLen:]
		colID := binary.LittleEndian.Uint32(d[0:4])
		off := uint64(binary.LittleEndian.Uint32(d[4:8]))
		length := uint64(binary.LittleEndian.Uint32(d[8:12]))
		kind := VCS1Kind(d[12])
		flags := d[13]
		buckets := d[14]
		pad := d[15]
		if pad != 0 || !validVCS1Kind(kind) || buckets > VCS1MaxBuckets {
			return ErrVCS1Corrupt
		}
		if flags&^(VCS1FlagHasMinMax|VCS1FlagHasHLL|VCS1FlagHasHist|VCS1FlagExactNDV) != 0 {
			return ErrVCS1Corrupt
		}
		if i > 0 && colID <= prevColID {
			return ErrVCS1Corrupt
		}
		prevColID = colID
		if off != cursor || length < uint64(vcs1ColHdrLen) || off+length > payloadLen {
			return ErrVCS1Corrupt
		}
		if !validateVCS1ColumnPayload(raw[payloadOff+int(off):payloadOff+int(off+length)], rowCount, flags, buckets) {
			return ErrVCS1Corrupt
		}
		cursor += length
	}
	if cursor != payloadLen {
		return ErrVCS1Corrupt
	}

	var prevA, prevB uint32
	for i := 0; i < corrCount; i++ {
		c := raw[corrOff+i*vcs1CorrLen:]
		colA := binary.LittleEndian.Uint32(c[0:4])
		colB := binary.LittleEndian.Uint32(c[4:8])
		corrMilli := int16(binary.LittleEndian.Uint16(c[8:10]))
		fdAB := binary.LittleEndian.Uint16(c[10:12])
		fdBA := binary.LittleEndian.Uint16(c[12:14])
		cflags := binary.LittleEndian.Uint16(c[14:16])
		if colA >= colB || corrMilli < -1000 || corrMilli > 1000 || fdAB > 1000 || fdBA > 1000 {
			return ErrVCS1Corrupt
		}
		if cflags&^(VCS1CorrFlagVCD1|VCS1CorrFlagVFD1) != 0 {
			return ErrVCS1Corrupt
		}
		if i > 0 && (colA < prevA || (colA == prevA && colB <= prevB)) {
			return ErrVCS1Corrupt
		}
		prevA, prevB = colA, colB
	}

	*dst = VCS1StatsView{
		Raw:        raw,
		Generation: generation,
		RowCount:   rowCount,
		ColCount:   colCount,
		CorrCount:  corrCount,
		payloadOff: payloadOff,
		corrOff:    corrOff,
		Verified:   true,
	}
	return nil
}

func validateVCS1ColumnPayload(p []byte, rowCount uint64, flags uint8, buckets uint8) bool {
	if len(p) < vcs1ColHdrLen {
		return false
	}
	nonNull := binary.LittleEndian.Uint64(p[0:8])
	nullCount := binary.LittleEndian.Uint64(p[8:16])
	if nonNull > rowCount || nullCount > rowCount-nonNull || nonNull+nullCount != rowCount {
		return false
	}
	minVal := binary.LittleEndian.Uint64(p[24:32])
	maxVal := binary.LittleEndian.Uint64(p[32:40])
	if flags&VCS1FlagHasMinMax != 0 && nonNull > 0 && minVal > maxVal {
		return false
	}
	mcvCount := int(binary.LittleEndian.Uint16(p[44:46]))
	pad := binary.LittleEndian.Uint16(p[46:48])
	if pad != 0 || mcvCount > VCS1MaxMCV {
		return false
	}
	need := uint64(vcs1ColHdrLen)
	if flags&VCS1FlagHasHLL != 0 {
		need += uint64(VCS1HLLRegs)
	}
	hasHist := flags&VCS1FlagHasHist != 0
	if hasHist != (buckets > 0) {
		return false
	}
	need += uint64(buckets) * uint64(vcs1BucketLen)
	need += uint64(mcvCount) * uint64(vcs1MCVLen)
	if need != uint64(len(p)) {
		return false
	}

	pos := vcs1ColHdrLen
	if flags&VCS1FlagHasHLL != 0 {
		pos += VCS1HLLRegs
	}
	var prevUpper uint64
	var bucketSum uint64
	for i := 0; i < int(buckets); i++ {
		b := p[pos+i*vcs1BucketLen:]
		upper := binary.LittleEndian.Uint64(b[0:8])
		cnt := binary.LittleEndian.Uint32(b[8:12])
		dist := binary.LittleEndian.Uint32(b[12:16])
		if cnt == 0 || dist == 0 || dist > cnt {
			return false
		}
		if i > 0 && upper < prevUpper {
			return false
		}
		prevUpper = upper
		bucketSum += uint64(cnt)
	}
	if hasHist && bucketSum != nonNull {
		return false
	}
	pos += int(buckets) * vcs1BucketLen

	var mcvSum uint64
	for i := 0; i < mcvCount; i++ {
		m := p[pos+i*vcs1MCVLen:]
		cnt := binary.LittleEndian.Uint64(m[8:16])
		if cnt == 0 || cnt > nonNull-mcvSum {
			return false
		}
		mcvSum += cnt
	}
	return true
}

// LookupColumn binary-searches the validated VCS1 directory for colID with 0 allocs.
func (v *VCS1StatsView) LookupColumn(colID uint32) (VCS1ColumnView, bool) {
	if v == nil || !v.Verified || v.ColCount == 0 {
		return VCS1ColumnView{}, false
	}
	lo, hi := 0, v.ColCount
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		d := v.Raw[vcs1HdrLen+mid*vcs1DirLen:]
		id := binary.LittleEndian.Uint32(d[0:4])
		if id < colID {
			lo = mid + 1
		} else if id > colID {
			hi = mid
		} else {
			return v.columnAt(mid), true
		}
	}
	return VCS1ColumnView{}, false
}

// ColumnAt returns the i-th column view (0 <= i < ColCount).
func (v *VCS1StatsView) ColumnAt(i int) VCS1ColumnView {
	return v.columnAt(i)
}

func (v *VCS1StatsView) columnAt(i int) VCS1ColumnView {
	d := v.Raw[vcs1HdrLen+i*vcs1DirLen:]
	colID := binary.LittleEndian.Uint32(d[0:4])
	off := int(binary.LittleEndian.Uint32(d[4:8]))
	length := int(binary.LittleEndian.Uint32(d[8:12]))
	kind := VCS1Kind(d[12])
	flags := d[13]
	buckets := d[14]

	p := v.Raw[v.payloadOff+off : v.payloadOff+off+length]
	nonNull := binary.LittleEndian.Uint64(p[0:8])
	nullCount := binary.LittleEndian.Uint64(p[8:16])
	ndv := binary.LittleEndian.Uint64(p[16:24])
	minVal := binary.LittleEndian.Uint64(p[24:32])
	maxVal := binary.LittleEndian.Uint64(p[32:40])
	avgWidth := binary.LittleEndian.Uint32(p[40:44])
	mcvCount := binary.LittleEndian.Uint16(p[44:46])

	pos := vcs1ColHdrLen
	var hll []byte
	if flags&VCS1FlagHasHLL != 0 {
		hll = p[pos : pos+VCS1HLLRegs]
		pos += VCS1HLLRegs
	}
	histBytes := int(buckets) * vcs1BucketLen
	var histRaw []byte
	if histBytes > 0 {
		histRaw = p[pos : pos+histBytes]
		pos += histBytes
	}
	mcvBytes := int(mcvCount) * vcs1MCVLen
	var mcvRaw []byte
	if mcvBytes > 0 {
		mcvRaw = p[pos : pos+mcvBytes]
	}

	return VCS1ColumnView{
		ColID:        colID,
		Kind:         kind,
		Flags:        flags,
		RowCount:     v.RowCount,
		NonNullCount: nonNull,
		NullCount:    nullCount,
		NDV:          ndv,
		MinVal:       minVal,
		MaxVal:       maxVal,
		AvgWidth:     avgWidth,
		BucketCount:  buckets,
		MCVCount:     mcvCount,
		HLL:          hll,
		HistRaw:      histRaw,
		MCVRaw:       mcvRaw,
	}
}

// LookupCorr binary-searches the correlation table for the pair (colA, colB)
// regardless of argument order with 0 allocs.
func (v *VCS1StatsView) LookupCorr(colA, colB uint32) (VCS1CorrEntry, bool) {
	if v == nil || !v.Verified || v.CorrCount == 0 || colA == colB {
		return VCS1CorrEntry{}, false
	}
	swapped := false
	if colA > colB {
		colA, colB = colB, colA
		swapped = true
	}
	lo, hi := 0, v.CorrCount
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		c := v.Raw[v.corrOff+mid*vcs1CorrLen:]
		a := binary.LittleEndian.Uint32(c[0:4])
		b := binary.LittleEndian.Uint32(c[4:8])
		if a < colA || (a == colA && b < colB) {
			lo = mid + 1
		} else if a > colA || b > colB {
			hi = mid
		} else {
			entry := VCS1CorrEntry{
				ColA:      a,
				ColB:      b,
				CorrMilli: int16(binary.LittleEndian.Uint16(c[8:10])),
				FDABMilli: binary.LittleEndian.Uint16(c[10:12]),
				FDBAMilli: binary.LittleEndian.Uint16(c[12:14]),
				Flags:     binary.LittleEndian.Uint16(c[14:16]),
				JointNDV:  binary.LittleEndian.Uint64(c[16:24]),
			}
			if swapped {
				entry.ColA, entry.ColB = entry.ColB, entry.ColA
				entry.FDABMilli, entry.FDBAMilli = entry.FDBAMilli, entry.FDABMilli
			}
			return entry, true
		}
	}
	return VCS1CorrEntry{}, false
}

// CorrAt returns the i-th correlation entry (0 <= i < CorrCount).
func (v *VCS1StatsView) CorrAt(i int) VCS1CorrEntry {
	c := v.Raw[v.corrOff+i*vcs1CorrLen:]
	return VCS1CorrEntry{
		ColA:      binary.LittleEndian.Uint32(c[0:4]),
		ColB:      binary.LittleEndian.Uint32(c[4:8]),
		CorrMilli: int16(binary.LittleEndian.Uint16(c[8:10])),
		FDABMilli: binary.LittleEndian.Uint16(c[10:12]),
		FDBAMilli: binary.LittleEndian.Uint16(c[12:14]),
		Flags:     binary.LittleEndian.Uint16(c[14:16]),
		JointNDV:  binary.LittleEndian.Uint64(c[16:24]),
	}
}

// Bucket returns the i-th equi-depth histogram bucket.
func (c *VCS1ColumnView) Bucket(i int) VCS1Bucket {
	b := c.HistRaw[i*vcs1BucketLen:]
	return VCS1Bucket{
		Upper:    binary.LittleEndian.Uint64(b[0:8]),
		Count:    binary.LittleEndian.Uint32(b[8:12]),
		Distinct: binary.LittleEndian.Uint32(b[12:16]),
	}
}

// MCV returns the i-th most-common-value entry.
func (c *VCS1ColumnView) MCV(i int) VCS1MCV {
	m := c.MCVRaw[i*vcs1MCVLen:]
	return VCS1MCV{
		Key:   binary.LittleEndian.Uint64(m[0:8]),
		Count: binary.LittleEndian.Uint64(m[8:16]),
	}
}

// NullFraction returns the fraction of rows that are NULL in [0, 1].
func (c *VCS1ColumnView) NullFraction() float64 {
	if c.RowCount == 0 {
		return 0
	}
	return float64(c.NullCount) / float64(c.RowCount)
}

// FindMCV looks up key in the inline MCV table (<= 8 entries).
func (c *VCS1ColumnView) FindMCV(key uint64) (uint64, bool) {
	n := int(c.MCVCount)
	for i := 0; i < n; i++ {
		m := c.MCV(i)
		if m.Key == key {
			return m.Count, true
		}
	}
	return 0, false
}

// EstimateEqualFraction estimates P(col = val) over all rows (including NULLs).
// mcvKey is the value key (exact value for numeric/bool, FNV-1a hash for string);
// orderKey is the order-preserving key used for min/max & histogram lookup.
func (c *VCS1ColumnView) EstimateEqualFraction(mcvKey, orderKey uint64) float64 {
	if c.RowCount == 0 || c.NonNullCount == 0 {
		return 0
	}
	if c.Flags&VCS1FlagHasMinMax != 0 && (orderKey < c.MinVal || orderKey > c.MaxVal) {
		return 0
	}
	if cnt, ok := c.FindMCV(mcvKey); ok {
		return float64(cnt) / float64(c.RowCount)
	}
	nonNullFrac := float64(c.NonNullCount) / float64(c.RowCount)
	// Subtract MCV mass when estimating non-MCV values so skew doesn't
	// over-count rare values.
	var mcvSum uint64
	for i := 0; i < int(c.MCVCount); i++ {
		mcvSum += c.MCV(i).Count
	}
	remRows := c.NonNullCount - min(mcvSum, c.NonNullCount)
	if c.BucketCount > 0 {
		for i := 0; i < int(c.BucketCount); i++ {
			b := c.Bucket(i)
			if orderKey <= b.Upper {
				if b.Distinct == 0 {
					break
				}
				// If MCVs already account for most rows, damp accordingly.
				est := (float64(b.Count) / float64(b.Distinct)) / float64(c.RowCount)
				if remRows > 0 && c.NDV > uint64(c.MCVCount) {
					remNDV := c.NDV - uint64(c.MCVCount)
					remEst := float64(remRows) / float64(remNDV) / float64(c.RowCount)
					if remEst < est {
						return remEst
					}
				}
				return est
			}
		}
	}
	if c.NDV == 0 {
		return nonNullFrac
	}
	if remRows > 0 && c.NDV > uint64(c.MCVCount) {
		return float64(remRows) / float64(c.NDV-uint64(c.MCVCount)) / float64(c.RowCount)
	}
	return nonNullFrac / float64(c.NDV)
}

// EstimateRangeFraction estimates P(lo <= col <= hi) over all rows using
// linear interpolation across the equi-depth histogram (or min/max fallback).
func (c *VCS1ColumnView) EstimateRangeFraction(lo, hi uint64, loIncl, hiIncl bool) float64 {
	if c.RowCount == 0 || c.NonNullCount == 0 || lo > hi {
		return 0
	}
	if lo == hi && (!loIncl || !hiIncl) {
		return 0
	}
	if c.Flags&VCS1FlagHasMinMax != 0 {
		if hi < c.MinVal || lo > c.MaxVal {
			return 0
		}
		if lo < c.MinVal {
			lo = c.MinVal
			loIncl = true
		}
		if hi > c.MaxVal {
			hi = c.MaxVal
			hiIncl = true
		}
		if c.MinVal == c.MaxVal {
			return float64(c.NonNullCount) / float64(c.RowCount)
		}
	}
	if c.BucketCount == 0 {
		if c.Flags&VCS1FlagHasMinMax == 0 {
			return 0.3 * float64(c.NonNullCount) / float64(c.RowCount)
		}
		span := float64(c.MaxVal - c.MinVal)
		if span <= 0 {
			return float64(c.NonNullCount) / float64(c.RowCount)
		}
		frac := float64(hi-lo) / span
		if frac > 1 {
			frac = 1
		}
		return frac * float64(c.NonNullCount) / float64(c.RowCount)
	}

	var matched float64
	prevUpper := c.MinVal
	for i := 0; i < int(c.BucketCount); i++ {
		b := c.Bucket(i)
		bLo := prevUpper
		if i > 0 && prevUpper < math.MaxUint64 {
			bLo = prevUpper + 1
		}
		bHi := b.Upper
		prevUpper = b.Upper
		if bHi < bLo {
			bHi = bLo
		}
		if hi < bLo || (hi == bLo && !hiIncl) {
			break
		}
		if lo > bHi || (lo == bHi && !loIncl) {
			continue
		}
		if lo <= bLo && hi >= bHi {
			matched += float64(b.Count)
			continue
		}
		span := float64(bHi-bLo) + 1
		oLo := max(lo, bLo)
		oHi := min(hi, bHi)
		if oHi < oLo {
			continue
		}
		overlap := float64(oHi - oLo)
		if loIncl && hiIncl {
			overlap += 1
		} else if loIncl || hiIncl {
			overlap += 0.5
		}
		if overlap > span {
			overlap = span
		}
		if overlap > 0 {
			matched += float64(b.Count) * (overlap / span)
		}
	}
	frac := matched / float64(c.RowCount)
	maxFrac := float64(c.NonNullCount) / float64(c.RowCount)
	if frac > maxFrac {
		return maxFrac
	}
	if frac < 0 {
		return 0
	}
	return frac
}

// EstimatePrefixFraction estimates P(col LIKE pfx+'%') for string columns.
func (c *VCS1ColumnView) EstimatePrefixFraction(pfx string) float64 {
	if c.RowCount == 0 || c.NonNullCount == 0 {
		return 0
	}
	if len(pfx) == 0 {
		return float64(c.NonNullCount) / float64(c.RowCount)
	}
	lo, hi, _ := VCS1PrefixBounds(pfx)
	return c.EstimateRangeFraction(lo, hi, true, true)
}

// VCS1ColSpec holds caller-owned input data for building one VCS1 column.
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

// VCS1Builder encodes a complete VCS1 block into caller-owned dst.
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
	b.Cols = b.Cols[:0]
	b.Corrs = b.Corrs[:0]
}

// AppendInto encodes all columns and correlations into a CRC32C-verified VCS1
// block appended to dst.
func (b *VCS1Builder) AppendInto(dst []byte) ([]byte, error) {
	if len(b.Cols) > vcs1MaxCols || len(b.Corrs) > vcs1MaxCorrs {
		return dst, ErrVCS1Corrupt
	}
	// Validate/sort column IDs strictly ascending by copying indices? Callers
	// pass unique column IDs; sort in place for determinism.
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
		return dst, fmt.Errorf("storeio: VCS1 stats size %d exceeds limit %d", total, uint64(vcs1MaxFileLen))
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
