package hnsw

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/crc32c"
)

var vvr1CRC32CTable = crc32c.Table

func vvr1CRC32(hdrPrefix, payload []byte) uint32 {
	c := crc32.Update(0, vvr1CRC32CTable, hdrPrefix)
	return crc32.Update(c, vvr1CRC32CTable, payload)
}

// MarshalAppend serializes v into the self-describing, Castagnoli CRC32C-checked
// VVR1 binary format.
func (v *VamanaRaBitQ) MarshalAppend(dst []byte) []byte {
	var flags uint8
	if v.hasCentroid() {
		flags = vvr1FlagHasCentroid
	}
	degPad := (v.count + 3) &^ 3
	adjBytes := v.count * v.maxDegree * 4
	numBlocks := (v.count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	blkBytes := numBlocks * v.byteGroups * rabitqExBlockVecs
	metaBytes := v.count * rabitqExMetaFloats * 4
	centBytes := 0
	if flags&vvr1FlagHasCentroid != 0 {
		centBytes = v.dim * 4
	}
	payloadLen := degPad + adjBytes + centBytes + blkBytes + metaBytes
	start := len(dst)
	dst = slices.Grow(dst, vvr1HdrLen+payloadLen)[:start+vvr1HdrLen+payloadLen]
	hdr := dst[start : start+vvr1HdrLen]
	hdr[0] = vvr1Magic0
	hdr[1] = vvr1Magic1
	hdr[2] = vvr1Magic2
	hdr[3] = vvr1Magic3
	hdr[4] = vvr1Version
	hdr[5] = byte(v.metric)
	hdr[6] = byte(v.bits)
	hdr[7] = flags
	binary.LittleEndian.PutUint32(hdr[8:12], uint32(v.dim))
	binary.LittleEndian.PutUint32(hdr[12:16], uint32(v.maxDegree))
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(v.count))
	binary.LittleEndian.PutUint32(hdr[20:24], v.entryPoint)
	binary.LittleEndian.PutUint32(hdr[24:28], uint32(v.byteGroups))
	binary.LittleEndian.PutUint32(hdr[28:32], 0)
	binary.LittleEndian.PutUint64(hdr[32:40], v.seed)
	binary.LittleEndian.PutUint32(hdr[40:44], math.Float32bits(v.alpha))
	binary.LittleEndian.PutUint32(hdr[44:48], uint32(centBytes+blkBytes+metaBytes))
	binary.LittleEndian.PutUint32(hdr[48:52], 0)

	pos := start + vvr1HdrLen
	if v.zeroCopy {
		pos += copy(dst[pos:pos+v.count], v.rawDegrees)
	} else {
		pos += copy(dst[pos:pos+v.count], v.degrees)
	}
	for range degPad - v.count {
		dst[pos] = 0
		pos++
	}
	if v.zeroCopy {
		pos += copy(dst[pos:pos+adjBytes], v.rawAdj)
	} else {
		for _, id := range v.adj {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], id)
			pos += 4
		}
	}
	if flags&vvr1FlagHasCentroid != 0 {
		var c []float32
		if v.zeroCopy {
			c = v.centroid
		} else {
			c = v.quant.centroid
		}
		for _, val := range c {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], math.Float32bits(val))
			pos += 4
		}
	}
	if v.zeroCopy {
		pos += copy(dst[pos:pos+blkBytes], v.rawBlocks)
		pos += copy(dst[pos:pos+metaBytes], v.rawMeta)
	} else {
		pos += copy(dst[pos:pos+blkBytes], v.quant.blocks[:blkBytes])
		for _, m := range v.quant.meta[:v.count*rabitqExMetaFloats] {
			binary.LittleEndian.PutUint32(dst[pos:pos+4], math.Float32bits(m))
			pos += 4
		}
	}
	sum := vvr1CRC32(hdr[:vvr1CRCOffset], dst[start+vvr1HdrLen:pos])
	binary.LittleEndian.PutUint32(hdr[vvr1CRCOffset:vvr1HdrLen], sum)
	return dst
}

// OpenVamanaRaBitQZeroCopy strictly validates a VVR1 buffer (magic, version,
// reserved fields, geometry, overflow-safe sizes, Castagnoli CRC32C over header
// and payload, and every degree & neighbor ID bound) and returns a zero-copy
// read view borrowing src with zero unsafe usage.
func OpenVamanaRaBitQZeroCopy(src []byte) (*VamanaRaBitQ, error) {
	if len(src) < vvr1HdrLen ||
		src[0] != vvr1Magic0 || src[1] != vvr1Magic1 || src[2] != vvr1Magic2 || src[3] != vvr1Magic3 ||
		src[4] != vvr1Version {
		return nil, ErrVVR1Corrupt
	}
	metric := Metric(src[5])
	bits := int(src[6])
	flags := src[7]
	if !metric.Valid() || (bits != 2 && bits != 4) || flags&^vvr1FlagHasCentroid != 0 {
		return nil, ErrVVR1Corrupt
	}
	dim := uint64(binary.LittleEndian.Uint32(src[8:12]))
	maxDeg := uint64(binary.LittleEndian.Uint32(src[12:16]))
	count := uint64(binary.LittleEndian.Uint32(src[16:20]))
	entryPoint := binary.LittleEndian.Uint32(src[20:24])
	byteGroups := uint64(binary.LittleEndian.Uint32(src[24:28]))
	rsv0 := binary.LittleEndian.Uint32(src[28:32])
	seed := binary.LittleEndian.Uint64(src[32:40])
	alpha := math.Float32frombits(binary.LittleEndian.Uint32(src[40:44]))
	wantRBQLen := uint64(binary.LittleEndian.Uint32(src[44:48]))
	rsv1 := binary.LittleEndian.Uint32(src[48:52])
	wantCRC := binary.LittleEndian.Uint32(src[vvr1CRCOffset:vvr1HdrLen])

	if rsv0 != 0 || rsv1 != 0 || seed == 0 ||
		dim == 0 || dim > maxAllowedDim ||
		maxDeg == 0 || maxDeg > vvr1MaxDegreeCap ||
		!isFiniteF64(float64(alpha)) || alpha < 1.0 {
		return nil, ErrVVR1Corrupt
	}
	if count == 0 {
		if entryPoint != 0 {
			return nil, ErrVVR1Corrupt
		}
	} else if uint64(entryPoint) >= count {
		return nil, ErrVVR1Corrupt
	}
	paddedDim, wantGroups, ok := rabitqExGeometry(int(dim), bits)
	if !ok || byteGroups != uint64(wantGroups) {
		return nil, ErrVVR1Corrupt
	}

	// Overflow-safe payload size accounting (fail-closed on truncation, trailing bytes, or overflow).
	rem := uint64(len(src) - vvr1HdrLen)
	degPad := (count + 3) &^ 3
	if degPad < count || degPad > rem {
		return nil, ErrVVR1Corrupt
	}
	if maxDeg > math.MaxUint64/4 {
		return nil, ErrVVR1Corrupt
	}
	adjStride := maxDeg * 4
	if count > 0 && adjStride > math.MaxUint64/count {
		return nil, ErrVVR1Corrupt
	}
	adjBytes := count * adjStride
	numBlocks := (count + rabitqExBlockVecs - 1) / rabitqExBlockVecs
	if byteGroups > math.MaxUint64/rabitqExBlockVecs {
		return nil, ErrVVR1Corrupt
	}
	blkStride := byteGroups * rabitqExBlockVecs
	if numBlocks > 0 && blkStride > math.MaxUint64/numBlocks {
		return nil, ErrVVR1Corrupt
	}
	blkBytes := numBlocks * blkStride
	if count > math.MaxUint64/(rabitqExMetaFloats*4) {
		return nil, ErrVVR1Corrupt
	}
	metaBytes := count * rabitqExMetaFloats * 4
	var centBytes uint64
	if flags&vvr1FlagHasCentroid != 0 {
		centBytes = dim * 4
	}
	rbqBytes := centBytes + blkBytes
	if rbqBytes < centBytes || math.MaxUint64-rbqBytes < metaBytes {
		return nil, ErrVVR1Corrupt
	}
	rbqBytes += metaBytes
	if rbqBytes != wantRBQLen {
		return nil, ErrVVR1Corrupt
	}
	total := degPad + adjBytes
	if total < degPad || math.MaxUint64-total < rbqBytes {
		return nil, ErrVVR1Corrupt
	}
	total += rbqBytes
	if total != rem {
		return nil, ErrVVR1Corrupt
	}

	// Verify Castagnoli CRC32C across header prefix + full payload.
	payload := src[vvr1HdrLen:]
	if vvr1CRC32(src[:vvr1CRCOffset], payload) != wantCRC {
		return nil, ErrVVR1Corrupt
	}

	// Verify degree padding bytes are zero.
	for i := count; i < degPad; i++ {
		if payload[i] != 0 {
			return nil, ErrVVR1Corrupt
		}
	}

	off := degPad
	rawDegrees := payload[:count]
	rawAdj := payload[off : off+adjBytes]
	off += adjBytes

	// Strict bounds check on every active degree and neighbor ID so SearchInto
	// can never panic or read out of bounds even on a forged CRC buffer.
	for u := range int(count) {
		deg := int(rawDegrees[u])
		if uint64(deg) > maxDeg {
			return nil, ErrVVR1Corrupt
		}
		base := u * int(maxDeg)
		for j := range deg {
			pos := (base + j) * 4
			nid := binary.LittleEndian.Uint32(rawAdj[pos : pos+4])
			if uint64(nid) >= count {
				return nil, ErrVVR1Corrupt
			}
		}
	}

	var centroid []float32
	if centBytes > 0 {
		centroid = make([]float32, dim)
		for i := range int(dim) {
			centroid[i] = math.Float32frombits(binary.LittleEndian.Uint32(payload[off : off+4]))
			off += 4
		}
	}
	rawBlocks := payload[off : off+blkBytes]
	off += blkBytes
	rawMeta := payload[off : off+metaBytes]

	return &VamanaRaBitQ{
		dim:        int(dim),
		paddedDim:  paddedDim,
		bits:       bits,
		byteGroups: int(byteGroups),
		maxDegree:  int(maxDeg),
		count:      int(count),
		entryPoint: entryPoint,
		metric:     metric,
		seed:       seed,
		alpha:      alpha,
		zeroCopy:   true,
		rawDegrees: rawDegrees,
		rawAdj:     rawAdj,
		rawBlocks:  rawBlocks,
		rawMeta:    rawMeta,
		centroid:   centroid,
		signs1:     buildRaBitQSigns(int(dim), seed^0x517cc1b727220a95),
		signs2:     buildRaBitQSigns(int(dim), seed^0x6c62272e07bb0142),
	}, nil
}

// UnmarshalVamanaRaBitQ decodes a VVR1 buffer into an owned copy (safe for
// caller mutation of src after return).
func UnmarshalVamanaRaBitQ(src []byte) (*VamanaRaBitQ, error) {
	cp := make([]byte, len(src))
	copy(cp, src)
	return OpenVamanaRaBitQZeroCopy(cp)
}
