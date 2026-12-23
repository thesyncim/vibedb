package storeio

import (
	"encoding/binary"
	"hash/crc32"
	"math"
	"slices"

	"github.com/pierrec/lz4/v4"
)

func EncodeCascadeInt64Into(dst []byte, vals []int64, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	if uint64(len(vals)) > uint64(vpc2MaxRows) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	n := len(vals)
	if n == 0 {
		return finalizeVPC2Frame(dst[:0], CascadeColInt64, CascadeCodecRaw, 0, nil, scratch)
	}

	// Copy to uint64 view inside scratch (0 allocs warm).
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	for i := range n {
		u[i] = uint64(vals[i])
	}
	scratch.u64Buf = u

	choice := SelectInt64Codec(vals, scratch)
	body, codec := encodeU64WithFallback(scratch, u, choice, true)
	out, _, lz4Wrapped, err := finalizeVPC2FrameWithLZ4(dst[:0], CascadeColInt64, codec, uint32(n), body, scratch)
	return out, codec, lz4Wrapped, err
}

// DecodeCascadeInt64Into validates header, CRC32C, optional LZ4 unwrap, and
// codec invariants, decoding into reusable dst (0 B/op, 0 allocs/op warm).
func DecodeCascadeInt64Into(dst []int64, frame []byte, scratch *CascadeScratch) ([]int64, CascadeCodec, error) {
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	codec, n, body, err := openVPC2Frame(frame, CascadeColInt64, scratch)
	if err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	if n == 0 {
		if len(body) != 0 {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst[:0], codec, nil
	}
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	if err := decodeU64Body(u, body, codec, scratch); err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	scratch.u64Buf = u
	dst = slices.Grow(dst[:0], n)[:n]
	for i := range n {
		dst[i] = int64(u[i])
	}
	return dst, codec, nil
}

// EncodeCascadeFloat64Into encodes vals bit-exactly (preserving -0.0, NaN
// payloads, +-Inf, and subnormals) using the optimal codec cascade + optional
// LZ4 outer wrap (>= 10% smaller) + Castagnoli CRC32C trailer.
func EncodeCascadeFloat64Into(dst []byte, vals []float64, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	if uint64(len(vals)) > uint64(vpc2MaxRows) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	n := len(vals)
	if n == 0 {
		return finalizeVPC2Frame(dst[:0], CascadeColFloat64, CascadeCodecRaw, 0, nil, scratch)
	}
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	for i := range n {
		u[i] = math.Float64bits(vals[i])
	}
	scratch.u64Buf = u

	choice := SelectFloat64Codec(vals, scratch)
	body, codec := encodeF64WithFallback(scratch, vals, u, choice)
	out, _, lz4Wrapped, err := finalizeVPC2FrameWithLZ4(dst[:0], CascadeColFloat64, codec, uint32(n), body, scratch)
	return out, codec, lz4Wrapped, err
}

// DecodeCascadeFloat64Into validates header, CRC32C, optional LZ4/VRA1 unwrap,
// and codec invariants, restoring bit-exact float64 values into reusable dst.
func DecodeCascadeFloat64Into(dst []float64, frame []byte, scratch *CascadeScratch) ([]float64, CascadeCodec, error) {
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	codec, n, body, err := openVPC2Frame(frame, CascadeColFloat64, scratch)
	if err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	if n == 0 {
		if len(body) != 0 {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst[:0], codec, nil
	}
	if codec == CascadeCodecALP {
		var av ALPView
		rest, err := OpenALP(body, &av)
		if err != nil || len(rest) != 0 || av.Rows() != n {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		dst, err = av.DecodeALPFloat64Into(dst[:0], &scratch.alp)
		if err != nil {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst, codec, nil
	}
	u := slices.Grow(scratch.u64Buf[:0], n)[:n]
	if err := decodeU64Body(u, body, codec, scratch); err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	scratch.u64Buf = u
	dst = slices.Grow(dst[:0], n)[:n]
	for i := range n {
		dst[i] = math.Float64frombits(u[i])
	}
	return dst, codec, nil
}

// EncodeCascadeBytesInto encodes byte slices using Const/RLE/Dict/Raw +
// optional LZ4 outer wrap (>= 10% smaller) + Castagnoli CRC32C trailer.
func EncodeCascadeBytesInto(dst []byte, vals [][]byte, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	if uint64(len(vals)) > uint64(vpc2MaxRows) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	n := len(vals)
	if n == 0 {
		return finalizeVPC2Frame(dst[:0], CascadeColBytes, CascadeCodecRaw, 0, nil, scratch)
	}
	for i := range n {
		if uint64(len(vals[i])) > uint64(vpc2MaxStrBytes) {
			return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
		}
	}
	choice := SelectBytesCodec(vals, scratch)
	body, codec, err := encodeBytesWithFallback(scratch, vals, choice)
	if err != nil {
		return dst[:0], CascadeCodecRaw, false, err
	}
	out, _, lz4Wrapped, err := finalizeVPC2FrameWithLZ4(dst[:0], CascadeColBytes, codec, uint32(n), body, scratch)
	return out, codec, lz4Wrapped, err
}

// DecodeCascadeBytesViewInto validates header, CRC32C, optional LZ4 unwrap, and
// codec invariants, returning borrowed slices into frame (or scratch.rawBuf
// when LZ4-wrapped). Zero unsafe; 0 B/op, 0 allocs/op warm.
func DecodeCascadeBytesViewInto(dst [][]byte, frame []byte, scratch *CascadeScratch) ([][]byte, CascadeCodec, error) {
	if scratch == nil {
		var local CascadeScratch
		scratch = &local
	}
	codec, n, body, err := openVPC2Frame(frame, CascadeColBytes, scratch)
	if err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	if n == 0 {
		if len(body) != 0 {
			return dst[:0], CascadeCodecRaw, ErrCascadeCorrupt
		}
		return dst[:0], codec, nil
	}
	dst = slices.Grow(dst[:0], n)[:n]
	if err := decodeBytesBody(dst, body, codec, scratch); err != nil {
		return dst[:0], CascadeCodecRaw, err
	}
	return dst, codec, nil
}

// --- Frame Framing & LZ4 Outer Wrap ---

func finalizeVPC2Frame(dst []byte, kind CascadeColKind, codec CascadeCodec, rows uint32, body []byte, _ *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	total := uint64(vpc2HeaderLen) + uint64(len(body)) + uint64(vpc2TrailerLen)
	if total > uint64(vpc2MaxFrameLen) || uint64(len(body)) > uint64(vpc2MaxRawBody) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	dst = slices.Grow(dst[:0], int(total))
	dst = append(dst, vpc2Magic0, vpc2Magic1, vpc2Magic2, vpc2Magic3, vpc2Version, uint8(kind), uint8(codec), 0)
	dst = binary.LittleEndian.AppendUint32(dst, rows)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(body)))
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = append(dst, body...)
	crc := crc32.Checksum(dst, cascadeCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, codec, false, nil
}

func finalizeVPC2FrameWithLZ4(dst []byte, kind CascadeColKind, codec CascadeCodec, rows uint32, rawBody []byte, scratch *CascadeScratch) ([]byte, CascadeCodec, bool, error) {
	rawLen := len(rawBody)
	if uint64(rawLen) > uint64(vpc2MaxRawBody) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	stored := rawBody
	var flags uint8
	lz4Wrapped := false
	// Attempt optional LZ4 or VRA1 rANS outer wrap, picking strictly smallest.
	if rawLen >= 64 {
		bound := lz4.CompressBlockBound(rawLen)
		if cap(scratch.lz4Buf) < bound {
			scratch.lz4Buf = make([]byte, bound)
		} else {
			scratch.lz4Buf = scratch.lz4Buf[:bound]
		}
		compLen, compErr := scratch.lz4Comp.CompressBlock(rawBody, scratch.lz4Buf)
		// Only accept LZ4 outer wrap when strictly >= 10% smaller.
		if compErr == nil && compLen > 0 && uint64(compLen)*10 <= uint64(rawLen)*9 {
			stored = scratch.lz4Buf[:compLen]
			flags = vpc2FlagLZ4
			lz4Wrapped = true
		}
		// Try VRA1 rANS outer wrap and keep it when strictly smaller than both raw and LZ4.
		var rErr error
		scratch.ransBuf, _, rErr = EncodeRANSInto(scratch.ransBuf[:0], rawBody, &scratch.rans)
		if rErr == nil && len(scratch.ransBuf) > 0 && len(scratch.ransBuf) < len(stored) {
			stored = scratch.ransBuf
			flags = vpc2FlagRANS
			lz4Wrapped = false
		}
	}
	total := uint64(vpc2HeaderLen) + uint64(len(stored)) + uint64(vpc2TrailerLen)
	if total > uint64(vpc2MaxFrameLen) {
		return dst[:0], CascadeCodecRaw, false, ErrCascadeLimit
	}
	dst = slices.Grow(dst[:0], int(total))
	dst = append(dst, vpc2Magic0, vpc2Magic1, vpc2Magic2, vpc2Magic3, vpc2Version, uint8(kind), uint8(codec), flags)
	dst = binary.LittleEndian.AppendUint32(dst, rows)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(rawLen))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(stored)))
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = append(dst, stored...)
	crc := crc32.Checksum(dst, cascadeCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, codec, lz4Wrapped, nil
}

func openVPC2Frame(frame []byte, wantKind CascadeColKind, scratch *CascadeScratch) (CascadeCodec, int, []byte, error) {
	if len(frame) < vpc2HeaderLen+vpc2TrailerLen || uint64(len(frame)) > uint64(vpc2MaxFrameLen) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if frame[0] != vpc2Magic0 || frame[1] != vpc2Magic1 || frame[2] != vpc2Magic2 || frame[3] != vpc2Magic3 {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if frame[4] != vpc2Version || CascadeColKind(frame[5]) != wantKind {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	codec := CascadeCodec(frame[6])
	flags := frame[7]
	if flags&^(vpc2FlagLZ4|vpc2FlagRANS) != 0 || flags&(vpc2FlagLZ4|vpc2FlagRANS) == (vpc2FlagLZ4|vpc2FlagRANS) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if binary.LittleEndian.Uint32(frame[20:24]) != 0 {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	rows := binary.LittleEndian.Uint32(frame[8:12])
	rawLen := binary.LittleEndian.Uint32(frame[12:16])
	storedLen := binary.LittleEndian.Uint32(frame[16:20])
	if rows > vpc2MaxRows || rawLen > vpc2MaxRawBody || storedLen > vpc2MaxFrameLen {
		return CascadeCodecRaw, 0, nil, ErrCascadeLimit
	}
	if uint64(vpc2HeaderLen)+uint64(storedLen)+uint64(vpc2TrailerLen) != uint64(len(frame)) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	if flags&(vpc2FlagLZ4|vpc2FlagRANS) == 0 && storedLen != rawLen {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}

	// Verify Castagnoli CRC32C integrity trailer before trusting any payload bytes.
	payloadEnd := len(frame) - vpc2TrailerLen
	wantCRC := binary.LittleEndian.Uint32(frame[payloadEnd:])
	if gotCRC := crc32.Checksum(frame[:payloadEnd], cascadeCRCTable); gotCRC != wantCRC {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}

	stored := frame[vpc2HeaderLen:payloadEnd]
	if flags&(vpc2FlagLZ4|vpc2FlagRANS) == 0 {
		return codec, int(rows), stored, nil
	}
	if flags&vpc2FlagRANS != 0 {
		var rErr error
		scratch.rawBuf, _, rErr = DecodeRANSInto(scratch.rawBuf[:0], stored, int(rawLen), &scratch.rans)
		if rErr != nil || len(scratch.rawBuf) != int(rawLen) {
			return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
		}
		return codec, int(rows), scratch.rawBuf, nil
	}
	if cap(scratch.rawBuf) < int(rawLen) {
		scratch.rawBuf = make([]byte, int(rawLen))
	} else {
		scratch.rawBuf = scratch.rawBuf[:int(rawLen)]
	}
	uncomp, err := lz4.UncompressBlock(stored, scratch.rawBuf)
	if err != nil || uncomp != int(rawLen) {
		return CascadeCodecRaw, 0, nil, ErrCascadeCorrupt
	}
	return codec, int(rows), scratch.rawBuf, nil
}

// --- Int64 / Float64 Codecs ---
