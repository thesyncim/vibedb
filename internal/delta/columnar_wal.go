package delta

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	// CWL1Magic is the little-endian 4-byte magic identifying a CWL1 frame.
	CWL1Magic uint32 = 0x314C5743 // "CWL1"
	// CWL1Version is the canonical CWL1 format version.
	CWL1Version uint8 = 1

	// CWL1HeaderSize is the fixed 32-byte CWL1 frame header.
	CWL1HeaderSize = 32
	// CWL1TrailerSize is the trailing Castagnoli CRC32C checksum size.
	CWL1TrailerSize = 4
	// CWL1MaxBatch is the maximum number of mutations in one CWL1 frame.
	CWL1MaxBatch = 4096

	cwlStripeCount      = 6
	cwlDirSize          = cwlStripeCount * 4
	cwlKnownStripeFlags = (uint32(1) << cwlStripeCount) - 1
	cwlMaxStripeBytes   = 64 << 20 // fail-closed decompression cap per stripe

	cwlStripeLSN      = 0
	cwlStripeCommitTS = 1
	cwlStripeLeafID   = 2
	cwlStripeKey      = 3
	cwlStripeColMask  = 4
	cwlStripePayload  = 5

	cwlModeRLE   uint8 = 0
	cwlModeDelta uint8 = 1

	cwlLenConst uint8 = 0
	cwlLenVar   uint8 = 1

	cwlPayloadRaw uint8 = 0
	cwlPayloadXOR uint8 = 1
)

var (
	// ErrCWLCorrupt reports a magic, version, flag, CRC32C, or bounds violation.
	ErrCWLCorrupt = errors.New("delta: corrupt CWL1 frame")
	// ErrCWLInvalidBatch reports an empty or oversized batch passed to encode.
	ErrCWLInvalidBatch = errors.New("delta: invalid CWL1 batch size")
	// ErrCWLTruncated reports a frame truncated before its declared length.
	ErrCWLTruncated = errors.New("delta: truncated CWL1 frame")
)

// WALMutation is one logical row mutation inside a group-commit batch.
type WALMutation struct {
	LSN      uint64
	CommitTS uint64
	LeafID   uint32
	Key      uint64
	ColMask  uint16
	Payload  []byte
}

// CWL1Stats reports the wire size and compression breakdown of one frame.
type CWL1Stats struct {
	Count       int
	FrameBytes  int
	RawBytes    int
	StripeFlags uint32
	StripeSizes [cwlStripeCount]int
}

// CWL1Scratch owns caller-reusable L1-friendly buffers for zero-alloc warm
// encoding and decoding. One CWL1Scratch serves one goroutine at a time.
type CWL1Scratch struct {
	rans        storeio.RANSScratch
	rawStripes  [cwlStripeCount][]byte
	decStripes  [cwlStripeCount][]byte
	trialBuf    []byte
	bodyBuf     []byte
	payloadBuf  []byte
	payloadLens []int
	xorAltBuf   []byte
}

func cwlZigZagEncode(v int64) uint64 {
	return (uint64(v) << 1) ^ uint64(v>>63)
}

func cwlZigZagDecode(u uint64) int64 {
	return int64((u >> 1) ^ -(u & 1))
}

func cwlAppendUvarint(dst []byte, v uint64) []byte {
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], v)
	return append(dst, tmp[:n]...)
}

func cwlReadUvarint(src []byte, pos int) (uint64, int, bool) {
	if pos >= len(src) {
		return 0, pos, false
	}
	v, n := binary.Uvarint(src[pos:])
	if n <= 0 {
		return 0, pos, false
	}
	return v, pos + n, true
}

func cwlGetIntField(batch []WALMutation, i int, field uint8) uint64 {
	switch field {
	case cwlStripeLSN:
		return batch[i].LSN
	case cwlStripeCommitTS:
		return batch[i].CommitTS
	case cwlStripeLeafID:
		return uint64(batch[i].LeafID)
	case cwlStripeKey:
		return batch[i].Key
	default:
		return uint64(batch[i].ColMask)
	}
}

func cwlEncodeDeltaU64(dst []byte, batch []WALMutation, field uint8) []byte {
	dst = dst[:0]
	var prev uint64
	for i := range batch {
		cur := cwlGetIntField(batch, i, field)
		if i == 0 {
			dst = cwlAppendUvarint(dst, cur)
		} else {
			dst = cwlAppendUvarint(dst, cwlZigZagEncode(int64(cur-prev)))
		}
		prev = cur
	}
	return dst
}

func cwlEncodeRLEU64(dst []byte, batch []WALMutation, field uint8) []byte {
	dst = dst[:0]
	n := len(batch)
	i := 0
	for i < n {
		val := cwlGetIntField(batch, i, field)
		run := uint64(1)
		for i+int(run) < n && cwlGetIntField(batch, i+int(run), field) == val {
			run++
		}
		dst = cwlAppendUvarint(dst, run)
		dst = cwlAppendUvarint(dst, val)
		i += int(run)
	}
	return dst
}

func cwlEncodeBestIntStripe(dst, alt, tmp []byte, batch []WALMutation, field uint8) ([]byte, []byte, []byte) {
	alt = cwlEncodeRLEU64(alt[:0], batch, field)
	tmp = cwlEncodeDeltaU64(tmp[:0], batch, field)
	if len(alt) <= len(tmp) {
		dst = slices.Grow(dst[:0], 1+len(alt))[:1+len(alt)]
		dst[0] = cwlModeRLE
		copy(dst[1:], alt)
		return dst, alt, tmp
	}
	dst = slices.Grow(dst[:0], 1+len(tmp))[:1+len(tmp)]
	dst[0] = cwlModeDelta
	copy(dst[1:], tmp)
	return dst, alt, tmp
}

func cwlEncodePayloadStripe(dst, alt []byte, batch []WALMutation) ([]byte, []byte) {
	n := len(batch)
	firstLen := len(batch[0].Payload)
	constLen := true
	hasEqualAdj := false
	totalBytes := 0
	for i := range n {
		l := len(batch[i].Payload)
		totalBytes += l
		if l != firstLen {
			constLen = false
		}
		if i > 0 && l == len(batch[i-1].Payload) {
			hasEqualAdj = true
		}
	}

	writeLengths := func(b []byte) []byte {
		if constLen {
			b = append(b, cwlLenConst)
			b = cwlAppendUvarint(b, uint64(firstLen))
			return b
		}
		b = append(b, cwlLenVar)
		for i := range n {
			b = cwlAppendUvarint(b, uint64(len(batch[i].Payload)))
		}
		return b
	}

	// Candidate 0: raw payloads.
	dst = writeLengths(append(dst[:0], cwlPayloadRaw))
	dst = slices.Grow(dst, totalBytes)
	for i := range n {
		dst = append(dst, batch[i].Payload...)
	}
	if !hasEqualAdj {
		return dst, alt
	}

	// Candidate 1: XOR with previous equal-length payload (crushes hot-row updates).
	alt = writeLengths(append(alt[:0], cwlPayloadXOR))
	alt = slices.Grow(alt, totalBytes)
	var prev []byte
	for i := range n {
		cur := batch[i].Payload
		if i > 0 && len(cur) == len(prev) {
			base := len(alt)
			alt = alt[:base+len(cur)]
			for k := range cur {
				alt[base+k] = cur[k] ^ prev[k]
			}
		} else {
			alt = append(alt, cur...)
		}
		prev = cur
	}

	// Pick whichever yields more zero bytes (better entropy for VRA1 rANS).
	rawZeros := 0
	for _, b := range dst {
		if b == 0 {
			rawZeros++
		}
	}
	xorZeros := 0
	for _, b := range alt {
		if b == 0 {
			xorZeros++
		}
	}
	if xorZeros > rawZeros {
		return alt, dst
	}
	return dst, alt
}

// EncodeCWL1Into transposes batch into L1-resident column stripes, applies
// monotonic delta+zigzag, RLE, equal-length XOR, and per-stripe VRA1 rANS
// (with strict MDL raw fallback), and appends a dual-CRC32C CWL1 frame to dst.
//
// Warm calls allocate 0 B/op, 0 allocs/op when dst and sc are reused.
func EncodeCWL1Into(dst []byte, batchSeq uint64, batch []WALMutation, sc *CWL1Scratch) ([]byte, CWL1Stats, error) {
	n := len(batch)
	if n <= 0 || n > CWL1MaxBatch {
		return dst, CWL1Stats{}, ErrCWLInvalidBatch
	}
	if sc == nil {
		sc = &CWL1Scratch{}
	}

	rawBytes := 0
	for i := range n {
		rawBytes += 8 + 8 + 4 + 8 + 2 + 2 + len(batch[i].Payload)
	}

	// Transpose batch into 6 column stripes in L1-resident scratch.
	sc.rawStripes[cwlStripeLSN] = cwlEncodeDeltaU64(sc.rawStripes[cwlStripeLSN], batch, cwlStripeLSN)
	sc.rawStripes[cwlStripeCommitTS] = cwlEncodeDeltaU64(sc.rawStripes[cwlStripeCommitTS], batch, cwlStripeCommitTS)
	sc.rawStripes[cwlStripeLeafID], sc.xorAltBuf, sc.trialBuf = cwlEncodeBestIntStripe(sc.rawStripes[cwlStripeLeafID], sc.xorAltBuf, sc.trialBuf, batch, cwlStripeLeafID)
	sc.rawStripes[cwlStripeKey] = cwlEncodeDeltaU64(sc.rawStripes[cwlStripeKey], batch, cwlStripeKey)
	sc.rawStripes[cwlStripeColMask], sc.xorAltBuf, sc.trialBuf = cwlEncodeBestIntStripe(sc.rawStripes[cwlStripeColMask], sc.xorAltBuf, sc.trialBuf, batch, cwlStripeColMask)
	sc.rawStripes[cwlStripePayload], sc.xorAltBuf = cwlEncodePayloadStripe(sc.rawStripes[cwlStripePayload], sc.xorAltBuf, batch)

	// Pack stripe directory + per-stripe MDL-gated VRA1 payload into bodyBuf.
	sc.bodyBuf = slices.Grow(sc.bodyBuf[:0], cwlDirSize)[:cwlDirSize]
	clear(sc.bodyBuf)

	var stats CWL1Stats
	stats.Count = n
	stats.RawBytes = rawBytes

	for s := range cwlStripeCount {
		raw := sc.rawStripes[s]
		chosen := raw
		var err error
		sc.trialBuf, _, err = storeio.EncodeRANSInto(sc.trialBuf[:0], raw, &sc.rans)
		if err == nil && len(sc.trialBuf) < len(raw) {
			chosen = sc.trialBuf
			stats.StripeFlags |= uint32(1) << uint(s)
		}
		if uint64(len(chosen)) > math.MaxUint32 {
			return dst, CWL1Stats{}, ErrCWLInvalidBatch
		}
		binary.LittleEndian.PutUint32(sc.bodyBuf[s*4:(s+1)*4], uint32(len(chosen)))
		stats.StripeSizes[s] = len(chosen)
		sc.bodyBuf = append(sc.bodyBuf, chosen...)
	}

	bodyLen := len(sc.bodyBuf)
	if uint64(bodyLen) > math.MaxUint32 {
		return dst, CWL1Stats{}, ErrCWLInvalidBatch
	}
	frameLen := CWL1HeaderSize + bodyLen + CWL1TrailerSize
	start := len(dst)
	dst = slices.Grow(dst, frameLen)[:start+frameLen]
	frame := dst[start:]

	binary.LittleEndian.PutUint32(frame[0:4], CWL1Magic)
	frame[4] = CWL1Version
	frame[5] = 0
	binary.LittleEndian.PutUint16(frame[6:8], uint16(n))
	binary.LittleEndian.PutUint64(frame[8:16], batchSeq)
	binary.LittleEndian.PutUint32(frame[16:20], uint32(bodyLen))
	binary.LittleEndian.PutUint32(frame[20:24], 0)
	binary.LittleEndian.PutUint32(frame[24:28], stats.StripeFlags)
	hdrCRC := crc32.Checksum(frame[0:28], castagnoliTable)
	binary.LittleEndian.PutUint32(frame[28:32], hdrCRC)

	copy(frame[CWL1HeaderSize:CWL1HeaderSize+bodyLen], sc.bodyBuf)
	bodyCRC := crc32.Checksum(frame[CWL1HeaderSize:CWL1HeaderSize+bodyLen], castagnoliTable)
	binary.LittleEndian.PutUint32(frame[CWL1HeaderSize+bodyLen:], bodyCRC)

	stats.FrameBytes = frameLen
	return dst, stats, nil
}

// DecodeCWL1Into validates and decodes a single CWL1 frame starting at src[0]
// into out[:0], returning the extended slice, batchSeq, exact bytes consumed,
// and error. Decoded Payload slices reference sc.payloadBuf and remain valid
// until the next call using sc.
//
// Warm calls allocate 0 B/op, 0 allocs/op when out and sc are reused.
func DecodeCWL1Into(out []WALMutation, src []byte, sc *CWL1Scratch) ([]WALMutation, uint64, int, error) {
	if len(src) < CWL1HeaderSize+CWL1TrailerSize {
		return out[:0], 0, 0, ErrCWLTruncated
	}
	if binary.LittleEndian.Uint32(src[0:4]) != CWL1Magic || src[4] != CWL1Version || src[5] != 0 {
		return out[:0], 0, 0, ErrCWLCorrupt
	}
	if binary.LittleEndian.Uint32(src[20:24]) != 0 {
		return out[:0], 0, 0, ErrCWLCorrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(src[28:32])
	if crc32.Checksum(src[0:28], castagnoliTable) != wantHdrCRC {
		return out[:0], 0, 0, ErrCWLCorrupt
	}

	n := int(binary.LittleEndian.Uint16(src[6:8]))
	batchSeq := binary.LittleEndian.Uint64(src[8:16])
	bodyLen := uint64(binary.LittleEndian.Uint32(src[16:20]))
	stripeFlags := binary.LittleEndian.Uint32(src[24:28])
	if n <= 0 || n > CWL1MaxBatch || stripeFlags&^cwlKnownStripeFlags != 0 {
		return out[:0], 0, 0, ErrCWLCorrupt
	}
	frameLenU := uint64(CWL1HeaderSize) + bodyLen + uint64(CWL1TrailerSize)
	if frameLenU > uint64(len(src)) {
		return out[:0], 0, 0, ErrCWLTruncated
	}
	if bodyLen < cwlDirSize {
		return out[:0], 0, 0, ErrCWLCorrupt
	}
	frameLen := int(frameLenU)
	body := src[CWL1HeaderSize : CWL1HeaderSize+int(bodyLen)]
	wantBodyCRC := binary.LittleEndian.Uint32(src[CWL1HeaderSize+int(bodyLen) : frameLen])
	if crc32.Checksum(body, castagnoliTable) != wantBodyCRC {
		return out[:0], 0, 0, ErrCWLCorrupt
	}

	if sc == nil {
		sc = &CWL1Scratch{}
	}

	// Parse directory and inflate any VRA1-compressed stripes.
	pos := cwlDirSize
	for s := range cwlStripeCount {
		sLen := int(binary.LittleEndian.Uint32(body[s*4 : (s+1)*4]))
		if sLen < 0 || uint64(pos)+uint64(sLen) > bodyLen {
			return out[:0], 0, 0, ErrCWLCorrupt
		}
		chunk := body[pos : pos+sLen]
		pos += sLen
		if stripeFlags&(uint32(1)<<uint(s)) != 0 {
			var err error
			sc.decStripes[s], _, err = storeio.DecodeRANSInto(sc.decStripes[s][:0], chunk, cwlMaxStripeBytes, &sc.rans)
			if err != nil {
				return out[:0], 0, 0, ErrCWLCorrupt
			}
		} else {
			sc.decStripes[s] = chunk
		}
	}
	if uint64(pos) != bodyLen {
		return out[:0], 0, 0, ErrCWLCorrupt
	}

	out = slices.Grow(out[:0], n)[:n]
	if err := cwlDecodeDeltaU64(sc.decStripes[cwlStripeLSN], n, func(i int, v uint64) { out[i].LSN = v }); err != nil {
		return out[:0], 0, 0, err
	}
	if err := cwlDecodeDeltaU64(sc.decStripes[cwlStripeCommitTS], n, func(i int, v uint64) { out[i].CommitTS = v }); err != nil {
		return out[:0], 0, 0, err
	}
	if err := cwlDecodeIntStripe(sc.decStripes[cwlStripeLeafID], n, func(i int, v uint64) error {
		if v > uint64(^uint32(0)) {
			return ErrCWLCorrupt
		}
		out[i].LeafID = uint32(v)
		return nil
	}); err != nil {
		return out[:0], 0, 0, err
	}
	if err := cwlDecodeDeltaU64(sc.decStripes[cwlStripeKey], n, func(i int, v uint64) { out[i].Key = v }); err != nil {
		return out[:0], 0, 0, err
	}
	if err := cwlDecodeIntStripe(sc.decStripes[cwlStripeColMask], n, func(i int, v uint64) error {
		if v > uint64(^uint16(0)) {
			return ErrCWLCorrupt
		}
		out[i].ColMask = uint16(v)
		return nil
	}); err != nil {
		return out[:0], 0, 0, err
	}
	if err := cwlDecodePayloadStripe(sc.decStripes[cwlStripePayload], out, sc); err != nil {
		return out[:0], 0, 0, err
	}
	return out, batchSeq, frameLen, nil
}

func cwlDecodeDeltaU64(src []byte, n int, set func(int, uint64)) error {
	pos := 0
	var prev uint64
	for i := range n {
		u, next, ok := cwlReadUvarint(src, pos)
		if !ok {
			return ErrCWLCorrupt
		}
		pos = next
		var val uint64
		if i == 0 {
			val = u
		} else {
			val = prev + uint64(cwlZigZagDecode(u))
		}
		set(i, val)
		prev = val
	}
	if pos != len(src) {
		return ErrCWLCorrupt
	}
	return nil
}

func cwlDecodeIntStripe(src []byte, n int, set func(int, uint64) error) error {
	if len(src) < 1 {
		return ErrCWLCorrupt
	}
	mode := src[0]
	body := src[1:]
	switch mode {
	case cwlModeDelta:
		pos := 0
		var prev uint64
		for i := range n {
			u, next, ok := cwlReadUvarint(body, pos)
			if !ok {
				return ErrCWLCorrupt
			}
			pos = next
			var val uint64
			if i == 0 {
				val = u
			} else {
				val = prev + uint64(cwlZigZagDecode(u))
			}
			if err := set(i, val); err != nil {
				return err
			}
			prev = val
		}
		if pos != len(body) {
			return ErrCWLCorrupt
		}
		return nil
	case cwlModeRLE:
		pos := 0
		idx := 0
		for idx < n {
			run, next, ok := cwlReadUvarint(body, pos)
			if !ok || run == 0 || run > uint64(n-idx) {
				return ErrCWLCorrupt
			}
			pos = next
			val, next, ok := cwlReadUvarint(body, pos)
			if !ok {
				return ErrCWLCorrupt
			}
			pos = next
			for range int(run) {
				if err := set(idx, val); err != nil {
					return err
				}
				idx++
			}
		}
		if pos != len(body) {
			return ErrCWLCorrupt
		}
		return nil
	default:
		return ErrCWLCorrupt
	}
}

func cwlDecodePayloadStripe(src []byte, out []WALMutation, sc *CWL1Scratch) error {
	if len(src) < 2 {
		return ErrCWLCorrupt
	}
	n := len(out)
	xorMode := src[0]
	lenMode := src[1]
	if xorMode != cwlPayloadRaw && xorMode != cwlPayloadXOR {
		return ErrCWLCorrupt
	}
	pos := 2
	sc.payloadLens = slices.Grow(sc.payloadLens[:0], n)[:n]
	totalLen := uint64(0)
	switch lenMode {
	case cwlLenConst:
		lU, next, ok := cwlReadUvarint(src, pos)
		if !ok || lU > cwlMaxStripeBytes {
			return ErrCWLCorrupt
		}
		pos = next
		l := int(lU)
		for i := range n {
			sc.payloadLens[i] = l
			totalLen += lU
		}
	case cwlLenVar:
		for i := range n {
			lU, next, ok := cwlReadUvarint(src, pos)
			if !ok || lU > cwlMaxStripeBytes {
				return ErrCWLCorrupt
			}
			pos = next
			sc.payloadLens[i] = int(lU)
			totalLen += lU
		}
	default:
		return ErrCWLCorrupt
	}
	if uint64(len(src)-pos) != totalLen {
		return ErrCWLCorrupt
	}

	sc.payloadBuf = slices.Grow(sc.payloadBuf[:0], int(totalLen))[:int(totalLen)]
	writePos := 0
	var prev []byte
	for i := range n {
		l := sc.payloadLens[i]
		dst := sc.payloadBuf[writePos : writePos+l]
		raw := src[pos : pos+l]
		if xorMode == cwlPayloadXOR && i > 0 && l == len(prev) {
			for k := range l {
				dst[k] = raw[k] ^ prev[k]
			}
		} else {
			copy(dst, raw)
		}
		out[i].Payload = dst
		prev = dst
		writePos += l
		pos += l
	}
	return nil
}

// ReplayCWL1StreamInto sequentially validates and replays every intact CWL1
// frame from the start of walBytes, stopping atomically at the first torn,
// corrupted, or non-monotonic BatchSeq frame without emitting partial state.
//
// Returns the exact valid prefix byte length (safe for recovery truncation),
// the number of intact batches replayed, and any error returned by onBatch.
func ReplayCWL1StreamInto(walBytes []byte, out []WALMutation, sc *CWL1Scratch, onBatch func(seq uint64, batch []WALMutation) error) (int, int, error) {
	if sc == nil {
		sc = &CWL1Scratch{}
	}
	off := 0
	batches := 0
	var prevSeq uint64
	hasSeq := false
	for off < len(walBytes) {
		decoded, seq, consumed, err := DecodeCWL1Into(out[:0], walBytes[off:], sc)
		if err != nil {
			// Torn tail or corrupted frame: atomic prefix boundary.
			return off, batches, nil
		}
		if hasSeq && seq <= prevSeq {
			return off, batches, nil
		}
		out = decoded
		if onBatch != nil {
			if err := onBatch(seq, out); err != nil {
				return off, batches, err
			}
		}
		prevSeq = seq
		hasSeq = true
		off += consumed
		batches++
	}
	return off, batches, nil
}
