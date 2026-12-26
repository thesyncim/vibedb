package spill

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/crc32c"
)

const (
	uctSpillMagic      = "USP1"
	uctSpillHeaderLen  = 16
	uctSpillTrailerLen = 4
	uctSpillFlagPay    = uint32(1)
	uctSpillFlagCustom = uint32(2)
	uctSpillMaxFrame   = 64 << 20 // 64 MiB fail-closed cap per spilled block

	defaultUCTSpillParts  = 16
	defaultUCTSpillBudget = 4 << 20 // 4 MiB hard in-memory buffer budget
	kvRowBytes            = 16

	colModeRaw   uint8 = 0
	colModeFOR   uint8 = 1
	colModeDelta uint8 = 2
	colModeDict  uint8 = 3
)

var (
	// ErrUCTSpillCorrupt indicates a truncated, malformed, length-overflowed,
	// or CRC32C-mismatched spilled partition block.
	ErrUCTSpillCorrupt = errors.New("spill: corrupt UCT1 spill block")
	// ErrUCTSpillClosed indicates an operation on a closed UCT1RadixSpiller.
	ErrUCTSpillClosed = errors.New("spill: UCT1 radix spiller is closed")
	// ErrUCTSpillInvalid indicates invalid partition index or configuration.
	ErrUCTSpillInvalid = errors.New("spill: invalid UCT1 spill configuration or partition")
)

// SpillBlockCodec allows higher-level packages (above internal/codec, which
// imports internal/storeio -> internal/spill) to plug in UCT1 directly without
// introducing an import cycle. When nil, UCT1RadixSpiller uses its built-in
// zero-dependency FOR/bit-pack + delta-varint + dict-code columnar codec.
type SpillBlockCodec interface {
	EncodeBlock(dst []byte, keys, vals []int64, payloads [][]byte) ([]byte, error)
	DecodeBlock(frame []byte, dstKeys, dstVals []int64, dstPay [][]byte, arena []byte) (keys, vals []int64, pay [][]byte, outArena []byte, err error)
}

// UCT1SpillConfig configures a hard-bounded compressed radix spiller.
type UCT1SpillConfig struct {
	// Dir holds temporary partition files. When empty, a unique directory is
	// created via os.MkdirTemp and removed on Close.
	Dir string
	// Partitions sets the power-of-two radix partition count (defaults to 16).
	Partitions int
	// MemBudgetBytes bounds in-memory buffered batch bytes before synchronous
	// compression and disk flush (defaults to 4 MiB).
	MemBudgetBytes int64
	// Codec optionally overrides the built-in columnar block compressor
	// (e.g. an adapter over internal/codec.EncodeUnifiedTableInto UCT1).
	Codec SpillBlockCodec
}

// UCT1SpillStats reports exact compression, I/O, and memory-cap telemetry.
type UCT1SpillStats struct {
	Partitions        int
	RowsWritten       uint64
	RawBytes          uint64
	SpilledBytes      uint64
	BlocksSpilled     uint64
	PeakBufferedBytes int64
	MemBudgetBytes    int64
}

// CompressionRatio returns RawBytes / SpilledBytes (0 if nothing spilled yet).
func (s UCT1SpillStats) CompressionRatio() float64 {
	if s.SpilledBytes == 0 {
		return 0
	}
	return float64(s.RawBytes) / float64(s.SpilledBytes)
}

type uctSpillPart struct {
	keys      []int64
	vals      []int64
	payloads  [][]byte
	arena     []byte
	hasPay    bool
	bytes     int64
	fileBytes int64
	file      *os.File
	path      string
	blocks    uint64
}

// UCT1RadixSpiller radix-partitions (key, val[, payload]) tuples into P disk
// partitions compressed inside dual-CRC32C USP1 envelopes while enforcing a hard
// in-memory byte cap.
//
// Zero background goroutines, zero unsafe, and automatic file cleanup on Close.
// Not safe for concurrent use on the same instance.
type UCT1RadixSpiller struct {
	dir       string
	ownsDir   bool
	codec     SpillBlockCodec
	parts     []uctSpillPart
	partMask  uint64
	partShift uint
	budget    int64
	buffered  int64
	peakBuf   int64
	rows      uint64
	rawBytes  uint64
	spilled   uint64
	blocks    uint64
	closed    bool

	encBuf    []byte
	readBuf   []byte
	decKeys   []int64
	decVals   []int64
	decPay    [][]byte
	decDict   [][]byte
	decArena  []byte
	deltaTmp  []byte
	forTmp    []byte
	dictCodes []uint16
	dictList  [][]byte
	dictMap   bytemap.Table[uint16]
}

// NewUCT1RadixSpiller creates a new spiller and its temporary partition directory.
func NewUCT1RadixSpiller(cfg UCT1SpillConfig) (*UCT1RadixSpiller, error) {
	pCount := cfg.Partitions
	if pCount <= 0 {
		pCount = defaultUCTSpillParts
	}
	if pCount&(pCount-1) != 0 || pCount > 4096 {
		return nil, fmt.Errorf("%w: partitions=%d must be power of two in [1,4096]", ErrUCTSpillInvalid, pCount)
	}
	budget := cfg.MemBudgetBytes
	if budget <= 0 {
		budget = defaultUCTSpillBudget
	}
	dir := cfg.Dir
	ownsDir := false
	if dir == "" {
		var err error
		dir, err = os.MkdirTemp("", "vibedb-uct1-spill-*")
		if err != nil {
			return nil, err
		}
		ownsDir = true
	} else if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	parts := make([]uctSpillPart, pCount)
	for i := range parts {
		parts[i].path = filepath.Join(dir, fmt.Sprintf("part-%04d.usp1", i))
	}
	shift := uint(64 - bits.TrailingZeros(uint(pCount)))
	if pCount == 1 {
		shift = 0
	}
	return &UCT1RadixSpiller{
		dir:       dir,
		ownsDir:   ownsDir,
		codec:     cfg.Codec,
		parts:     parts,
		partMask:  uint64(pCount - 1),
		partShift: shift,
		budget:    budget,
	}, nil
}

func uctMixHash(k int64) uint64 {
	x := uint64(k)
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (s *UCT1RadixSpiller) partitionFor(key int64) int {
	if len(s.parts) == 1 {
		return 0
	}
	return int((uctMixHash(key) >> s.partShift) & s.partMask)
}

// Append buffers one (key, val) row and synchronously flushes the largest
// partition as a CRC32C-verified compressed block whenever buffered bytes would
// exceed MemBudgetBytes.
func (s *UCT1RadixSpiller) Append(key, val int64) error {
	return s.AppendKV(key, val, nil)
}

// AppendKV buffers one (key, val, payload) row. Passing a non-nil payload
// includes the optional byte column in that partition's spilled blocks.
func (s *UCT1RadixSpiller) AppendKV(key, val int64, payload []byte) error {
	if s.closed {
		return ErrUCTSpillClosed
	}
	rowBytes := int64(kvRowBytes)
	if len(payload) > 0 {
		rowBytes += int64(len(payload)) + 16
	}
	if s.buffered > 0 && s.buffered+rowBytes > s.budget {
		if err := s.flushLargest(); err != nil {
			return err
		}
	}
	pIdx := s.partitionFor(key)
	p := &s.parts[pIdx]
	p.keys = append(p.keys, key)
	p.vals = append(p.vals, val)
	if len(payload) > 0 {
		if !p.hasPay {
			p.hasPay = true
			for len(p.payloads) < len(p.keys)-1 {
				p.payloads = append(p.payloads, nil)
			}
		}
		start := len(p.arena)
		p.arena = append(p.arena, payload...)
		p.payloads = append(p.payloads, p.arena[start:len(p.arena)])
	} else if p.hasPay {
		p.payloads = append(p.payloads, nil)
	}
	p.bytes += rowBytes
	s.buffered += rowBytes
	if s.buffered > s.peakBuf {
		s.peakBuf = s.buffered
	}
	s.rows++
	if s.buffered >= s.budget {
		return s.flushLargest()
	}
	return nil
}

func (s *UCT1RadixSpiller) flushLargest() error {
	best := -1
	var bestBytes int64
	for i := range s.parts {
		if len(s.parts[i].keys) > 0 && s.parts[i].bytes > bestBytes {
			best = i
			bestBytes = s.parts[i].bytes
		}
	}
	if best < 0 {
		return nil
	}
	return s.flushPart(best)
}

func (s *UCT1RadixSpiller) flushPart(idx int) error {
	p := &s.parts[idx]
	if len(p.keys) == 0 {
		return nil
	}
	if p.file == nil {
		f, err := os.OpenFile(p.path, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		p.file = f
	}
	var pay [][]byte
	rawBytes := uint64(len(p.keys)) * 16
	flags := uint32(0)
	if p.hasPay {
		pay = p.payloads
		flags |= uctSpillFlagPay
		for _, b := range pay {
			rawBytes += uint64(len(b) + 4)
		}
	}

	startOff := p.fileBytes
	var frame []byte
	var frameLen int
	var err error
	if s.codec != nil {
		flags |= uctSpillFlagCustom
		frame, err = s.codec.EncodeBlock(s.encBuf[:0], p.keys, p.vals, pay)
		if err != nil {
			return err
		}
		s.encBuf = frame
		frameLen = len(frame)
		if frameLen == 0 || frameLen > uctSpillMaxFrame {
			return ErrUCTSpillCorrupt
		}
		var hdr [uctSpillHeaderLen]byte
		copy(hdr[0:4], uctSpillMagic)
		binary.LittleEndian.PutUint32(hdr[4:8], uint32(frameLen))
		binary.LittleEndian.PutUint32(hdr[8:12], flags)
		binary.LittleEndian.PutUint32(hdr[12:16], crc32c.Checksum(hdr[0:12]))
		var trl [uctSpillTrailerLen]byte
		binary.LittleEndian.PutUint32(trl[0:4], crc32c.Checksum(frame))
		rollback := func() {
			_ = p.file.Truncate(startOff)
			_, _ = p.file.Seek(startOff, io.SeekStart)
		}
		if n, err := p.file.Write(hdr[:]); err != nil || n != len(hdr) {
			rollback()
			if err != nil {
				return err
			}
			return io.ErrShortWrite
		}
		if n, err := p.file.Write(frame); err != nil || n != len(frame) {
			rollback()
			if err != nil {
				return err
			}
			return io.ErrShortWrite
		}
		if n, err := p.file.Write(trl[:]); err != nil || n != len(trl) {
			rollback()
			if err != nil {
				return err
			}
			return io.ErrShortWrite
		}
	} else {
		// Coalesce header + frame + trailer into one buffer and one Write syscall.
		s.encBuf = slices.Grow(s.encBuf[:0], uctSpillHeaderLen)[:uctSpillHeaderLen]
		s.encBuf = s.encodeBuiltinBlock(s.encBuf, p.keys, p.vals, pay)
		frameLen = len(s.encBuf) - uctSpillHeaderLen
		if frameLen == 0 || frameLen > uctSpillMaxFrame {
			return ErrUCTSpillCorrupt
		}
		copy(s.encBuf[0:4], uctSpillMagic)
		binary.LittleEndian.PutUint32(s.encBuf[4:8], uint32(frameLen))
		binary.LittleEndian.PutUint32(s.encBuf[8:12], flags)
		binary.LittleEndian.PutUint32(s.encBuf[12:16], crc32c.Checksum(s.encBuf[0:12]))
		crc := crc32c.Checksum(s.encBuf[uctSpillHeaderLen:])
		s.encBuf = binary.LittleEndian.AppendUint32(s.encBuf, crc)
		if n, err := p.file.Write(s.encBuf); err != nil || n != len(s.encBuf) {
			_ = p.file.Truncate(startOff)
			_, _ = p.file.Seek(startOff, io.SeekStart)
			if err != nil {
				return err
			}
			return io.ErrShortWrite
		}
	}

	written := int64(uctSpillHeaderLen + frameLen + uctSpillTrailerLen)
	p.fileBytes += written
	s.rawBytes += rawBytes
	s.spilled += uint64(written)
	s.blocks++
	p.blocks++

	s.buffered -= p.bytes
	p.keys = p.keys[:0]
	p.vals = p.vals[:0]
	clear(p.payloads)
	p.payloads = p.payloads[:0]
	p.arena = p.arena[:0]
	p.hasPay = false
	p.bytes = 0
	return nil
}

// Flush compresses and writes all non-empty in-memory partition buffers to disk.
func (s *UCT1RadixSpiller) Flush() error {
	if s.closed {
		return ErrUCTSpillClosed
	}
	for i := range s.parts {
		if err := s.flushPart(i); err != nil {
			return err
		}
	}
	return nil
}

// Stats returns exact spill telemetry including compression ratio and peak RAM.
func (s *UCT1RadixSpiller) Stats() UCT1SpillStats {
	return UCT1SpillStats{
		Partitions:        len(s.parts),
		RowsWritten:       s.rows,
		RawBytes:          s.rawBytes,
		SpilledBytes:      s.spilled,
		BlocksSpilled:     s.blocks,
		PeakBufferedBytes: s.peakBuf,
		MemBudgetBytes:    s.budget,
	}
}

// PartitionCount returns the configured number of radix partitions.
func (s *UCT1RadixSpiller) PartitionCount() int { return len(s.parts) }

// PartitionPath returns the backing file path for partition p (used by corruption tests).
func (s *UCT1RadixSpiller) PartitionPath(p int) string {
	if p < 0 || p >= len(s.parts) {
		return ""
	}
	return s.parts[p].path
}

// ReadPartition flushes partition p if buffered and streams every spilled block
// sequentially through fn, enforcing fail-closed dual CRC32C and bounds checks.
// Slices passed to fn alias reusable scratch buffers and remain valid only during
// the callback.
func (s *UCT1RadixSpiller) ReadPartition(p int, fn func(keys, vals []int64, payloads [][]byte) error) error {
	if s.closed {
		return ErrUCTSpillClosed
	}
	if p < 0 || p >= len(s.parts) || fn == nil {
		return ErrUCTSpillInvalid
	}
	if err := s.flushPart(p); err != nil {
		return err
	}
	part := &s.parts[p]
	if part.file == nil {
		return nil
	}
	if _, err := part.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// Restore append cursor even on mid-stream error so subsequent flushes do not overwrite blocks.
	defer func() {
		_, _ = part.file.Seek(0, io.SeekEnd)
	}()

	var hdr [uctSpillHeaderLen]byte
	var trl [uctSpillTrailerLen]byte
	for {
		_, err := io.ReadFull(part.file, hdr[:])
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return ErrUCTSpillCorrupt
		}
		if string(hdr[0:4]) != uctSpillMagic {
			return ErrUCTSpillCorrupt
		}
		if crc32c.Checksum(hdr[0:12]) != binary.LittleEndian.Uint32(hdr[12:16]) {
			return ErrUCTSpillCorrupt
		}
		frameLenU := binary.LittleEndian.Uint32(hdr[4:8])
		flags := binary.LittleEndian.Uint32(hdr[8:12])
		if flags&^(uctSpillFlagPay|uctSpillFlagCustom) != 0 || frameLenU == 0 || frameLenU > uctSpillMaxFrame {
			return ErrUCTSpillCorrupt
		}
		frameLen := int(frameLenU)
		if cap(s.readBuf) < frameLen {
			s.readBuf = make([]byte, frameLen)
		} else {
			s.readBuf = s.readBuf[:frameLen]
		}
		if _, err := io.ReadFull(part.file, s.readBuf); err != nil {
			return ErrUCTSpillCorrupt
		}
		if _, err := io.ReadFull(part.file, trl[:]); err != nil {
			return ErrUCTSpillCorrupt
		}
		if crc32c.Checksum(s.readBuf) != binary.LittleEndian.Uint32(trl[0:4]) {
			return ErrUCTSpillCorrupt
		}

		var keys, vals []int64
		var pay [][]byte
		if flags&uctSpillFlagCustom != 0 {
			if s.codec == nil {
				return ErrUCTSpillCorrupt
			}
			clear(s.decPay)
			keys, vals, pay, s.decArena, err = s.codec.DecodeBlock(s.readBuf, s.decKeys[:0], s.decVals[:0], s.decPay[:0], s.decArena[:0])
			if err != nil {
				return fmt.Errorf("%w: %v", ErrUCTSpillCorrupt, err)
			}
			s.decKeys, s.decVals, s.decPay = keys, vals, pay
		} else {
			wantPay := flags&uctSpillFlagPay != 0
			keys, vals, pay, err = s.decodeBuiltinBlock(s.readBuf, wantPay)
			if err != nil {
				return err
			}
		}
		if err := fn(keys, vals, pay); err != nil {
			return err
		}
	}
}

// Close closes all open partition files and removes spilled files (and the
// owned temporary directory) immediately. Safe to call multiple times.
func (s *UCT1RadixSpiller) Close() error {
	if s.closed {
		return nil
	}
	s.closed = true
	var firstErr error
	for i := range s.parts {
		p := &s.parts[i]
		if p.file != nil {
			if err := p.file.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
			p.file = nil
		}
		if err := os.Remove(p.path); err != nil && !errors.Is(err, os.ErrNotExist) && firstErr == nil {
			firstErr = err
		}
		p.keys, p.vals, p.payloads, p.arena = nil, nil, nil, nil
	}
	s.encBuf, s.readBuf, s.decKeys, s.decVals, s.decPay, s.decDict, s.decArena = nil, nil, nil, nil, nil, nil, nil
	s.deltaTmp, s.forTmp, s.dictCodes, s.dictList = nil, nil, nil, nil
	s.dictMap.Reset()
	if s.ownsDir && s.dir != "" {
		if err := os.RemoveAll(s.dir); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// --- Built-in zero-cycle MDL-racing columnar block codec (FOR + Delta + Dict) ---

func (s *UCT1RadixSpiller) encodeBuiltinBlock(dst []byte, keys, vals []int64, payloads [][]byte) []byte {
	n := len(keys)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(n))
	dst = s.encodeInt64Col(dst, keys)
	dst = s.encodeInt64Col(dst, vals)
	if len(payloads) > 0 {
		dst = s.encodeBytesCol(dst, payloads)
	}
	return dst
}

func (s *UCT1RadixSpiller) decodeBuiltinBlock(src []byte, wantPay bool) ([]int64, []int64, [][]byte, error) {
	if len(src) < 4 {
		return nil, nil, nil, ErrUCTSpillCorrupt
	}
	n := int(binary.LittleEndian.Uint32(src[0:4]))
	if n < 0 || n > uctSpillMaxFrame/4 {
		return nil, nil, nil, ErrUCTSpillCorrupt
	}
	pos := 4
	var err error
	s.decKeys, pos, err = decodeInt64Col(s.decKeys[:0], src, pos, n)
	if err != nil {
		return nil, nil, nil, err
	}
	s.decVals, pos, err = decodeInt64Col(s.decVals[:0], src, pos, n)
	if err != nil {
		return nil, nil, nil, err
	}
	var pay [][]byte
	if wantPay {
		clear(s.decPay)
		clear(s.decDict)
		pay, s.decDict, s.decArena, pos, err = decodeBytesCol(s.decPay[:0], s.decDict[:0], s.decArena[:0], src, pos, n)
		if err != nil {
			return nil, nil, nil, err
		}
		s.decPay = pay
	}
	if pos != len(src) {
		return nil, nil, nil, ErrUCTSpillCorrupt
	}
	return s.decKeys, s.decVals, pay, nil
}

func (s *UCT1RadixSpiller) encodeInt64Col(dst []byte, vals []int64) []byte {
	n := len(vals)
	if n == 0 {
		return append(dst, colModeRaw)
	}
	minV, maxV := vals[0], vals[0]
	for _, v := range vals[1:] {
		if v < minV {
			minV = v
		}
		if v > maxV {
			maxV = v
		}
	}
	span := uint64(maxV) - uint64(minV)
	bw := bits.Len64(span)
	rawSize := 1 + n*8

	// Candidate 1: FOR + exact bit-width packing.
	forSize := math.MaxInt
	if bw <= 56 {
		packedBytes := (n*bw + 7) >> 3
		forSize = 1 + 8 + 1 + packedBytes
		if forSize < rawSize {
			s.forTmp = s.forTmp[:0]
			s.forTmp = append(s.forTmp, colModeFOR)
			s.forTmp = binary.LittleEndian.AppendUint64(s.forTmp, uint64(minV))
			s.forTmp = append(s.forTmp, uint8(bw))
			s.forTmp = packBitsU64(s.forTmp, vals, minV, bw)
			if bw == 0 && n >= 9 {
				return append(dst, s.forTmp...)
			}
		}
	}

	// Candidate 2: Delta-zigzag + varint.
	s.deltaTmp = s.deltaTmp[:0]
	s.deltaTmp = append(s.deltaTmp, colModeDelta)
	var vbuf [binary.MaxVarintLen64]byte
	prev := int64(0)
	for _, v := range vals {
		d := v - prev
		prev = v
		m := binary.PutVarint(vbuf[:], d)
		s.deltaTmp = append(s.deltaTmp, vbuf[:m]...)
	}
	deltaSize := len(s.deltaTmp)

	if forSize <= deltaSize && forSize < rawSize {
		return append(dst, s.forTmp...)
	}
	if deltaSize < rawSize {
		return append(dst, s.deltaTmp...)
	}
	dst = append(dst, colModeRaw)
	for _, v := range vals {
		dst = binary.LittleEndian.AppendUint64(dst, uint64(v))
	}
	return dst
}

func packBitsU64(dst []byte, vals []int64, base int64, bw int) []byte {
	if bw == 0 {
		return dst
	}
	n := len(vals)
	outLen := (n*bw + 7) >> 3
	start := len(dst)
	dst = slices.Grow(dst, outLen)[:start+outLen]
	clear(dst[start:])
	var acc uint64
	var accBits uint
	pos := start
	for _, v := range vals {
		code := uint64(v) - uint64(base)
		acc |= code << accBits
		accBits += uint(bw)
		for accBits >= 8 {
			dst[pos] = byte(acc)
			pos++
			acc >>= 8
			accBits -= 8
		}
	}
	if accBits > 0 {
		dst[pos] = byte(acc)
	}
	return dst
}

func decodeInt64Col(dst []int64, src []byte, pos, n int) ([]int64, int, error) {
	if pos >= len(src) {
		return dst, pos, ErrUCTSpillCorrupt
	}
	mode := src[pos]
	pos++
	if cap(dst) < n {
		dst = make([]int64, n)
	} else {
		dst = dst[:n]
	}
	if n == 0 {
		if mode != colModeRaw {
			return dst, pos, ErrUCTSpillCorrupt
		}
		return dst, pos, nil
	}
	switch mode {
	case colModeRaw:
		need := n * 8
		if len(src)-pos < need {
			return dst, pos, ErrUCTSpillCorrupt
		}
		for i := range n {
			dst[i] = int64(binary.LittleEndian.Uint64(src[pos+i*8:]))
		}
		return dst, pos + need, nil

	case colModeFOR:
		if len(src)-pos < 9 {
			return dst, pos, ErrUCTSpillCorrupt
		}
		base := binary.LittleEndian.Uint64(src[pos:])
		bw := int(src[pos+8])
		pos += 9
		if bw > 56 {
			return dst, pos, ErrUCTSpillCorrupt
		}
		if bw == 0 {
			for i := range n {
				dst[i] = int64(base)
			}
			return dst, pos, nil
		}
		packedBytes := (n*bw + 7) >> 3
		if len(src)-pos < packedBytes {
			return dst, pos, ErrUCTSpillCorrupt
		}
		mask := (uint64(1) << uint(bw)) - 1
		var acc uint64
		var accBits uint
		cur := pos
		end := pos + packedBytes
		for i := range n {
			for accBits < uint(bw) {
				if cur >= end {
					return dst, pos, ErrUCTSpillCorrupt
				}
				acc |= uint64(src[cur]) << accBits
				cur++
				accBits += 8
			}
			dst[i] = int64(base + (acc & mask))
			acc >>= uint(bw)
			accBits -= uint(bw)
		}
		return dst, end, nil

	case colModeDelta:
		prev := int64(0)
		for i := range n {
			d, m := binary.Varint(src[pos:])
			if m <= 0 {
				return dst, pos, ErrUCTSpillCorrupt
			}
			pos += m
			prev += d
			dst[i] = prev
		}
		return dst, pos, nil

	default:
		return dst, pos, ErrUCTSpillCorrupt
	}
}

func (s *UCT1RadixSpiller) encodeBytesCol(dst []byte, payloads [][]byte) []byte {
	n := len(payloads)
	rawSize := 1
	for _, b := range payloads {
		rawSize += 4 + len(b)
	}
	// Attempt dictionary encoding (capped at 4096 entries) using reusable scratch buffers.
	dict := s.dictList[:0]
	defer func() {
		clear(dict)
		s.dictList = dict[:0]
	}()
	if cap(s.dictCodes) < n {
		s.dictCodes = make([]uint16, n)
	}
	codes := s.dictCodes[:n]
	s.dictMap.Reset()
	dictBytes := 0
	okDict := true
	for i, b := range payloads {
		code, exists := s.dictMap.Get(b)
		if !exists {
			if len(dict) >= 4096 || (len(dict) >= 64 && len(dict)*2 > n) {
				okDict = false
				break
			}
			code = uint16(len(dict))
			dict = append(dict, b)
			s.dictMap.Put(b, code)
			dictBytes += 4 + len(b)
		}
		codes[i] = code
	}
	if okDict {
		codeW := 1
		if len(dict) > 256 {
			codeW = 2
		}
		dictSize := 1 + 4 + dictBytes + 1 + n*codeW
		if dictSize < rawSize {
			dst = append(dst, colModeDict)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(dict)))
			for _, d := range dict {
				dst = binary.LittleEndian.AppendUint32(dst, uint32(len(d)))
				dst = append(dst, d...)
			}
			dst = append(dst, uint8(codeW))
			if codeW == 1 {
				for _, c := range codes {
					dst = append(dst, byte(c))
				}
			} else {
				for _, c := range codes {
					dst = binary.LittleEndian.AppendUint16(dst, c)
				}
			}
			return dst
		}
	}
	dst = append(dst, colModeRaw)
	for _, b := range payloads {
		dst = binary.LittleEndian.AppendUint32(dst, uint32(len(b)))
		dst = append(dst, b...)
	}
	return dst
}

func decodeLenPrefixedBytes(dst [][]byte, arena, src []byte, pos, count int) ([][]byte, []byte, int, error) {
	if cap(dst) < count {
		dst = make([][]byte, count)
	} else {
		dst = dst[:count]
	}
	for i := range count {
		if len(src)-pos < 4 {
			return dst, arena, pos, ErrUCTSpillCorrupt
		}
		l := int(binary.LittleEndian.Uint32(src[pos:]))
		pos += 4
		if l < 0 || len(src)-pos < l {
			return dst, arena, pos, ErrUCTSpillCorrupt
		}
		start := len(arena)
		arena = append(arena, src[pos:pos+l]...)
		dst[i] = arena[start : start+l]
		pos += l
	}
	return dst, arena, pos, nil
}

func decodeBytesCol(dst, dictScratch [][]byte, arena, src []byte, pos, n int) ([][]byte, [][]byte, []byte, int, error) {
	if pos >= len(src) {
		return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
	}
	mode := src[pos]
	pos++
	switch mode {
	case colModeRaw:
		var err error
		dst, arena, pos, err = decodeLenPrefixedBytes(dst, arena, src, pos, n)
		return dst, dictScratch, arena, pos, err

	case colModeDict:
		if len(src)-pos < 4 {
			return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
		}
		dc := int(binary.LittleEndian.Uint32(src[pos:]))
		pos += 4
		if dc < 0 || dc > 4096 {
			return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
		}
		var err error
		dictScratch, arena, pos, err = decodeLenPrefixedBytes(dictScratch[:0], arena, src, pos, dc)
		if err != nil {
			return dst, dictScratch, arena, pos, err
		}
		if pos >= len(src) {
			return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
		}
		codeW := int(src[pos])
		pos++
		if codeW != 1 && codeW != 2 || len(src)-pos < n*codeW {
			return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
		}
		if cap(dst) < n {
			dst = make([][]byte, n)
		} else {
			dst = dst[:n]
		}
		for i := range n {
			var c int
			if codeW == 1 {
				c = int(src[pos+i])
			} else {
				c = int(binary.LittleEndian.Uint16(src[pos+i*2:]))
			}
			if c >= dc {
				return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
			}
			dst[i] = dictScratch[c]
		}
		return dst, dictScratch, arena, pos + n*codeW, nil

	default:
		return dst, dictScratch, arena, pos, ErrUCTSpillCorrupt
	}
}
