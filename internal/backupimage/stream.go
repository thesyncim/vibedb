package backupimage

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"

	"github.com/pierrec/lz4/v4"
)

const (
	streamMagic0 = 'B'
	streamMagic1 = 'K'
	streamMagic2 = 'I'
	streamMagic3 = '1'
	streamVer    = uint8(1)

	streamHeaderLen  = 24
	chunkHeaderLen   = 12
	chunkCRCLen      = 4
	eofTrailerBody   = 24 // chunkCount(8) + totalRawBytes(8) + totalRawCRC(4) + trailerCRC(4)
	eofTrailerLen    = chunkHeaderLen + eofTrailerBody
	chunkFlagLZ4     = uint8(1 << 0)
	minChunkShift    = uint16(12) // 4 KiB
	maxChunkShift    = uint16(22) // 4 MiB
	defaultChunkShft = uint16(16) // 64 KiB

	// DefaultChunkBytes is the default chunk size for streaming backups.
	DefaultChunkBytes = 1 << defaultChunkShft
	// MinChunkBytes is the smallest permitted chunk size.
	MinChunkBytes = 1 << minChunkShift
	// MaxChunkBytes is the largest permitted chunk size (decompression-bomb cap).
	MaxChunkBytes = 1 << maxChunkShift
)

var (
	castagnoliTable = crc32c.Table

	// ErrCorrupt is returned on magic, version, CRC32C, flag, bounds, or LZ4 failure.
	ErrCorrupt = errors.New("backupimage: corrupt BKI1 backup stream")
	// ErrTruncated is returned when a stream ends before a valid EOF trailer.
	ErrTruncated = errors.New("backupimage: truncated BKI1 backup stream")
	// ErrInvalidConfig is returned when Options specifies an invalid chunk size.
	ErrInvalidConfig = errors.New("backupimage: invalid BKI1 chunk configuration")
	// ErrTooLarge is returned when a chunk exceeds the configured maximum size.
	ErrTooLarge = errors.New("backupimage: chunk exceeds configured BKI1 chunk size")
)

// Options configures chunk sizing and compression behavior for BKI1 streams.
type Options struct {
	ChunkBytes         int  // Must be a power of 2 in [MinChunkBytes, MaxChunkBytes]; 0 uses DefaultChunkBytes.
	DisableCompression bool // If true, writes raw CRC32C-framed chunks (useful for A/B baselines).
}

func normalizeOptions(opts Options) (chunkSize int, chunkShift uint16, err error) {
	if opts.ChunkBytes == 0 {
		return DefaultChunkBytes, defaultChunkShft, nil
	}
	if opts.ChunkBytes < MinChunkBytes || opts.ChunkBytes > MaxChunkBytes {
		return 0, 0, ErrInvalidConfig
	}
	if opts.ChunkBytes&(opts.ChunkBytes-1) != 0 {
		return 0, 0, ErrInvalidConfig
	}
	shift := uint16(0)
	for v := opts.ChunkBytes; v > 1; v >>= 1 {
		shift++
	}
	return opts.ChunkBytes, shift, nil
}

// StreamStats summarizes encoded or decoded BKI1 stream bytes and compression.
type StreamStats struct {
	Chunks           uint64
	CompressedChunks uint64
	RawBytes         uint64
	StoredBytes      uint64
}

// Ratio returns RawBytes / StoredBytes (or 1 when StoredBytes == 0).
func (s StreamStats) Ratio() float64 {
	if s.StoredBytes == 0 {
		return 1
	}
	return float64(s.RawBytes) / float64(s.StoredBytes)
}

// Codec holds caller-owned reusable LZ4 compression and framing scratch for
// zero-allocation chunk and full-buffer BKI1 encoding/decoding.
type Codec struct {
	chunkSize    int
	chunkShift   uint16
	disableLZ4   bool
	comp         lz4.Compressor
	compBuf      []byte
	rawBuf       []byte
	hdrBuf       [chunkHeaderLen]byte
	streamHdrBuf [streamHeaderLen]byte
	trailerBuf   [eofTrailerLen]byte
}

// NewCodec allocates a reusable Codec for the given options.
func NewCodec(opts Options) (*Codec, error) {
	sz, shift, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	return &Codec{
		chunkSize:  sz,
		chunkShift: shift,
		disableLZ4: opts.DisableCompression,
		compBuf:    make([]byte, lz4.CompressBlockBound(sz)),
		rawBuf:     make([]byte, sz),
	}, nil
}

// ChunkSize returns the configured maximum raw chunk size in bytes.
func (c *Codec) ChunkSize() int {
	return c.chunkSize
}

func (c *Codec) ensureCompBuf(rawLen int) {
	need := lz4.CompressBlockBound(rawLen)
	if cap(c.compBuf) < need {
		c.compBuf = make([]byte, need)
	}
	c.compBuf = c.compBuf[:need]
}

// EncodeChunkInto frames one non-empty raw chunk (len <= ChunkSize) into dst
// with optional LZ4 compression (auto-skipped if not strictly smaller) and a
// Castagnoli CRC32C trailer. Zero allocations when dst has sufficient capacity.
func (c *Codec) EncodeChunkInto(dst, raw []byte) ([]byte, bool, error) {
	if len(raw) == 0 || len(raw) > c.chunkSize {
		return dst, false, ErrTooLarge
	}
	payload := raw
	flags := uint8(0)
	compressed := false
	if !c.disableLZ4 {
		c.ensureCompBuf(len(raw))
		n, err := c.comp.CompressBlock(raw, c.compBuf)
		if err == nil && n > 0 && n < len(raw) {
			payload = c.compBuf[:n]
			flags = chunkFlagLZ4
			compressed = true
		}
	}
	binary.LittleEndian.PutUint32(c.hdrBuf[0:4], uint32(len(raw)))
	binary.LittleEndian.PutUint32(c.hdrBuf[4:8], uint32(len(payload)))
	c.hdrBuf[8] = flags
	c.hdrBuf[9], c.hdrBuf[10], c.hdrBuf[11] = 0, 0, 0
	crc := crc32.Update(0, castagnoliTable, c.hdrBuf[:])
	crc = crc32.Update(crc, castagnoliTable, payload)
	dst = append(dst, c.hdrBuf[:]...)
	dst = append(dst, payload...)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, compressed, nil
}

// DecodeChunkInto validates and decodes one BKI1 chunk payload into dst
// (appending rawLen bytes). Fails closed on CRC32C mismatch, invalid flags,
// decompression-bomb sizes, or corrupt LZ4 bytes.
func (c *Codec) DecodeChunkInto(dst []byte, hdr [chunkHeaderLen]byte, payload []byte, wantCRC uint32) ([]byte, error) {
	c.hdrBuf = hdr
	rawLen := binary.LittleEndian.Uint32(c.hdrBuf[0:4])
	storedLen := binary.LittleEndian.Uint32(c.hdrBuf[4:8])
	flags := c.hdrBuf[8]
	if c.hdrBuf[9] != 0 || c.hdrBuf[10] != 0 || c.hdrBuf[11] != 0 {
		return dst, ErrCorrupt
	}
	if flags&^chunkFlagLZ4 != 0 {
		return dst, ErrCorrupt
	}
	if rawLen == 0 || int(rawLen) > c.chunkSize || storedLen == 0 || int(storedLen) != len(payload) {
		return dst, ErrCorrupt
	}
	gotCRC := crc32.Update(0, castagnoliTable, c.hdrBuf[:])
	gotCRC = crc32.Update(gotCRC, castagnoliTable, payload)
	if gotCRC != wantCRC {
		return dst, ErrCorrupt
	}
	if flags&chunkFlagLZ4 == 0 {
		if storedLen != rawLen {
			return dst, ErrCorrupt
		}
		return append(dst, payload...), nil
	}
	if storedLen >= rawLen {
		return dst, ErrCorrupt
	}
	start := len(dst)
	need := start + int(rawLen)
	if cap(dst) < need {
		grown := make([]byte, need)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:need]
	}
	n, err := lz4.UncompressBlock(payload, dst[start:need])
	if err != nil || n != int(rawLen) {
		return dst[:start], ErrCorrupt
	}
	return dst[:need], nil
}

func (c *Codec) appendStreamHeader(dst []byte, rawTotal uint64) []byte {
	hdr := &c.streamHdrBuf
	clear(hdr[:])
	hdr[0], hdr[1], hdr[2], hdr[3] = streamMagic0, streamMagic1, streamMagic2, streamMagic3
	hdr[4] = streamVer
	binary.LittleEndian.PutUint16(hdr[6:8], c.chunkShift)
	binary.LittleEndian.PutUint64(hdr[8:16], rawTotal)
	crc := crc32.Update(0, castagnoliTable, hdr[:20])
	binary.LittleEndian.PutUint32(hdr[20:24], crc)
	return append(dst, hdr[:]...)
}

func (c *Codec) parseStreamHeader(raw []byte) (chunkSize int, rawTotal uint64, err error) {
	if len(raw) < streamHeaderLen {
		return 0, 0, ErrTruncated
	}
	hdr := &c.streamHdrBuf
	copy(hdr[:], raw[:streamHeaderLen])
	if hdr[0] != streamMagic0 || hdr[1] != streamMagic1 || hdr[2] != streamMagic2 || hdr[3] != streamMagic3 {
		return 0, 0, ErrCorrupt
	}
	if hdr[4] != streamVer || hdr[5] != 0 {
		return 0, 0, ErrCorrupt
	}
	shift := binary.LittleEndian.Uint16(hdr[6:8])
	if shift < minChunkShift || shift > maxChunkShift {
		return 0, 0, ErrCorrupt
	}
	if binary.LittleEndian.Uint32(hdr[16:20]) != 0 {
		return 0, 0, ErrCorrupt
	}
	wantCRC := binary.LittleEndian.Uint32(hdr[20:24])
	if crc32.Update(0, castagnoliTable, hdr[:20]) != wantCRC {
		return 0, 0, ErrCorrupt
	}
	return 1 << shift, binary.LittleEndian.Uint64(hdr[8:16]), nil
}

func (c *Codec) appendEOFTrailer(dst []byte, stats StreamStats, totalRawCRC uint32) []byte {
	tr := &c.trailerBuf
	clear(tr[:])
	// First 12 bytes are zero sentinel chunk header (rawLen=0, storedLen=0, flags=0, pad=0).
	binary.LittleEndian.PutUint64(tr[chunkHeaderLen:chunkHeaderLen+8], stats.Chunks)
	binary.LittleEndian.PutUint64(tr[chunkHeaderLen+8:chunkHeaderLen+16], stats.RawBytes)
	binary.LittleEndian.PutUint32(tr[chunkHeaderLen+16:chunkHeaderLen+20], totalRawCRC)
	crc := crc32.Update(0, castagnoliTable, tr[:eofTrailerLen-4])
	binary.LittleEndian.PutUint32(tr[eofTrailerLen-4:eofTrailerLen], crc)
	return append(dst, tr[:]...)
}

func (c *Codec) verifyEOFTrailer(raw []byte, stats StreamStats, totalRawCRC uint32) error {
	if len(raw) < eofTrailerLen {
		return ErrTruncated
	}
	tr := &c.trailerBuf
	copy(tr[:], raw[:eofTrailerLen])
	for _, b := range tr[:chunkHeaderLen] {
		if b != 0 {
			return ErrCorrupt
		}
	}
	wantCRC := binary.LittleEndian.Uint32(tr[eofTrailerLen-4 : eofTrailerLen])
	gotCRC := crc32.Update(0, castagnoliTable, tr[:eofTrailerLen-4])
	if gotCRC != wantCRC {
		return ErrCorrupt
	}
	chunks := binary.LittleEndian.Uint64(tr[chunkHeaderLen : chunkHeaderLen+8])
	rawBytes := binary.LittleEndian.Uint64(tr[chunkHeaderLen+8 : chunkHeaderLen+16])
	rawCRC := binary.LittleEndian.Uint32(tr[chunkHeaderLen+16 : chunkHeaderLen+20])
	if chunks != stats.Chunks || rawBytes != stats.RawBytes || rawCRC != totalRawCRC {
		return ErrCorrupt
	}
	return nil
}

// EncodeAllInto encodes src as a complete BKI1 stream appended to dst using
// reusable codec scratch. Zero allocations when dst is pre-sized.
func (c *Codec) EncodeAllInto(dst, src []byte) ([]byte, StreamStats, error) {
	start := len(dst)
	dst = c.appendStreamHeader(dst, uint64(len(src)))
	var stats StreamStats
	var totalRawCRC uint32
	for off := 0; off < len(src); {
		end := off + c.chunkSize
		if end > len(src) {
			end = len(src)
		}
		chunk := src[off:end]
		var compressed bool
		var err error
		dst, compressed, err = c.EncodeChunkInto(dst, chunk)
		if err != nil {
			return dst[:start], StreamStats{}, err
		}
		totalRawCRC = crc32.Update(totalRawCRC, castagnoliTable, chunk)
		stats.Chunks++
		if compressed {
			stats.CompressedChunks++
		}
		stats.RawBytes += uint64(len(chunk))
		off = end
	}
	dst = c.appendEOFTrailer(dst, stats, totalRawCRC)
	stats.StoredBytes = uint64(len(dst) - start)
	return dst, stats, nil
}

// DecodeAllInto validates and decodes a complete BKI1 stream from src into dst
// (appending the exact decoded bytes). Rejects truncation, trailing bytes, bad
// CRCs, invalid flags, and mismatched totals. Zero allocations when dst is pre-sized.
func (c *Codec) DecodeAllInto(dst, src []byte) ([]byte, StreamStats, error) {
	if len(src) < streamHeaderLen+eofTrailerLen {
		return dst, StreamStats{}, ErrTruncated
	}
	chunkSize, expectedTotal, err := c.parseStreamHeader(src[:streamHeaderLen])
	if err != nil {
		return dst, StreamStats{}, err
	}
	prevChunkSize := c.chunkSize
	c.chunkSize = chunkSize
	defer func() { c.chunkSize = prevChunkSize }()

	start := len(dst)
	pos := streamHeaderLen
	var stats StreamStats
	var totalRawCRC uint32
	for {
		if pos+chunkHeaderLen > len(src) {
			return dst[:start], StreamStats{}, ErrTruncated
		}
		var chdr [chunkHeaderLen]byte
		copy(chdr[:], src[pos:pos+chunkHeaderLen])
		rawLen := binary.LittleEndian.Uint32(chdr[0:4])
		if rawLen == 0 {
			if pos+eofTrailerLen > len(src) {
				return dst[:start], StreamStats{}, ErrTruncated
			}
			if err := c.verifyEOFTrailer(src[pos:pos+eofTrailerLen], stats, totalRawCRC); err != nil {
				return dst[:start], StreamStats{}, err
			}
			pos += eofTrailerLen
			if expectedTotal != 0 && stats.RawBytes != expectedTotal {
				return dst[:start], StreamStats{}, ErrCorrupt
			}
			if pos != len(src) {
				return dst[:start], StreamStats{}, ErrCorrupt
			}
			stats.StoredBytes = uint64(len(src))
			return dst, stats, nil
		}
		pos += chunkHeaderLen
		storedLen := binary.LittleEndian.Uint32(chdr[4:8])
		if uint64(pos)+uint64(storedLen)+chunkCRCLen > uint64(len(src)) {
			return dst[:start], StreamStats{}, ErrTruncated
		}
		payload := src[pos : pos+int(storedLen)]
		pos += int(storedLen)
		wantCRC := binary.LittleEndian.Uint32(src[pos : pos+chunkCRCLen])
		pos += chunkCRCLen

		prev := len(dst)
		dst, err = c.DecodeChunkInto(dst, chdr, payload, wantCRC)
		if err != nil {
			return dst[:start], StreamStats{}, err
		}
		totalRawCRC = crc32.Update(totalRawCRC, castagnoliTable, dst[prev:])
		stats.Chunks++
		if chdr[8]&chunkFlagLZ4 != 0 {
			stats.CompressedChunks++
		}
		stats.RawBytes += uint64(rawLen)
	}
}

// StreamWriter encodes an arbitrary byte stream into framed BKI1 chunks with
// O(chunkSize) RAM and reusable buffers across backups.
type StreamWriter struct {
	w           io.Writer
	codec       *Codec
	rawBuf      []byte
	rawPos      int
	frameBuf    []byte
	stats       StreamStats
	totalRawCRC uint32
	headerWrote bool
	closed      bool
	stickyErr   error
}

// NewStreamWriter constructs a streaming BKI1 writer targeting w.
func NewStreamWriter(w io.Writer, opts Options) (*StreamWriter, error) {
	codec, err := NewCodec(opts)
	if err != nil {
		return nil, err
	}
	sw := &StreamWriter{
		codec:    codec,
		rawBuf:   make([]byte, codec.chunkSize),
		frameBuf: make([]byte, 0, streamHeaderLen+chunkHeaderLen+codec.chunkSize+chunkCRCLen+eofTrailerLen),
	}
	if w != nil {
		sw.w = w
	}
	return sw, nil
}

// Reset rebinds sw to a new destination writer while retaining all internal buffers.
func (sw *StreamWriter) Reset(w io.Writer) {
	sw.w = w
	sw.rawPos = 0
	sw.frameBuf = sw.frameBuf[:0]
	sw.stats = StreamStats{}
	sw.totalRawCRC = 0
	sw.headerWrote = false
	sw.closed = false
	sw.stickyErr = nil
}

func (sw *StreamWriter) ensureHeader() error {
	if sw.headerWrote {
		return nil
	}
	sw.frameBuf = sw.codec.appendStreamHeader(sw.frameBuf[:0], 0)
	if err := writeAll(sw.w, sw.frameBuf); err != nil {
		sw.stickyErr = err
		return err
	}
	sw.stats.StoredBytes += uint64(len(sw.frameBuf))
	sw.headerWrote = true
	return nil
}

func (sw *StreamWriter) flushChunk(chunk []byte) error {
	if len(chunk) == 0 {
		return nil
	}
	if err := sw.ensureHeader(); err != nil {
		return err
	}
	var compressed bool
	var err error
	sw.frameBuf, compressed, err = sw.codec.EncodeChunkInto(sw.frameBuf[:0], chunk)
	if err != nil {
		sw.stickyErr = err
		return err
	}
	if err := writeAll(sw.w, sw.frameBuf); err != nil {
		sw.stickyErr = err
		return err
	}
	sw.totalRawCRC = crc32.Update(sw.totalRawCRC, castagnoliTable, chunk)
	sw.stats.Chunks++
	if compressed {
		sw.stats.CompressedChunks++
	}
	sw.stats.RawBytes += uint64(len(chunk))
	sw.stats.StoredBytes += uint64(len(sw.frameBuf))
	return nil
}

// Write appends p to the BKI1 stream, flushing full chunks immediately.
func (sw *StreamWriter) Write(p []byte) (int, error) {
	if sw.closed {
		return 0, io.ErrClosedPipe
	}
	if sw.stickyErr != nil {
		return 0, sw.stickyErr
	}
	written := 0
	for len(p) > 0 {
		// Fast path: flush directly from caller slice when buffer is empty and p holds >= 1 full chunk.
		if sw.rawPos == 0 && len(p) >= sw.codec.chunkSize {
			chunk := p[:sw.codec.chunkSize]
			if err := sw.flushChunk(chunk); err != nil {
				return written, err
			}
			p = p[sw.codec.chunkSize:]
			written += sw.codec.chunkSize
			continue
		}
		n := copy(sw.rawBuf[sw.rawPos:], p)
		sw.rawPos += n
		p = p[n:]
		written += n
		if sw.rawPos == sw.codec.chunkSize {
			if err := sw.flushChunk(sw.rawBuf[:sw.rawPos]); err != nil {
				return written, err
			}
			sw.rawPos = 0
		}
	}
	return written, nil
}

// Close flushes any remaining buffered bytes and writes the authenticated EOF trailer.
func (sw *StreamWriter) Close() error {
	if sw.closed {
		return sw.stickyErr
	}
	sw.closed = true
	if sw.stickyErr != nil {
		return sw.stickyErr
	}
	if err := sw.ensureHeader(); err != nil {
		return err
	}
	if sw.rawPos > 0 {
		if err := sw.flushChunk(sw.rawBuf[:sw.rawPos]); err != nil {
			return err
		}
		sw.rawPos = 0
	}
	sw.frameBuf = sw.codec.appendEOFTrailer(sw.frameBuf[:0], sw.stats, sw.totalRawCRC)
	if err := writeAll(sw.w, sw.frameBuf); err != nil {
		sw.stickyErr = err
		return err
	}
	sw.stats.StoredBytes += uint64(len(sw.frameBuf))
	return nil
}

// Stats returns the accumulated stream metrics.
func (sw *StreamWriter) Stats() StreamStats {
	return sw.stats
}

// StreamReader verifies and decodes a BKI1 stream with O(chunkSize) RAM and
// reusable scratch buffers.
type StreamReader struct {
	r           io.Reader
	codec       *Codec
	payloadBuf  []byte
	rawBuf      []byte
	rawPos      int
	rawEnd      int
	expectedRaw uint64
	stats       StreamStats
	totalRawCRC uint32
	headerRead  bool
	eof         bool
	stickyErr   error
	extraBuf    [1]byte
}

// NewStreamReader constructs a streaming BKI1 reader over r.
func NewStreamReader(r io.Reader) (*StreamReader, error) {
	return &StreamReader{
		r:     r,
		codec: &Codec{chunkSize: DefaultChunkBytes},
	}, nil
}

// Reset rebinds sr to a new source reader while retaining internal buffers.
func (sr *StreamReader) Reset(r io.Reader) {
	sr.r = r
	sr.rawPos = 0
	sr.rawEnd = 0
	sr.expectedRaw = 0
	sr.stats = StreamStats{}
	sr.totalRawCRC = 0
	sr.headerRead = false
	sr.eof = false
	sr.stickyErr = nil
}

func (sr *StreamReader) readHeader() error {
	if _, err := io.ReadFull(sr.r, sr.codec.streamHdrBuf[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return ErrTruncated
		}
		return err
	}
	chunkSize, expectedRaw, err := sr.codec.parseStreamHeader(sr.codec.streamHdrBuf[:])
	if err != nil {
		return err
	}
	sr.codec.chunkSize = chunkSize
	sr.expectedRaw = expectedRaw
	if cap(sr.rawBuf) < chunkSize {
		sr.rawBuf = make([]byte, chunkSize)
	}
	if cap(sr.payloadBuf) < chunkSize+chunkCRCLen {
		sr.payloadBuf = make([]byte, chunkSize+chunkCRCLen)
	}
	sr.stats.StoredBytes += streamHeaderLen
	sr.headerRead = true
	return nil
}

func (sr *StreamReader) nextChunk() error {
	if !sr.headerRead {
		if err := sr.readHeader(); err != nil {
			return err
		}
	}
	if _, err := io.ReadFull(sr.r, sr.codec.trailerBuf[:chunkHeaderLen]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return ErrTruncated
		}
		return err
	}
	chdr := sr.codec.hdrBuf
	copy(chdr[:], sr.codec.trailerBuf[:chunkHeaderLen])
	rawLen := binary.LittleEndian.Uint32(chdr[0:4])
	if rawLen == 0 {
		if _, err := io.ReadFull(sr.r, sr.codec.trailerBuf[chunkHeaderLen:eofTrailerLen]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return ErrTruncated
			}
			return err
		}
		if err := sr.codec.verifyEOFTrailer(sr.codec.trailerBuf[:], sr.stats, sr.totalRawCRC); err != nil {
			return err
		}
		if sr.expectedRaw != 0 && sr.stats.RawBytes != sr.expectedRaw {
			return ErrCorrupt
		}
		// Reject any trailing bytes after the authenticated EOF trailer.
		if n, err := sr.r.Read(sr.extraBuf[:]); n > 0 {
			return ErrCorrupt
		} else if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		sr.stats.StoredBytes += eofTrailerLen
		sr.eof = true
		return io.EOF
	}
	storedLen := binary.LittleEndian.Uint32(chdr[4:8])
	if storedLen == 0 || int(storedLen) > sr.codec.chunkSize {
		return ErrCorrupt
	}
	need := int(storedLen) + chunkCRCLen
	if _, err := io.ReadFull(sr.r, sr.payloadBuf[:need]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return ErrTruncated
		}
		return err
	}
	payload := sr.payloadBuf[:storedLen]
	wantCRC := binary.LittleEndian.Uint32(sr.payloadBuf[storedLen:need])
	decoded, err := sr.codec.DecodeChunkInto(sr.rawBuf[:0], chdr, payload, wantCRC)
	if err != nil {
		return err
	}
	sr.rawBuf = decoded
	sr.rawPos = 0
	sr.rawEnd = len(decoded)
	sr.totalRawCRC = crc32.Update(sr.totalRawCRC, castagnoliTable, decoded)
	sr.stats.Chunks++
	if chdr[8]&chunkFlagLZ4 != 0 {
		sr.stats.CompressedChunks++
	}
	sr.stats.RawBytes += uint64(len(decoded))
	sr.stats.StoredBytes += uint64(chunkHeaderLen + need)
	return nil
}

// Read copies verified, decompressed bytes into p.
func (sr *StreamReader) Read(p []byte) (int, error) {
	if sr.stickyErr != nil {
		return 0, sr.stickyErr
	}
	if sr.eof {
		return 0, io.EOF
	}
	if sr.rawPos >= sr.rawEnd {
		if err := sr.nextChunk(); err != nil {
			if !errors.Is(err, io.EOF) {
				sr.stickyErr = err
			}
			return 0, err
		}
	}
	n := copy(p, sr.rawBuf[sr.rawPos:sr.rawEnd])
	sr.rawPos += n
	return n, nil
}

// Stats returns the accumulated decoded stream metrics.
func (sr *StreamReader) Stats() StreamStats {
	return sr.stats
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}
