package pitr

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/memlife"
)

const (
	segmentFormatVersion = uint8(1)

	// SegmentHeaderSize is the fixed binary header length in bytes.
	SegmentHeaderSize = 92
	// SegmentChecksumSize is the trailing SHA-256 digest length in bytes.
	SegmentChecksumSize = sha256.Size
	// MinSegmentSize is the minimum valid encoded segment length (header + checksum).
	MinSegmentSize = SegmentHeaderSize + SegmentChecksumSize

	// DefaultMaxDecompressedSize caps LZ4 decompression to prevent decompression-bomb OOM.
	DefaultMaxDecompressedSize = 64 * 1024 * 1024

	// DefaultOutputSegmentBytes caps the uncompressed payload size of each VPIT
	// segment emitted by ExportToDir and RestoreToPointInTime so multi-gigabyte
	// restores/exports run in O(1) memory and every output segment stays safely
	// below DefaultMaxDecompressedSize (<= DefaultMaxDecompressedSize/2).
	DefaultOutputSegmentBytes = 32 * 1024 * 1024

	// maxRecordFramingBytes is the worst-case delta-varint framing overhead for one
	// WALRecord: 4 varints (<= 10B each) + 1B kind = 41 bytes.
	maxRecordFramingBytes = 41

	maxPooledDecompressBuf = 4 * 1024 * 1024
)

var segmentMagic = [4]byte{'V', 'P', 'I', 'T'}

// CompressionKind identifies the payload compression algorithm for a WAL segment.
type CompressionKind uint8

const (
	CompressionNone CompressionKind = 0
	CompressionLZ4  CompressionKind = 1

	// DefaultCompression is the default segment compression algorithm (LZ4 block).
	DefaultCompression = CompressionLZ4
)

// RecordKind identifies the mutation type of a WAL record.
type RecordKind uint8

const (
	RecordPut    RecordKind = 1
	RecordDelete RecordKind = 2
	// RecordGap marks Raft log indexes that left the source log before they
	// were archived. Its key is GapKey(group) and its value EncodeGap(from, to).
	RecordGap RecordKind = 3
)

func validRecordKind(kind RecordKind) bool {
	return kind == RecordPut || kind == RecordDelete || kind == RecordGap
}

// WALRecord represents a single archived WAL mutation.
// When yielded by SegmentDecoder.Decode, Key and Value alias the decoder's
// backing buffer and must be copied if retained beyond the callback.
type WALRecord struct {
	LSN               uint64
	TimestampUnixNano int64
	Kind              RecordKind
	Key               []byte
	Value             []byte
}

// SegmentHeader holds the decoded metadata from a binary WAL segment header.
type SegmentHeader struct {
	Version           uint8
	Compression       CompressionKind
	SegmentID         uint64
	FirstLSN          uint64
	LastLSN           uint64
	MinTimestamp      int64
	MaxTimestamp      int64
	PrevSegmentSHA256 [32]byte
	RecordCount       uint32
	PayloadLen        uint32
	UncompressedLen   uint32
}

// SegmentEncoder encodes WAL records into a compact, SHA-256-verified binary segment
// using delta-varint record framing and optional LZ4 block compression.
// A SegmentEncoder is reusable across segments via Reset to avoid per-segment heap allocations.
type SegmentEncoder struct {
	segmentID    uint64
	prevSHA256   [32]byte
	compression  CompressionKind
	firstLSN     uint64
	lastLSN      uint64
	lastTS       int64
	minTimestamp int64
	maxTimestamp int64
	recordCount  uint32

	rawBuf  []byte
	outBuf  []byte
	compBuf []byte
	lz4Comp *lz4.Compressor
}

// NewSegmentEncoder creates a reusable SegmentEncoder.
func NewSegmentEncoder() *SegmentEncoder {
	return &SegmentEncoder{}
}

// Reset prepares the encoder for a new WAL segment while retaining backing buffers.
func (e *SegmentEncoder) Reset(segmentID uint64, prevSHA256 [32]byte, compression CompressionKind) {
	e.segmentID = segmentID
	e.prevSHA256 = prevSHA256
	e.compression = compression
	e.firstLSN = 0
	e.lastLSN = 0
	e.lastTS = 0
	e.minTimestamp = 0
	e.maxTimestamp = 0
	e.recordCount = 0
	e.rawBuf = e.rawBuf[:0]
	e.outBuf = e.outBuf[:0]
	e.compBuf = e.compBuf[:0]
}

// RecordCount returns the number of records buffered in the current segment.
func (e *SegmentEncoder) RecordCount() uint32 {
	return e.recordCount
}

// UncompressedSize returns the current buffered uncompressed payload size in bytes.
func (e *SegmentEncoder) UncompressedSize() int {
	return len(e.rawBuf)
}

func recordEncodedSizeUpperBound(rec WALRecord) int {
	return maxRecordFramingBytes + len(rec.Key) + len(rec.Value)
}

// AppendRecord appends a single WAL record to the segment buffer using delta-varint
// framing with zero per-record heap allocations once the underlying buffer has capacity.
func (e *SegmentEncoder) AppendRecord(rec WALRecord) error {
	if rec.LSN == 0 {
		return fmt.Errorf("%w: record LSN must be > 0", ErrCorrupted)
	}
	if !validRecordKind(rec.Kind) {
		return fmt.Errorf("%w: invalid record kind %d", ErrCorrupted, rec.Kind)
	}
	if e.recordCount > 0 {
		if rec.LSN <= e.lastLSN {
			return fmt.Errorf("%w: non-monotonic LSN %d after %d", ErrCorrupted, rec.LSN, e.lastLSN)
		}
		if rec.LSN != e.lastLSN+1 {
			return fmt.Errorf("%w: non-contiguous LSN %d after %d", ErrLSNGap, rec.LSN, e.lastLSN)
		}
	}
	if uint64(len(rec.Key)) > uint64(^uint32(0)) || uint64(len(rec.Value)) > uint64(^uint32(0)) {
		return fmt.Errorf("%w: record key or value exceeds uint32 length", ErrCorrupted)
	}
	if e.recordCount == ^uint32(0) {
		return fmt.Errorf("%w: segment record count exceeds uint32", ErrCorrupted)
	}

	lsnDelta := rec.LSN - e.lastLSN
	tsDelta := rec.TimestampUnixNano - e.lastTS

	if e.recordCount == 0 {
		e.firstLSN = rec.LSN
		e.minTimestamp = rec.TimestampUnixNano
		e.maxTimestamp = rec.TimestampUnixNano
	} else {
		if rec.TimestampUnixNano < e.minTimestamp {
			e.minTimestamp = rec.TimestampUnixNano
		}
		if rec.TimestampUnixNano > e.maxTimestamp {
			e.maxTimestamp = rec.TimestampUnixNano
		}
	}
	e.lastLSN = rec.LSN
	e.lastTS = rec.TimestampUnixNano
	e.recordCount++

	e.rawBuf = binary.AppendUvarint(e.rawBuf, lsnDelta)
	e.rawBuf = binary.AppendVarint(e.rawBuf, tsDelta)
	e.rawBuf = append(e.rawBuf, byte(rec.Kind))
	e.rawBuf = binary.AppendUvarint(e.rawBuf, uint64(len(rec.Key)))
	e.rawBuf = binary.AppendUvarint(e.rawBuf, uint64(len(rec.Value)))
	e.rawBuf = append(e.rawBuf, rec.Key...)
	e.rawBuf = append(e.rawBuf, rec.Value...)
	return nil
}

// Finalize encodes the header, payload (optionally LZ4-compressed), and trailing SHA-256 digest.
// If CompressionLZ4 is requested but the payload does not shrink, Finalize automatically stores
// the segment uncompressed (CompressionNone) to avoid expansion and decode overhead.
// The returned byte slice aliases the encoder's internal buffer until the next Reset or Finalize.
func (e *SegmentEncoder) Finalize() ([]byte, [32]byte, error) {
	if e.recordCount == 0 {
		return nil, [32]byte{}, ErrEmptySegment
	}
	if uint64(len(e.rawBuf)) > uint64(^uint32(0)) {
		return nil, [32]byte{}, fmt.Errorf("%w: uncompressed payload exceeds uint32 length", ErrCorrupted)
	}

	effectiveComp := e.compression
	var payload []byte
	switch e.compression {
	case CompressionNone:
		payload = e.rawBuf
	case CompressionLZ4:
		bound := lz4.CompressBlockBound(len(e.rawBuf))
		if bound <= 0 {
			return nil, [32]byte{}, fmt.Errorf("%w: lz4 compress bound overflow", ErrCorrupted)
		}
		if cap(e.compBuf) < bound {
			e.compBuf = make([]byte, bound)
		} else {
			e.compBuf = e.compBuf[:bound]
		}
		if e.lz4Comp == nil {
			e.lz4Comp = new(lz4.Compressor)
		}
		n, err := e.lz4Comp.CompressBlock(e.rawBuf, e.compBuf)
		if err != nil {
			return nil, [32]byte{}, fmt.Errorf("pitr: lz4 compress segment: %w", err)
		}
		if n > 0 && n < len(e.rawBuf) {
			payload = e.compBuf[:n]
		} else {
			// Incompressible payload: store raw to avoid expansion and decode cost.
			effectiveComp = CompressionNone
			payload = e.rawBuf
		}
	default:
		return nil, [32]byte{}, fmt.Errorf("%w: unsupported compression %d", ErrCorrupted, e.compression)
	}

	if uint64(len(payload)) > uint64(^uint32(0)) {
		return nil, [32]byte{}, fmt.Errorf("%w: payload exceeds uint32 length", ErrCorrupted)
	}

	totalLen := SegmentHeaderSize + len(payload) + SegmentChecksumSize
	if cap(e.outBuf) < totalLen {
		e.outBuf = make([]byte, totalLen)
	} else {
		e.outBuf = e.outBuf[:totalLen]
	}

	// Write fixed 92-byte header.
	copy(e.outBuf[0:4], segmentMagic[:])
	e.outBuf[4] = segmentFormatVersion
	e.outBuf[5] = byte(effectiveComp)
	binary.LittleEndian.PutUint16(e.outBuf[6:8], 0)
	binary.LittleEndian.PutUint64(e.outBuf[8:16], e.segmentID)
	binary.LittleEndian.PutUint64(e.outBuf[16:24], e.firstLSN)
	binary.LittleEndian.PutUint64(e.outBuf[24:32], e.lastLSN)
	binary.LittleEndian.PutUint64(e.outBuf[32:40], uint64(e.minTimestamp))
	binary.LittleEndian.PutUint64(e.outBuf[40:48], uint64(e.maxTimestamp))
	copy(e.outBuf[48:80], e.prevSHA256[:])
	binary.LittleEndian.PutUint32(e.outBuf[80:84], e.recordCount)
	binary.LittleEndian.PutUint32(e.outBuf[84:88], uint32(len(payload)))
	binary.LittleEndian.PutUint32(e.outBuf[88:92], uint32(len(e.rawBuf)))

	// Write payload.
	copy(e.outBuf[SegmentHeaderSize:SegmentHeaderSize+len(payload)], payload)

	// Compute and append trailing SHA-256 over header + payload.
	sum := sha256.Sum256(e.outBuf[:SegmentHeaderSize+len(payload)])
	copy(e.outBuf[SegmentHeaderSize+len(payload):], sum[:])

	return e.outBuf, sum, nil
}

// SegmentDecoder decodes and cryptographically verifies binary WAL segments.
// It is reusable across segments to avoid per-record heap allocations.
type SegmentDecoder struct {
	MaxDecompressedSize int

	decompressBuf []byte
	streamBuf     []byte
}

// NewSegmentDecoder creates a reusable SegmentDecoder with DefaultMaxDecompressedSize.
func NewSegmentDecoder() *SegmentDecoder {
	return &SegmentDecoder{
		MaxDecompressedSize: DefaultMaxDecompressedSize,
	}
}

type sha256Scratch struct {
	h hash.Hash
}

var decoderPool = memlife.NewPool(NewSegmentDecoder, (*SegmentDecoder).resetForPool)

func (d *SegmentDecoder) resetForPool() bool {
	if cap(d.decompressBuf) > maxPooledDecompressBuf {
		d.decompressBuf = nil
	}
	if cap(d.streamBuf) > maxPooledDecompressBuf {
		d.streamBuf = nil
	}
	d.MaxDecompressedSize = DefaultMaxDecompressedSize
	return true
}

func getPooledDecoder() *SegmentDecoder {
	d := decoderPool.Get()
	d.MaxDecompressedSize = DefaultMaxDecompressedSize
	return d
}

func putPooledDecoder(d *SegmentDecoder) {
	decoderPool.Put(d)
}

var sha256Pool = memlife.NewPool(
	func() *sha256Scratch { return &sha256Scratch{h: sha256.New()} },
	func(s *sha256Scratch) bool { s.h.Reset(); return true },
)

func (d *SegmentDecoder) maxDecompressed() int {
	if d.MaxDecompressedSize > 0 {
		return d.MaxDecompressedSize
	}
	return DefaultMaxDecompressedSize
}

func parseSegmentHeaderRaw(data []byte) (SegmentHeader, error) {
	if len(data) < SegmentHeaderSize {
		return SegmentHeader{}, fmt.Errorf("%w: segment header too short (%d bytes)", ErrCorrupted, len(data))
	}
	if data[0] != segmentMagic[0] || data[1] != segmentMagic[1] || data[2] != segmentMagic[2] || data[3] != segmentMagic[3] {
		return SegmentHeader{}, fmt.Errorf("%w: bad segment magic", ErrCorrupted)
	}
	version := data[4]
	if version != segmentFormatVersion {
		return SegmentHeader{}, fmt.Errorf("%w: unsupported segment version %d", ErrCorrupted, version)
	}
	comp := CompressionKind(data[5])
	if comp != CompressionNone && comp != CompressionLZ4 {
		return SegmentHeader{}, fmt.Errorf("%w: unsupported compression %d", ErrCorrupted, comp)
	}
	if binary.LittleEndian.Uint16(data[6:8]) != 0 {
		return SegmentHeader{}, fmt.Errorf("%w: non-zero reserved header bytes", ErrCorrupted)
	}

	hdr := SegmentHeader{
		Version:         version,
		Compression:     comp,
		SegmentID:       binary.LittleEndian.Uint64(data[8:16]),
		FirstLSN:        binary.LittleEndian.Uint64(data[16:24]),
		LastLSN:         binary.LittleEndian.Uint64(data[24:32]),
		MinTimestamp:    int64(binary.LittleEndian.Uint64(data[32:40])),
		MaxTimestamp:    int64(binary.LittleEndian.Uint64(data[40:48])),
		RecordCount:     binary.LittleEndian.Uint32(data[80:84]),
		PayloadLen:      binary.LittleEndian.Uint32(data[84:88]),
		UncompressedLen: binary.LittleEndian.Uint32(data[88:92]),
	}
	copy(hdr.PrevSegmentSHA256[:], data[48:80])

	if hdr.RecordCount == 0 {
		return SegmentHeader{}, fmt.Errorf("%w: zero record count", ErrCorrupted)
	}
	if hdr.FirstLSN == 0 || hdr.LastLSN < hdr.FirstLSN {
		return SegmentHeader{}, fmt.Errorf("%w: invalid LSN range [%d, %d]", ErrCorrupted, hdr.FirstLSN, hdr.LastLSN)
	}
	lsnSpan := hdr.LastLSN - hdr.FirstLSN
	if lsnSpan > uint64(hdr.RecordCount)-1 {
		return SegmentHeader{}, fmt.Errorf("%w: LSN range [%d, %d] has gaps for %d records", ErrLSNGap, hdr.FirstLSN, hdr.LastLSN, hdr.RecordCount)
	}
	if lsnSpan < uint64(hdr.RecordCount)-1 {
		return SegmentHeader{}, fmt.Errorf("%w: LSN range [%d, %d] too small for %d records", ErrCorrupted, hdr.FirstLSN, hdr.LastLSN, hdr.RecordCount)
	}
	if hdr.MaxTimestamp < hdr.MinTimestamp {
		return SegmentHeader{}, fmt.Errorf("%w: invalid timestamp range [%d, %d]", ErrCorrupted, hdr.MinTimestamp, hdr.MaxTimestamp)
	}
	if hdr.UncompressedLen == 0 {
		return SegmentHeader{}, fmt.Errorf("%w: zero uncompressed payload length", ErrCorrupted)
	}
	if hdr.Compression == CompressionNone && hdr.UncompressedLen != hdr.PayloadLen {
		return SegmentHeader{}, fmt.Errorf("%w: uncompressed length %d != raw payload length %d", ErrCorrupted, hdr.UncompressedLen, hdr.PayloadLen)
	}
	if hdr.Compression == CompressionLZ4 && hdr.PayloadLen == 0 {
		return SegmentHeader{}, fmt.Errorf("%w: empty lz4 payload", ErrCorrupted)
	}
	return hdr, nil
}

func parseSegmentHeaderFields(data []byte) (SegmentHeader, error) {
	if len(data) < MinSegmentSize {
		return SegmentHeader{}, fmt.Errorf("%w: segment too short (%d bytes)", ErrCorrupted, len(data))
	}
	hdr, err := parseSegmentHeaderRaw(data[:SegmentHeaderSize])
	if err != nil {
		return SegmentHeader{}, err
	}
	actualPayloadLen := uint64(len(data) - MinSegmentSize)
	if uint64(hdr.PayloadLen) != actualPayloadLen {
		return SegmentHeader{}, fmt.Errorf("%w: payload length mismatch: header=%d actual=%d", ErrCorrupted, hdr.PayloadLen, actualPayloadLen)
	}
	return hdr, nil
}

func decodeSegmentHeader(data []byte) (SegmentHeader, [32]byte, error) {
	hdr, err := parseSegmentHeaderFields(data)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	checksumOffset := len(data) - SegmentChecksumSize
	expectedSum := sha256.Sum256(data[:checksumOffset])
	if !bytes.Equal(expectedSum[:], data[checksumOffset:]) {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment sha256 checksum mismatch", ErrCorrupted)
	}

	return hdr, expectedSum, nil
}

// decodeSegmentHeaderWithFullSHA verifies the segment header and trailing SHA-256
// and also returns the full-object SHA-256 (header + payload + trailer) in a single
// streaming SHA-256 pass over the payload.
func decodeSegmentHeaderWithFullSHA(data []byte) (SegmentHeader, [32]byte, [32]byte, error) {
	hdr, err := parseSegmentHeaderFields(data)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, [32]byte{}, err
	}

	checksumOffset := len(data) - SegmentChecksumSize
	h := sha256Pool.Get()
	h.h.Reset()
	_, _ = h.h.Write(data[:checksumOffset])
	var bodySum [sha256.Size]byte
	h.h.Sum(bodySum[:0])
	if !bytes.Equal(bodySum[:], data[checksumOffset:]) {
		sha256Pool.Put(h)
		return SegmentHeader{}, [32]byte{}, [32]byte{}, fmt.Errorf("%w: segment sha256 checksum mismatch", ErrCorrupted)
	}
	_, _ = h.h.Write(data[checksumOffset:])
	var fullSum [sha256.Size]byte
	h.h.Sum(fullSum[:0])
	sha256Pool.Put(h)

	return hdr, bodySum, fullSum, nil
}

// DecodeHeader validates the binary header and trailing SHA-256 checksum without decoding records.
func (d *SegmentDecoder) DecodeHeader(data []byte) (SegmentHeader, [32]byte, error) {
	return decodeSegmentHeader(data)
}

// Decode verifies the segment header and SHA-256 checksum, decompresses the payload if needed,
// and streams every WALRecord to fn with zero per-record heap allocations.
func (d *SegmentDecoder) Decode(data []byte, fn func(WALRecord) error) (SegmentHeader, [32]byte, error) {
	hdr, sum, err := decodeSegmentHeader(data)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}
	if err := d.decodePayload(data, hdr, fn); err != nil {
		return hdr, sum, err
	}
	return hdr, sum, nil
}

// DecodeStream decodes and cryptographically verifies a stream of one or more
// concatenated, SHA-256-chained VPIT segments from r in O(segment) memory.
// It handles both single-segment and chunked multi-segment .vpit files, enforcing
// PrevSegmentSHA256 chaining and contiguous FirstLSN == prev.LastLSN + 1 across
// segments. Returns every decoded SegmentHeader and the final segment's SHA-256.
func (d *SegmentDecoder) DecodeStream(r io.Reader, fn func(WALRecord) error) ([]SegmentHeader, [32]byte, error) {
	if r == nil {
		return nil, [32]byte{}, fmt.Errorf("%w: nil segment stream reader", ErrCorrupted)
	}
	var (
		hdrRaw  [SegmentHeaderSize]byte
		headers []SegmentHeader
		lastSum [32]byte
	)
	maxSize := d.maxDecompressed()
	maxLZ4Payload := uint64(maxSize)
	if bound := lz4.CompressBlockBound(maxSize); bound > 0 && uint64(bound) > maxLZ4Payload {
		maxLZ4Payload = uint64(bound)
	}

	for {
		_, err := io.ReadFull(r, hdrRaw[:])
		if errors.Is(err, io.EOF) {
			if len(headers) == 0 {
				return nil, [32]byte{}, fmt.Errorf("%w: empty vpit stream", ErrCorrupted)
			}
			return headers, lastSum, nil
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return headers, lastSum, fmt.Errorf("%w: truncated segment header", ErrCorrupted)
		}
		if err != nil {
			return headers, lastSum, err
		}

		hdr, err := parseSegmentHeaderRaw(hdrRaw[:])
		if err != nil {
			return headers, lastSum, err
		}
		if uint64(hdr.UncompressedLen) > uint64(maxSize) {
			return headers, lastSum, fmt.Errorf("%w: decompressed segment length %d exceeds limit %d", ErrCorrupted, hdr.UncompressedLen, maxSize)
		}
		maxPayload := uint64(maxSize)
		if hdr.Compression == CompressionLZ4 {
			maxPayload = maxLZ4Payload
		}
		if uint64(hdr.PayloadLen) > maxPayload {
			return headers, lastSum, fmt.Errorf("%w: encoded segment payload length %d exceeds limit %d", ErrCorrupted, hdr.PayloadLen, maxPayload)
		}

		totalLen := SegmentHeaderSize + int(hdr.PayloadLen) + SegmentChecksumSize
		if cap(d.streamBuf) < totalLen {
			d.streamBuf = make([]byte, totalLen)
		} else {
			d.streamBuf = d.streamBuf[:totalLen]
		}
		copy(d.streamBuf[:SegmentHeaderSize], hdrRaw[:])
		if _, err := io.ReadFull(r, d.streamBuf[SegmentHeaderSize:totalLen]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return headers, lastSum, fmt.Errorf("%w: truncated segment payload", ErrCorrupted)
			}
			return headers, lastSum, err
		}

		checksumOffset := totalLen - SegmentChecksumSize
		sum := sha256.Sum256(d.streamBuf[:checksumOffset])
		if !bytes.Equal(sum[:], d.streamBuf[checksumOffset:totalLen]) {
			return headers, lastSum, fmt.Errorf("%w: segment sha256 checksum mismatch", ErrCorrupted)
		}

		if len(headers) > 0 {
			prevHdr := headers[len(headers)-1]
			if hdr.FirstLSN != prevHdr.LastLSN+1 {
				return headers, lastSum, fmt.Errorf("%w: segment %d FirstLSN=%d != prev LastLSN+1=%d", ErrLSNGap, hdr.SegmentID, hdr.FirstLSN, prevHdr.LastLSN+1)
			}
			if hdr.PrevSegmentSHA256 != lastSum {
				return headers, lastSum, fmt.Errorf("%w: segment %d PrevSegmentSHA256 mismatch", ErrChainBroken, hdr.SegmentID)
			}
		}

		if err := d.decodePayload(d.streamBuf[:totalLen], hdr, fn); err != nil {
			return headers, lastSum, err
		}
		headers = append(headers, hdr)
		lastSum = sum
	}
}

// DecodeFile opens path and decodes all single or chained VPIT segments via DecodeStream.
func (d *SegmentDecoder) DecodeFile(path string, fn func(WALRecord) error) ([]SegmentHeader, [32]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, [32]byte{}, err
	}
	defer func() { _ = f.Close() }()
	return d.DecodeStream(f, fn)
}

// decodePayload decompresses (if needed) and decodes records from an already-verified segment.
// Callers MUST have validated data and hdr via DecodeHeader before calling decodePayload.
func (d *SegmentDecoder) decodePayload(data []byte, hdr SegmentHeader, fn func(WALRecord) error) error {
	rawPayload := data[SegmentHeaderSize : len(data)-SegmentChecksumSize]
	var payload []byte

	switch hdr.Compression {
	case CompressionNone:
		payload = rawPayload
	case CompressionLZ4:
		decompressed, err := d.decompressLZ4(rawPayload, hdr.UncompressedLen)
		if err != nil {
			return err
		}
		payload = decompressed
	default:
		return fmt.Errorf("%w: unsupported compression %d", ErrCorrupted, hdr.Compression)
	}

	offset := 0
	var prevLSN uint64
	var prevTS int64
	var actualMinTS, actualMaxTS int64

	for i := uint32(0); i < hdr.RecordCount; i++ {
		if offset >= len(payload) {
			return fmt.Errorf("%w: truncated record %d header", ErrCorrupted, i)
		}

		lsnDelta, n := binary.Uvarint(payload[offset:])
		if n <= 0 || (n > 1 && payload[offset+n-1] == 0) {
			return fmt.Errorf("%w: invalid record %d LSN varint", ErrCorrupted, i)
		}
		offset += n
		if lsnDelta > ^uint64(0)-prevLSN {
			return fmt.Errorf("%w: record %d LSN overflow", ErrCorrupted, i)
		}
		lsn := prevLSN + lsnDelta

		tsDelta, n := binary.Varint(payload[offset:])
		if n <= 0 || (n > 1 && payload[offset+n-1] == 0) {
			return fmt.Errorf("%w: invalid record %d timestamp varint", ErrCorrupted, i)
		}
		offset += n
		ts := prevTS + tsDelta

		if offset >= len(payload) {
			return fmt.Errorf("%w: truncated record %d kind", ErrCorrupted, i)
		}
		kind := RecordKind(payload[offset])
		offset++

		keyLen, n := binary.Uvarint(payload[offset:])
		if n <= 0 || (n > 1 && payload[offset+n-1] == 0) {
			return fmt.Errorf("%w: invalid record %d key length varint", ErrCorrupted, i)
		}
		offset += n

		valLen, n := binary.Uvarint(payload[offset:])
		if n <= 0 || (n > 1 && payload[offset+n-1] == 0) {
			return fmt.Errorf("%w: invalid record %d value length varint", ErrCorrupted, i)
		}
		offset += n

		if keyLen > uint64(^uint32(0)) || valLen > uint64(^uint32(0)) {
			return fmt.Errorf("%w: record %d key or value length exceeds uint32", ErrCorrupted, i)
		}
		rem := uint64(len(payload) - offset)
		if keyLen > rem || valLen > rem-keyLen {
			return fmt.Errorf("%w: truncated record %d key/value", ErrCorrupted, i)
		}
		key := payload[offset : offset+int(keyLen)]
		offset += int(keyLen)
		val := payload[offset : offset+int(valLen)]
		offset += int(valLen)

		if lsn == 0 {
			return fmt.Errorf("%w: record %d has LSN 0", ErrCorrupted, i)
		}
		if !validRecordKind(kind) {
			return fmt.Errorf("%w: record %d has invalid kind %d", ErrCorrupted, i, kind)
		}
		if i == 0 {
			if lsn != hdr.FirstLSN {
				return fmt.Errorf("%w: first record LSN %d != header FirstLSN %d", ErrCorrupted, lsn, hdr.FirstLSN)
			}
			actualMinTS = ts
			actualMaxTS = ts
		} else {
			if lsn <= prevLSN {
				return fmt.Errorf("%w: non-monotonic LSN %d after %d", ErrCorrupted, lsn, prevLSN)
			}
			if lsn != prevLSN+1 {
				return fmt.Errorf("%w: non-contiguous LSN %d after %d", ErrLSNGap, lsn, prevLSN)
			}
			if ts < actualMinTS {
				actualMinTS = ts
			}
			if ts > actualMaxTS {
				actualMaxTS = ts
			}
		}
		if i == hdr.RecordCount-1 && lsn != hdr.LastLSN {
			return fmt.Errorf("%w: last record LSN %d != header LastLSN %d", ErrCorrupted, lsn, hdr.LastLSN)
		}
		prevLSN = lsn
		prevTS = ts

		if fn != nil {
			if err := fn(WALRecord{
				LSN:               lsn,
				TimestampUnixNano: ts,
				Kind:              kind,
				Key:               key,
				Value:             val,
			}); err != nil {
				return err
			}
		}
	}

	if offset != len(payload) {
		return fmt.Errorf("%w: %d trailing payload bytes after %d records", ErrCorrupted, len(payload)-offset, hdr.RecordCount)
	}
	if actualMinTS != hdr.MinTimestamp || actualMaxTS != hdr.MaxTimestamp {
		return fmt.Errorf("%w: header timestamp bounds [%d, %d] != actual [%d, %d]", ErrCorrupted, hdr.MinTimestamp, hdr.MaxTimestamp, actualMinTS, actualMaxTS)
	}

	return nil
}

func (d *SegmentDecoder) decompressLZ4(src []byte, uncompressedLen uint32) ([]byte, error) {
	maxSize := d.maxDecompressed()
	if uint64(uncompressedLen) > uint64(maxSize) {
		return nil, fmt.Errorf("%w: decompressed segment length %d exceeds limit %d", ErrCorrupted, uncompressedLen, maxSize)
	}
	targetLen := int(uncompressedLen)
	if cap(d.decompressBuf) < targetLen {
		d.decompressBuf = make([]byte, targetLen)
	} else {
		d.decompressBuf = d.decompressBuf[:targetLen]
	}
	n, err := lz4.UncompressBlock(src, d.decompressBuf)
	if err != nil {
		return nil, fmt.Errorf("%w: lz4 decompress: %v", ErrCorrupted, err)
	}
	if n != targetLen {
		return nil, fmt.Errorf("%w: lz4 decompressed length %d != header %d", ErrCorrupted, n, targetLen)
	}
	return d.decompressBuf[:n], nil
}

// segmentStreamWriter streams WAL records into one or more SHA-256-chained VPIT
// segments inside a staged file, flushing whenever the buffered uncompressed
// payload would exceed maxSegmentBytes so memory stays O(maxSegmentBytes) and
// every emitted segment remains safely decodable under DefaultMaxDecompressedSize.
// When the entire output fits in one segment, the file is a single standard VPIT
// segment (100% compatible with SegmentDecoder.Decode and DecodeStream).
type segmentStreamWriter struct {
	stagePath       string
	maxSegmentBytes int
	compression     CompressionKind

	enc        *SegmentEncoder
	file       *os.File
	fileHash   *sha256Scratch
	nextSegID  uint64
	prevSHA    [32]byte
	segments   int
	closed     bool
	committing bool
}

func newSegmentStreamWriter(stagePath string, maxSegmentBytes int, compression CompressionKind) *segmentStreamWriter {
	if maxSegmentBytes <= 0 {
		maxSegmentBytes = DefaultOutputSegmentBytes
	}
	enc := NewSegmentEncoder()
	enc.Reset(1, [32]byte{}, compression)
	h := sha256Pool.Get()
	h.h.Reset()
	return &segmentStreamWriter{
		stagePath:       stagePath,
		maxSegmentBytes: maxSegmentBytes,
		compression:     compression,
		enc:             enc,
		fileHash:        h,
		nextSegID:       1,
	}
}

func (w *segmentStreamWriter) AppendRecord(rec WALRecord) error {
	if w.enc.RecordCount() > 0 && w.enc.UncompressedSize()+recordEncodedSizeUpperBound(rec) > w.maxSegmentBytes {
		if err := w.flushSegment(); err != nil {
			return err
		}
	}
	return w.enc.AppendRecord(rec)
}

func (w *segmentStreamWriter) flushSegment() error {
	segBytes, segSum, err := w.enc.Finalize()
	if err != nil {
		return err
	}
	if w.file == nil {
		if err := os.MkdirAll(filepath.Dir(w.stagePath), 0o750); err != nil {
			return fmt.Errorf("pitr: create staged vpit directory: %w", err)
		}
		f, err := os.OpenFile(w.stagePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return fmt.Errorf("pitr: create staged vpit file: %w", err)
		}
		w.file = f
	}
	n, err := w.file.Write(segBytes)
	if err != nil {
		return fmt.Errorf("pitr: write staged vpit segment: %w", err)
	}
	if n != len(segBytes) {
		return fmt.Errorf("pitr: short write on staged vpit segment: %d != %d", n, len(segBytes))
	}
	_, _ = w.fileHash.h.Write(segBytes)
	w.segments++
	w.prevSHA = segSum
	w.nextSegID++
	w.enc.Reset(w.nextSegID, w.prevSHA, w.compression)
	return nil
}

func (w *segmentStreamWriter) Commit(targetPath string) (segments int, lastSegSHA [32]byte, fileSHA [32]byte, err error) {
	if w.enc.RecordCount() > 0 {
		if err := w.flushSegment(); err != nil {
			return 0, [32]byte{}, [32]byte{}, err
		}
	}
	if w.segments == 0 {
		return 0, [32]byte{}, [32]byte{}, nil
	}
	w.committing = true
	if err := w.file.Sync(); err != nil {
		w.committing = false
		_ = w.Close()
		return 0, [32]byte{}, [32]byte{}, fmt.Errorf("pitr: fsync staged vpit file: %w", err)
	}
	if err := w.Close(); err != nil {
		w.committing = false
		w.releaseHash()
		return 0, [32]byte{}, [32]byte{}, fmt.Errorf("pitr: close staged vpit file: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o750); err != nil {
		w.releaseHash()
		return 0, [32]byte{}, [32]byte{}, fmt.Errorf("pitr: create parent directory for %q: %w", targetPath, err)
	}
	if err := os.Rename(w.stagePath, targetPath); err != nil {
		w.releaseHash()
		return 0, [32]byte{}, [32]byte{}, fmt.Errorf("pitr: rename %q -> %q: %w", w.stagePath, targetPath, err)
	}
	_ = syncDir(filepath.Dir(targetPath))
	w.fileHash.h.Sum(fileSHA[:0])
	w.committing = false
	w.releaseHash()
	return w.segments, w.prevSHA, fileSHA, nil
}

func (w *segmentStreamWriter) releaseHash() {
	if w.fileHash != nil {
		sha256Pool.Put(w.fileHash)
		w.fileHash = nil
	}
}

func (w *segmentStreamWriter) Close() error {
	if !w.committing {
		w.releaseHash()
	}
	if w.file == nil || w.closed {
		return nil
	}
	w.closed = true
	return w.file.Close()
}
