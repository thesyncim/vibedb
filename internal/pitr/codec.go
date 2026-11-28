package pitr

import (
	"bytes"
	"compress/flate"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
)

const (
	segmentFormatVersion = uint8(1)

	// SegmentHeaderSize is the fixed binary header length in bytes.
	SegmentHeaderSize = 88
	// SegmentChecksumSize is the trailing SHA-256 digest length in bytes.
	SegmentChecksumSize = sha256.Size
	// MinSegmentSize is the minimum valid encoded segment length (header + checksum).
	MinSegmentSize = SegmentHeaderSize + SegmentChecksumSize

	recordHeaderSize = 8 + 8 + 1 + 4 + 4 // LSN + Timestamp + Kind + KeyLen + ValLen = 25 bytes

	// DefaultMaxDecompressedSize caps flate decompression to prevent zip-bomb OOM.
	DefaultMaxDecompressedSize = 64 * 1024 * 1024
)

var segmentMagic = [4]byte{'V', 'P', 'I', 'T'}

// CompressionKind identifies the payload compression algorithm for a WAL segment.
type CompressionKind uint8

const (
	CompressionNone  CompressionKind = 0
	CompressionFlate CompressionKind = 1
)

// RecordKind identifies the mutation type of a WAL record.
type RecordKind uint8

const (
	RecordPut    RecordKind = 1
	RecordDelete RecordKind = 2
)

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
}

// SegmentEncoder encodes WAL records into a compact, SHA-256-verified binary segment.
// A SegmentEncoder is reusable across segments via Reset to avoid per-segment heap allocations.
type SegmentEncoder struct {
	segmentID    uint64
	prevSHA256   [32]byte
	compression  CompressionKind
	firstLSN     uint64
	lastLSN      uint64
	minTimestamp int64
	maxTimestamp int64
	recordCount  uint32

	rawBuf  []byte
	outBuf  []byte
	compBuf bytes.Buffer
	flateW  *flate.Writer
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
	e.minTimestamp = 0
	e.maxTimestamp = 0
	e.recordCount = 0
	e.rawBuf = e.rawBuf[:0]
	e.outBuf = e.outBuf[:0]
	e.compBuf.Reset()
}

// AppendRecord appends a single WAL record to the segment buffer with zero per-record heap allocations
// once the underlying buffer has sufficient capacity.
func (e *SegmentEncoder) AppendRecord(rec WALRecord) error {
	if rec.LSN == 0 {
		return fmt.Errorf("%w: record LSN must be > 0", ErrCorrupted)
	}
	if rec.Kind != RecordPut && rec.Kind != RecordDelete {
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
	e.recordCount++

	e.rawBuf = binary.LittleEndian.AppendUint64(e.rawBuf, rec.LSN)
	e.rawBuf = binary.LittleEndian.AppendUint64(e.rawBuf, uint64(rec.TimestampUnixNano))
	e.rawBuf = append(e.rawBuf, byte(rec.Kind))
	e.rawBuf = binary.LittleEndian.AppendUint32(e.rawBuf, uint32(len(rec.Key)))
	e.rawBuf = append(e.rawBuf, rec.Key...)
	e.rawBuf = binary.LittleEndian.AppendUint32(e.rawBuf, uint32(len(rec.Value)))
	e.rawBuf = append(e.rawBuf, rec.Value...)
	return nil
}

// Finalize encodes the header, payload (optionally compressed), and trailing SHA-256 digest.
// The returned byte slice aliases the encoder's internal buffer until the next Reset or Finalize.
func (e *SegmentEncoder) Finalize() ([]byte, [32]byte, error) {
	if e.recordCount == 0 {
		return nil, [32]byte{}, ErrEmptySegment
	}

	var payload []byte
	switch e.compression {
	case CompressionNone:
		payload = e.rawBuf
	case CompressionFlate:
		e.compBuf.Reset()
		if e.flateW == nil {
			w, err := flate.NewWriter(&e.compBuf, flate.DefaultCompression)
			if err != nil {
				return nil, [32]byte{}, fmt.Errorf("pitr: create flate writer: %w", err)
			}
			e.flateW = w
		} else {
			e.flateW.Reset(&e.compBuf)
		}
		if _, err := e.flateW.Write(e.rawBuf); err != nil {
			return nil, [32]byte{}, fmt.Errorf("pitr: compress segment: %w", err)
		}
		if err := e.flateW.Close(); err != nil {
			return nil, [32]byte{}, fmt.Errorf("pitr: flush compressed segment: %w", err)
		}
		payload = e.compBuf.Bytes()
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

	// Write fixed 88-byte header.
	copy(e.outBuf[0:4], segmentMagic[:])
	e.outBuf[4] = segmentFormatVersion
	e.outBuf[5] = byte(e.compression)
	binary.LittleEndian.PutUint16(e.outBuf[6:8], 0)
	binary.LittleEndian.PutUint64(e.outBuf[8:16], e.segmentID)
	binary.LittleEndian.PutUint64(e.outBuf[16:24], e.firstLSN)
	binary.LittleEndian.PutUint64(e.outBuf[24:32], e.lastLSN)
	binary.LittleEndian.PutUint64(e.outBuf[32:40], uint64(e.minTimestamp))
	binary.LittleEndian.PutUint64(e.outBuf[40:48], uint64(e.maxTimestamp))
	copy(e.outBuf[48:80], e.prevSHA256[:])
	binary.LittleEndian.PutUint32(e.outBuf[80:84], e.recordCount)
	binary.LittleEndian.PutUint32(e.outBuf[84:88], uint32(len(payload)))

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
	byteReader    bytes.Reader
	flateReader   io.ReadCloser
}

// NewSegmentDecoder creates a reusable SegmentDecoder with DefaultMaxDecompressedSize.
func NewSegmentDecoder() *SegmentDecoder {
	return &SegmentDecoder{
		MaxDecompressedSize: DefaultMaxDecompressedSize,
	}
}

func (d *SegmentDecoder) maxDecompressed() int {
	if d.MaxDecompressedSize > 0 {
		return d.MaxDecompressedSize
	}
	return DefaultMaxDecompressedSize
}

// DecodeHeader validates the binary header and trailing SHA-256 checksum without decoding records.
func (d *SegmentDecoder) DecodeHeader(data []byte) (SegmentHeader, [32]byte, error) {
	if len(data) < MinSegmentSize {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment too short (%d bytes)", ErrCorrupted, len(data))
	}
	if data[0] != segmentMagic[0] || data[1] != segmentMagic[1] || data[2] != segmentMagic[2] || data[3] != segmentMagic[3] {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: bad segment magic", ErrCorrupted)
	}
	version := data[4]
	if version != segmentFormatVersion {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: unsupported segment version %d", ErrCorrupted, version)
	}
	comp := CompressionKind(data[5])
	if comp != CompressionNone && comp != CompressionFlate {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: unsupported compression %d", ErrCorrupted, comp)
	}
	if binary.LittleEndian.Uint16(data[6:8]) != 0 {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: non-zero reserved header bytes", ErrCorrupted)
	}

	hdr := SegmentHeader{
		Version:      version,
		Compression:  comp,
		SegmentID:    binary.LittleEndian.Uint64(data[8:16]),
		FirstLSN:     binary.LittleEndian.Uint64(data[16:24]),
		LastLSN:      binary.LittleEndian.Uint64(data[24:32]),
		MinTimestamp: int64(binary.LittleEndian.Uint64(data[32:40])),
		MaxTimestamp: int64(binary.LittleEndian.Uint64(data[40:48])),
		RecordCount:  binary.LittleEndian.Uint32(data[80:84]),
		PayloadLen:   binary.LittleEndian.Uint32(data[84:88]),
	}
	copy(hdr.PrevSegmentSHA256[:], data[48:80])

	if hdr.RecordCount == 0 {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: zero record count", ErrCorrupted)
	}
	if hdr.FirstLSN == 0 || hdr.LastLSN < hdr.FirstLSN {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: invalid LSN range [%d, %d]", ErrCorrupted, hdr.FirstLSN, hdr.LastLSN)
	}
	lsnSpan := hdr.LastLSN - hdr.FirstLSN
	if lsnSpan > uint64(hdr.RecordCount)-1 {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: LSN range [%d, %d] has gaps for %d records", ErrLSNGap, hdr.FirstLSN, hdr.LastLSN, hdr.RecordCount)
	}
	if lsnSpan < uint64(hdr.RecordCount)-1 {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: LSN range [%d, %d] too small for %d records", ErrCorrupted, hdr.FirstLSN, hdr.LastLSN, hdr.RecordCount)
	}
	if hdr.MaxTimestamp < hdr.MinTimestamp {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: invalid timestamp range [%d, %d]", ErrCorrupted, hdr.MinTimestamp, hdr.MaxTimestamp)
	}

	actualPayloadLen := uint64(len(data) - MinSegmentSize)
	if uint64(hdr.PayloadLen) != actualPayloadLen {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: payload length mismatch: header=%d actual=%d", ErrCorrupted, hdr.PayloadLen, actualPayloadLen)
	}

	checksumOffset := len(data) - SegmentChecksumSize
	expectedSum := sha256.Sum256(data[:checksumOffset])
	if !bytes.Equal(expectedSum[:], data[checksumOffset:]) {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: segment sha256 checksum mismatch", ErrCorrupted)
	}

	return hdr, expectedSum, nil
}

// Decode verifies the segment header and SHA-256 checksum, decompresses the payload if needed,
// and streams every WALRecord to fn with zero per-record heap allocations.
func (d *SegmentDecoder) Decode(data []byte, fn func(WALRecord) error) (SegmentHeader, [32]byte, error) {
	hdr, sum, err := d.DecodeHeader(data)
	if err != nil {
		return SegmentHeader{}, [32]byte{}, err
	}

	rawPayload := data[SegmentHeaderSize : len(data)-SegmentChecksumSize]
	var payload []byte

	switch hdr.Compression {
	case CompressionNone:
		payload = rawPayload
	case CompressionFlate:
		decompressed, err := d.decompressFlate(rawPayload)
		if err != nil {
			return SegmentHeader{}, [32]byte{}, err
		}
		payload = decompressed
	default:
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: unsupported compression %d", ErrCorrupted, hdr.Compression)
	}

	offset := 0
	var prevLSN uint64
	var actualMinTS, actualMaxTS int64

	for i := uint32(0); i < hdr.RecordCount; i++ {
		if len(payload)-offset < recordHeaderSize {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: truncated record %d header", ErrCorrupted, i)
		}
		lsn := binary.LittleEndian.Uint64(payload[offset : offset+8])
		ts := int64(binary.LittleEndian.Uint64(payload[offset+8 : offset+16]))
		kind := RecordKind(payload[offset+16])
		keyLen := binary.LittleEndian.Uint32(payload[offset+17 : offset+21])
		offset += 21

		if uint64(len(payload)-offset) < uint64(keyLen)+4 {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: truncated record %d key", ErrCorrupted, i)
		}
		key := payload[offset : offset+int(keyLen)]
		offset += int(keyLen)

		valLen := binary.LittleEndian.Uint32(payload[offset : offset+4])
		offset += 4

		if uint64(len(payload)-offset) < uint64(valLen) {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: truncated record %d value", ErrCorrupted, i)
		}
		val := payload[offset : offset+int(valLen)]
		offset += int(valLen)

		if lsn == 0 {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: record %d has LSN 0", ErrCorrupted, i)
		}
		if kind != RecordPut && kind != RecordDelete {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: record %d has invalid kind %d", ErrCorrupted, i, kind)
		}
		if i == 0 {
			if lsn != hdr.FirstLSN {
				return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: first record LSN %d != header FirstLSN %d", ErrCorrupted, lsn, hdr.FirstLSN)
			}
			actualMinTS = ts
			actualMaxTS = ts
		} else {
			if lsn <= prevLSN {
				return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: non-monotonic LSN %d after %d", ErrCorrupted, lsn, prevLSN)
			}
			if lsn != prevLSN+1 {
				return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: non-contiguous LSN %d after %d", ErrLSNGap, lsn, prevLSN)
			}
			if ts < actualMinTS {
				actualMinTS = ts
			}
			if ts > actualMaxTS {
				actualMaxTS = ts
			}
		}
		if i == hdr.RecordCount-1 && lsn != hdr.LastLSN {
			return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: last record LSN %d != header LastLSN %d", ErrCorrupted, lsn, hdr.LastLSN)
		}
		prevLSN = lsn

		if fn != nil {
			if err := fn(WALRecord{
				LSN:               lsn,
				TimestampUnixNano: ts,
				Kind:              kind,
				Key:               key,
				Value:             val,
			}); err != nil {
				return hdr, sum, err
			}
		}
	}

	if offset != len(payload) {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: %d trailing payload bytes after %d records", ErrCorrupted, len(payload)-offset, hdr.RecordCount)
	}
	if actualMinTS != hdr.MinTimestamp || actualMaxTS != hdr.MaxTimestamp {
		return SegmentHeader{}, [32]byte{}, fmt.Errorf("%w: header timestamp bounds [%d, %d] != actual [%d, %d]", ErrCorrupted, hdr.MinTimestamp, hdr.MaxTimestamp, actualMinTS, actualMaxTS)
	}

	return hdr, sum, nil
}

func (d *SegmentDecoder) decompressFlate(src []byte) ([]byte, error) {
	d.byteReader.Reset(src)
	if d.flateReader == nil {
		d.flateReader = flate.NewReader(&d.byteReader)
	} else {
		if resetter, ok := d.flateReader.(flate.Resetter); ok {
			if err := resetter.Reset(&d.byteReader, nil); err != nil {
				return nil, fmt.Errorf("%w: reset flate reader: %v", ErrCorrupted, err)
			}
		} else {
			d.flateReader = flate.NewReader(&d.byteReader)
		}
	}

	maxSize := d.maxDecompressed()
	d.decompressBuf = d.decompressBuf[:0]
	var scratch [4096]byte
	for {
		n, err := d.flateReader.Read(scratch[:])
		if n > 0 {
			if len(d.decompressBuf)+n > maxSize {
				return nil, fmt.Errorf("%w: decompressed segment exceeds limit %d", ErrCorrupted, maxSize)
			}
			d.decompressBuf = append(d.decompressBuf, scratch[:n]...)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("%w: flate decompress: %v", ErrCorrupted, err)
		}
	}
	if err := d.flateReader.Close(); err != nil {
		return nil, fmt.Errorf("%w: close flate reader: %v", ErrCorrupted, err)
	}
	return d.decompressBuf, nil
}
