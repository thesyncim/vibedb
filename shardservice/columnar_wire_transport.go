package shardservice

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"

	"github.com/thesyncim/vibedb/internal/wire"
)

const (
	// DefaultColumnarMaxFrameBytes bounds one framed VWF1 packet on the wire.
	DefaultColumnarMaxFrameBytes = 16 << 20
	// DefaultColumnarMemLimitBytes bounds estimated decoded bytes per frame.
	DefaultColumnarMemLimitBytes = 64 << 20

	colWireHdrLen = 12 // magic[4] + payloadLen[4] + headerCRC32C[4]
)

var (
	colWireCRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrColumnarWireCorrupt reports a bad envelope magic, CRC32C mismatch, or
	// truncated/malformed VWF1 payload.
	ErrColumnarWireCorrupt = errors.New("shardservice: corrupt columnar wire frame")
	// ErrColumnarWireTooLarge reports a frame exceeding MaxFrameBytes or MemLimitBytes.
	ErrColumnarWireTooLarge = errors.New("shardservice: columnar wire frame exceeds limit")
	// ErrColumnarWireInvalid reports invalid writer/reader configuration or nil inputs.
	ErrColumnarWireInvalid = errors.New("shardservice: invalid columnar wire input")
)

// ColumnarWireConfig configures bounds for shard-to-gateway VWF1 streaming.
type ColumnarWireConfig struct {
	MaxFrameBytes uint32
	MemLimitBytes uint64
	EncodeOpts    wire.EncodeOptions
}

func (c ColumnarWireConfig) normalized() ColumnarWireConfig {
	if c.MaxFrameBytes == 0 {
		c.MaxFrameBytes = DefaultColumnarMaxFrameBytes
	}
	if c.MemLimitBytes == 0 {
		c.MemLimitBytes = DefaultColumnarMemLimitBytes
	}
	return c
}

// ColumnarWireStats tracks cumulative frames, rows, and bytes transferred.
type ColumnarWireStats struct {
	Frames    uint64
	Rows      uint64
	WireBytes uint64
}

// ColumnarWireWriter encodes wire.Frame batches into dual-CRC32C-framed VWF1
// packets over an io.Writer. Single-consumer; zero background goroutines and
// zero unsafe. With EncodeOpts{DisableShred: true}, warm calls allocate 0 B/op.
type ColumnarWireWriter struct {
	w      io.Writer
	cfg    ColumnarWireConfig
	sc     wire.FrameScratch
	envBuf []byte
	stats  ColumnarWireStats
}

// NewColumnarWireWriter creates a VWF1 stream writer targeting w.
func NewColumnarWireWriter(w io.Writer, cfg ColumnarWireConfig) *ColumnarWireWriter {
	return &ColumnarWireWriter{
		w:   w,
		cfg: cfg.normalized(),
	}
}

// Stats returns cumulative written frames, rows, and wire bytes.
func (cw *ColumnarWireWriter) Stats() ColumnarWireStats { return cw.stats }

// EncodeEnvelopeInto encodes f as a dual-CRC32C-authenticated envelope (12-byte
// envelope header + VWF1 frame) into dst[:0]. Warm calls allocate 0 B/op when
// EncodeOpts.DisableShred is true.
func (cw *ColumnarWireWriter) EncodeEnvelopeInto(dst []byte, f *wire.Frame) ([]byte, error) {
	if f == nil {
		return dst[:0], ErrColumnarWireInvalid
	}
	if cap(dst) < colWireHdrLen {
		dst = make([]byte, colWireHdrLen, 64<<10)
	}
	payload, err := wire.EncodeFrameInto(dst[colWireHdrLen:colWireHdrLen], f, cw.cfg.EncodeOpts, &cw.sc)
	if err != nil {
		return dst[:0], err
	}
	if uint64(len(payload)) > uint64(cw.cfg.MaxFrameBytes) {
		return dst[:0], ErrColumnarWireTooLarge
	}
	total := colWireHdrLen + len(payload)
	if cap(dst) < total {
		out := make([]byte, total)
		copy(out[colWireHdrLen:], payload)
		dst = out
	} else {
		dst = dst[:total]
	}
	dst[0], dst[1], dst[2], dst[3] = 'V', 'W', 'F', '1'
	binary.LittleEndian.PutUint32(dst[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(dst[8:12], crc32.Checksum(dst[:8], colWireCRCTable))
	return dst, nil
}

// WriteFrame encodes f as a VWF1 envelope and writes header+payload in a single
// Write call to w.
func (cw *ColumnarWireWriter) WriteFrame(f *wire.Frame) error {
	if cw == nil || cw.w == nil || f == nil {
		return ErrColumnarWireInvalid
	}
	env, err := cw.EncodeEnvelopeInto(cw.envBuf[:0], f)
	if err != nil {
		return err
	}
	cw.envBuf = env
	if _, err := cw.w.Write(env); err != nil {
		return err
	}
	cw.stats.Frames++
	cw.stats.Rows += uint64(f.Rows)
	cw.stats.WireBytes += uint64(len(env))
	return nil
}

// ColumnarWireReader reads and validates dual-CRC32C-framed VWF1 packets from
// an io.Reader with strict MaxFrameBytes and MemLimitBytes enforcement.
// Single-consumer; zero background goroutines and zero unsafe.
type ColumnarWireReader struct {
	r        io.Reader
	cfg      ColumnarWireConfig
	sc       wire.FrameScratch
	hdr      [colWireHdrLen]byte
	frameBuf []byte
	stats    ColumnarWireStats
}

// NewColumnarWireReader creates a VWF1 stream reader pulling from r.
func NewColumnarWireReader(r io.Reader, cfg ColumnarWireConfig) *ColumnarWireReader {
	return &ColumnarWireReader{
		r:   r,
		cfg: cfg.normalized(),
	}
}

// Stats returns cumulative read frames, rows, and wire bytes.
func (cr *ColumnarWireReader) Stats() ColumnarWireStats { return cr.stats }

// DecodeEnvelopeInto validates an in-memory envelope and decodes into dst.
// Warm calls allocate 0 B/op when the frame was encoded with DisableShred.
func (cr *ColumnarWireReader) DecodeEnvelopeInto(dst *wire.Frame, env []byte) error {
	if dst == nil || len(env) < colWireHdrLen {
		return ErrColumnarWireCorrupt
	}
	if env[0] != 'V' || env[1] != 'W' || env[2] != 'F' || env[3] != '1' {
		return ErrColumnarWireCorrupt
	}
	if crc32.Checksum(env[:8], colWireCRCTable) != binary.LittleEndian.Uint32(env[8:12]) {
		return ErrColumnarWireCorrupt
	}
	pLen := binary.LittleEndian.Uint32(env[4:8])
	if pLen > cr.cfg.MaxFrameBytes {
		return ErrColumnarWireTooLarge
	}
	if colWireHdrLen+int(pLen) != len(env) {
		return ErrColumnarWireCorrupt
	}
	if err := wire.DecodeFrameInto(dst, env[colWireHdrLen:], cr.cfg.MemLimitBytes, &cr.sc); err != nil {
		if errors.Is(err, wire.ErrFrameMemLimit) {
			return ErrColumnarWireTooLarge
		}
		return ErrColumnarWireCorrupt
	}
	return nil
}

// ReadFrameInto reads one framed VWF1 packet into dst. Returns io.EOF cleanly
// when no bytes remain before the next frame header.
func (cr *ColumnarWireReader) ReadFrameInto(dst *wire.Frame) error {
	if cr == nil || cr.r == nil || dst == nil {
		return ErrColumnarWireInvalid
	}
	if _, err := io.ReadFull(cr.r, cr.hdr[:]); err != nil {
		return err
	}
	if cr.hdr[0] != 'V' || cr.hdr[1] != 'W' || cr.hdr[2] != 'F' || cr.hdr[3] != '1' {
		return ErrColumnarWireCorrupt
	}
	if crc32.Checksum(cr.hdr[:8], colWireCRCTable) != binary.LittleEndian.Uint32(cr.hdr[8:12]) {
		return ErrColumnarWireCorrupt
	}
	pLen := binary.LittleEndian.Uint32(cr.hdr[4:8])
	if pLen > cr.cfg.MaxFrameBytes {
		return ErrColumnarWireTooLarge
	}
	if cap(cr.frameBuf) < int(pLen) {
		cr.frameBuf = make([]byte, pLen)
	} else {
		cr.frameBuf = cr.frameBuf[:pLen]
	}
	if _, err := io.ReadFull(cr.r, cr.frameBuf); err != nil {
		return err
	}
	if err := wire.DecodeFrameInto(dst, cr.frameBuf, cr.cfg.MemLimitBytes, &cr.sc); err != nil {
		if errors.Is(err, wire.ErrFrameMemLimit) {
			return ErrColumnarWireTooLarge
		}
		return ErrColumnarWireCorrupt
	}
	cr.stats.Frames++
	cr.stats.Rows += uint64(dst.Rows)
	cr.stats.WireBytes += uint64(colWireHdrLen) + uint64(pLen)
	return nil
}
