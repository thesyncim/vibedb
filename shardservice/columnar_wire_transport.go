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

	colWireHdrLen    = 12 // VWF1 envelope: magic[4] + payloadLen[4] + headerCRC32C[4]
	colWireVWSHdrLen = 28 // VWS1 native dual-CRC32C header length
	colWireVWSCRCLen = 4
)

var (
	colWireCRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrColumnarWireCorrupt reports a bad envelope magic, CRC32C mismatch, or
	// truncated/malformed VWF1/VWS1 payload.
	ErrColumnarWireCorrupt = errors.New("shardservice: corrupt columnar wire frame")
	// ErrColumnarWireDesync reports a VWS1 epoch or schema desynchronization
	// requiring ResetEpoch on the sender.
	ErrColumnarWireDesync = errors.New("shardservice: columnar wire stream desync")
	// ErrColumnarWireTooLarge reports a frame exceeding MaxFrameBytes or MemLimitBytes.
	ErrColumnarWireTooLarge = errors.New("shardservice: columnar wire frame exceeds limit")
	// ErrColumnarWireInvalid reports invalid writer/reader configuration or nil inputs.
	ErrColumnarWireInvalid = errors.New("shardservice: invalid columnar wire input")
)

// ColumnarWireConfig configures bounds and mode for shard-to-gateway columnar
// streaming (stateless VWF1 by default, or stateful cross-batch VWS1 when
// Stateful is true).
type ColumnarWireConfig struct {
	MaxFrameBytes uint32
	MemLimitBytes uint64
	Stateful      bool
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
// or stateful cross-batch VWS1 packets over an io.Writer. Single-consumer; zero
// background goroutines and zero unsafe. Warm calls allocate 0 B/op (with
// EncodeOpts.DisableShred in VWF1 mode, or once dict settles in VWS1 mode).
type ColumnarWireWriter struct {
	w      io.Writer
	cfg    ColumnarWireConfig
	sc     wire.FrameScratch
	vwsEnc *wire.StatefulEncoder
	envBuf []byte
	stats  ColumnarWireStats
}

// NewColumnarWireWriter creates a VWF1 (or stateful VWS1) stream writer targeting w.
func NewColumnarWireWriter(w io.Writer, cfg ColumnarWireConfig) *ColumnarWireWriter {
	norm := cfg.normalized()
	cw := &ColumnarWireWriter{
		w:   w,
		cfg: norm,
	}
	if norm.Stateful {
		cw.vwsEnc = wire.NewStatefulEncoder(wire.StatefulStreamOptions{
			MemLimitBytes: norm.MemLimitBytes,
		})
	}
	return cw
}

// ResetEpoch advances the VWS1 synchronization epoch and clears the bounded
// dictionary ring so the next frame resynchronizes the receiver.
func (cw *ColumnarWireWriter) ResetEpoch() {
	if cw != nil && cw.vwsEnc != nil {
		cw.vwsEnc.ResetEpoch()
	}
}

// EpochID returns the active VWS1 epoch (0 in stateless VWF1 mode).
func (cw *ColumnarWireWriter) EpochID() uint32 {
	if cw == nil || cw.vwsEnc == nil {
		return 0
	}
	return cw.vwsEnc.EpochID()
}

// DictBytes returns current occupancy in the bounded 256 KiB VWS1 dict ring.
func (cw *ColumnarWireWriter) DictBytes() int {
	if cw == nil || cw.vwsEnc == nil {
		return 0
	}
	return cw.vwsEnc.DictBytes()
}

// LastDictDeltaBytes returns the new dict bytes emitted by the last VWS1 encode.
func (cw *ColumnarWireWriter) LastDictDeltaBytes() int {
	if cw == nil || cw.vwsEnc == nil {
		return 0
	}
	return cw.vwsEnc.LastDictDeltaBytes()
}

// Stats returns cumulative written frames, rows, and wire bytes.
func (cw *ColumnarWireWriter) Stats() ColumnarWireStats { return cw.stats }

// EncodeEnvelopeInto encodes f into dst[:0] as either a stateful dual-CRC32C
// VWS1 frame (when cfg.Stateful is true) or a 12-byte envelope + VWF1 frame.
func (cw *ColumnarWireWriter) EncodeEnvelopeInto(dst []byte, f *wire.Frame) ([]byte, error) {
	if f == nil {
		return dst[:0], ErrColumnarWireInvalid
	}
	if cw.cfg.Stateful {
		if cw.vwsEnc == nil {
			cw.vwsEnc = wire.NewStatefulEncoder(wire.StatefulStreamOptions{
				MemLimitBytes: cw.cfg.MemLimitBytes,
			})
		}
		out, err := cw.vwsEnc.EncodeInto(dst[:0], f)
		if err != nil {
			if errors.Is(err, wire.ErrStreamMemLimit) {
				return dst[:0], ErrColumnarWireTooLarge
			}
			return dst[:0], ErrColumnarWireInvalid
		}
		if uint64(len(out)) > uint64(cw.cfg.MaxFrameBytes)+colWireVWSHdrLen+colWireVWSCRCLen {
			return dst[:0], ErrColumnarWireTooLarge
		}
		return out, nil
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

// ColumnarWireReader reads and validates dual-CRC32C-framed VWF1 and stateful
// cross-batch VWS1 packets from an io.Reader with strict MaxFrameBytes and
// MemLimitBytes enforcement. Single-consumer; zero background goroutines and
// zero unsafe.
type ColumnarWireReader struct {
	r        io.Reader
	cfg      ColumnarWireConfig
	sc       wire.FrameScratch
	vwsDec   *wire.StatefulDecoder
	hdr      [colWireVWSHdrLen]byte
	frameBuf []byte
	stats    ColumnarWireStats
}

// NewColumnarWireReader creates a stream reader accepting VWF1 and stateful VWS1.
func NewColumnarWireReader(r io.Reader, cfg ColumnarWireConfig) *ColumnarWireReader {
	norm := cfg.normalized()
	cr := &ColumnarWireReader{
		r:   r,
		cfg: norm,
	}
	if norm.Stateful {
		cr.vwsDec = wire.NewStatefulDecoder(wire.StatefulStreamOptions{
			MemLimitBytes: norm.MemLimitBytes,
		})
	}
	return cr
}

// EpochID returns the decoder's active VWS1 epoch (0 before any VWS1 frame).
func (cr *ColumnarWireReader) EpochID() uint32 {
	if cr == nil || cr.vwsDec == nil {
		return 0
	}
	return cr.vwsDec.EpochID()
}

func (cr *ColumnarWireReader) ensureVWSDec() *wire.StatefulDecoder {
	if cr.vwsDec == nil {
		cr.vwsDec = wire.NewStatefulDecoder(wire.StatefulStreamOptions{
			MemLimitBytes: cr.cfg.MemLimitBytes,
		})
	}
	return cr.vwsDec
}

func mapStreamDecodeErr(err error) error {
	switch {
	case errors.Is(err, wire.ErrStreamDesync):
		return ErrColumnarWireDesync
	case errors.Is(err, wire.ErrStreamMemLimit):
		return ErrColumnarWireTooLarge
	default:
		return ErrColumnarWireCorrupt
	}
}

// Stats returns cumulative read frames, rows, and wire bytes.
func (cr *ColumnarWireReader) Stats() ColumnarWireStats { return cr.stats }

// DecodeEnvelopeInto validates an in-memory VWF1 envelope or raw VWS1 frame and
// decodes into dst. Warm calls allocate 0 B/op.
func (cr *ColumnarWireReader) DecodeEnvelopeInto(dst *wire.Frame, env []byte) error {
	if dst == nil || len(env) < colWireHdrLen {
		return ErrColumnarWireCorrupt
	}
	if env[0] == 'V' && env[1] == 'W' && env[2] == 'S' && env[3] == '1' {
		if len(env) < colWireVWSHdrLen+colWireVWSCRCLen {
			return ErrColumnarWireCorrupt
		}
		if crc32.Checksum(env[:24], colWireCRCTable) != binary.LittleEndian.Uint32(env[24:28]) {
			return ErrColumnarWireCorrupt
		}
		bodyLen := binary.LittleEndian.Uint32(env[20:24])
		if bodyLen > cr.cfg.MaxFrameBytes {
			return ErrColumnarWireTooLarge
		}
		if err := cr.ensureVWSDec().DecodeInto(dst, env); err != nil {
			return mapStreamDecodeErr(err)
		}
		return nil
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

// ReadFrameInto reads one VWF1 envelope or stateful VWS1 frame into dst. Returns
// io.EOF cleanly when no bytes remain before the next frame header.
func (cr *ColumnarWireReader) ReadFrameInto(dst *wire.Frame) error {
	if cr == nil || cr.r == nil || dst == nil {
		return ErrColumnarWireInvalid
	}
	if _, err := io.ReadFull(cr.r, cr.hdr[:colWireHdrLen]); err != nil {
		return err
	}
	if cr.hdr[0] == 'V' && cr.hdr[1] == 'W' && cr.hdr[2] == 'S' && cr.hdr[3] == '1' {
		if _, err := io.ReadFull(cr.r, cr.hdr[colWireHdrLen:colWireVWSHdrLen]); err != nil {
			return err
		}
		if crc32.Checksum(cr.hdr[:24], colWireCRCTable) != binary.LittleEndian.Uint32(cr.hdr[24:28]) {
			return ErrColumnarWireCorrupt
		}
		bodyLen := binary.LittleEndian.Uint32(cr.hdr[20:24])
		if bodyLen > cr.cfg.MaxFrameBytes {
			return ErrColumnarWireTooLarge
		}
		total := colWireVWSHdrLen + int(bodyLen) + colWireVWSCRCLen
		if cap(cr.frameBuf) < total {
			cr.frameBuf = make([]byte, total)
		} else {
			cr.frameBuf = cr.frameBuf[:total]
		}
		copy(cr.frameBuf[:colWireVWSHdrLen], cr.hdr[:colWireVWSHdrLen])
		if _, err := io.ReadFull(cr.r, cr.frameBuf[colWireVWSHdrLen:total]); err != nil {
			return err
		}
		if err := cr.ensureVWSDec().DecodeInto(dst, cr.frameBuf); err != nil {
			return mapStreamDecodeErr(err)
		}
		cr.stats.Frames++
		cr.stats.Rows += uint64(dst.Rows)
		cr.stats.WireBytes += uint64(total)
		return nil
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
