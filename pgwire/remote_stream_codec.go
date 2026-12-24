package pgwire

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"

	"github.com/thesyncim/vibedb/internal/wire"
)

// RemoteClientMode selects the wire encoding served to a remote client stream.
type RemoteClientMode uint8

const (
	// RemoteModePGv3 transcodes columnar frames directly into PostgreSQL v3
	// DataRow ('D') messages for standard clients.
	RemoteModePGv3 RemoteClientMode = iota
	// RemoteModeVWF1 streams length- and CRC32C-framed VWF1 columnar blocks
	// directly with zero row transcoding.
	RemoteModeVWF1
	// RemoteModeVWS1 streams stateful cross-batch synchronized-dict VWS1 frames
	// (<= 256 KiB dict ring, 0 B dict delta warm, dual CRC32C).
	RemoteModeVWS1
)

const (
	remoteDefaultMaxFrameBytes = 16 << 20
	remoteDefaultMemLimitBytes = 64 << 20
	remoteHdrLen               = 12
	remoteVWSHdrLen            = 28
	remoteVWSCRCLen            = 4
)

var (
	remoteCRCTable = crc32c.Table

	// ErrRemoteStreamCorrupt reports bad framing, magic, or CRC32C mismatch.
	ErrRemoteStreamCorrupt = errors.New("pgwire: corrupt remote columnar stream")
	// ErrRemoteStreamDesync reports a VWS1 epoch or schema desynchronization
	// requiring ResetEpoch on the sender.
	ErrRemoteStreamDesync = errors.New("pgwire: remote VWS1 stream desync")
	// ErrRemoteStreamLimit reports a frame exceeding MaxFrameBytes or MemLimitBytes.
	ErrRemoteStreamLimit = errors.New("pgwire: remote columnar frame exceeds limit")
	// ErrRemoteStreamInvalid reports invalid mode or nil stream/frame arguments.
	ErrRemoteStreamInvalid = errors.New("pgwire: invalid remote stream input")
)

// RemoteStreamConfig configures RemoteStreamWriter and RemoteStreamReader.
type RemoteStreamConfig struct {
	Mode          RemoteClientMode
	PGFormats     []wire.PGFormat
	MaxFrameBytes uint32
	MemLimitBytes uint64
	EncodeOpts    wire.EncodeOptions
}

func (c RemoteStreamConfig) normalized() RemoteStreamConfig {
	if c.MaxFrameBytes == 0 {
		c.MaxFrameBytes = remoteDefaultMaxFrameBytes
	}
	if c.MemLimitBytes == 0 {
		c.MemLimitBytes = remoteDefaultMemLimitBytes
	}
	return c
}

// RemoteStreamStats records frames, rows, and bytes emitted or consumed.
type RemoteStreamStats struct {
	Frames    uint64
	Rows      uint64
	WireBytes uint64
}

// RemoteStreamWriter streams wire.Frame batches to a standard PG v3 client
// (transparently transcoded), a stateless VWF1 client, or a stateful VWS1
// client (zero-transcode, <= 256 KiB synchronized dict ring).
// Single-consumer; zero background goroutines and zero unsafe.
type RemoteStreamWriter struct {
	w          io.Writer
	cfg        RemoteStreamConfig
	frameSc    wire.FrameScratch
	pgSc       wire.PGTranscodeScratch
	vwsEnc     *wire.StatefulEncoder
	vwsDec     *wire.StatefulDecoder
	payloadBuf []byte
	scratchF   wire.Frame
	stats      RemoteStreamStats
}

// NewRemoteStreamWriter constructs a client stream writer for w.
func NewRemoteStreamWriter(w io.Writer, cfg RemoteStreamConfig) *RemoteStreamWriter {
	norm := cfg.normalized()
	rw := &RemoteStreamWriter{w: w, cfg: norm}
	if norm.Mode == RemoteModeVWS1 {
		rw.vwsEnc = wire.NewStatefulEncoder(wire.StatefulStreamOptions{
			MemLimitBytes: norm.MemLimitBytes,
		})
	}
	return rw
}

// ResetEpoch advances the VWS1 synchronization epoch and clears the bounded
// dictionary ring so the next frame resynchronizes the receiver.
func (rw *RemoteStreamWriter) ResetEpoch() {
	if rw != nil && rw.vwsEnc != nil {
		rw.vwsEnc.ResetEpoch()
	}
}

// EpochID returns the active VWS1 epoch (0 outside RemoteModeVWS1).
func (rw *RemoteStreamWriter) EpochID() uint32 {
	if rw == nil || rw.vwsEnc == nil {
		return 0
	}
	return rw.vwsEnc.EpochID()
}

// DictBytes returns current occupancy in the bounded 256 KiB VWS1 dict ring.
func (rw *RemoteStreamWriter) DictBytes() int {
	if rw == nil || rw.vwsEnc == nil {
		return 0
	}
	return rw.vwsEnc.DictBytes()
}

// LastDictDeltaBytes returns the new dict bytes emitted by the last VWS1 encode.
func (rw *RemoteStreamWriter) LastDictDeltaBytes() int {
	if rw == nil || rw.vwsEnc == nil {
		return 0
	}
	return rw.vwsEnc.LastDictDeltaBytes()
}

// Stats returns cumulative frames, rows, and wire bytes written.
func (rw *RemoteStreamWriter) Stats() RemoteStreamStats { return rw.stats }

// EncodeInto serializes f into dst[:0] according to rw.cfg.Mode (PG v3 DataRow
// bytes, framed VWF1 envelope, or stateful VWS1 frame). Warm calls allocate 0 B/op.
func (rw *RemoteStreamWriter) EncodeInto(dst []byte, f *wire.Frame) ([]byte, error) {
	if rw == nil || f == nil {
		return dst[:0], ErrRemoteStreamInvalid
	}
	switch rw.cfg.Mode {
	case RemoteModePGv3:
		return wire.TranscodeToPGv3DataRowsInto(dst[:0], f, rw.cfg.PGFormats, &rw.pgSc)
	case RemoteModeVWS1:
		if rw.vwsEnc == nil {
			rw.vwsEnc = wire.NewStatefulEncoder(wire.StatefulStreamOptions{
				MemLimitBytes: rw.cfg.MemLimitBytes,
			})
		}
		out, err := rw.vwsEnc.EncodeInto(dst[:0], f)
		if err != nil {
			if errors.Is(err, wire.ErrStreamMemLimit) {
				return dst[:0], ErrRemoteStreamLimit
			}
			return dst[:0], ErrRemoteStreamInvalid
		}
		if uint64(len(out)) > uint64(rw.cfg.MaxFrameBytes)+remoteVWSHdrLen+remoteVWSCRCLen {
			return dst[:0], ErrRemoteStreamLimit
		}
		return out, nil
	case RemoteModeVWF1:
		if cap(dst) < remoteHdrLen {
			dst = make([]byte, remoteHdrLen, 64<<10)
		}
		payload, err := wire.EncodeFrameInto(dst[remoteHdrLen:remoteHdrLen], f, rw.cfg.EncodeOpts, &rw.frameSc)
		if err != nil {
			return dst[:0], err
		}
		if uint64(len(payload)) > uint64(rw.cfg.MaxFrameBytes) {
			return dst[:0], ErrRemoteStreamLimit
		}
		total := remoteHdrLen + len(payload)
		if cap(dst) < total {
			out := make([]byte, total)
			copy(out[remoteHdrLen:], payload)
			dst = out
		} else {
			dst = dst[:total]
		}
		dst[0], dst[1], dst[2], dst[3] = 'V', 'W', 'F', '1'
		binary.LittleEndian.PutUint32(dst[4:8], uint32(len(payload)))
		binary.LittleEndian.PutUint32(dst[8:12], crc32.Checksum(dst[:8], remoteCRCTable))
		return dst, nil
	default:
		return dst[:0], ErrRemoteStreamInvalid
	}
}

// WriteFrame writes f to w using the configured client wire mode.
// In RemoteModeVWF1, header and payload are coalesced into a single Write call.
func (rw *RemoteStreamWriter) WriteFrame(f *wire.Frame) error {
	if rw == nil || rw.w == nil || f == nil {
		return ErrRemoteStreamInvalid
	}
	out, err := rw.EncodeInto(rw.payloadBuf[:0], f)
	if err != nil {
		return err
	}
	rw.payloadBuf = out
	if _, err := rw.w.Write(out); err != nil {
		return err
	}
	rw.stats.Frames++
	rw.stats.Rows += uint64(f.Rows)
	rw.stats.WireBytes += uint64(len(out))
	return nil
}

// WriteVWF1AsPGv3 validates an incoming raw VWF1 frame (e.g. received from a
// remote shard), decodes it under MemLimitBytes, and streams PG v3 DataRows to w.
func (rw *RemoteStreamWriter) WriteVWF1AsPGv3(rawVWF1 []byte) error {
	if rw == nil || rw.w == nil {
		return ErrRemoteStreamInvalid
	}
	if err := wire.DecodeFrameInto(&rw.scratchF, rawVWF1, rw.cfg.MemLimitBytes, &rw.frameSc); err != nil {
		if errors.Is(err, wire.ErrFrameMemLimit) {
			return ErrRemoteStreamLimit
		}
		return ErrRemoteStreamCorrupt
	}
	out, err := wire.TranscodeToPGv3DataRowsInto(rw.payloadBuf[:0], &rw.scratchF, rw.cfg.PGFormats, &rw.pgSc)
	if err != nil {
		return err
	}
	rw.payloadBuf = out
	if _, err := rw.w.Write(out); err != nil {
		return err
	}
	rw.stats.Frames++
	rw.stats.Rows += uint64(rw.scratchF.Rows)
	rw.stats.WireBytes += uint64(len(out))
	return nil
}

// WriteVWS1AsPGv3 validates an incoming stateful VWS1 frame (e.g. received
// from a remote shard), decodes it under MemLimitBytes and epoch/schema sync,
// and streams PG v3 DataRows to w.
func (rw *RemoteStreamWriter) WriteVWS1AsPGv3(rawVWS1 []byte) error {
	if rw == nil || rw.w == nil {
		return ErrRemoteStreamInvalid
	}
	if rw.vwsDec == nil {
		rw.vwsDec = wire.NewStatefulDecoder(wire.StatefulStreamOptions{
			MemLimitBytes: rw.cfg.MemLimitBytes,
		})
	}
	if err := rw.vwsDec.DecodeInto(&rw.scratchF, rawVWS1); err != nil {
		return mapRemoteStreamErr(err)
	}
	out, err := wire.TranscodeToPGv3DataRowsInto(rw.payloadBuf[:0], &rw.scratchF, rw.cfg.PGFormats, &rw.pgSc)
	if err != nil {
		return err
	}
	rw.payloadBuf = out
	if _, err := rw.w.Write(out); err != nil {
		return err
	}
	rw.stats.Frames++
	rw.stats.Rows += uint64(rw.scratchF.Rows)
	rw.stats.WireBytes += uint64(len(out))
	return nil
}

func mapRemoteStreamErr(err error) error {
	switch {
	case errors.Is(err, wire.ErrStreamDesync):
		return ErrRemoteStreamDesync
	case errors.Is(err, wire.ErrStreamMemLimit):
		return ErrRemoteStreamLimit
	default:
		return ErrRemoteStreamCorrupt
	}
}

// RemoteStreamReader decodes framed VWF1 blocks and stateful VWS1 frames sent
// by a server with strict MaxFrameBytes and MemLimitBytes checks.
type RemoteStreamReader struct {
	r        io.Reader
	cfg      RemoteStreamConfig
	frameSc  wire.FrameScratch
	vwsDec   *wire.StatefulDecoder
	hdr      [remoteVWSHdrLen]byte
	frameBuf []byte
	stats    RemoteStreamStats
}

// NewRemoteStreamReader constructs a client stream reader accepting VWF1 and VWS1.
func NewRemoteStreamReader(r io.Reader, cfg RemoteStreamConfig) *RemoteStreamReader {
	norm := cfg.normalized()
	rr := &RemoteStreamReader{r: r, cfg: norm}
	if norm.Mode == RemoteModeVWS1 {
		rr.vwsDec = wire.NewStatefulDecoder(wire.StatefulStreamOptions{
			MemLimitBytes: norm.MemLimitBytes,
		})
	}
	return rr
}

// EpochID returns the decoder's active VWS1 epoch (0 before any VWS1 frame).
func (rr *RemoteStreamReader) EpochID() uint32 {
	if rr == nil || rr.vwsDec == nil {
		return 0
	}
	return rr.vwsDec.EpochID()
}

func (rr *RemoteStreamReader) ensureVWSDec() *wire.StatefulDecoder {
	if rr.vwsDec == nil {
		rr.vwsDec = wire.NewStatefulDecoder(wire.StatefulStreamOptions{
			MemLimitBytes: rr.cfg.MemLimitBytes,
		})
	}
	return rr.vwsDec
}

// Stats returns cumulative frames, rows, and wire bytes read.
func (rr *RemoteStreamReader) Stats() RemoteStreamStats { return rr.stats }

// DecodeEnvelopeInto validates an in-memory VWF1 envelope or raw VWS1 frame and
// decodes into dst. Warm calls allocate 0 B/op.
func (rr *RemoteStreamReader) DecodeEnvelopeInto(dst *wire.Frame, env []byte) error {
	if dst == nil || len(env) < remoteHdrLen {
		return ErrRemoteStreamCorrupt
	}
	if env[0] == 'V' && env[1] == 'W' && env[2] == 'S' && env[3] == '1' {
		if len(env) < remoteVWSHdrLen+remoteVWSCRCLen {
			return ErrRemoteStreamCorrupt
		}
		if crc32.Checksum(env[:24], remoteCRCTable) != binary.LittleEndian.Uint32(env[24:28]) {
			return ErrRemoteStreamCorrupt
		}
		bodyLen := binary.LittleEndian.Uint32(env[20:24])
		if bodyLen > rr.cfg.MaxFrameBytes {
			return ErrRemoteStreamLimit
		}
		if err := rr.ensureVWSDec().DecodeInto(dst, env); err != nil {
			return mapRemoteStreamErr(err)
		}
		return nil
	}
	if env[0] != 'V' || env[1] != 'W' || env[2] != 'F' || env[3] != '1' {
		return ErrRemoteStreamCorrupt
	}
	if crc32.Checksum(env[:8], remoteCRCTable) != binary.LittleEndian.Uint32(env[8:12]) {
		return ErrRemoteStreamCorrupt
	}
	pLen := binary.LittleEndian.Uint32(env[4:8])
	if pLen > rr.cfg.MaxFrameBytes {
		return ErrRemoteStreamLimit
	}
	if remoteHdrLen+int(pLen) != len(env) {
		return ErrRemoteStreamCorrupt
	}
	if err := wire.DecodeFrameInto(dst, env[remoteHdrLen:], rr.cfg.MemLimitBytes, &rr.frameSc); err != nil {
		if errors.Is(err, wire.ErrFrameMemLimit) {
			return ErrRemoteStreamLimit
		}
		return ErrRemoteStreamCorrupt
	}
	return nil
}

// ReadFrameInto reads one framed VWF1 block or stateful VWS1 frame into dst.
// Returns io.EOF cleanly when no bytes remain before the next frame header.
func (rr *RemoteStreamReader) ReadFrameInto(dst *wire.Frame) error {
	if rr == nil || rr.r == nil || dst == nil {
		return ErrRemoteStreamInvalid
	}
	if _, err := io.ReadFull(rr.r, rr.hdr[:remoteHdrLen]); err != nil {
		return err
	}
	if rr.hdr[0] == 'V' && rr.hdr[1] == 'W' && rr.hdr[2] == 'S' && rr.hdr[3] == '1' {
		if _, err := io.ReadFull(rr.r, rr.hdr[remoteHdrLen:remoteVWSHdrLen]); err != nil {
			return err
		}
		if crc32.Checksum(rr.hdr[:24], remoteCRCTable) != binary.LittleEndian.Uint32(rr.hdr[24:28]) {
			return ErrRemoteStreamCorrupt
		}
		bodyLen := binary.LittleEndian.Uint32(rr.hdr[20:24])
		if bodyLen > rr.cfg.MaxFrameBytes {
			return ErrRemoteStreamLimit
		}
		total := remoteVWSHdrLen + int(bodyLen) + remoteVWSCRCLen
		if cap(rr.frameBuf) < total {
			rr.frameBuf = make([]byte, total)
		} else {
			rr.frameBuf = rr.frameBuf[:total]
		}
		copy(rr.frameBuf[:remoteVWSHdrLen], rr.hdr[:remoteVWSHdrLen])
		if _, err := io.ReadFull(rr.r, rr.frameBuf[remoteVWSHdrLen:total]); err != nil {
			return err
		}
		if err := rr.ensureVWSDec().DecodeInto(dst, rr.frameBuf); err != nil {
			return mapRemoteStreamErr(err)
		}
		rr.stats.Frames++
		rr.stats.Rows += uint64(dst.Rows)
		rr.stats.WireBytes += uint64(total)
		return nil
	}
	if rr.hdr[0] != 'V' || rr.hdr[1] != 'W' || rr.hdr[2] != 'F' || rr.hdr[3] != '1' {
		return ErrRemoteStreamCorrupt
	}
	if crc32.Checksum(rr.hdr[:8], remoteCRCTable) != binary.LittleEndian.Uint32(rr.hdr[8:12]) {
		return ErrRemoteStreamCorrupt
	}
	pLen := binary.LittleEndian.Uint32(rr.hdr[4:8])
	if pLen > rr.cfg.MaxFrameBytes {
		return ErrRemoteStreamLimit
	}
	if cap(rr.frameBuf) < int(pLen) {
		rr.frameBuf = make([]byte, pLen)
	} else {
		rr.frameBuf = rr.frameBuf[:pLen]
	}
	if _, err := io.ReadFull(rr.r, rr.frameBuf); err != nil {
		return err
	}
	if err := wire.DecodeFrameInto(dst, rr.frameBuf, rr.cfg.MemLimitBytes, &rr.frameSc); err != nil {
		if errors.Is(err, wire.ErrFrameMemLimit) {
			return ErrRemoteStreamLimit
		}
		return ErrRemoteStreamCorrupt
	}
	rr.stats.Frames++
	rr.stats.Rows += uint64(dst.Rows)
	rr.stats.WireBytes += uint64(remoteHdrLen) + uint64(pLen)
	return nil
}

// WriteXCR1Frame writes a compressed XCR1 snapshot payload wrapped in a
// 12-byte Castagnoli CRC32C envelope in a single Write call.
func (rw *RemoteStreamWriter) WriteXCR1Frame(rawXCR1 []byte) error {
	return rw.writeSnapshotEnvelope([4]byte{'X', 'C', 'R', '1'}, rawXCR1)
}

// WriteFRL1Frame writes a compressed FRL1 snapshot payload wrapped in a
// 12-byte Castagnoli CRC32C envelope in a single Write call.
func (rw *RemoteStreamWriter) WriteFRL1Frame(rawFRL1 []byte) error {
	return rw.writeSnapshotEnvelope([4]byte{'F', 'R', 'L', '1'}, rawFRL1)
}

func (rw *RemoteStreamWriter) writeSnapshotEnvelope(magic [4]byte, payload []byte) error {
	if rw == nil || rw.w == nil || len(payload) < 4 {
		return ErrRemoteStreamInvalid
	}
	if payload[0] != magic[0] || payload[1] != magic[1] || payload[2] != magic[2] || payload[3] != magic[3] {
		return ErrRemoteStreamCorrupt
	}
	if uint64(len(payload)) > uint64(rw.cfg.MaxFrameBytes) {
		return ErrRemoteStreamLimit
	}
	total := remoteHdrLen + len(payload)
	if cap(rw.payloadBuf) < total {
		rw.payloadBuf = make([]byte, total)
	} else {
		rw.payloadBuf = rw.payloadBuf[:total]
	}
	env := rw.payloadBuf
	copy(env[:4], magic[:])
	binary.LittleEndian.PutUint32(env[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(env[8:12], crc32.Checksum(env[:8], remoteCRCTable))
	copy(env[remoteHdrLen:], payload)
	if _, err := rw.w.Write(env); err != nil {
		return err
	}
	rw.stats.Frames++
	rw.stats.WireBytes += uint64(total)
	return nil
}

// ReadSnapshotFrameInto reads a 12-byte CRC32C-framed XCR1 or FRL1 snapshot
// payload into dst[:0], validating magic, header CRC32C, and MaxFrameBytes
// before growing dst.
func (rr *RemoteStreamReader) ReadSnapshotFrameInto(dst []byte) (magic [4]byte, payload []byte, err error) {
	if rr == nil || rr.r == nil {
		return magic, dst[:0], ErrRemoteStreamInvalid
	}
	if _, err := io.ReadFull(rr.r, rr.hdr[:remoteHdrLen]); err != nil {
		return magic, dst[:0], err
	}
	copy(magic[:], rr.hdr[:4])
	isXCR := magic == [4]byte{'X', 'C', 'R', '1'}
	isFRL := magic == [4]byte{'F', 'R', 'L', '1'}
	if !isXCR && !isFRL {
		return magic, dst[:0], ErrRemoteStreamCorrupt
	}
	if crc32.Checksum(rr.hdr[:8], remoteCRCTable) != binary.LittleEndian.Uint32(rr.hdr[8:12]) {
		return magic, dst[:0], ErrRemoteStreamCorrupt
	}
	pLen := binary.LittleEndian.Uint32(rr.hdr[4:8])
	if pLen > rr.cfg.MaxFrameBytes {
		return magic, dst[:0], ErrRemoteStreamLimit
	}
	if cap(dst) < int(pLen) {
		dst = make([]byte, pLen)
	} else {
		dst = dst[:pLen]
	}
	if _, err := io.ReadFull(rr.r, dst); err != nil {
		return magic, dst[:0], err
	}
	if len(dst) < 4 || dst[0] != magic[0] || dst[1] != magic[1] || dst[2] != magic[2] || dst[3] != magic[3] {
		return magic, dst[:0], ErrRemoteStreamCorrupt
	}
	rr.stats.Frames++
	rr.stats.WireBytes += uint64(remoteHdrLen) + uint64(pLen)
	return magic, dst, nil
}
