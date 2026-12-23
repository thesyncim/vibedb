package pgwire

import (
	"encoding/binary"
	"errors"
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
)

const (
	remoteDefaultMaxFrameBytes = 16 << 20
	remoteDefaultMemLimitBytes = 64 << 20
	remoteHdrLen               = 12
)

var (
	remoteCRCTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrRemoteStreamCorrupt reports bad framing, magic, or CRC32C mismatch.
	ErrRemoteStreamCorrupt = errors.New("pgwire: corrupt remote columnar stream")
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

// RemoteStreamWriter streams wire.Frame batches to either a standard PG v3
// client (transparently transcoded) or a columnar VWF1 client (zero-transcode).
// Single-consumer; zero background goroutines and zero unsafe.
type RemoteStreamWriter struct {
	w          io.Writer
	cfg        RemoteStreamConfig
	frameSc    wire.FrameScratch
	pgSc       wire.PGTranscodeScratch
	payloadBuf []byte
	scratchF   wire.Frame
	stats      RemoteStreamStats
}

// NewRemoteStreamWriter constructs a client stream writer for w.
func NewRemoteStreamWriter(w io.Writer, cfg RemoteStreamConfig) *RemoteStreamWriter {
	return &RemoteStreamWriter{w: w, cfg: cfg.normalized()}
}

// Stats returns cumulative frames, rows, and wire bytes written.
func (rw *RemoteStreamWriter) Stats() RemoteStreamStats { return rw.stats }

// EncodeInto serializes f into dst[:0] according to rw.cfg.Mode (PG v3 DataRow
// bytes or framed VWF1 envelope). Warm calls allocate 0 B/op (with
// EncodeOpts.DisableShred true in RemoteModeVWF1).
func (rw *RemoteStreamWriter) EncodeInto(dst []byte, f *wire.Frame) ([]byte, error) {
	if rw == nil || f == nil {
		return dst[:0], ErrRemoteStreamInvalid
	}
	switch rw.cfg.Mode {
	case RemoteModePGv3:
		return wire.TranscodeToPGv3DataRowsInto(dst[:0], f, rw.cfg.PGFormats, &rw.pgSc)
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

// RemoteStreamReader decodes framed VWF1 blocks sent by a server in
// RemoteModeVWF1 with strict MaxFrameBytes and MemLimitBytes checks.
type RemoteStreamReader struct {
	r        io.Reader
	cfg      RemoteStreamConfig
	frameSc  wire.FrameScratch
	hdr      [remoteHdrLen]byte
	frameBuf []byte
	stats    RemoteStreamStats
}

// NewRemoteStreamReader constructs a VWF1 client stream reader pulling from r.
func NewRemoteStreamReader(r io.Reader, cfg RemoteStreamConfig) *RemoteStreamReader {
	return &RemoteStreamReader{r: r, cfg: cfg.normalized()}
}

// Stats returns cumulative frames, rows, and wire bytes read.
func (rr *RemoteStreamReader) Stats() RemoteStreamStats { return rr.stats }

// ReadFrameInto reads one framed VWF1 block into dst. Returns io.EOF cleanly
// when no bytes remain before the next frame header.
func (rr *RemoteStreamReader) ReadFrameInto(dst *wire.Frame) error {
	if rr == nil || rr.r == nil || dst == nil {
		return ErrRemoteStreamInvalid
	}
	if _, err := io.ReadFull(rr.r, rr.hdr[:]); err != nil {
		return err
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
