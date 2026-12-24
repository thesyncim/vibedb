package shardservice

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/wire"
)

// ColumnarFrameKind identifies the wire frame format carried on a shard stream.
type ColumnarFrameKind uint8

const (
	ColumnarFrameVWF1 ColumnarFrameKind = iota + 1
	ColumnarFrameVWS1
	ColumnarFrameXCR1
	ColumnarFrameFRL1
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
	colWireCRCTable = crc32c.Table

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

// WriteXCR1Frame writes a compressed XCR1 snapshot payload in a 12-byte
// Castagnoli CRC32C envelope with a single coalesced Write call.
func (cw *ColumnarWireWriter) WriteXCR1Frame(rawXCR1 []byte) error {
	return cw.writeSnapshotEnvelope([4]byte{'X', 'C', 'R', '1'}, rawXCR1)
}

// WriteFRL1Frame writes a compressed FRL1 snapshot payload in a 12-byte
// Castagnoli CRC32C envelope with a single coalesced Write call.
func (cw *ColumnarWireWriter) WriteFRL1Frame(rawFRL1 []byte) error {
	return cw.writeSnapshotEnvelope([4]byte{'F', 'R', 'L', '1'}, rawFRL1)
}

func (cw *ColumnarWireWriter) writeSnapshotEnvelope(magic [4]byte, payload []byte) error {
	if cw == nil || cw.w == nil || len(payload) < 4 {
		return ErrColumnarWireInvalid
	}
	if payload[0] != magic[0] || payload[1] != magic[1] || payload[2] != magic[2] || payload[3] != magic[3] {
		return ErrColumnarWireCorrupt
	}
	if uint64(len(payload)) > uint64(cw.cfg.MaxFrameBytes) {
		return ErrColumnarWireTooLarge
	}
	total := colWireHdrLen + len(payload)
	if cap(cw.envBuf) < total {
		cw.envBuf = make([]byte, total)
	} else {
		cw.envBuf = cw.envBuf[:total]
	}
	env := cw.envBuf
	copy(env[:4], magic[:])
	binary.LittleEndian.PutUint32(env[4:8], uint32(len(payload)))
	binary.LittleEndian.PutUint32(env[8:12], crc32.Checksum(env[:8], colWireCRCTable))
	copy(env[colWireHdrLen:], payload)
	if _, err := cw.w.Write(env); err != nil {
		return err
	}
	cw.stats.Frames++
	cw.stats.WireBytes += uint64(total)
	return nil
}

// ReadRawFrameInto reads any framed VWF1, VWS1, XCR1, or FRL1 packet into dst[:0],
// validating header magic, header CRC32C, and MaxFrameBytes before allocation.
func (cr *ColumnarWireReader) ReadRawFrameInto(dst []byte) (ColumnarFrameKind, []byte, error) {
	if cr == nil || cr.r == nil {
		return 0, dst[:0], ErrColumnarWireInvalid
	}
	if _, err := io.ReadFull(cr.r, cr.hdr[:colWireHdrLen]); err != nil {
		return 0, dst[:0], err
	}
	m := [4]byte{cr.hdr[0], cr.hdr[1], cr.hdr[2], cr.hdr[3]}
	if m == [4]byte{'V', 'W', 'S', '1'} {
		if _, err := io.ReadFull(cr.r, cr.hdr[colWireHdrLen:colWireVWSHdrLen]); err != nil {
			return 0, dst[:0], err
		}
		if crc32.Checksum(cr.hdr[:24], colWireCRCTable) != binary.LittleEndian.Uint32(cr.hdr[24:28]) {
			return 0, dst[:0], ErrColumnarWireCorrupt
		}
		bodyLen := binary.LittleEndian.Uint32(cr.hdr[20:24])
		if bodyLen > cr.cfg.MaxFrameBytes {
			return 0, dst[:0], ErrColumnarWireTooLarge
		}
		total := colWireVWSHdrLen + int(bodyLen) + colWireVWSCRCLen
		if cap(dst) < total {
			dst = make([]byte, total)
		} else {
			dst = dst[:total]
		}
		copy(dst[:colWireVWSHdrLen], cr.hdr[:colWireVWSHdrLen])
		if _, err := io.ReadFull(cr.r, dst[colWireVWSHdrLen:total]); err != nil {
			return 0, dst[:0], err
		}
		cr.stats.Frames++
		cr.stats.WireBytes += uint64(total)
		return ColumnarFrameVWS1, dst, nil
	}
	var kind ColumnarFrameKind
	switch m {
	case [4]byte{'V', 'W', 'F', '1'}:
		kind = ColumnarFrameVWF1
	case [4]byte{'X', 'C', 'R', '1'}:
		kind = ColumnarFrameXCR1
	case [4]byte{'F', 'R', 'L', '1'}:
		kind = ColumnarFrameFRL1
	default:
		return 0, dst[:0], ErrColumnarWireCorrupt
	}
	if crc32.Checksum(cr.hdr[:8], colWireCRCTable) != binary.LittleEndian.Uint32(cr.hdr[8:12]) {
		return 0, dst[:0], ErrColumnarWireCorrupt
	}
	pLen := binary.LittleEndian.Uint32(cr.hdr[4:8])
	if pLen > cr.cfg.MaxFrameBytes {
		return 0, dst[:0], ErrColumnarWireTooLarge
	}
	if cap(dst) < int(pLen) {
		dst = make([]byte, pLen)
	} else {
		dst = dst[:pLen]
	}
	if _, err := io.ReadFull(cr.r, dst); err != nil {
		return 0, dst[:0], err
	}
	if (kind == ColumnarFrameXCR1 || kind == ColumnarFrameFRL1) &&
		(len(dst) < 4 || dst[0] != m[0] || dst[1] != m[1] || dst[2] != m[2] || dst[3] != m[3]) {
		return 0, dst[:0], ErrColumnarWireCorrupt
	}
	cr.stats.Frames++
	cr.stats.WireBytes += uint64(colWireHdrLen) + uint64(pLen)
	return kind, dst, nil
}

// RemotePushdownExecutor runs verified exprjit predicate optimization,
// zone-map partial evaluation (BlockSkip / BlockAllMatch / BlockPartial),
// OpInBitset64 / Float64 evaluation, and zero-decompression packed u8/u16
// queries directly ahead of stateful VWS1 shard streaming.
// Single-consumer; zero background goroutines; zero unsafe.
type RemotePushdownExecutor struct {
	cache    *exprjit.CodeCache
	optNodes [exprjit.MaxOps]exprjit.Node
	peNodes  [exprjit.MaxOps]exprjit.Node
	indices  []uint32
	outFrame wire.Frame
	evalRes  exprjit.EvalResult
}

// NewRemotePushdownExecutor creates a pushdown executor backed by a bounded
// exprjit CodeCache (0 uses a 1 MiB cache).
func NewRemotePushdownExecutor(cacheBytes int) *RemotePushdownExecutor {
	if cacheBytes <= 0 {
		cacheBytes = 1 << 20
	}
	return &RemotePushdownExecutor{
		cache: exprjit.NewCodeCache(cacheBytes),
	}
}

// Close releases compiled executable pages retained by the code cache.
func (rp *RemotePushdownExecutor) Close() error {
	if rp == nil || rp.cache == nil {
		return nil
	}
	return rp.cache.Close()
}

// PrepareBlock runs VerifyIR -> OptimizeInto -> PartialEvalInto against the
// block's zone-map ranges, returning the block status and compiled program
// (nil when status == exprjit.BlockSkip). Caller must Release non-nil programs.
func (rp *RemotePushdownExecutor) PrepareBlock(
	p *exprjit.Program,
	ranges []exprjit.ColRange,
) (*exprjit.CompiledProgram, exprjit.BlockStatus, error) {
	if rp == nil || p == nil {
		return nil, exprjit.BlockPartial, ErrColumnarWireInvalid
	}
	opt, err := exprjit.OptimizeInto(p, rp.optNodes[:0])
	if err != nil {
		return nil, exprjit.BlockPartial, err
	}
	vp, err := exprjit.VerifyIR(&opt)
	if err != nil {
		return nil, exprjit.BlockPartial, err
	}
	status := exprjit.BlockPartial
	prog := opt
	if len(ranges) > 0 {
		pe, st := exprjit.PartialEvalInto(vp, ranges, rp.peNodes[:0])
		status = st
		if st == exprjit.BlockSkip {
			return nil, exprjit.BlockSkip, nil
		}
		prog = pe
	}
	cp, err := rp.cache.Compile(&prog)
	if err != nil {
		return nil, status, err
	}
	return cp, status, nil
}

// FilterAndStreamVWS1 evaluates a compiled SinkFilterIndices pushdown program
// (or short-circuits immediately on BlockSkip/BlockAllMatch), gathers matching
// rows into reusable scratch without heap allocations warm, and streams the
// filtered batch over cw (stateful VWS1 or stateless VWF1).
func (rp *RemotePushdownExecutor) FilterAndStreamVWS1(
	cp *exprjit.CompiledProgram,
	status exprjit.BlockStatus,
	in *exprjit.EvalInput,
	src *wire.Frame,
	cw *ColumnarWireWriter,
) (int, error) {
	if rp == nil || src == nil || cw == nil {
		return 0, ErrColumnarWireInvalid
	}
	if status == exprjit.BlockSkip {
		return 0, nil
	}
	if status == exprjit.BlockAllMatch {
		if err := cw.WriteFrame(src); err != nil {
			return 0, err
		}
		return src.Rows, nil
	}
	if cp == nil || in == nil {
		return 0, ErrColumnarWireInvalid
	}
	rows := src.Rows
	if cap(rp.indices) < rows {
		rp.indices = make([]uint32, rows)
	}
	inCopy := *in
	inCopy.RowCount = rows
	inCopy.OutIndices = rp.indices[:rows]
	rp.evalRes = exprjit.EvalResult{}
	if err := cp.Eval(&inCopy, &rp.evalRes); err != nil {
		return 0, err
	}
	matched := int(rp.evalRes.Count)
	if matched == 0 {
		return 0, nil
	}
	gatherWireFrame(&rp.outFrame, src, rp.indices[:matched])
	if err := cw.WriteFrame(&rp.outFrame); err != nil {
		return 0, err
	}
	return matched, nil
}

// EvalPacked executes a zero-decompression uint8/uint16 predicate directly
// over compressed column bytes via exprjit.CompilePacked.
func (rp *RemotePushdownExecutor) EvalPacked(
	q exprjit.PackedQuery,
	col exprjit.PackedCol,
	rowCount int,
	outIndices []uint32,
) (exprjit.EvalResult, error) {
	var res exprjit.EvalResult
	cp, err := exprjit.CompilePacked(q)
	if err != nil {
		return res, err
	}
	defer cp.Release()
	if err := cp.Eval(col, rowCount, 0, outIndices, &res); err != nil {
		return res, err
	}
	return res, nil
}

func gatherWireFrame(dst, src *wire.Frame, idx []uint32) {
	nCols := len(src.Cols)
	matched := len(idx)
	dst.Reset(nCols)
	dst.Rows = matched
	for c := range nCols {
		sc := &src.Cols[c]
		dc := &dst.Cols[c]
		dc.Kind = sc.Kind
		hasValid := len(sc.Valid) == src.Rows
		if hasValid {
			if cap(dc.Valid) < matched {
				dc.Valid = make([]bool, matched)
			} else {
				dc.Valid = dc.Valid[:matched]
			}
			for i, r := range idx {
				dc.Valid[i] = sc.Valid[r]
			}
		} else {
			dc.Valid = nil
		}
		switch sc.Kind {
		case wire.ColInt64:
			if cap(dc.Ints) < matched {
				dc.Ints = make([]int64, matched)
			} else {
				dc.Ints = dc.Ints[:matched]
			}
			for i, r := range idx {
				dc.Ints[i] = sc.Ints[r]
			}
		case wire.ColFloat64:
			if cap(dc.Floats) < matched {
				dc.Floats = make([]float64, matched)
			} else {
				dc.Floats = dc.Floats[:matched]
			}
			for i, r := range idx {
				dc.Floats[i] = sc.Floats[r]
			}
		case wire.ColBool:
			if cap(dc.Bools) < matched {
				dc.Bools = make([]bool, matched)
			} else {
				dc.Bools = dc.Bools[:matched]
			}
			for i, r := range idx {
				dc.Bools[i] = sc.Bools[r]
			}
		case wire.ColBytes:
			if cap(dc.Bytes) < matched {
				dc.Bytes = make([][]byte, matched)
			} else {
				dc.Bytes = dc.Bytes[:matched]
			}
			for i, r := range idx {
				dc.Bytes[i] = sc.Bytes[r]
			}
		}
	}
}

// RemotePointShortCircuit accelerates remote point lookups by checking a
// Graf-Lemire BFF1 BinaryFuse8 filter before touching the pointer-free SWAR
// VART adaptive radix tree. Warm lookups allocate 0 B/op, 0 allocs/op.
type RemotePointShortCircuit struct {
	Fuse        *index.BinaryFuse8
	ART         *index.ART
	FuseSkipped uint64
	ARTHits     uint64
	ARTMisses   uint64
}

// Lookup returns (val, hit, fuseFiltered). When fuseFiltered is true, the key
// is provably absent (0% false negatives) and ART/storage was skipped.
func (sc *RemotePointShortCircuit) Lookup(key uint64, keyBytes []byte) (val uint64, hit bool, fuseFiltered bool) {
	if sc == nil {
		return 0, false, false
	}
	if sc.Fuse != nil && !sc.Fuse.Contains(key) {
		sc.FuseSkipped++
		return 0, false, true
	}
	if sc.ART == nil {
		sc.ARTMisses++
		return 0, false, false
	}
	v, ok := sc.ART.Get(keyBytes)
	if ok {
		sc.ARTHits++
		return v, true, false
	}
	sc.ARTMisses++
	return 0, false, false
}
