package pgwire

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	vzw1Magic0 = 'V'
	vzw1Magic1 = 'Z'
	vzw1Magic2 = 'W'
	vzw1Magic3 = '1'
	vzw1Ver    = 1
	vzw1HdrLen = 32
	vzw1HdrCRC = 20 // Castagnoli CRC32C over bytes 0..19
	vzw1DirLen = 12
	vzw1CRCLen = 4

	// DefaultMaxConnMemBytes caps per-connection VZW1 scratch RAM at 64 KiB.
	DefaultMaxConnMemBytes int64 = 64 << 10
	// vzw1MaxFramePayload bounds single frame allocations fail-closed (16 MiB).
	vzw1MaxFramePayload uint64 = 16 << 20
	vzw1MaxCols                = 4096
)

// VZW1FrameType identifies the VZW1 tunnel frame payload kind.
type VZW1FrameType uint8

const (
	VZW1FrameDataPassthrough VZW1FrameType = 1
	VZW1FrameDictInstall     VZW1FrameType = 2
	VZW1FramePGWireRaw       VZW1FrameType = 3
	VZW1FrameEndOfStream     VZW1FrameType = 4
)

// VZW1ChunkKind identifies the logical column kind carried in a passthrough chunk.
type VZW1ChunkKind uint8

const (
	VZW1ChunkInt64   VZW1ChunkKind = 1
	VZW1ChunkFloat64 VZW1ChunkKind = 2
	VZW1ChunkBool    VZW1ChunkKind = 3
	VZW1ChunkString  VZW1ChunkKind = 4
	VZW1ChunkVPC2    VZW1ChunkKind = 5 // raw VPC2 cascading frame (storeio.EncodeCascade*)
	VZW1ChunkVPK2Raw VZW1ChunkKind = 6 // raw VPK1/VPK2 column chunk (VPK1View.RawColumnChunk)
)

var (
	vzw1CRCTable = crc32c.Table

	// ErrVZW1BudgetExceeded is returned when a connection or global wire memory cap is hit.
	ErrVZW1BudgetExceeded = errors.New("pgwire: vzw1 wire memory budget exceeded")
	// ErrVZW1Corrupt is returned on magic, version, CRC32C, bounds, or length mismatch.
	ErrVZW1Corrupt = errors.New("pgwire: corrupt vzw1 wire frame")
	// ErrVZW1Truncated is returned when a VZW1 frame ends prematurely.
	ErrVZW1Truncated = errors.New("pgwire: truncated vzw1 wire frame")
	// ErrVZW1Sequence is returned on out-of-order VZW1 frame sequence numbers.
	ErrVZW1Sequence = errors.New("pgwire: vzw1 frame sequence mismatch")
	// ErrVZW1DictMissing is returned when a passthrough frame references an unknown dictID.
	ErrVZW1DictMissing = errors.New("pgwire: vzw1 shared table dict missing")
	// ErrVZW1BufferTooSmall is returned when dst lacks capacity for zero-alloc encoding.
	ErrVZW1BufferTooSmall = errors.New("pgwire: vzw1 destination buffer too small")
)

// --- 1. Lock-Free Atomic WireMemBudget + Hard Per-Connection Cap -------------

// WireMemBudget enforces both a hard per-connection byte cap (MaxConnMemBytes)
// and a lock-free atomic global memory ceiling across all VZW1 connections.
// Contains zero GC pointers.
type WireMemBudget struct {
	used         atomic.Int64
	peak         atomic.Int64
	rejected     atomic.Uint64
	limit        int64
	maxConnBytes int64
}

// NewWireMemBudget creates a global budget with per-connection cap maxConnBytes
// (defaults to DefaultMaxConnMemBytes when <= 0).
func NewWireMemBudget(globalLimit, maxConnBytes int64) *WireMemBudget {
	if maxConnBytes <= 0 {
		maxConnBytes = DefaultMaxConnMemBytes
	}
	if globalLimit < maxConnBytes {
		globalLimit = maxConnBytes
	}
	return &WireMemBudget{
		limit:        globalLimit,
		maxConnBytes: maxConnBytes,
	}
}

// Limit returns the global memory ceiling in bytes.
func (b *WireMemBudget) Limit() int64 { return b.limit }

// MaxConnMemBytes returns the hard per-connection byte cap.
func (b *WireMemBudget) MaxConnMemBytes() int64 { return b.maxConnBytes }

// Used returns currently reserved bytes across all connections.
func (b *WireMemBudget) Used() int64 { return b.used.Load() }

// Peak returns the high-water mark of global reserved bytes.
func (b *WireMemBudget) Peak() int64 { return b.peak.Load() }

// Rejected returns the count of refused reservations due to caps.
func (b *WireMemBudget) Rejected() uint64 { return b.rejected.Load() }

// Reserve atomically reserves n bytes if used+n <= limit.
func (b *WireMemBudget) Reserve(n int64) bool {
	if n <= 0 {
		return true
	}
	if n > b.limit {
		b.rejected.Add(1)
		return false
	}
	for {
		cur := b.used.Load()
		if cur > b.limit-n {
			b.rejected.Add(1)
			return false
		}
		next := cur + n
		if b.used.CompareAndSwap(cur, next) {
			for {
				p := b.peak.Load()
				if next <= p || b.peak.CompareAndSwap(p, next) {
					break
				}
			}
			return true
		}
	}
}

// Release frees n previously reserved bytes.
func (b *WireMemBudget) Release(n int64) {
	if n <= 0 {
		return
	}
	for {
		cur := b.used.Load()
		next := cur - n
		if next < 0 {
			next = 0
		}
		if b.used.CompareAndSwap(cur, next) {
			return
		}
	}
}

// VZW1ConnBudget enforces a single connection's hard MaxConnMemBytes cap while
// reserving against the parent global WireMemBudget. Zero GC pointers.
type VZW1ConnBudget struct {
	used   atomic.Int64
	limit  int64
	global *WireMemBudget
}

// AcquireConnBudget binds a connection budget capped at min(wantLimit, b.MaxConnMemBytes()).
func (b *WireMemBudget) AcquireConnBudget(wantLimit int64) *VZW1ConnBudget {
	lim := b.maxConnBytes
	if wantLimit > 0 && wantLimit < lim {
		lim = wantLimit
	}
	return &VZW1ConnBudget{
		limit:  lim,
		global: b,
	}
}

// Reserve enforces both the per-connection cap and the global budget.
func (cb *VZW1ConnBudget) Reserve(n int64) error {
	if n <= 0 {
		return nil
	}
	for {
		cur := cb.used.Load()
		if cur > cb.limit-n {
			cb.global.rejected.Add(1)
			return ErrVZW1BudgetExceeded
		}
		if cb.used.CompareAndSwap(cur, cur+n) {
			break
		}
	}
	if !cb.global.Reserve(n) {
		cb.used.Add(-n)
		return ErrVZW1BudgetExceeded
	}
	return nil
}

// Release returns n bytes to both connection and global budgets.
func (cb *VZW1ConnBudget) Release(n int64) {
	if n <= 0 {
		return
	}
	cb.used.Add(-n)
	cb.global.Release(n)
}

// Used returns bytes currently held by this connection.
func (cb *VZW1ConnBudget) Used() int64 { return cb.used.Load() }

// Close releases any remaining reserved bytes.
func (cb *VZW1ConnBudget) Close() {
	rem := cb.used.Swap(0)
	if rem > 0 {
		cb.global.Release(rem)
	}
}

// --- 2. Shared Immutable VPKTableDict Cache (0 B/conn!) ----------------------

// VZW1SharedDictCache shares immutable CRC32C-authenticated storeio.VPKTableDict
// instances across all connections so per-connection dictionary RAM is 0 B/conn.
type VZW1SharedDictCache struct {
	mu    sync.RWMutex
	dicts map[uint64]*storeio.VPKTableDict
}

// NewVZW1SharedDictCache creates an empty shared dictionary registry.
func NewVZW1SharedDictCache() *VZW1SharedDictCache {
	return &VZW1SharedDictCache{
		dicts: make(map[uint64]*storeio.VPKTableDict),
	}
}

// Register stores an already-validated immutable table dictionary.
func (c *VZW1SharedDictCache) Register(d *storeio.VPKTableDict) {
	if d == nil {
		return
	}
	c.mu.Lock()
	c.dicts[d.ID()] = d
	c.mu.Unlock()
}

// Install validates raw bytes fail-closed via UnmarshalVPKTableDict and caches
// the immutable dictionary under its authenticated ID.
func (c *VZW1SharedDictCache) Install(raw []byte) (*storeio.VPKTableDict, error) {
	d, err := storeio.UnmarshalVPKTableDict(raw)
	if err != nil {
		return nil, err
	}
	c.Register(d)
	return d, nil
}

// Get returns the shared immutable dictionary for id, or nil if absent.
func (c *VZW1SharedDictCache) Get(id uint64) *storeio.VPKTableDict {
	c.mu.RLock()
	d := c.dicts[id]
	c.mu.RUnlock()
	return d
}

// --- 3. VZW1 Zero-Recompress Passthrough Framing & Validation ----------------

// VZW1ChunkRef points at an already-encoded VPC2 or VPK1/VPK2 column chunk for
// zero-recompress verbatim streaming onto the wire.
type VZW1ChunkRef struct {
	Kind     VZW1ChunkKind
	Encoding uint8
	BitWidth uint8
	Flags    uint8
	NonNull  uint32
	Data     []byte // borrowed encoded bytes (copied verbatim, never recompressed!)
}

// VZW1ChunkView is a zero-copy validated view over one column inside a VZW1 frame.
type VZW1ChunkView struct {
	Kind     VZW1ChunkKind
	Encoding uint8
	BitWidth uint8
	Flags    uint8
	NonNull  uint32
	Data     []byte
}

// VZW1FrameView is a zero-copy validated view over a decoded VZW1 wire frame.
type VZW1FrameView struct {
	Type    VZW1FrameType
	Rows    uint32
	Seq     uint32
	DictID  uint64
	Payload []byte
	Chunks  []VZW1ChunkView
}

// VZW1EncodedPassthroughSize returns the exact wire length of a passthrough frame.
func VZW1EncodedPassthroughSize(chunks []VZW1ChunkRef) (int, error) {
	if len(chunks) > vzw1MaxCols {
		return 0, ErrVZW1Corrupt
	}
	pay := uint64(len(chunks)) * vzw1DirLen
	for i := range chunks {
		pay += uint64(len(chunks[i].Data))
	}
	if pay > vzw1MaxFramePayload {
		return 0, ErrVZW1Corrupt
	}
	return int(vzw1HdrLen + pay + vzw1CRCLen), nil
}

// EncodeVZW1PassthroughInto frames already-encoded VPC2/VPK2 column chunks
// verbatim (zero recompression) with Castagnoli header+body CRC32C.
// Performs 0 B/op, 0 allocs/op when dst has sufficient capacity.
func EncodeVZW1PassthroughInto(dst []byte, rows, seq uint32, dictID uint64, chunks []VZW1ChunkRef) ([]byte, error) {
	total, err := VZW1EncodedPassthroughSize(chunks)
	if err != nil {
		return dst, err
	}
	start := len(dst)
	if cap(dst)-start < total {
		return dst, ErrVZW1BufferTooSmall
	}
	out := dst[:start+total]
	buf := out[start:]
	payLen := total - vzw1HdrLen - vzw1CRCLen

	clear(buf[:vzw1HdrLen])
	buf[0], buf[1], buf[2], buf[3] = vzw1Magic0, vzw1Magic1, vzw1Magic2, vzw1Magic3
	buf[4] = vzw1Ver
	buf[5] = byte(VZW1FrameDataPassthrough)
	binary.LittleEndian.PutUint16(buf[6:8], uint16(len(chunks)))
	binary.LittleEndian.PutUint32(buf[8:12], rows)
	binary.LittleEndian.PutUint32(buf[12:16], seq)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(payLen))
	binary.LittleEndian.PutUint32(buf[20:24], crc32.Checksum(buf[:vzw1HdrCRC], vzw1CRCTable))
	binary.LittleEndian.PutUint64(buf[24:32], dictID)

	dirPos := vzw1HdrLen
	dataPos := vzw1HdrLen + len(chunks)*vzw1DirLen
	for i := range chunks {
		ch := &chunks[i]
		buf[dirPos] = byte(ch.Kind)
		buf[dirPos+1] = ch.Encoding
		buf[dirPos+2] = ch.BitWidth
		buf[dirPos+3] = ch.Flags
		binary.LittleEndian.PutUint32(buf[dirPos+4:dirPos+8], uint32(len(ch.Data)))
		binary.LittleEndian.PutUint32(buf[dirPos+8:dirPos+12], ch.NonNull)
		dirPos += vzw1DirLen
		dataPos += copy(buf[dataPos:], ch.Data)
	}
	bodyCRC := crc32.Checksum(buf[:vzw1HdrLen+payLen], vzw1CRCTable)
	binary.LittleEndian.PutUint32(buf[vzw1HdrLen+payLen:], bodyCRC)
	return out, nil
}

// EncodeVZW1SimpleFrameInto encodes DictInstall, PGWireRaw, or EndOfStream frames
// with Castagnoli header+body CRC32C. Allocates 0 B/op when dst has capacity.
func EncodeVZW1SimpleFrameInto(dst []byte, ft VZW1FrameType, seq uint32, dictID uint64, payload []byte) ([]byte, error) {
	if uint64(len(payload)) > vzw1MaxFramePayload {
		return dst, ErrVZW1Corrupt
	}
	total := vzw1HdrLen + len(payload) + vzw1CRCLen
	start := len(dst)
	if cap(dst)-start < total {
		return dst, ErrVZW1BufferTooSmall
	}
	out := dst[:start+total]
	buf := out[start:]

	clear(buf[:vzw1HdrLen])
	buf[0], buf[1], buf[2], buf[3] = vzw1Magic0, vzw1Magic1, vzw1Magic2, vzw1Magic3
	buf[4] = vzw1Ver
	buf[5] = byte(ft)
	binary.LittleEndian.PutUint32(buf[12:16], seq)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(payload)))
	binary.LittleEndian.PutUint32(buf[20:24], crc32.Checksum(buf[:vzw1HdrCRC], vzw1CRCTable))
	binary.LittleEndian.PutUint64(buf[24:32], dictID)
	copy(buf[vzw1HdrLen:], payload)
	bodyCRC := crc32.Checksum(buf[:vzw1HdrLen+len(payload)], vzw1CRCTable)
	binary.LittleEndian.PutUint32(buf[vzw1HdrLen+len(payload):], bodyCRC)
	return out, nil
}

// OpenVZW1FrameInto validates a serialized VZW1 frame fail-closed (magic,
// version, header CRC32C, payload length ceiling, exact length, body CRC32C,
// and chunk directory bounds) with zero heap allocations warm.
func OpenVZW1FrameInto(raw []byte, dst *VZW1FrameView) (int, error) {
	if len(raw) < vzw1HdrLen {
		return 0, ErrVZW1Truncated
	}
	if raw[0] != vzw1Magic0 || raw[1] != vzw1Magic1 || raw[2] != vzw1Magic2 || raw[3] != vzw1Magic3 {
		return 0, ErrVZW1Corrupt
	}
	if raw[4] != vzw1Ver {
		return 0, ErrVZW1Corrupt
	}
	ft := VZW1FrameType(raw[5])
	if ft < VZW1FrameDataPassthrough || ft > VZW1FrameEndOfStream {
		return 0, ErrVZW1Corrupt
	}
	if crc32.Checksum(raw[:vzw1HdrCRC], vzw1CRCTable) != binary.LittleEndian.Uint32(raw[20:24]) {
		return 0, ErrVZW1Corrupt
	}
	colCount := int(binary.LittleEndian.Uint16(raw[6:8]))
	rows := binary.LittleEndian.Uint32(raw[8:12])
	seq := binary.LittleEndian.Uint32(raw[12:16])
	payLenU := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	if colCount > vzw1MaxCols || payLenU > vzw1MaxFramePayload {
		return 0, ErrVZW1Corrupt
	}
	total := uint64(vzw1HdrLen) + payLenU + uint64(vzw1CRCLen)
	if uint64(len(raw)) < total {
		return 0, ErrVZW1Truncated
	}
	payEnd := vzw1HdrLen + int(payLenU)
	if crc32.Checksum(raw[:payEnd], vzw1CRCTable) != binary.LittleEndian.Uint32(raw[payEnd:payEnd+vzw1CRCLen]) {
		return 0, ErrVZW1Corrupt
	}
	dictID := binary.LittleEndian.Uint64(raw[24:32])
	payload := raw[vzw1HdrLen:payEnd]

	dst.Type = ft
	dst.Rows = rows
	dst.Seq = seq
	dst.DictID = dictID
	dst.Payload = payload
	dst.Chunks = dst.Chunks[:0]

	if ft == VZW1FrameDataPassthrough {
		dirBytes := uint64(colCount) * vzw1DirLen
		if dirBytes > payLenU {
			return 0, ErrVZW1Corrupt
		}
		if cap(dst.Chunks) < colCount {
			dst.Chunks = make([]VZW1ChunkView, colCount)
		} else {
			dst.Chunks = dst.Chunks[:colCount]
		}
		dirPos := 0
		dataPos := int(dirBytes)
		for i := range colCount {
			dLen := uint64(binary.LittleEndian.Uint32(payload[dirPos+4 : dirPos+8]))
			if uint64(dataPos)+dLen > payLenU {
				return 0, ErrVZW1Corrupt
			}
			dst.Chunks[i] = VZW1ChunkView{
				Kind:     VZW1ChunkKind(payload[dirPos]),
				Encoding: payload[dirPos+1],
				BitWidth: payload[dirPos+2],
				Flags:    payload[dirPos+3],
				NonNull:  binary.LittleEndian.Uint32(payload[dirPos+8 : dirPos+12]),
				Data:     payload[dataPos : dataPos+int(dLen)],
			}
			dirPos += vzw1DirLen
			dataPos += int(dLen)
		}
		if uint64(dataPos) != payLenU {
			return 0, ErrVZW1Corrupt
		}
	}
	return int(total), nil
}

// WriteVZW1Frame writes a pre-encoded VZW1 frame verbatim to w.
func WriteVZW1Frame(w io.Writer, frame []byte) error {
	for len(frame) > 0 {
		n, err := w.Write(frame)
		if err != nil {
			return err
		}
		frame = frame[n:]
	}
	return nil
}

// ReadVZW1FrameInto reads, bounds-checks against connBudget, and validates one
// VZW1 frame from r into dstBuf (reusing backing memory for 0 allocs warm).
func ReadVZW1FrameInto(r io.Reader, dstBuf []byte, connBudget *VZW1ConnBudget, view *VZW1FrameView) ([]byte, error) {
	if cap(dstBuf) < vzw1HdrLen {
		if connBudget != nil {
			if err := connBudget.Reserve(vzw1HdrLen); err != nil {
				return dstBuf, err
			}
		}
		dstBuf = make([]byte, vzw1HdrLen)
	} else {
		dstBuf = dstBuf[:vzw1HdrLen]
	}
	if _, err := io.ReadFull(r, dstBuf[:vzw1HdrLen]); err != nil {
		if errors.Is(err, io.EOF) {
			return dstBuf, io.EOF
		}
		return dstBuf, ErrVZW1Truncated
	}
	if dstBuf[0] != vzw1Magic0 || dstBuf[1] != vzw1Magic1 || dstBuf[2] != vzw1Magic2 || dstBuf[3] != vzw1Magic3 || dstBuf[4] != vzw1Ver {
		return dstBuf, ErrVZW1Corrupt
	}
	if crc32.Checksum(dstBuf[:vzw1HdrCRC], vzw1CRCTable) != binary.LittleEndian.Uint32(dstBuf[20:24]) {
		return dstBuf, ErrVZW1Corrupt
	}
	payLenU := uint64(binary.LittleEndian.Uint32(dstBuf[16:20]))
	if payLenU > vzw1MaxFramePayload {
		return dstBuf, ErrVZW1Corrupt
	}
	total := int(vzw1HdrLen + payLenU + vzw1CRCLen)
	if cap(dstBuf) < total {
		grow := int64(total - cap(dstBuf))
		if connBudget != nil {
			if err := connBudget.Reserve(grow); err != nil {
				return dstBuf, err
			}
		}
		nd := make([]byte, total)
		copy(nd, dstBuf[:vzw1HdrLen])
		dstBuf = nd
	} else {
		dstBuf = dstBuf[:total]
	}
	if _, err := io.ReadFull(r, dstBuf[vzw1HdrLen:total]); err != nil {
		return dstBuf, ErrVZW1Truncated
	}
	if _, err := OpenVZW1FrameInto(dstBuf, view); err != nil {
		return dstBuf, err
	}
	return dstBuf, nil
}

// --- 4. VZW1 Zero-Recompress Edge Proxy (pgwire <-> VZW1 <-> pgwire) ---------

// VZW1EdgeProxy bridges an unmodified PostgreSQL v3 TCP client to a remote
// VZW1-compressed server over loopback/WAN TCP, keeping per-connection memory
// strictly bounded by MaxConnMemBytes and sharing VPKTableDicts at 0 B/conn.
type VZW1EdgeProxy struct {
	budget     *WireMemBudget
	dicts      *VZW1SharedDictCache
	serverAddr string

	ln     net.Listener
	mu     sync.Mutex
	closed bool
	wg     sync.WaitGroup
}

// NewVZW1EdgeProxy creates an edge proxy forwarding to serverAddr.
func NewVZW1EdgeProxy(serverAddr string, budget *WireMemBudget, dicts *VZW1SharedDictCache) *VZW1EdgeProxy {
	if budget == nil {
		budget = NewWireMemBudget(64<<20, DefaultMaxConnMemBytes)
	}
	if dicts == nil {
		dicts = NewVZW1SharedDictCache()
	}
	return &VZW1EdgeProxy{
		budget:     budget,
		dicts:      dicts,
		serverAddr: serverAddr,
	}
}

// ListenAndServe binds addr (use "127.0.0.1:0" in tests) and starts accepting
// unmodified PG client connections.
func (p *VZW1EdgeProxy) ListenAndServe(addr string) (net.Listener, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.ln = ln
	p.mu.Unlock()
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		for {
			cli, err := ln.Accept()
			if err != nil {
				return
			}
			p.wg.Add(1)
			go func(c net.Conn) {
				defer p.wg.Done()
				defer func() { _ = c.Close() }()
				_ = p.handleConn(c)
			}(cli)
		}
	}()
	return ln, nil
}

// Close stops accepting new connections and waits for active handlers to exit.
func (p *VZW1EdgeProxy) Close() error {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return nil
	}
	p.closed = true
	ln := p.ln
	p.mu.Unlock()
	var err error
	if ln != nil {
		err = ln.Close()
	}
	p.wg.Wait()
	return err
}

func (p *VZW1EdgeProxy) handleConn(client net.Conn) error {
	upstream, err := net.Dial("tcp", p.serverAddr)
	if err != nil {
		return err
	}
	defer func() { _ = upstream.Close() }()

	cb := p.budget.AcquireConnBudget(p.budget.MaxConnMemBytes())
	defer cb.Close()

	// Forward client -> upstream as CRC32C-checked VZW1FramePGWireRaw frames.
	doneUp := make(chan struct{})
	go func() {
		defer close(doneUp)
		var rawBuf [4096]byte
		var frameBuf [4096 + vzw1HdrLen + vzw1CRCLen]byte
		var seq uint32
		for {
			n, rerr := client.Read(rawBuf[:])
			if n > 0 {
				seq++
				f, ferr := EncodeVZW1SimpleFrameInto(frameBuf[:0], VZW1FramePGWireRaw, seq, 0, rawBuf[:n])
				if ferr != nil {
					return
				}
				if werr := WriteVZW1Frame(upstream, f); werr != nil {
					return
				}
			}
			if rerr != nil {
				eofFrame, _ := EncodeVZW1SimpleFrameInto(frameBuf[:0], VZW1FrameEndOfStream, seq+1, 0, nil)
				_ = WriteVZW1Frame(upstream, eofFrame)
				return
			}
		}
	}()

	// Receive upstream VZW1 frames -> verify CRC32C -> emit PG v3 bytes to client.
	var frameBuf []byte
	var view VZW1FrameView
	var decSc storeio.CascadeScratch
	var rowBuf []byte
	var iCols [][]int64
	var fCols [][]float64
	var sCols [][][]byte
	var expectSeq uint32 = 1

	for {
		var rerr error
		frameBuf, rerr = ReadVZW1FrameInto(upstream, frameBuf, cb, &view)
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return rerr
		}
		if view.Seq != expectSeq {
			return ErrVZW1Sequence
		}
		expectSeq++

		switch view.Type {
		case VZW1FrameEndOfStream:
			<-doneUp
			return nil
		case VZW1FramePGWireRaw:
			if err := WriteVZW1Frame(client, view.Payload); err != nil {
				return err
			}
		case VZW1FrameDictInstall:
			if _, err := p.dicts.Install(view.Payload); err != nil {
				return err
			}
		case VZW1FrameDataPassthrough:
			if view.DictID != 0 && p.dicts.Get(view.DictID) == nil {
				return ErrVZW1DictMissing
			}
			if err := decodeVZW1PassthroughToPGDataRows(client, &view, &decSc, &rowBuf, &iCols, &fCols, &sCols); err != nil {
				return err
			}
		}
	}
	<-doneUp
	return nil
}

// decodeVZW1PassthroughToPGDataRows decodes VPC2 cascading chunks directly into
// standard PostgreSQL v3 DataRow ('D') frames with text encoding.
func decodeVZW1PassthroughToPGDataRows(
	w io.Writer,
	view *VZW1FrameView,
	sc *storeio.CascadeScratch,
	rowBuf *[]byte,
	iCols *[][]int64,
	fCols *[][]float64,
	sCols *[][][]byte,
) error {
	nCols := len(view.Chunks)
	nRows := int(view.Rows)
	if nCols == 0 || nRows == 0 {
		return nil
	}
	if cap(*iCols) < nCols {
		*iCols = make([][]int64, nCols)
		*fCols = make([][]float64, nCols)
		*sCols = make([][][]byte, nCols)
	} else {
		*iCols = (*iCols)[:nCols]
		*fCols = (*fCols)[:nCols]
		*sCols = (*sCols)[:nCols]
	}

	var kindsStack [32]storeio.CascadeColKind
	var kinds []storeio.CascadeColKind
	if nCols <= len(kindsStack) {
		kinds = kindsStack[:nCols]
	} else {
		kinds = make([]storeio.CascadeColKind, nCols)
	}
	for c := range nCols {
		ch := &view.Chunks[c]
		switch ch.Kind {
		case VZW1ChunkInt64:
			var err error
			(*iCols)[c], _, err = storeio.DecodeCascadeInt64Into((*iCols)[c][:0], ch.Data, sc)
			if err != nil {
				return err
			}
			kinds[c] = storeio.CascadeColInt64
		case VZW1ChunkFloat64:
			var err error
			(*fCols)[c], _, err = storeio.DecodeCascadeFloat64Into((*fCols)[c][:0], ch.Data, sc)
			if err != nil {
				return err
			}
			kinds[c] = storeio.CascadeColFloat64
		case VZW1ChunkString:
			var err error
			(*sCols)[c], _, err = storeio.DecodeCascadeBytesViewInto((*sCols)[c][:0], ch.Data, sc)
			if err != nil {
				return err
			}
			kinds[c] = storeio.CascadeColBytes
		default:
			return ErrVZW1Corrupt
		}
	}

	buf := (*rowBuf)[:0]
	var numScratch [32]byte
	for r := range nRows {
		start := len(buf)
		buf = append(buf, 'D', 0, 0, 0, 0, byte(nCols>>8), byte(nCols))
		for c := range nCols {
			switch kinds[c] {
			case storeio.CascadeColInt64:
				at := len(buf)
				if cap(buf)-at < 24 {
					grown := make([]byte, at, max(cap(buf)*2, at+24, 32<<10))
					copy(grown, buf)
					buf = grown
				}
				end := writeInt64TextAt(buf[:cap(buf)], at, (*iCols)[c][r])
				buf = buf[:end]
			case storeio.CascadeColFloat64:
				field := strconv.AppendFloat(numScratch[:0], (*fCols)[c][r], 'g', -1, 64)
				buf = appendUint32(buf, uint32(len(field)))
				buf = append(buf, field...)
			case storeio.CascadeColBytes:
				field := (*sCols)[c][r]
				buf = appendUint32(buf, uint32(len(field)))
				buf = append(buf, field...)
			}
		}
		binary.BigEndian.PutUint32(buf[start+1:start+5], uint32(len(buf)-start-1))
		if len(buf) >= 32<<10 {
			if err := WriteVZW1Frame(w, buf); err != nil {
				return err
			}
			buf = buf[:0]
		}
	}
	if len(buf) > 0 {
		if err := WriteVZW1Frame(w, buf); err != nil {
			return err
		}
		buf = buf[:0]
	}
	*rowBuf = buf
	return nil
}

// EncodePGv3DataRowsText encodes typed columns as raw PostgreSQL v3 DataRow ('D')
// text frames (used as the baseline comparison against VZW1 passthrough).
func EncodePGv3DataRowsText(dst []byte, ints [][]int64, floats [][]float64, strs [][][]byte, order []VZW1ChunkKind, rows int) []byte {
	nCols := len(order)
	var numScratch [32]byte
	iIdx, fIdx, sIdx := 0, 0, 0
	for r := range rows {
		iIdx, fIdx, sIdx = 0, 0, 0
		start := len(dst)
		dst = append(dst, 'D', 0, 0, 0, 0, byte(nCols>>8), byte(nCols))
		for _, k := range order {
			var field []byte
			switch k {
			case VZW1ChunkInt64:
				field = strconv.AppendInt(numScratch[:0], ints[iIdx][r], 10)
				iIdx++
			case VZW1ChunkFloat64:
				field = strconv.AppendFloat(numScratch[:0], floats[fIdx][r], 'g', -1, 64)
				fIdx++
			case VZW1ChunkString:
				field = strs[sIdx][r]
				sIdx++
			}
			fl := uint32(len(field))
			dst = append(dst, byte(fl>>24), byte(fl>>16), byte(fl>>8), byte(fl))
			dst = append(dst, field...)
		}
		msgLen := uint32(len(dst) - start - 1)
		dst[start+1] = byte(msgLen >> 24)
		dst[start+2] = byte(msgLen >> 16)
		dst[start+3] = byte(msgLen >> 8)
		dst[start+4] = byte(msgLen)
	}
	return dst
}
