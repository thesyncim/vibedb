package storeio

import (
	"encoding/binary"
	"errors"
	"math"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
)

// VJWOp identifies the logical mutation operation encoded in a VJW WAL frame.
type VJWOp uint8

const (
	// VJWOpPut encodes an upsert/insert mutation frame.
	VJWOpPut VJWOp = 1
	// VJWOpDelete encodes a delete mutation frame.
	VJWOpDelete VJWOp = 2
	// VJWOpBatch encodes a grouped multi-row mutation payload frame.
	VJWOpBatch VJWOp = 3
)

// VJW binary field type tags for zero-JSON structured tuple payloads.
const (
	VJWFieldNull    uint8 = 0
	VJWFieldBool    uint8 = 1
	VJWFieldInt64   uint8 = 2
	VJWFieldFloat64 uint8 = 3
	VJWFieldBytes   uint8 = 4
)

const (
	vjwWALVersion     uint8 = 1
	vjwWALHeaderSize        = 28 // 24-byte header + 4-byte header CRC32C (rejects keyLen/valLen bit-flips).
	vjwWALHeaderBody        = 24
	vjwWALTrailerSize       = 4 // Castagnoli CRC32C over header + key + val.
	vjwWALOverhead          = vjwWALHeaderSize + vjwWALTrailerSize

	// vjwMaxRecordBytes caps a single VJW frame payload+framing so all offset
	// arithmetic remains safe on 32-bit platforms and inside a 24-bit ring offset.
	vjwMaxRecordBytes = (1 << 24) - 1 // 16 MiB - 1.

	// DefaultVJWRingBytes is the default byte capacity of each dual-buffer ring.
	DefaultVJWRingBytes = 4 << 20 // 4 MiB per ring (8 MiB total).
	// DefaultVJWMaxSlots is the default max concurrent records per ring epoch.
	DefaultVJWMaxSlots = 512

	vjwMaxRingBytes = vjwMaxRecordBytes
	vjwMaxSlotsCap  = (1 << 10) - 1 // 1,023 slots fit in the 10-bit packed counter.

	// Packed 64-bit ring state layout:
	//   bits  0..23 (24 bits): byte offset reserved in ring.buf (<= 16 MiB - 1)
	//   bits 24..33 (10 bits): slot count reserved in this epoch (<= 1,023)
	//   bit      34 ( 1 bit ): sealed flag (no further reservations allowed)
	//   bits 35..63 (29 bits): epoch tag (eliminates ABA on ring reuse)
	vjwOffMask   uint64 = (1 << 24) - 1
	vjwSlotShift        = 24
	vjwSlotMask  uint64 = (1 << 10) - 1
	vjwSealedBit uint64 = 1 << 34
	vjwTagShift         = 35
	vjwTagMask   uint64 = (1 << 29) - 1

	vjwSpinBeforeYield = 64
)

var (
	// ErrVJWCorrupt indicates a malformed, bad-magic, bad-version, bad-flags,
	// invalid-op, or CRC32C-mismatched VJW frame.
	ErrVJWCorrupt = errors.New("storeio: vjw wal frame corrupt")
	// ErrVJWTruncated indicates fewer bytes remain than required to decode a frame.
	ErrVJWTruncated = errors.New("storeio: vjw wal frame truncated")
	// ErrVJWShortBuffer indicates dst lacks capacity/length for a VJW operation.
	ErrVJWShortBuffer = errors.New("storeio: vjw buffer too short")
	// ErrVJWRecordTooLarge indicates a VJW frame exceeds the configured ceiling.
	ErrVJWRecordTooLarge = errors.New("storeio: vjw wal record too large")
	// ErrVJWClosed indicates the group-commit WAL has been closed.
	ErrVJWClosed = errors.New("storeio: vjw group wal closed")
	// ErrVJWInvalidOp indicates an unrecognized VJWOp value.
	ErrVJWInvalidOp = errors.New("storeio: vjw invalid op")
)

// VJWRecord is a zero-copy decoded VJW WAL frame. Key and Val alias the raw
// source buffer supplied to DecodeVJWInto or ScanVJWStream.
type VJWRecord struct {
	Op    VJWOp
	Flags uint16
	LSN   uint64
	Key   []byte
	Val   []byte
}

func vjwOpValid(op VJWOp) bool {
	return op == VJWOpPut || op == VJWOpDelete || op == VJWOpBatch
}

// VJWEncodedSize returns the exact wire byte size of a VJW frame for the given
// key and value lengths, guarding against integer overflow on 32-bit platforms.
func VJWEncodedSize(keyLen, valLen int) (int, error) {
	if keyLen < 0 || valLen < 0 {
		return 0, ErrVJWRecordTooLarge
	}
	total := uint64(vjwWALOverhead) + uint64(keyLen) + uint64(valLen)
	if total > vjwMaxRecordBytes {
		return 0, ErrVJWRecordTooLarge
	}
	return int(total), nil
}

// writeVJWFrame encodes a validated frame directly into dst[:need], where
// len(dst) >= need and need == vjwWALOverhead + len(key) + len(val).
func writeVJWFrame(dst []byte, op VJWOp, lsn uint64, key, val []byte) {
	bodyLen := vjwWALHeaderSize + len(key) + len(val)
	binary.LittleEndian.PutUint32(dst[0:4], vjwWALMagic)
	dst[4] = vjwWALVersion
	dst[5] = byte(op)
	binary.LittleEndian.PutUint16(dst[6:8], 0)
	binary.LittleEndian.PutUint64(dst[8:16], lsn)
	binary.LittleEndian.PutUint32(dst[16:20], uint32(len(key)))
	binary.LittleEndian.PutUint32(dst[20:24], uint32(len(val)))
	hdrCRC := vjwChecksum(dst[:vjwWALHeaderBody])
	binary.LittleEndian.PutUint32(dst[vjwWALHeaderBody:vjwWALHeaderSize], hdrCRC)
	off := vjwWALHeaderSize
	off += copy(dst[off:], key)
	off += copy(dst[off:], val)
	crc := vjwChecksum(dst[:bodyLen])
	binary.LittleEndian.PutUint32(dst[bodyLen:bodyLen+vjwWALTrailerSize], crc)
}

// EncodeVJWInto appends a single binary VJW frame with a trailing Castagnoli
// CRC32C checksum onto dst. When cap(dst)-len(dst) covers the frame size, it
// performs zero heap allocations.
func EncodeVJWInto(dst []byte, op VJWOp, lsn uint64, key, val []byte) ([]byte, error) {
	if !vjwOpValid(op) {
		return dst, ErrVJWInvalidOp
	}
	need, err := VJWEncodedSize(len(key), len(val))
	if err != nil {
		return dst, err
	}
	start := len(dst)
	if cap(dst)-start < need {
		return dst, ErrVJWShortBuffer
	}
	out := dst[:start+need]
	writeVJWFrame(out[start:], op, lsn, key, val)
	return out, nil
}

// DecodeVJWInto decodes one VJW frame from the start of raw into dst without
// heap allocation and returns the number of bytes consumed. It fails closed on
// bad magic, version, reserved flags, op, oversized lengths, truncation, or
// CRC32C mismatch.
func DecodeVJWInto(raw []byte, dst *VJWRecord) (int, error) {
	if len(raw) < vjwWALHeaderSize {
		return 0, ErrVJWTruncated
	}
	if binary.LittleEndian.Uint32(raw[0:4]) != vjwWALMagic {
		return 0, ErrVJWCorrupt
	}
	if raw[4] != vjwWALVersion {
		return 0, ErrVJWCorrupt
	}
	op := VJWOp(raw[5])
	if !vjwOpValid(op) {
		return 0, ErrVJWCorrupt
	}
	flags := binary.LittleEndian.Uint16(raw[6:8])
	if flags != 0 {
		return 0, ErrVJWCorrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(raw[vjwWALHeaderBody:vjwWALHeaderSize])
	if vjwChecksum(raw[:vjwWALHeaderBody]) != wantHdrCRC {
		return 0, ErrVJWCorrupt
	}
	keyLen := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	valLen := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	total := uint64(vjwWALOverhead) + keyLen + valLen
	if total > vjwMaxRecordBytes {
		return 0, ErrVJWCorrupt
	}
	need := int(total)
	if len(raw) < need {
		return 0, ErrVJWTruncated
	}
	bodyLen := need - vjwWALTrailerSize
	wantCRC := binary.LittleEndian.Uint32(raw[bodyLen:need])
	if vjwChecksum(raw[:bodyLen]) != wantCRC {
		return 0, ErrVJWCorrupt
	}
	if dst != nil {
		keyStart := vjwWALHeaderSize
		valStart := keyStart + int(keyLen)
		dst.Op = op
		dst.Flags = flags
		dst.LSN = binary.LittleEndian.Uint64(raw[8:16])
		dst.Key = raw[keyStart:valStart:valStart]
		dst.Val = raw[valStart:bodyLen:bodyLen]
	}
	return need, nil
}

// ScanVJWStream sequentially verifies and visits every valid VJW frame in raw.
// It stops cleanly at an all-zero tail or a truncated trailing frame (valid
// magic/header prefix with incomplete bytes) and returns validEnd so recovery
// can truncate back to the last intact record boundary. Any mid-stream or
// CRC32C/magic/version/flags corruption fails closed with ErrVJWCorrupt.
func ScanVJWStream(raw []byte, fn func(rec VJWRecord) error) (validEnd int, count uint64, err error) {
	pos := 0
	n := len(raw)
	var rec VJWRecord
	for pos < n {
		rem := raw[pos:]
		if rem[0] == 0 {
			if vjwAllZeroBytes(rem) {
				return pos, count, nil
			}
			return pos, count, ErrVJWCorrupt
		}
		if len(rem) < vjwWALHeaderSize {
			if isVJWTornHeaderPrefix(rem) {
				return pos, count, nil
			}
			return pos, count, ErrVJWCorrupt
		}
		consumed, derr := DecodeVJWInto(rem, &rec)
		if derr != nil {
			if errors.Is(derr, ErrVJWTruncated) {
				return pos, count, nil
			}
			return pos, count, derr
		}
		if fn != nil {
			if ferr := fn(rec); ferr != nil {
				return pos, count, ferr
			}
		}
		pos += consumed
		count++
	}
	return pos, count, nil
}

func isVJWTornHeaderPrefix(b []byte) bool {
	if len(b) == 0 || len(b) >= vjwWALHeaderSize {
		return false
	}
	cmp := len(b)
	if cmp > len(vjwWALMagicBytes) {
		cmp = len(vjwWALMagicBytes)
	}
	for i := 0; i < cmp; i++ {
		if b[i] != vjwWALMagicBytes[i] {
			return false
		}
	}
	if len(b) >= 5 && b[4] != vjwWALVersion {
		return false
	}
	if len(b) >= 6 && !vjwOpValid(VJWOp(b[5])) {
		return false
	}
	if len(b) >= 8 && binary.LittleEndian.Uint16(b[6:8]) != 0 {
		return false
	}
	return true
}

// AppendVJWNull appends a typed NULL field marker.
func AppendVJWNull(dst []byte) []byte {
	return append(dst, VJWFieldNull)
}

// AppendVJWBool appends a typed boolean field.
func AppendVJWBool(dst []byte, v bool) []byte {
	if v {
		return append(dst, VJWFieldBool, 1)
	}
	return append(dst, VJWFieldBool, 0)
}

// AppendVJWInt64 appends a typed little-endian int64 field.
func AppendVJWInt64(dst []byte, v int64) []byte {
	var buf [9]byte
	buf[0] = VJWFieldInt64
	binary.LittleEndian.PutUint64(buf[1:9], uint64(v))
	return append(dst, buf[:]...)
}

// AppendVJWFloat64 appends a typed IEEE-754 float64 field.
func AppendVJWFloat64(dst []byte, v float64) []byte {
	var buf [9]byte
	buf[0] = VJWFieldFloat64
	binary.LittleEndian.PutUint64(buf[1:9], math.Float64bits(v))
	return append(dst, buf[:]...)
}

// AppendVJWBytes appends a typed length-prefixed byte slice field.
func AppendVJWBytes(dst []byte, b []byte) []byte {
	dst = appendVJWTaggedVarint(dst, VJWFieldBytes, uint64(len(b)))
	return append(dst, b...)
}

// AppendVJWString appends a typed length-prefixed string field without allocating.
func AppendVJWString(dst []byte, s string) []byte {
	dst = appendVJWTaggedVarint(dst, VJWFieldBytes, uint64(len(s)))
	return append(dst, s...)
}

// VJWOptions configures VJWGroupWAL.
type VJWOptions struct {
	// RingBytes is the byte capacity of each ring buffer. Defaults to DefaultVJWRingBytes.
	RingBytes int
	// MaxSlots is the maximum number of records packed per ring epoch (1..1023).
	// Defaults to DefaultVJWMaxSlots.
	MaxSlots int
	// PowerSafe selects dataSync (F_FULLFSYNC on Darwin) when true, or
	// filesystemSync (fsync / fdatasync) when false.
	PowerSafe bool
	// OwnsFile controls whether Close closes the underlying *os.File.
	OwnsFile bool

	// syncFunc is an internal test hook replacing dataSync/filesystemSync.
	syncFunc func(*os.File) error
}

// VJWStats reports atomic group-commit telemetry for VJWGroupWAL.
type VJWStats struct {
	Records      uint64
	Syncs        uint64
	BytesWritten uint64
	DurableEpoch uint64
	DurableLSN   uint64
}

func packVJWState(epoch uint64, sealed bool, slots, byteOff uint32) uint64 {
	s := (epoch & vjwTagMask) << vjwTagShift
	if sealed {
		s |= vjwSealedBit
	}
	s |= (uint64(slots) & vjwSlotMask) << vjwSlotShift
	s |= uint64(byteOff) & vjwOffMask
	return s
}

func unpackVJWState(s uint64) (tag uint64, sealed bool, slots, byteOff uint32) {
	tag = (s >> vjwTagShift) & vjwTagMask
	sealed = (s & vjwSealedBit) != 0
	slots = uint32((s >> vjwSlotShift) & vjwSlotMask)
	byteOff = uint32(s & vjwOffMask)
	return tag, sealed, slots, byteOff
}

// vjwRing holds one half of the lock-free dual-buffer ring, padded to 128-byte
// cache-line boundaries (Apple M4 / x86-64 safe) to prevent false sharing.
type vjwRing struct {
	state     atomic.Uint64
	_pad0     [120]byte
	doneCount atomic.Uint64
	_pad1     [120]byte
	buf       []byte
	_pad2     [128 - 24]byte
}

// VJWGroupWAL is a lock-free dual-buffer binary WAL with a pipelined single-leader
// F_FULLFSYNC group-commit flusher.
//
// Concurrent writers atomically reserve contiguous slices inside the active ring
// and encode binary VJW frames + Castagnoli CRC32C completely outside any mutex.
// The flusher seals the active ring, flips immediately to the idle peer ring so
// the next wave encodes concurrently, writes the sealed ring in one contiguous
// write loop, issues dataSync (F_FULLFSYNC on Darwin), and wakes all waiters for
// that epoch.
type VJWGroupWAL struct {
	file     *os.File
	ringCap  uint32
	maxSlots uint32
	ownsFile bool
	syncFn   func(*os.File) error

	rings [2]vjwRing

	activeEpoch atomic.Uint64
	_padA       [120]byte
	durableEp   atomic.Uint64
	_padD       [120]byte
	durableLSN  atomic.Uint64
	_padDL      [120]byte
	nextLSN     atomic.Uint64
	_padN       [120]byte

	syncCount    atomic.Uint64
	recordCount  atomic.Uint64
	bytesWritten atomic.Uint64
	closeReq     atomic.Bool
	closed       atomic.Bool

	wakeCh      chan struct{}
	flusherDone chan struct{}

	waitMu    sync.Mutex
	waitCond  *sync.Cond
	poisonErr error

	closeOnce sync.Once
	closeErr  error
}

// NewVJWGroupWAL constructs and starts a VJWGroupWAL writing sequentially to file.
func NewVJWGroupWAL(file *os.File, opts VJWOptions) (*VJWGroupWAL, error) {
	if file == nil {
		return nil, errors.New("storeio: vjw group wal requires non-nil file")
	}
	ringBytes := opts.RingBytes
	if ringBytes <= 0 {
		ringBytes = DefaultVJWRingBytes
	}
	if ringBytes > vjwMaxRingBytes {
		ringBytes = vjwMaxRingBytes
	}
	if ringBytes < vjwWALOverhead {
		return nil, ErrVJWShortBuffer
	}
	maxSlots := opts.MaxSlots
	if maxSlots <= 0 {
		maxSlots = DefaultVJWMaxSlots
	}
	if maxSlots > vjwMaxSlotsCap {
		maxSlots = vjwMaxSlotsCap
	}
	syncFn := opts.syncFunc
	if syncFn == nil {
		if opts.PowerSafe {
			syncFn = dataSync
		} else {
			syncFn = filesystemSync
		}
	}
	w := &VJWGroupWAL{
		file:        file,
		ringCap:     uint32(ringBytes),
		maxSlots:    uint32(maxSlots),
		ownsFile:    opts.OwnsFile,
		syncFn:      syncFn,
		wakeCh:      make(chan struct{}, 1),
		flusherDone: make(chan struct{}),
	}
	w.waitCond = sync.NewCond(&w.waitMu)
	w.rings[0].buf = make([]byte, ringBytes)
	w.rings[1].buf = make([]byte, ringBytes)
	// Epoch 1 starts active on ring 1; epoch 2 will use ring 0.
	const initialEpoch uint64 = 1
	w.rings[initialEpoch&1].state.Store(packVJWState(initialEpoch, false, 0, 0))
	w.rings[(initialEpoch+1)&1].state.Store(packVJWState(0, true, 0, 0))
	w.activeEpoch.Store(initialEpoch)
	go w.flusher()
	return w, nil
}

// Stats returns a point-in-time snapshot of group-commit counters.
func (w *VJWGroupWAL) Stats() VJWStats {
	return VJWStats{
		Records:      w.recordCount.Load(),
		Syncs:        w.syncCount.Load(),
		BytesWritten: w.bytesWritten.Load(),
		DurableEpoch: w.durableEp.Load(),
		DurableLSN:   w.durableLSN.Load(),
	}
}

// Append assigns a monotonically increasing LSN, encodes the record lock-free
// into the active ring, triggers the group-commit flusher, and blocks until the
// record's ring epoch is durably written and synced.
func (w *VJWGroupWAL) Append(op VJWOp, key, val []byte) (uint64, error) {
	lsn := w.nextLSN.Add(1)
	if err := w.AppendWithLSN(op, lsn, key, val); err != nil {
		return 0, err
	}
	return lsn, nil
}

// AppendWithLSN encodes a frame with caller-supplied LSN lock-free into the
// active ring and returns only once the containing ring epoch is durably synced.
func (w *VJWGroupWAL) AppendWithLSN(op VJWOp, lsn uint64, key, val []byte) error {
	if !vjwOpValid(op) {
		return ErrVJWInvalidOp
	}
	need, err := VJWEncodedSize(len(key), len(val))
	if err != nil {
		return err
	}
	if uint32(need) > w.ringCap {
		return ErrVJWRecordTooLarge
	}

	var epoch uint64
	var off uint32
	for {
		if w.closed.Load() || w.closeReq.Load() {
			return w.closedOrPoisonError()
		}
		epoch = w.activeEpoch.Load()
		if epoch == 0 {
			return w.closedOrPoisonError()
		}
		r := &w.rings[epoch&1]
		wantTag := epoch & vjwTagMask
		cur := r.state.Load()
		tag, sealed, slots, byteOff := unpackVJWState(cur)
		if tag != wantTag {
			// Flusher already rotated this ring; reload active epoch.
			runtime.Gosched()
			continue
		}
		if sealed || slots >= w.maxSlots || uint64(byteOff)+uint64(need) > uint64(w.ringCap) {
			w.signalFlusher()
			if err := w.waitForEpochAdvance(epoch); err != nil {
				return err
			}
			continue
		}
		next := packVJWState(epoch, false, slots+1, byteOff+uint32(need))
		if r.state.CompareAndSwap(cur, next) {
			off = byteOff
			break
		}
	}

	// Lock-free encode + Castagnoli CRC32C directly into reserved ring slice.
	r := &w.rings[epoch&1]
	writeVJWFrame(r.buf[off:off+uint32(need)], op, lsn, key, val)
	r.doneCount.Add(1)

	w.signalFlusher()
	return w.waitForDurable(epoch)
}

func (w *VJWGroupWAL) signalFlusher() {
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *VJWGroupWAL) closedOrPoisonError() error {
	w.waitMu.Lock()
	err := w.poisonErr
	w.waitMu.Unlock()
	if err != nil {
		return err
	}
	return ErrVJWClosed
}

func (w *VJWGroupWAL) waitForEpochAdvance(epoch uint64) error {
	w.waitMu.Lock()
	for w.poisonErr == nil && !w.closed.Load() && w.activeEpoch.Load() == epoch {
		w.signalFlusher()
		w.waitCond.Wait()
	}
	err := w.poisonErr
	closed := w.closed.Load()
	w.waitMu.Unlock()
	if err != nil {
		return err
	}
	if closed {
		return ErrVJWClosed
	}
	return nil
}

func (w *VJWGroupWAL) waitForDurable(epoch uint64) error {
	if w.durableEp.Load() >= epoch {
		return nil
	}
	w.waitMu.Lock()
	for w.poisonErr == nil && w.durableEp.Load() < epoch {
		w.waitCond.Wait()
	}
	err := w.poisonErr
	w.waitMu.Unlock()
	return err
}

func (w *VJWGroupWAL) poison(err error) {
	w.waitMu.Lock()
	if w.poisonErr == nil {
		w.poisonErr = err
	}
	w.waitCond.Broadcast()
	w.waitMu.Unlock()
}

func (w *VJWGroupWAL) flusher() {
	defer close(w.flusherDone)
	for {
		epoch := w.activeEpoch.Load()
		r := &w.rings[epoch&1]
		_, _, slots, _ := unpackVJWState(r.state.Load())
		if slots == 0 {
			if w.closeReq.Load() {
				// Seal current ring so late racers observe sealed/closed; if a
				// writer slipped a CAS in before sealRing succeeded, flush it
				// instead of exiting and dropping the acknowledged slot.
				if lateSlots, _ := w.sealRing(r, epoch); lateSlots > 0 {
					w.flushSealedRing(r, epoch, lateSlots)
					continue
				}
				w.activeEpoch.Store(0)
				w.closed.Store(true)
				w.waitMu.Lock()
				w.waitCond.Broadcast()
				w.waitMu.Unlock()
				return
			}
			<-w.wakeCh
			continue
		}

		// Seal current ring atomically so no new writers enter this epoch.
		finalSlots, _ := w.sealRing(r, epoch)
		if finalSlots == 0 {
			continue
		}
		if !w.flushSealedRing(r, epoch, finalSlots) {
			return
		}
	}
}

func (w *VJWGroupWAL) flushSealedRing(r *vjwRing, epoch uint64, finalSlots uint32) bool {
	_, _, _, used := unpackVJWState(r.state.Load())

	// Immediately open the peer ring BEFORE write+fsync so the next wave of
	// concurrent writers encodes lock-free in parallel with I/O and F_FULLFSYNC.
	nextEpoch := epoch + 1
	nextRing := &w.rings[nextEpoch&1]
	nextRing.doneCount.Store(0)
	nextRing.state.Store(packVJWState(nextEpoch, false, 0, 0))
	w.activeEpoch.Store(nextEpoch)
	w.waitMu.Lock()
	w.waitCond.Broadcast()
	w.waitMu.Unlock()

	// Wait for every writer that reserved a slot in this sealed epoch to finish
	// its lock-free encode + CRC32C write into r.buf.
	target := uint64(finalSlots)
	for spins := 0; r.doneCount.Load() < target; spins++ {
		if spins >= vjwSpinBeforeYield {
			runtime.Gosched()
		}
	}

	// Single contiguous write loop + single power-safe sync barrier.
	payload := r.buf[:used]
	maxLSN := scanMaxVJWLSN(payload)
	if err := writeAllBytes(w.file, payload); err != nil {
		w.poison(err)
		w.closed.Store(true)
		return false
	}
	if err := w.syncFn(w.file); err != nil {
		w.poison(err)
		w.closed.Store(true)
		return false
	}

	w.syncCount.Add(1)
	w.recordCount.Add(uint64(finalSlots))
	w.bytesWritten.Add(uint64(used))
	if maxLSN > w.durableLSN.Load() {
		w.durableLSN.Store(maxLSN)
	}
	w.durableEp.Store(epoch)
	w.waitMu.Lock()
	w.waitCond.Broadcast()
	w.waitMu.Unlock()
	return true
}

func (w *VJWGroupWAL) sealRing(r *vjwRing, epoch uint64) (slots, used uint32) {
	for {
		cur := r.state.Load()
		tag, sealed, curSlots, curOff := unpackVJWState(cur)
		if tag != (epoch & vjwTagMask) {
			return 0, 0
		}
		if sealed {
			return curSlots, curOff
		}
		next := packVJWState(epoch, true, curSlots, curOff)
		if r.state.CompareAndSwap(cur, next) {
			return curSlots, curOff
		}
	}
}

func scanMaxVJWLSN(payload []byte) uint64 {
	var maxLSN uint64
	pos := 0
	for pos+vjwWALHeaderSize <= len(payload) {
		lsn := binary.LittleEndian.Uint64(payload[pos+8 : pos+16])
		if lsn > maxLSN {
			maxLSN = lsn
		}
		keyLen := binary.LittleEndian.Uint32(payload[pos+16 : pos+20])
		valLen := binary.LittleEndian.Uint32(payload[pos+20 : pos+24])
		step := int(uint64(vjwWALOverhead) + uint64(keyLen) + uint64(valLen))
		if step <= 0 || pos+step > len(payload) {
			break
		}
		pos += step
	}
	return maxLSN
}

func writeAllBytes(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return errors.New("storeio: vjw short zero write")
		}
		b = b[n:]
	}
	return nil
}

// Close flushes all pending records, waits for the flusher goroutine to exit,
// and optionally closes the underlying file. Close is idempotent.
func (w *VJWGroupWAL) Close() error {
	w.closeOnce.Do(func() {
		w.closeReq.Store(true)
		w.signalFlusher()
		// Wake any writers parked on a full ring so they observe closeReq.
		w.waitMu.Lock()
		w.waitCond.Broadcast()
		w.waitMu.Unlock()
		<-w.flusherDone
		w.waitMu.Lock()
		err := w.poisonErr
		w.waitMu.Unlock()
		if w.ownsFile {
			if cerr := w.file.Close(); cerr != nil && err == nil {
				err = cerr
			}
		}
		w.closeErr = err
	})
	return w.closeErr
}

// Compatibility aliases retained strictly for sql/driver/sota_engine_bridge.go.
type (
	VJW2Op     = VJWOp
	VJW2Record = VJWRecord
)

const (
	VJW2OpPut    = VJWOpPut
	VJW2OpDelete = VJWOpDelete
)

// ScanVJW2Stream forwards to ScanVJWStream for out-of-scope callers.
func ScanVJW2Stream(raw []byte, fn func(rec VJWRecord) error) (int, uint64, error) {
	return ScanVJWStream(raw, fn)
}
