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

// VJW2Op identifies the logical mutation operation encoded in a VJW2 WAL frame.
type VJW2Op uint8

const (
	// VJW2OpPut encodes an upsert/insert mutation frame.
	VJW2OpPut VJW2Op = 1
	// VJW2OpDelete encodes a delete mutation frame.
	VJW2OpDelete VJW2Op = 2
	// VJW2OpBatch encodes a grouped multi-row mutation payload frame.
	VJW2OpBatch VJW2Op = 3
)

// VJW2 binary field type tags for zero-JSON structured tuple payloads.
const (
	VJW2FieldNull    uint8 = 0
	VJW2FieldBool    uint8 = 1
	VJW2FieldInt64   uint8 = 2
	VJW2FieldFloat64 uint8 = 3
	VJW2FieldBytes   uint8 = 4
)

const (
	vjw2Magic       uint32 = 0x32574a56 // "VJW2", little-endian.
	vjw2Version     uint8  = 1
	vjw2HeaderSize         = 28 // 24-byte header + 4-byte header CRC32C (rejects keyLen/valLen bit-flips).
	vjw2HeaderBody         = 24
	vjw2TrailerSize        = 4 // Castagnoli CRC32C over header + key + val.
	vjw2Overhead           = vjw2HeaderSize + vjw2TrailerSize

	// vjw2MaxRecordBytes caps a single VJW2 frame payload+framing so all offset
	// arithmetic remains safe on 32-bit platforms and inside a 24-bit ring offset.
	vjw2MaxRecordBytes = (1 << 24) - 1 // 16 MiB - 1.

	// DefaultVJW2RingBytes is the default byte capacity of each dual-buffer ring.
	DefaultVJW2RingBytes = 4 << 20 // 4 MiB per ring (8 MiB total).
	// DefaultVJW2MaxSlots is the default max concurrent records per ring epoch.
	DefaultVJW2MaxSlots = 512

	vjw2MaxRingBytes = vjw2MaxRecordBytes
	vjw2MaxSlotsCap  = (1 << 10) - 1 // 1,023 slots fit in the 10-bit packed counter.

	// Packed 64-bit ring state layout:
	//   bits  0..23 (24 bits): byte offset reserved in ring.buf (<= 16 MiB - 1)
	//   bits 24..33 (10 bits): slot count reserved in this epoch (<= 1,023)
	//   bit      34 ( 1 bit ): sealed flag (no further reservations allowed)
	//   bits 35..63 (29 bits): epoch tag (eliminates ABA on ring reuse)
	vjw2OffMask   uint64 = (1 << 24) - 1
	vjw2SlotShift        = 24
	vjw2SlotMask  uint64 = (1 << 10) - 1
	vjw2SealedBit uint64 = 1 << 34
	vjw2TagShift         = 35
	vjw2TagMask   uint64 = (1 << 29) - 1

	vjw2SpinBeforeYield = 64
)

var (
	// ErrVJW2Corrupt indicates a malformed, bad-magic, bad-version, bad-flags,
	// invalid-op, or CRC32C-mismatched VJW2 frame.
	ErrVJW2Corrupt = errors.New("storeio: vjw2 wal frame corrupt")
	// ErrVJW2Truncated indicates fewer bytes remain than required to decode a frame.
	ErrVJW2Truncated = errors.New("storeio: vjw2 wal frame truncated")
	// ErrVJW2ShortBuffer indicates dst lacks capacity/length for a VJW2 operation.
	ErrVJW2ShortBuffer = errors.New("storeio: vjw2 buffer too short")
	// ErrVJW2RecordTooLarge indicates a VJW2 frame exceeds the configured ceiling.
	ErrVJW2RecordTooLarge = errors.New("storeio: vjw2 wal record too large")
	// ErrVJW2Closed indicates the group-commit WAL has been closed.
	ErrVJW2Closed = errors.New("storeio: vjw2 group wal closed")
	// ErrVJW2InvalidOp indicates an unrecognized VJW2Op value.
	ErrVJW2InvalidOp = errors.New("storeio: vjw2 invalid op")
)

var vjw2MagicBytes = [4]byte{'V', 'J', 'W', '2'}

// VJW2Record is a zero-copy decoded VJW2 WAL frame. Key and Val alias the raw
// source buffer supplied to DecodeVJW2Into or ScanVJW2Stream.
type VJW2Record struct {
	Op    VJW2Op
	Flags uint16
	LSN   uint64
	Key   []byte
	Val   []byte
}

func vjw2OpValid(op VJW2Op) bool {
	return op == VJW2OpPut || op == VJW2OpDelete || op == VJW2OpBatch
}

// VJW2EncodedSize returns the exact wire byte size of a VJW2 frame for the given
// key and value lengths, guarding against integer overflow on 32-bit platforms.
func VJW2EncodedSize(keyLen, valLen int) (int, error) {
	if keyLen < 0 || valLen < 0 {
		return 0, ErrVJW2RecordTooLarge
	}
	total := uint64(vjw2Overhead) + uint64(keyLen) + uint64(valLen)
	if total > vjw2MaxRecordBytes {
		return 0, ErrVJW2RecordTooLarge
	}
	return int(total), nil
}

// writeVJW2Frame encodes a validated frame directly into dst[:need], where
// len(dst) >= need and need == vjw2Overhead + len(key) + len(val).
func writeVJW2Frame(dst []byte, op VJW2Op, lsn uint64, key, val []byte) {
	bodyLen := vjw2HeaderSize + len(key) + len(val)
	binary.LittleEndian.PutUint32(dst[0:4], vjw2Magic)
	dst[4] = vjw2Version
	dst[5] = byte(op)
	binary.LittleEndian.PutUint16(dst[6:8], 0)
	binary.LittleEndian.PutUint64(dst[8:16], lsn)
	binary.LittleEndian.PutUint32(dst[16:20], uint32(len(key)))
	binary.LittleEndian.PutUint32(dst[20:24], uint32(len(val)))
	hdrCRC := PageChecksum(dst[:vjw2HeaderBody])
	binary.LittleEndian.PutUint32(dst[vjw2HeaderBody:vjw2HeaderSize], hdrCRC)
	off := vjw2HeaderSize
	off += copy(dst[off:], key)
	off += copy(dst[off:], val)
	crc := PageChecksum(dst[:bodyLen])
	binary.LittleEndian.PutUint32(dst[bodyLen:bodyLen+vjw2TrailerSize], crc)
}

// EncodeVJW2Into appends a single binary VJW2 frame with a trailing Castagnoli
// CRC32C checksum onto dst. When cap(dst)-len(dst) covers the frame size, it
// performs zero heap allocations.
func EncodeVJW2Into(dst []byte, op VJW2Op, lsn uint64, key, val []byte) ([]byte, error) {
	if !vjw2OpValid(op) {
		return dst, ErrVJW2InvalidOp
	}
	need, err := VJW2EncodedSize(len(key), len(val))
	if err != nil {
		return dst, err
	}
	start := len(dst)
	if cap(dst)-start < need {
		return dst, ErrVJW2ShortBuffer
	}
	out := dst[:start+need]
	writeVJW2Frame(out[start:], op, lsn, key, val)
	return out, nil
}

// DecodeVJW2Into decodes one VJW2 frame from the start of raw into dst without
// heap allocation and returns the number of bytes consumed. It fails closed on
// bad magic, version, reserved flags, op, oversized lengths, truncation, or
// CRC32C mismatch.
func DecodeVJW2Into(raw []byte, dst *VJW2Record) (int, error) {
	if len(raw) < vjw2HeaderSize {
		return 0, ErrVJW2Truncated
	}
	if binary.LittleEndian.Uint32(raw[0:4]) != vjw2Magic {
		return 0, ErrVJW2Corrupt
	}
	if raw[4] != vjw2Version {
		return 0, ErrVJW2Corrupt
	}
	op := VJW2Op(raw[5])
	if !vjw2OpValid(op) {
		return 0, ErrVJW2Corrupt
	}
	flags := binary.LittleEndian.Uint16(raw[6:8])
	if flags != 0 {
		return 0, ErrVJW2Corrupt
	}
	wantHdrCRC := binary.LittleEndian.Uint32(raw[vjw2HeaderBody:vjw2HeaderSize])
	if PageChecksum(raw[:vjw2HeaderBody]) != wantHdrCRC {
		return 0, ErrVJW2Corrupt
	}
	keyLen := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	valLen := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	total := uint64(vjw2Overhead) + keyLen + valLen
	if total > vjw2MaxRecordBytes {
		return 0, ErrVJW2Corrupt
	}
	need := int(total)
	if len(raw) < need {
		return 0, ErrVJW2Truncated
	}
	bodyLen := need - vjw2TrailerSize
	wantCRC := binary.LittleEndian.Uint32(raw[bodyLen:need])
	if PageChecksum(raw[:bodyLen]) != wantCRC {
		return 0, ErrVJW2Corrupt
	}
	if dst != nil {
		keyStart := vjw2HeaderSize
		valStart := keyStart + int(keyLen)
		dst.Op = op
		dst.Flags = flags
		dst.LSN = binary.LittleEndian.Uint64(raw[8:16])
		dst.Key = raw[keyStart:valStart:valStart]
		dst.Val = raw[valStart:bodyLen:bodyLen]
	}
	return need, nil
}

// ScanVJW2Stream sequentially verifies and visits every valid VJW2 frame in raw.
// It stops cleanly at an all-zero tail or a truncated trailing frame (valid
// magic/header prefix with incomplete bytes) and returns validEnd so recovery
// can truncate back to the last intact record boundary. Any mid-stream or
// CRC32C/magic/version/flags corruption fails closed with ErrVJW2Corrupt.
func ScanVJW2Stream(raw []byte, fn func(rec VJW2Record) error) (validEnd int, count uint64, err error) {
	pos := 0
	n := len(raw)
	var rec VJW2Record
	for pos < n {
		rem := raw[pos:]
		if rem[0] == 0 {
			if allZeroBytes(rem) {
				return pos, count, nil
			}
			return pos, count, ErrVJW2Corrupt
		}
		if len(rem) < vjw2HeaderSize {
			if isVJW2TornHeaderPrefix(rem) {
				return pos, count, nil
			}
			return pos, count, ErrVJW2Corrupt
		}
		consumed, derr := DecodeVJW2Into(rem, &rec)
		if derr != nil {
			if errors.Is(derr, ErrVJW2Truncated) {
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

func isVJW2TornHeaderPrefix(b []byte) bool {
	if len(b) == 0 || len(b) >= vjw2HeaderSize {
		return false
	}
	cmp := len(b)
	if cmp > len(vjw2MagicBytes) {
		cmp = len(vjw2MagicBytes)
	}
	for i := 0; i < cmp; i++ {
		if b[i] != vjw2MagicBytes[i] {
			return false
		}
	}
	if len(b) >= 5 && b[4] != vjw2Version {
		return false
	}
	if len(b) >= 6 && !vjw2OpValid(VJW2Op(b[5])) {
		return false
	}
	if len(b) >= 8 && binary.LittleEndian.Uint16(b[6:8]) != 0 {
		return false
	}
	return true
}

func allZeroBytes(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

// AppendVJW2Null appends a typed NULL field marker.
func AppendVJW2Null(dst []byte) []byte {
	return append(dst, VJW2FieldNull)
}

// AppendVJW2Bool appends a typed boolean field.
func AppendVJW2Bool(dst []byte, v bool) []byte {
	if v {
		return append(dst, VJW2FieldBool, 1)
	}
	return append(dst, VJW2FieldBool, 0)
}

// AppendVJW2Int64 appends a typed little-endian int64 field.
func AppendVJW2Int64(dst []byte, v int64) []byte {
	var buf [9]byte
	buf[0] = VJW2FieldInt64
	binary.LittleEndian.PutUint64(buf[1:9], uint64(v))
	return append(dst, buf[:]...)
}

// AppendVJW2Float64 appends a typed IEEE-754 float64 field.
func AppendVJW2Float64(dst []byte, v float64) []byte {
	var buf [9]byte
	buf[0] = VJW2FieldFloat64
	binary.LittleEndian.PutUint64(buf[1:9], math.Float64bits(v))
	return append(dst, buf[:]...)
}

// AppendVJW2Bytes appends a typed length-prefixed byte slice field.
func AppendVJW2Bytes(dst []byte, b []byte) []byte {
	var hdr [1 + binary.MaxVarintLen64]byte
	hdr[0] = VJW2FieldBytes
	n := 1 + binary.PutUvarint(hdr[1:], uint64(len(b)))
	dst = append(dst, hdr[:n]...)
	return append(dst, b...)
}

// AppendVJW2String appends a typed length-prefixed string field without allocating.
func AppendVJW2String(dst []byte, s string) []byte {
	var hdr [1 + binary.MaxVarintLen64]byte
	hdr[0] = VJW2FieldBytes
	n := 1 + binary.PutUvarint(hdr[1:], uint64(len(s)))
	dst = append(dst, hdr[:n]...)
	return append(dst, s...)
}

// VJW2Options configures VJW2GroupWAL.
type VJW2Options struct {
	// RingBytes is the byte capacity of each ring buffer. Defaults to DefaultVJW2RingBytes.
	RingBytes int
	// MaxSlots is the maximum number of records packed per ring epoch (1..1023).
	// Defaults to DefaultVJW2MaxSlots.
	MaxSlots int
	// PowerSafe selects dataSync (F_FULLFSYNC on Darwin) when true, or
	// filesystemSync (fsync / fdatasync) when false.
	PowerSafe bool
	// OwnsFile controls whether Close closes the underlying *os.File.
	OwnsFile bool

	// syncFunc is an internal test hook replacing dataSync/filesystemSync.
	syncFunc func(*os.File) error
}

// VJW2Stats reports atomic group-commit telemetry for VJW2GroupWAL.
type VJW2Stats struct {
	Records      uint64
	Syncs        uint64
	BytesWritten uint64
	DurableEpoch uint64
	DurableLSN   uint64
}

func packVJW2State(epoch uint64, sealed bool, slots, byteOff uint32) uint64 {
	s := (epoch & vjw2TagMask) << vjw2TagShift
	if sealed {
		s |= vjw2SealedBit
	}
	s |= (uint64(slots) & vjw2SlotMask) << vjw2SlotShift
	s |= uint64(byteOff) & vjw2OffMask
	return s
}

func unpackVJW2State(s uint64) (tag uint64, sealed bool, slots, byteOff uint32) {
	tag = (s >> vjw2TagShift) & vjw2TagMask
	sealed = (s & vjw2SealedBit) != 0
	slots = uint32((s >> vjw2SlotShift) & vjw2SlotMask)
	byteOff = uint32(s & vjw2OffMask)
	return tag, sealed, slots, byteOff
}

// vjw2Ring holds one half of the lock-free dual-buffer ring, padded to 128-byte
// cache-line boundaries (Apple M4 / x86-64 safe) to prevent false sharing.
type vjw2Ring struct {
	state     atomic.Uint64
	_pad0     [120]byte
	doneCount atomic.Uint64
	_pad1     [120]byte
	buf       []byte
	_pad2     [128 - 24]byte
}

// VJW2GroupWAL is a lock-free dual-buffer binary WAL with a pipelined single-leader
// F_FULLFSYNC group-commit flusher.
//
// Concurrent writers atomically reserve contiguous slices inside the active ring
// and encode binary VJW2 frames + Castagnoli CRC32C completely outside any mutex.
// The flusher seals the active ring, flips immediately to the idle peer ring so
// the next wave encodes concurrently, writes the sealed ring in one contiguous
// write loop, issues dataSync (F_FULLFSYNC on Darwin), and wakes all waiters for
// that epoch.
type VJW2GroupWAL struct {
	file     *os.File
	ringCap  uint32
	maxSlots uint32
	ownsFile bool
	syncFn   func(*os.File) error

	rings [2]vjw2Ring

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

// NewVJW2GroupWAL constructs and starts a VJW2GroupWAL writing sequentially to file.
func NewVJW2GroupWAL(file *os.File, opts VJW2Options) (*VJW2GroupWAL, error) {
	if file == nil {
		return nil, errors.New("storeio: vjw2 group wal requires non-nil file")
	}
	ringBytes := opts.RingBytes
	if ringBytes <= 0 {
		ringBytes = DefaultVJW2RingBytes
	}
	if ringBytes > vjw2MaxRingBytes {
		ringBytes = vjw2MaxRingBytes
	}
	if ringBytes < vjw2Overhead {
		return nil, ErrVJW2ShortBuffer
	}
	maxSlots := opts.MaxSlots
	if maxSlots <= 0 {
		maxSlots = DefaultVJW2MaxSlots
	}
	if maxSlots > vjw2MaxSlotsCap {
		maxSlots = vjw2MaxSlotsCap
	}
	syncFn := opts.syncFunc
	if syncFn == nil {
		if opts.PowerSafe {
			syncFn = dataSync
		} else {
			syncFn = filesystemSync
		}
	}
	w := &VJW2GroupWAL{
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
	w.rings[initialEpoch&1].state.Store(packVJW2State(initialEpoch, false, 0, 0))
	w.rings[(initialEpoch+1)&1].state.Store(packVJW2State(0, true, 0, 0))
	w.activeEpoch.Store(initialEpoch)
	go w.flusher()
	return w, nil
}

// Stats returns a point-in-time snapshot of group-commit counters.
func (w *VJW2GroupWAL) Stats() VJW2Stats {
	return VJW2Stats{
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
func (w *VJW2GroupWAL) Append(op VJW2Op, key, val []byte) (uint64, error) {
	lsn := w.nextLSN.Add(1)
	if err := w.AppendWithLSN(op, lsn, key, val); err != nil {
		return 0, err
	}
	return lsn, nil
}

// AppendWithLSN encodes a frame with caller-supplied LSN lock-free into the
// active ring and returns only once the containing ring epoch is durably synced.
func (w *VJW2GroupWAL) AppendWithLSN(op VJW2Op, lsn uint64, key, val []byte) error {
	if !vjw2OpValid(op) {
		return ErrVJW2InvalidOp
	}
	need, err := VJW2EncodedSize(len(key), len(val))
	if err != nil {
		return err
	}
	if uint32(need) > w.ringCap {
		return ErrVJW2RecordTooLarge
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
		wantTag := epoch & vjw2TagMask
		cur := r.state.Load()
		tag, sealed, slots, byteOff := unpackVJW2State(cur)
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
		next := packVJW2State(epoch, false, slots+1, byteOff+uint32(need))
		if r.state.CompareAndSwap(cur, next) {
			off = byteOff
			break
		}
	}

	// Lock-free encode + Castagnoli CRC32C directly into reserved ring slice.
	r := &w.rings[epoch&1]
	writeVJW2Frame(r.buf[off:off+uint32(need)], op, lsn, key, val)
	r.doneCount.Add(1)

	w.signalFlusher()
	return w.waitForDurable(epoch)
}

func (w *VJW2GroupWAL) signalFlusher() {
	select {
	case w.wakeCh <- struct{}{}:
	default:
	}
}

func (w *VJW2GroupWAL) closedOrPoisonError() error {
	w.waitMu.Lock()
	err := w.poisonErr
	w.waitMu.Unlock()
	if err != nil {
		return err
	}
	return ErrVJW2Closed
}

func (w *VJW2GroupWAL) waitForEpochAdvance(epoch uint64) error {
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
		return ErrVJW2Closed
	}
	return nil
}

func (w *VJW2GroupWAL) waitForDurable(epoch uint64) error {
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

func (w *VJW2GroupWAL) poison(err error) {
	w.waitMu.Lock()
	if w.poisonErr == nil {
		w.poisonErr = err
	}
	w.waitCond.Broadcast()
	w.waitMu.Unlock()
}

func (w *VJW2GroupWAL) flusher() {
	defer close(w.flusherDone)
	for {
		epoch := w.activeEpoch.Load()
		r := &w.rings[epoch&1]
		_, _, slots, _ := unpackVJW2State(r.state.Load())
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

func (w *VJW2GroupWAL) flushSealedRing(r *vjw2Ring, epoch uint64, finalSlots uint32) bool {
	_, _, _, used := unpackVJW2State(r.state.Load())

	// Immediately open the peer ring BEFORE write+fsync so the next wave of
	// concurrent writers encodes lock-free in parallel with I/O and F_FULLFSYNC.
	nextEpoch := epoch + 1
	nextRing := &w.rings[nextEpoch&1]
	nextRing.doneCount.Store(0)
	nextRing.state.Store(packVJW2State(nextEpoch, false, 0, 0))
	w.activeEpoch.Store(nextEpoch)
	w.waitMu.Lock()
	w.waitCond.Broadcast()
	w.waitMu.Unlock()

	// Wait for every writer that reserved a slot in this sealed epoch to finish
	// its lock-free encode + CRC32C write into r.buf.
	target := uint64(finalSlots)
	for spins := 0; r.doneCount.Load() < target; spins++ {
		if spins >= vjw2SpinBeforeYield {
			runtime.Gosched()
		}
	}

	// Single contiguous write loop + single power-safe sync barrier.
	payload := r.buf[:used]
	maxLSN := scanMaxVJW2LSN(payload)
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

func (w *VJW2GroupWAL) sealRing(r *vjw2Ring, epoch uint64) (slots, used uint32) {
	for {
		cur := r.state.Load()
		tag, sealed, curSlots, curOff := unpackVJW2State(cur)
		if tag != (epoch & vjw2TagMask) {
			return 0, 0
		}
		if sealed {
			return curSlots, curOff
		}
		next := packVJW2State(epoch, true, curSlots, curOff)
		if r.state.CompareAndSwap(cur, next) {
			return curSlots, curOff
		}
	}
}

func scanMaxVJW2LSN(payload []byte) uint64 {
	var maxLSN uint64
	pos := 0
	for pos+vjw2HeaderSize <= len(payload) {
		lsn := binary.LittleEndian.Uint64(payload[pos+8 : pos+16])
		if lsn > maxLSN {
			maxLSN = lsn
		}
		keyLen := binary.LittleEndian.Uint32(payload[pos+16 : pos+20])
		valLen := binary.LittleEndian.Uint32(payload[pos+20 : pos+24])
		step := int(uint64(vjw2Overhead) + uint64(keyLen) + uint64(valLen))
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
			return errors.New("storeio: vjw2 short zero write")
		}
		b = b[n:]
	}
	return nil
}

// Close flushes all pending records, waits for the flusher goroutine to exit,
// and optionally closes the underlying file. Close is idempotent.
func (w *VJW2GroupWAL) Close() error {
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
