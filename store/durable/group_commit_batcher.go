package durable

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// Batch envelope layout ("VGCB"):
	//   [0:4]   magic "VGCB"
	//   [4]     version (1)
	//   [5]     reserved (0)
	//   [6:8]   flags (0)
	//   [8:16]  batchGen (uint64, strictly increasing from 1)
	//   [16:20] recordCount (uint32, > 0)
	//   [20:24] payloadBytes (uint32, byte length of encoded records)
	//   [24:28] headerCRC32C (Castagnoli over [0:24])
	//   [28 : 28+payloadBytes] packed records:
	//       op (1 B) | lsn (8 B) | keyLen (4 B) | valLen (4 B) | key | val
	//   [end-4 : end] batchCRC32C (Castagnoli over [0 : 28+payloadBytes])
	gcbMagic0        = 'V'
	gcbMagic1        = 'G'
	gcbMagic2        = 'C'
	gcbMagic3        = 'B'
	gcbVersion uint8 = 1

	gcbHeaderBodySize    = 24
	gcbHeaderSize        = 28
	gcbTrailerSize       = 4
	gcbRecordHeaderSize  = 17 // 1 op + 8 lsn + 4 keyLen + 4 valLen
	gcbMaxBatchBytes     = 16 << 20
	gcbDefaultMaxBatch   = 512
	gcbDefaultMaxDelay   = 150 * time.Microsecond
	gcbDefaultInitialBuf = 256 << 10
)

var (
	gcbCastagnoliTable = crc32.MakeTable(crc32.Castagnoli)

	// ErrGroupCommitCorrupt is returned when a mid-stream batch envelope fails
	// magic, version, flags, bounds, monotonic batchGen, or CRC32C checks.
	ErrGroupCommitCorrupt = errors.New("durable: group commit batch corrupt")
	// ErrGroupCommitClosed is returned when submitting to a closed batcher.
	ErrGroupCommitClosed = errors.New("durable: group commit batcher closed")
	// ErrGroupCommitInvalid is returned for invalid ticket or batcher inputs.
	ErrGroupCommitInvalid = errors.New("durable: group commit invalid argument")
)

// CommitOp identifies the logical mutation carried by a CommitTicket.
type CommitOp uint8

const (
	CommitOpPut    CommitOp = 1
	CommitOpDelete CommitOp = 2
	CommitOpLeaf   CommitOp = 3
)

func commitOpValid(op CommitOp) bool {
	return op == CommitOpPut || op == CommitOpDelete || op == CommitOpLeaf
}

// CommitTicket is a caller-owned, reusable submission handle for
// GroupCommitBatcher. Reusing tickets across commits yields 0 B/op and
// 0 allocs/op on the warm write path.
type CommitTicket struct {
	Op  CommitOp
	Key []byte
	Val []byte

	// Outputs populated when the containing batch becomes durable.
	LSN      uint64
	BatchGen uint64
	Err      error

	done uint32 // guarded by GroupCommitBatcher.mu
}

// Reset prepares a caller-owned CommitTicket for reuse.
func (t *CommitTicket) Reset(op CommitOp, key, val []byte) {
	t.Op = op
	t.Key = key
	t.Val = val
	t.LSN = 0
	t.BatchGen = 0
	t.Err = nil
	t.done = 0
}

// GroupCommitRecord is a zero-copy decoded record visited during recovery.
// Key and Val alias the source buffer supplied to ScanGroupCommitBytes.
type GroupCommitRecord struct {
	Op       CommitOp
	LSN      uint64
	BatchGen uint64
	Key      []byte
	Val      []byte
}

// GroupCommitBatcherOptions configures GroupCommitBatcher.
type GroupCommitBatcherOptions struct {
	// MaxBatchRecords caps how many tickets one leader sweeps per fsync wave.
	MaxBatchRecords int
	// AdaptiveMaxDelay bounds the adaptive coalescing pause when recent waves
	// observed concurrent contention (lastBatch >= 2). Solo writers never wait.
	AdaptiveMaxDelay time.Duration
	// InitialFrameBytes pre-sizes the reusable batch frame buffer.
	InitialFrameBytes int
	// SyncFunc overrides (*os.File).Sync for platform-specific barriers or tests.
	SyncFunc func(*os.File) error
	// OnBatchDurable is called once per durable batch (outside mu, after fsync)
	// before waking waiters, allowing atomic leaf/overlay publication.
	OnBatchDurable func(batchGen uint64, tickets []*CommitTicket) error
	// OwnsFile controls whether Close closes the underlying *os.File.
	OwnsFile bool
}

// GroupCommitStats reports point-in-time telemetry for GroupCommitBatcher.
type GroupCommitStats struct {
	CommittedRecords uint64
	Syncs            uint64
	Batches          uint64
	BytesWritten     uint64
	MaxBatchSeen     uint64
	DurableGen       uint64
	DurableLSN       uint64
}

// GroupCommitBatcher is an adaptive 2-phase pipelined group-commit WAL and leaf
// batcher using pure Go and zero unsafe.
//
// Phase 1 (enqueue): Writers append caller-owned CommitTickets under a short
// mutex hold (~20 ns) with zero I/O or fsync blocking. While the active leader
// encodes, writes, and fsyncs generation G, incoming writers enqueue directly
// into generation G+1 concurrently.
//
// Phase 2 (flush + publish): The elected leader sweeps all queued tickets via
// an O(1) slice swap, encodes one contiguous Castagnoli-CRC32C-framed "VGCB"
// batch into reusable scratch, issues one write + one fsync outside mu, invokes
// OnBatchDurable if set, and wakes the completed generation before immediately
// looping into any queued G+1 wave.
type GroupCommitBatcher struct {
	file             *os.File
	ownsFile         bool
	maxBatch         int
	adaptiveMaxDelay time.Duration
	syncFn           func(*os.File) error
	onBatchDurable   func(batchGen uint64, tickets []*CommitTicket) error

	mu          sync.Mutex
	doneCond    *sync.Cond
	pending     []*CommitTicket
	inFlight    []*CommitTicket
	frameBuf    []byte
	flushing    bool
	closed      bool
	poisonErr   error
	nextBatch   uint64
	nextLSN     uint64
	lastBatchSz int

	committedRecords atomic.Uint64
	syncCount        atomic.Uint64
	batchCount       atomic.Uint64
	bytesWritten     atomic.Uint64
	maxBatchSeen     atomic.Uint64
	durableGen       atomic.Uint64
	durableLSN       atomic.Uint64
}

// NewGroupCommitBatcher creates a batcher writing sequentially to file.
func NewGroupCommitBatcher(file *os.File, opts GroupCommitBatcherOptions) (*GroupCommitBatcher, error) {
	if file == nil {
		return nil, ErrGroupCommitInvalid
	}
	maxBatch := opts.MaxBatchRecords
	if maxBatch <= 0 {
		maxBatch = gcbDefaultMaxBatch
	}
	initBuf := opts.InitialFrameBytes
	if initBuf <= 0 {
		initBuf = gcbDefaultInitialBuf
	}
	if initBuf > gcbMaxBatchBytes {
		initBuf = gcbMaxBatchBytes
	}
	delay := opts.AdaptiveMaxDelay
	if delay < 0 {
		delay = 0
	}
	syncFn := opts.SyncFunc
	if syncFn == nil {
		syncFn = func(f *os.File) error { return f.Sync() }
	}
	b := &GroupCommitBatcher{
		file:             file,
		ownsFile:         opts.OwnsFile,
		maxBatch:         maxBatch,
		adaptiveMaxDelay: delay,
		syncFn:           syncFn,
		onBatchDurable:   opts.OnBatchDurable,
		pending:          make([]*CommitTicket, 0, maxBatch),
		inFlight:         make([]*CommitTicket, 0, maxBatch),
		frameBuf:         make([]byte, 0, initBuf),
	}
	b.doneCond = sync.NewCond(&b.mu)
	return b, nil
}

// Stats returns a point-in-time telemetry snapshot.
func (b *GroupCommitBatcher) Stats() GroupCommitStats {
	return GroupCommitStats{
		CommittedRecords: b.committedRecords.Load(),
		Syncs:            b.syncCount.Load(),
		Batches:          b.batchCount.Load(),
		BytesWritten:     b.bytesWritten.Load(),
		MaxBatchSeen:     b.maxBatchSeen.Load(),
		DurableGen:       b.durableGen.Load(),
		DurableLSN:       b.durableLSN.Load(),
	}
}

// Submit enqueues ticket and blocks until its containing batch is durably
// synced (or fails). Concurrent callers share a single fsync per wave while
// next-generation writers enqueue without blocking on active disk I/O.
func (b *GroupCommitBatcher) Submit(ticket *CommitTicket) error {
	if b == nil || ticket == nil || !commitOpValid(ticket.Op) {
		return ErrGroupCommitInvalid
	}
	recBytes := uint64(gcbRecordHeaderSize) + uint64(len(ticket.Key)) + uint64(len(ticket.Val))
	if recBytes+gcbHeaderSize+gcbTrailerSize > gcbMaxBatchBytes {
		return ErrGroupCommitInvalid
	}

	ticket.LSN = 0
	ticket.BatchGen = 0
	ticket.Err = nil
	ticket.done = 0

	b.mu.Lock()
	if b.poisonErr != nil {
		err := b.poisonErr
		b.mu.Unlock()
		ticket.Err = err
		return err
	}
	if b.closed {
		b.mu.Unlock()
		ticket.Err = ErrGroupCommitClosed
		return ErrGroupCommitClosed
	}

	// Wait briefly if pending already reached maxBatch (bounded backpressure).
	for len(b.pending) >= b.maxBatch && b.poisonErr == nil && !b.closed {
		b.doneCond.Wait()
	}
	if b.poisonErr != nil {
		err := b.poisonErr
		b.mu.Unlock()
		ticket.Err = err
		return err
	}
	if b.closed {
		b.mu.Unlock()
		ticket.Err = ErrGroupCommitClosed
		return ErrGroupCommitClosed
	}

	b.pending = append(b.pending, ticket)
	if b.flushing {
		// Another leader is actively writing/fsyncing the prior generation.
		// Wait on doneCond until our ticket's generation completes.
		for ticket.done == 0 && b.poisonErr == nil {
			b.doneCond.Wait()
		}
		err := ticket.Err
		if err == nil && ticket.done == 0 {
			err = b.poisonErr
		}
		b.mu.Unlock()
		return err
	}

	// Elected leader: run waves until pending drains completely.
	b.flushing = true
	b.runLeaderLoopLocked()
	err := ticket.Err
	b.mu.Unlock()
	return err
}

func (b *GroupCommitBatcher) runLeaderLoopLocked() {
	for len(b.pending) > 0 && b.poisonErr == nil {
		// Adaptive coalescing: zero delay for solo writers (lastBatchSz <= 1);
		// when recent waves saw contention, wait briefly for peers to join.
		if b.adaptiveMaxDelay > 0 && b.lastBatchSz >= 2 && len(b.pending) < b.maxBatch {
			wait := b.adaptiveMaxDelay
			if b.lastBatchSz < 8 {
				wait /= 2
			}
			b.mu.Unlock()
			time.Sleep(wait)
			b.mu.Lock()
			if b.poisonErr != nil || len(b.pending) == 0 {
				break
			}
		}

		// Phase 1 swap: take up to maxBatch queued tickets via O(1) swap when possible.
		var batch []*CommitTicket
		if len(b.pending) <= b.maxBatch {
			b.inFlight, b.pending = b.pending, b.inFlight[:0]
			batch = b.inFlight
		} else {
			batch = append(b.inFlight[:0], b.pending[:b.maxBatch]...)
			rem := copy(b.pending, b.pending[b.maxBatch:])
			clear(b.pending[rem:])
			b.pending = b.pending[:rem]
			b.inFlight = batch
		}
		b.nextBatch++
		batchGen := b.nextBatch
		b.lastBatchSz = len(batch)
		var maxLSN uint64
		for _, t := range batch {
			b.nextLSN++
			t.LSN = b.nextLSN
			t.BatchGen = batchGen
			maxLSN = t.LSN
		}
		// Release mu so next-generation writers enqueue concurrently during I/O + fsync.
		b.mu.Unlock()

		payload, encErr := b.encodeBatch(batchGen, batch)
		var flushErr error
		if encErr != nil {
			flushErr = encErr
		} else if err := writeAllBatchBytes(b.file, payload); err != nil {
			flushErr = err
		} else if err := b.syncFn(b.file); err != nil {
			flushErr = err
		} else if b.onBatchDurable != nil {
			flushErr = b.onBatchDurable(batchGen, batch)
		}

		// Phase 2 publish: record durability, wake waiters, clear pointers.
		b.mu.Lock()
		if flushErr != nil && b.poisonErr == nil {
			b.poisonErr = flushErr
		}
		for _, t := range batch {
			t.Err = flushErr
			t.done = 1
		}
		clear(batch)
		b.inFlight = batch[:0]
		if flushErr == nil {
			b.committedRecords.Add(uint64(len(batch)))
			b.syncCount.Add(1)
			b.batchCount.Add(1)
			b.bytesWritten.Add(uint64(len(payload)))
			b.durableGen.Store(batchGen)
			b.durableLSN.Store(maxLSN)
			for {
				cur := b.maxBatchSeen.Load()
				if uint64(len(batch)) <= cur || b.maxBatchSeen.CompareAndSwap(cur, uint64(len(batch))) {
					break
				}
			}
		} else {
			for _, t := range b.pending {
				t.Err = b.poisonErr
				t.done = 1
			}
			clear(b.pending)
			b.pending = b.pending[:0]
		}
		b.doneCond.Broadcast()
	}
	b.flushing = false
	b.doneCond.Broadcast()
}

func (b *GroupCommitBatcher) encodeBatch(batchGen uint64, batch []*CommitTicket) ([]byte, error) {
	payloadBytes := uint64(0)
	for _, t := range batch {
		payloadBytes += uint64(gcbRecordHeaderSize) + uint64(len(t.Key)) + uint64(len(t.Val))
	}
	total := uint64(gcbHeaderSize) + payloadBytes + uint64(gcbTrailerSize)
	if total > gcbMaxBatchBytes {
		return nil, ErrGroupCommitInvalid
	}
	need := int(total)
	if cap(b.frameBuf) < need {
		b.frameBuf = make([]byte, need)
	}
	buf := b.frameBuf[:need]
	buf[0], buf[1], buf[2], buf[3] = gcbMagic0, gcbMagic1, gcbMagic2, gcbMagic3
	buf[4] = gcbVersion
	buf[5] = 0
	buf[6], buf[7] = 0, 0
	binary.LittleEndian.PutUint64(buf[8:16], batchGen)
	binary.LittleEndian.PutUint32(buf[16:20], uint32(len(batch)))
	binary.LittleEndian.PutUint32(buf[20:24], uint32(payloadBytes))
	hdrCRC := crc32.Checksum(buf[:gcbHeaderBodySize], gcbCastagnoliTable)
	binary.LittleEndian.PutUint32(buf[gcbHeaderBodySize:gcbHeaderSize], hdrCRC)

	off := gcbHeaderSize
	for _, t := range batch {
		buf[off] = byte(t.Op)
		binary.LittleEndian.PutUint64(buf[off+1:off+9], t.LSN)
		binary.LittleEndian.PutUint32(buf[off+9:off+13], uint32(len(t.Key)))
		binary.LittleEndian.PutUint32(buf[off+13:off+17], uint32(len(t.Val)))
		off += gcbRecordHeaderSize
		off += copy(buf[off:], t.Key)
		off += copy(buf[off:], t.Val)
	}
	batchCRC := crc32.Checksum(buf[:off], gcbCastagnoliTable)
	binary.LittleEndian.PutUint32(buf[off:off+gcbTrailerSize], batchCRC)
	return buf, nil
}

func writeAllBatchBytes(f *os.File, b []byte) error {
	for len(b) > 0 {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		if n <= 0 {
			return errors.New("durable: group commit short write")
		}
		b = b[n:]
	}
	return nil
}

// Close waits for any in-flight wave to finish, prevents further submissions,
// and optionally closes the underlying file.
func (b *GroupCommitBatcher) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	b.closed = true
	b.doneCond.Broadcast()
	for b.flushing {
		b.doneCond.Wait()
	}
	err := b.poisonErr
	owns := b.ownsFile
	f := b.file
	b.mu.Unlock()
	if owns && f != nil {
		if cerr := f.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}
	return err
}

// ScanGroupCommitBytes validates and visits every intact atomic "VGCB" batch
// inside raw. It stops cleanly at an all-zero tail or a truncated trailing
// batch (returning validEnd for crash truncation). Any mid-stream corruption,
// bad CRC32C, bad magic/version/flags, or non-monotonic batchGen fails closed
// with ErrGroupCommitCorrupt.
func ScanGroupCommitBytes(raw []byte, fn func(rec GroupCommitRecord) error) (validEnd int, batches, records uint64, err error) {
	pos := 0
	var lastGen uint64
	for pos < len(raw) {
		rem := raw[pos:]
		if rem[0] == 0 {
			if gcbAllZero(rem) {
				return pos, batches, records, nil
			}
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		if len(rem) < gcbHeaderSize {
			if isGCBTornHeaderPrefix(rem) {
				return pos, batches, records, nil
			}
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		if rem[0] != gcbMagic0 || rem[1] != gcbMagic1 || rem[2] != gcbMagic2 || rem[3] != gcbMagic3 ||
			rem[4] != gcbVersion || rem[5] != 0 || rem[6] != 0 || rem[7] != 0 {
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		wantHdrCRC := binary.LittleEndian.Uint32(rem[gcbHeaderBodySize:gcbHeaderSize])
		if crc32.Checksum(rem[:gcbHeaderBodySize], gcbCastagnoliTable) != wantHdrCRC {
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		batchGen := binary.LittleEndian.Uint64(rem[8:16])
		recCount := binary.LittleEndian.Uint32(rem[16:20])
		payloadBytes := binary.LittleEndian.Uint32(rem[20:24])
		if batchGen == 0 || batchGen <= lastGen || recCount == 0 {
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		total := uint64(gcbHeaderSize) + uint64(payloadBytes) + uint64(gcbTrailerSize)
		if total > gcbMaxBatchBytes {
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		if uint64(len(rem)) < total {
			// Header CRC32C passed, so this is a torn trailing batch write.
			return pos, batches, records, nil
		}
		bodyEnd := gcbHeaderSize + int(payloadBytes)
		wantCRC := binary.LittleEndian.Uint32(rem[bodyEnd : bodyEnd+gcbTrailerSize])
		if crc32.Checksum(rem[:bodyEnd], gcbCastagnoliTable) != wantCRC {
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		// Pre-validate every record boundary inside the batch so partial batches
		// can never be emitted to fn.
		off := gcbHeaderSize
		for range recCount {
			if off+gcbRecordHeaderSize > bodyEnd {
				return pos, batches, records, ErrGroupCommitCorrupt
			}
			op := CommitOp(rem[off])
			if !commitOpValid(op) {
				return pos, batches, records, ErrGroupCommitCorrupt
			}
			kLen := uint64(binary.LittleEndian.Uint32(rem[off+9 : off+13]))
			vLen := uint64(binary.LittleEndian.Uint32(rem[off+13 : off+17]))
			next := uint64(off) + uint64(gcbRecordHeaderSize) + kLen + vLen
			if next > uint64(bodyEnd) {
				return pos, batches, records, ErrGroupCommitCorrupt
			}
			off = int(next)
		}
		if off != bodyEnd {
			return pos, batches, records, ErrGroupCommitCorrupt
		}
		if fn != nil {
			off = gcbHeaderSize
			for range recCount {
				op := CommitOp(rem[off])
				lsn := binary.LittleEndian.Uint64(rem[off+1 : off+9])
				kLen := int(binary.LittleEndian.Uint32(rem[off+9 : off+13]))
				vLen := int(binary.LittleEndian.Uint32(rem[off+13 : off+17]))
				off += gcbRecordHeaderSize
				key := rem[off : off+kLen : off+kLen]
				off += kLen
				val := rem[off : off+vLen : off+vLen]
				off += vLen
				if err := fn(GroupCommitRecord{
					Op:       op,
					LSN:      lsn,
					BatchGen: batchGen,
					Key:      key,
					Val:      val,
				}); err != nil {
					return pos, batches, records, err
				}
			}
		}
		lastGen = batchGen
		batches++
		records += uint64(recCount)
		pos += int(total)
	}
	return pos, batches, records, nil
}

func isGCBTornHeaderPrefix(b []byte) bool {
	magic := [4]byte{gcbMagic0, gcbMagic1, gcbMagic2, gcbMagic3}
	limit := min(len(b), 4)
	for i := range limit {
		if b[i] != magic[i] {
			return false
		}
	}
	if len(b) >= 5 && b[4] != gcbVersion {
		return false
	}
	if len(b) >= 6 && b[5] != 0 {
		return false
	}
	if len(b) >= 8 && (b[6] != 0 || b[7] != 0) {
		return false
	}
	return true
}

func gcbAllZero(b []byte) bool {
	for i := range b {
		if b[i] != 0 {
			return false
		}
	}
	return true
}
