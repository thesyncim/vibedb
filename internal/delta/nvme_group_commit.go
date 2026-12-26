package delta

import (
	"errors"
	"fmt"
	stdIO "io"
	"slices"
	"sync"
	"sync/atomic"
)

const (
	// DefaultNVMeSectorSize is the hardware sector alignment unit for CWL1+WEL1 frames.
	DefaultNVMeSectorSize = 512
	// DefaultNVMeMaxBatch is the default maximum transactions coalesced per flush.
	DefaultNVMeMaxBatch = 256
)

var (
	// ErrNVMeConfig reports an invalid NVMeGroupCommitConfig.
	ErrNVMeConfig = errors.New("delta: invalid NVMe group-commit config")
	// ErrNVMeClosed reports a CommitTx attempted on a closed WAL.
	ErrNVMeClosed = errors.New("delta: NVMe group-commit WAL closed")
	// ErrNVMeColMismatch reports a transaction whose before/after slices do not match Cols.
	ErrNVMeColMismatch = errors.New("delta: NVMe group-commit column count mismatch")
)

// NVMeGroupCommitConfig configures a caller-driven leader-follower WAL that
// coalesces concurrent transactions through WEL1 and persists them as single
// 512B-sector-aligned dual-CRC32C CWL1 records with zero background goroutines.
type NVMeGroupCommitConfig struct {
	// Cols is the number of tracked uint64 columns (1..MaxElisionCols).
	Cols int
	// MaxBatch bounds transactions collected into one waiting batch (default 256, max CWL1MaxBatch).
	MaxBatch int
	// SectorSize is the power-of-two hardware alignment unit (default 512, min 512).
	SectorSize int
	// ElisionCapacity sizes the internal WEL1 open-addressed table (default max(MaxBatch*2, 128)).
	ElisionCapacity int
	// SyncFunc optionally overrides BlockIO.Sync for tests or custom barriers.
	SyncFunc func() error
}

func (c NVMeGroupCommitConfig) normalize() (NVMeGroupCommitConfig, error) {
	if c.Cols <= 0 || c.Cols > MaxElisionCols {
		return NVMeGroupCommitConfig{}, fmt.Errorf("%w: cols=%d", ErrNVMeConfig, c.Cols)
	}
	if c.MaxBatch == 0 {
		c.MaxBatch = DefaultNVMeMaxBatch
	}
	if c.MaxBatch <= 0 || c.MaxBatch > CWL1MaxBatch {
		return NVMeGroupCommitConfig{}, fmt.Errorf("%w: maxBatch=%d", ErrNVMeConfig, c.MaxBatch)
	}
	if c.SectorSize == 0 {
		c.SectorSize = DefaultNVMeSectorSize
	}
	if c.SectorSize < DefaultNVMeSectorSize || c.SectorSize&(c.SectorSize-1) != 0 {
		return NVMeGroupCommitConfig{}, fmt.Errorf("%w: sectorSize=%d", ErrNVMeConfig, c.SectorSize)
	}
	if c.ElisionCapacity == 0 {
		c.ElisionCapacity = max(c.MaxBatch*2, 128)
	}
	if c.ElisionCapacity < 64 {
		c.ElisionCapacity = 64
	}
	return c, nil
}

// NVMeGroupCommitStats reports exact durability, coalescing, and byte metrics.
type NVMeGroupCommitStats struct {
	CommittedTx       uint64
	DirtyBatches      uint64
	ElidedBatches     uint64
	SyncCalls         uint64
	NoOpElided        uint64
	HotCollapsed      uint64
	ABACancelled      uint64
	EmittedKeys       uint64
	RawLogicalBytes   uint64
	EncodedCWLBytes   uint64
	DeviceBytesSynced uint64
}

// SyncsPerTx returns the amortized durable sync count per committed transaction.
func (s NVMeGroupCommitStats) SyncsPerTx() float64 {
	if s.CommittedTx == 0 {
		return 0
	}
	return float64(s.SyncCalls) / float64(s.CommittedTx)
}

// BytesPerTx returns the amortized sector-aligned device bytes written per tx.
func (s NVMeGroupCommitStats) BytesPerTx() float64 {
	if s.CommittedTx == 0 {
		return 0
	}
	return float64(s.DeviceBytesSynced) / float64(s.CommittedTx)
}

type nvmeWaiter struct {
	leafID uint32
	key    uint64
	before []uint64
	after  []uint64
}

// NVMeGroupCommitWAL implements a synchronous, caller-driven leader-follower
// group-commit WAL over BlockIO.
//
// Zero background goroutines are spawned: the first caller observing no active
// leader executes the flush synchronously on its own goroutine, swaps the
// waiting batch in O(1), elides/collapses redundant writes via WEL1, encodes
// the merged delta into a 512B-sector-aligned dual-CRC32C CWL1 frame, issues
// one WriteAt + one Sync on behalf of every follower in the batch, and wakes
// all followers strictly after the sync completes.
//
// On any WriteAt or Sync error, the WAL latches stickyErr (fail-closed) and
// returns that error to every waiter in the failed batch and all subsequent
// callers so no transaction can ever observe a false acknowledgment.
//
// Thread-safe for concurrent CommitTx calls; zero unsafe, zero goroutines.
type NVMeGroupCommitWAL struct {
	io  BlockIO
	cfg NVMeGroupCommitConfig

	mu                sync.Mutex
	cond              sync.Cond
	hasLeader         bool
	closed            bool
	stickyErr         error
	enqueuedBatchSeq  uint64
	completedBatchSeq uint64
	waiting           []nvmeWaiter
	flushing          []nvmeWaiter
	stats             NVMeGroupCommitStats

	// Leader-only scratch (accessed strictly by the single active leader).
	tailOff    atomic.Int64
	nextSeq    uint64
	elision    *WriteElisionBuffer
	welBuf     []byte
	cwlBuf     []byte
	alignedBuf []byte
	cwlScratch CWL1Scratch
	muts       [1]WALMutation
}

// OpenNVMeGroupCommitWAL opens a caller-driven group-commit WAL over io.
// It resumes appending at io.Size() (rounded up to cfg.SectorSize if needed).
func OpenNVMeGroupCommitWAL(io BlockIO, cfg NVMeGroupCommitConfig) (*NVMeGroupCommitWAL, error) {
	if io == nil {
		return nil, errors.New("delta: nil BlockIO")
	}
	nc, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	elision, err := NewWriteElisionBuffer(nc.Cols, nc.ElisionCapacity)
	if err != nil {
		return nil, err
	}
	sz, err := io.Size()
	if err != nil {
		return nil, err
	}
	mask := int64(nc.SectorSize - 1)
	tail := (sz + mask) &^ mask
	nextSeq := uint64(1)
	if sz > 0 {
		existing := make([]byte, sz)
		n, rErr := io.ReadAt(existing, 0)
		if rErr != nil && !errors.Is(rErr, stdIO.EOF) {
			return nil, rErr
		}
		var sc CWL1Scratch
		validBytes, _, lastSeq, repErr := ReplayNVMeGroupCommitInto(existing[:n], nc.SectorSize, &sc, nil)
		if repErr != nil {
			return nil, repErr
		}
		if lastSeq > 0 {
			nextSeq = lastSeq + 1
		}
		if validBytes < n {
			tail = int64(validBytes)
			if err := io.Truncate(tail); err != nil {
				return nil, err
			}
			if err := io.Sync(); err != nil {
				return nil, err
			}
		}
	}
	w := &NVMeGroupCommitWAL{
		io:                io,
		cfg:               nc,
		enqueuedBatchSeq:  1,
		completedBatchSeq: 0,
		waiting:           make([]nvmeWaiter, 0, nc.MaxBatch),
		flushing:          make([]nvmeWaiter, 0, nc.MaxBatch),
		nextSeq:           nextSeq,
		elision:           elision,
		welBuf:            make([]byte, 0, 4096),
		cwlBuf:            make([]byte, 0, 4096),
		alignedBuf:        make([]byte, 0, 4096),
	}
	w.tailOff.Store(tail)
	w.cond.L = &w.mu
	return w, nil
}

// Stats returns a thread-safe snapshot of cumulative group-commit statistics.
func (w *NVMeGroupCommitWAL) Stats() NVMeGroupCommitStats {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.stats
}

// TailOffset returns the current sector-aligned end offset of the WAL.
func (w *NVMeGroupCommitWAL) TailOffset() int64 {
	return w.tailOff.Load()
}

// Close rejects new CommitTx calls and wakes any blocked waiters. Waiters
// already inside an active leader flush complete their durability barrier first.
func (w *NVMeGroupCommitWAL) Close() error {
	w.mu.Lock()
	w.closed = true
	w.cond.Broadcast()
	w.mu.Unlock()
	return nil
}

// CommitTx durably commits one row update (before -> after across cfg.Cols
// uint64 columns). before and after are borrowed strictly until CommitTx
// returns and must not be mutated concurrently by the caller.
//
// Never returns nil before the CWL1+WEL1 batch containing this transaction has
// completed its durable Sync. Returns a strictly monotonic commit sequence on
// success. Warm calls allocate 0 B/op, 0 allocs/op.
func (w *NVMeGroupCommitWAL) CommitTx(leafID uint32, key uint64, before, after []uint64) (uint64, error) {
	if len(before) != w.cfg.Cols || len(after) != w.cfg.Cols {
		return 0, ErrNVMeColMismatch
	}
	w.mu.Lock()
	for w.hasLeader && len(w.waiting) >= w.cfg.MaxBatch && w.stickyErr == nil && !w.closed {
		w.cond.Wait()
	}
	if w.stickyErr != nil {
		err := w.stickyErr
		w.mu.Unlock()
		return 0, err
	}
	if w.closed {
		w.mu.Unlock()
		return 0, ErrNVMeClosed
	}

	mySeq := w.enqueuedBatchSeq
	w.waiting = append(w.waiting, nvmeWaiter{
		leafID: leafID,
		key:    key,
		before: before,
		after:  after,
	})

	for {
		if !w.hasLeader {
			w.hasLeader = true
			// Swap waiting -> flushing in O(1) while holding mu.
			w.flushing, w.waiting = w.waiting, w.flushing[:0]
			flushSeq := w.enqueuedBatchSeq
			w.enqueuedBatchSeq++
			w.mu.Unlock()

			batchStats, err := w.flushBatchAsLeader(flushSeq, w.flushing)
			clear(w.flushing)

			w.mu.Lock()
			w.stats.CommittedTx += batchStats.CommittedTx
			w.stats.DirtyBatches += batchStats.DirtyBatches
			w.stats.ElidedBatches += batchStats.ElidedBatches
			w.stats.SyncCalls += batchStats.SyncCalls
			w.stats.NoOpElided += batchStats.NoOpElided
			w.stats.HotCollapsed += batchStats.HotCollapsed
			w.stats.ABACancelled += batchStats.ABACancelled
			w.stats.EmittedKeys += batchStats.EmittedKeys
			w.stats.RawLogicalBytes += batchStats.RawLogicalBytes
			w.stats.EncodedCWLBytes += batchStats.EncodedCWLBytes
			w.stats.DeviceBytesSynced += batchStats.DeviceBytesSynced
			if err != nil {
				w.stickyErr = err
			}
			w.completedBatchSeq = flushSeq
			w.hasLeader = false
			w.cond.Broadcast()
			if w.stickyErr != nil {
				retErr := w.stickyErr
				w.mu.Unlock()
				return 0, retErr
			}
			if mySeq <= w.completedBatchSeq {
				w.mu.Unlock()
				return mySeq, nil
			}
			// Leader flushed an earlier batch; continue waiting for mySeq.
			continue
		}

		for mySeq > w.completedBatchSeq && w.stickyErr == nil && w.hasLeader {
			w.cond.Wait()
		}
		if w.stickyErr != nil {
			err := w.stickyErr
			w.mu.Unlock()
			return 0, err
		}
		if mySeq <= w.completedBatchSeq {
			w.mu.Unlock()
			return mySeq, nil
		}
		// Leadership was handed off while mySeq is still pending; loop and elect.
	}
}

func (w *NVMeGroupCommitWAL) flushBatchAsLeader(flushSeq uint64, batch []nvmeWaiter) (NVMeGroupCommitStats, error) {
	var st NVMeGroupCommitStats
	st.CommittedTx = uint64(len(batch))
	if len(batch) == 0 {
		return st, nil
	}
	w.elision.ResetStats()
	w.elision.Reset()

	anyDirty := false
	for i := range batch {
		wt := &batch[i]
		_, err := w.elision.Submit(wt.key, wt.before, wt.after)
		if errors.Is(err, ErrElisionFull) {
			// Flush current full elision window as one sector-aligned frame, then retry.
			fSt, fErr := w.emitElisionFrame(flushSeq, batch[0].leafID, false)
			st.DirtyBatches += fSt.DirtyBatches
			st.EmittedKeys += fSt.EmittedKeys
			st.EncodedCWLBytes += fSt.EncodedCWLBytes
			st.DeviceBytesSynced += fSt.DeviceBytesSynced
			if fErr != nil {
				return st, fErr
			}
			anyDirty = anyDirty || fSt.DirtyBatches > 0
			if _, err = w.elision.Submit(wt.key, wt.before, wt.after); err != nil {
				return st, err
			}
		} else if err != nil {
			return st, err
		}
	}

	eStats := w.elision.Stats()
	st.NoOpElided = eStats.NoOpElided
	st.HotCollapsed = eStats.HotCollapsed
	st.ABACancelled = eStats.ABACancelled
	st.RawLogicalBytes = eStats.RawFullRowBytes

	fSt, fErr := w.emitElisionFrame(flushSeq, batch[0].leafID, false)
	st.DirtyBatches += fSt.DirtyBatches
	st.EmittedKeys += fSt.EmittedKeys
	st.EncodedCWLBytes += fSt.EncodedCWLBytes
	st.DeviceBytesSynced += fSt.DeviceBytesSynced
	if fErr != nil {
		return st, fErr
	}
	anyDirty = anyDirty || fSt.DirtyBatches > 0

	if !anyDirty {
		st.ElidedBatches = 1
		return st, nil
	}

	// Single durable barrier for the entire coalesced batch.
	syncErr := w.doSync()
	st.SyncCalls = 1
	if syncErr != nil {
		return st, syncErr
	}
	return st, nil
}

func (w *NVMeGroupCommitWAL) doSync() error {
	if w.cfg.SyncFunc != nil {
		return w.cfg.SyncFunc()
	}
	return w.io.Sync()
}

func (w *NVMeGroupCommitWAL) emitElisionFrame(commitTS uint64, leafID uint32, syncNow bool) (NVMeGroupCommitStats, error) {
	var st NVMeGroupCommitStats
	w.welBuf = w.welBuf[:0]
	var dirtyEntries int
	w.welBuf, dirtyEntries = w.elision.FlushInto(w.welBuf)
	if dirtyEntries == 0 {
		return st, nil
	}

	seq := w.nextSeq
	w.nextSeq++
	w.muts[0] = WALMutation{
		LSN:      seq,
		CommitTS: commitTS,
		LeafID:   leafID,
		Key:      0,
		ColMask:  uint16(w.cfg.Cols),
		Payload:  w.welBuf,
	}

	var err error
	var cwlStats CWL1Stats
	w.cwlBuf, cwlStats, err = EncodeCWL1Into(w.cwlBuf[:0], seq, w.muts[:], &w.cwlScratch)
	if err != nil {
		return st, err
	}

	sector := w.cfg.SectorSize
	alignedLen := (len(w.cwlBuf) + sector - 1) &^ (sector - 1)
	w.alignedBuf = slices.Grow(w.alignedBuf[:0], alignedLen)[:alignedLen]
	copy(w.alignedBuf[:len(w.cwlBuf)], w.cwlBuf)
	clear(w.alignedBuf[len(w.cwlBuf):alignedLen])

	n, err := w.io.WriteAt(w.alignedBuf, w.tailOff.Load())
	if err != nil {
		return st, err
	}
	if n != alignedLen {
		return st, errors.New("delta: short NVMe WAL write")
	}
	w.tailOff.Add(int64(alignedLen))

	st.DirtyBatches = 1
	st.EmittedKeys = uint64(dirtyEntries)
	st.EncodedCWLBytes = uint64(cwlStats.FrameBytes)
	st.DeviceBytesSynced = uint64(alignedLen)
	if syncNow {
		if err := w.doSync(); err != nil {
			return st, err
		}
		st.SyncCalls = 1
	}
	return st, nil
}

// ReplayNVMeGroupCommitInto scans walBytes from offset 0 in sectorSize-aligned
// steps, validating every CWL1 header CRC, body CRC, monotonic sequence number,
// zero sector padding, and embedded WEL1 CRC/bounds atomically before invoking
// onDelta(key, col, xorDelta).
//
// It stops cleanly at the first torn, corrupted, or non-monotonic sector group
// without emitting partial mutations, returning the exact valid prefix byte
// length safe for crash-recovery truncation.
func ReplayNVMeGroupCommitInto(
	walBytes []byte,
	sectorSize int,
	sc *CWL1Scratch,
	onDelta func(key uint64, col int, xorDelta uint64),
) (validBytes int, batches int, lastSeq uint64, err error) {
	if sectorSize == 0 {
		sectorSize = DefaultNVMeSectorSize
	}
	if sectorSize < DefaultNVMeSectorSize || sectorSize&(sectorSize-1) != 0 {
		return 0, 0, 0, fmt.Errorf("%w: sectorSize=%d", ErrNVMeConfig, sectorSize)
	}
	if sc == nil {
		sc = &CWL1Scratch{}
	}
	var mutBuf [1]WALMutation
	muts := mutBuf[:0]
	off := 0
	var prevSeq uint64
	hasSeq := false

	for off < len(walBytes) {
		if len(walBytes)-off < sectorSize {
			break
		}
		decoded, seq, consumed, dErr := DecodeCWL1Into(muts[:0], walBytes[off:], sc)
		if dErr != nil || len(decoded) != 1 {
			break
		}
		if hasSeq && seq <= prevSeq {
			break
		}
		alignedLen := (consumed + sectorSize - 1) &^ (sectorSize - 1)
		if off+alignedLen > len(walBytes) {
			break
		}
		// Verify sector padding bytes are strictly zero so torn tails fail closed.
		padOK := true
		for i := off + consumed; i < off+alignedLen; i++ {
			if walBytes[i] != 0 {
				padOK = false
				break
			}
		}
		if !padOK {
			break
		}
		// Pre-validate WEL1 once (including CRC32C) before emitting any column delta.
		if _, wErr := ApplyWEL1(decoded[0].Payload, nil); wErr != nil {
			break
		}
		if onDelta != nil {
			if _, wErr := applyWEL1(decoded[0].Payload, false, onDelta); wErr != nil {
				return off, batches, prevSeq, wErr
			}
		}
		muts = decoded
		prevSeq = seq
		hasSeq = true
		off += alignedLen
		batches++
	}
	return off, batches, prevSeq, nil
}
