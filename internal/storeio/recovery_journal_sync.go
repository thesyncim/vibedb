package storeio

import (
	"fmt"
	"io"
	"os"
	"sync/atomic"
)

const recoveryJournalWriteBufSize = 64 * 1024

// SetBufferedWrites enables or disables 64 KiB user-space write coalescing for
// record appends. Disabling flushes any buffered bytes immediately.
func (rj *RecoveryJournal) SetBufferedWrites(enabled bool) error {
	if rj == nil {
		return nil
	}
	rj.writeBufMu.Lock()
	defer rj.writeBufMu.Unlock()
	if !enabled {
		if err := rj.flushLocked(); err != nil {
			return err
		}
	}
	rj.bufferedWrites.Store(enabled)
	return nil
}

// Flush writes any buffered record bytes to the underlying file descriptor
// without issuing an OS fsync barrier.
func (rj *RecoveryJournal) Flush() error {
	if rj == nil || !rj.hasBufferedBytes.Load() {
		return nil
	}
	rj.writeBufMu.Lock()
	defer rj.writeBufMu.Unlock()
	return rj.flushLocked()
}

// flushLocked writes the buffer. The records in it can be of other writers than
// the caller, so after a failure every flush, and with it every sync, fails
// until a recycle drops the records.
func (rj *RecoveryJournal) flushLocked() error {
	if rj.writeBufErr != nil {
		return rj.writeBufErr
	}
	if len(rj.writeBuf) == 0 {
		rj.hasBufferedBytes.Store(false)
		return nil
	}
	rj.writeBufErr = writeRecoveryJournalFull(rj.writeAt, rj.writeBuf, rj.writeBufOff)
	rj.writeBuf = rj.writeBuf[:0]
	rj.hasBufferedBytes.Store(rj.writeBufErr != nil)
	return rj.writeBufErr
}

// writeEncoded encodes directly into the coalescing write buffer when
// bufferedWrites is enabled and the reservation fits inside
// recoveryJournalWriteBufSize, avoiding an intermediate copy through
// rj.scratch. When unbuffered (or for oversized records), it encodes into
// rj.scratch and writes directly to rj.writeAt. encode returns the exact byte
// count to commit (0 < n <= maxSize); on error, rj.writeBuf is unchanged.
func (rj *RecoveryJournal) writeEncoded(
	maxSize int, offset int64, encode func(dst []byte) (int, error),
) (int, error) {
	if !rj.bufferedWrites.Load() || maxSize >= recoveryJournalWriteBufSize {
		if rj.hasBufferedBytes.Load() {
			if err := rj.Flush(); err != nil {
				return 0, err
			}
		}
		if cap(rj.scratch) < maxSize {
			rj.scratch = make([]byte, maxSize)
		}
		n, err := encode(rj.scratch[:maxSize])
		if err != nil {
			return 0, err
		}
		if err := writeRecoveryJournalFull(rj.writeAt, rj.scratch[:n], offset); err != nil {
			return 0, err
		}
		return n, nil
	}
	rj.writeBufMu.Lock()
	defer rj.writeBufMu.Unlock()
	if rj.writeBufErr != nil {
		return 0, rj.writeBufErr
	}
	if len(rj.writeBuf) > 0 && rj.writeBufOff+int64(len(rj.writeBuf)) != offset {
		if err := rj.flushLocked(); err != nil {
			return 0, err
		}
	}
	if len(rj.writeBuf)+maxSize > recoveryJournalWriteBufSize && len(rj.writeBuf) > 0 {
		if err := rj.flushLocked(); err != nil {
			return 0, err
		}
	}
	if rj.writeBuf == nil {
		rj.writeBuf = make([]byte, 0, recoveryJournalWriteBufSize)
	}
	start := len(rj.writeBuf)
	n, err := encode(rj.writeBuf[start : start+maxSize])
	if err != nil {
		return 0, err
	}
	if start == 0 {
		rj.writeBufOff = offset
	}
	rj.writeBuf = rj.writeBuf[:start+n]
	rj.hasBufferedBytes.Store(len(rj.writeBuf) > 0)
	return n, nil
}

func (rj *RecoveryJournal) commitHeader(next RecoveryJournalHeader, powerSafe, ordered bool) error {
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if ordered {
		sync = rj.journalBarrier
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	return nil
}

func alignRecoveryUp(target, limit, sector uint64) (uint64, bool) {
	if sector == 0 || target > limit {
		return 0, false
	}
	if rem := target % sector; rem != 0 {
		return checkedSizeAdd(target, sector-rem, limit)
	}
	return target, true
}

func roundUpRecoveryCapacity(capacity, sector uint64) (uint64, bool) {
	if capacity == 0 {
		return 0, false
	}
	return alignRecoveryUp(capacity, RecoveryJournalMaxCapacityBytes, sector)
}

func nextAdaptiveJournalCapacity(current, needed, maxCap, sector uint64) (uint64, bool) {
	if needed > maxCap || sector == 0 || current == 0 || maxCap > RecoveryJournalMaxCapacityBytes {
		return 0, false
	}
	if needed <= current {
		return current, true
	}
	target := current
	for target < needed {
		if target > maxCap/recoveryJournalAdaptiveGrowthFactor {
			target = maxCap
			break
		}
		next := target * recoveryJournalAdaptiveGrowthFactor
		if next <= target {
			target = maxCap
			break
		}
		target = next
	}
	if target > maxCap {
		target = maxCap
	}
	if target < needed {
		target = needed
	}
	if remainder := target % sector; remainder != 0 {
		var ok bool
		target, ok = checkedSizeAdd(target, sector-remainder, maxCap)
		if !ok {
			target = maxCap
		}
	}
	return target, target >= needed && target <= maxCap && target%sector == 0
}

// PromoteAdaptiveToFixedCapacity expands an AdaptiveCapacity journal to its
// full MaxCapacity and clears AdaptiveCapacity in the alternate durable header
// slot so subsequent recycles and reopens keep the fixed nominal capacity
// without shrinking back to InitialCapacity or issuing mid-apply growth syncs.
// It is a no-op when the journal is already fixed-capacity.
func (rj *RecoveryJournal) PromoteAdaptiveToFixedCapacity(powerSafe bool) error {
	if rj == nil || rj.file == nil {
		return fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if !rj.header.AdaptiveCapacity {
		return nil
	}
	if rj.header.SealedCapacity {
		return fmt.Errorf("%w: recovery journal is sealed", ErrSealedCapacityMismatch)
	}
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	target := max(rj.header.Capacity, rj.header.MaxCapacity)
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || target == 0 || target > RecoveryJournalMaxCapacityBytes || target%sector != 0 {
		return fmt.Errorf("%w: journal fixed capacity", ErrInvalidWrite)
	}
	if err := rj.Flush(); err != nil {
		return err
	}
	if target > rj.header.Capacity {
		total := int64(recoveryJournalRegionStart) + int64(target)
		if err := recoveryJournalPreallocate(rj.file, total); err != nil {
			return err
		}
	}
	next := rj.header
	next.Capacity = target
	next.AdaptiveCapacity = false
	next.InitialCapacity = 0
	next.MaxCapacity = 0
	next.RecycleCount++
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	return nil
}
func (rj *RecoveryJournal) capacityLimit() uint64 {
	if rj.windowEnded {
		return rj.cursor
	}
	if rj.header.AdaptiveCapacity && rj.header.MaxCapacity > rj.header.Capacity {
		return rj.header.MaxCapacity
	}
	return min(rj.header.Capacity, RecoveryJournalMaxCapacityBytes)
}

func (rj *RecoveryJournal) ensureAppendCapacity(end uint64) error {
	if end <= rj.header.Capacity {
		return nil
	}
	if !rj.header.AdaptiveCapacity || end > rj.header.MaxCapacity {
		return ErrRecoveryJournalFull
	}
	target, ok := nextAdaptiveJournalCapacity(
		rj.header.Capacity, end, rj.header.MaxCapacity, uint64(rj.header.SectorSize),
	)
	if !ok {
		return ErrRecoveryJournalFull
	}
	return rj.GrowCapacity(target, rj.adaptivePowerSafe)
}

func (rj *RecoveryJournal) writeHeader(slot uint32, header RecoveryJournalHeader) error {
	if _, err := EncodeRecoveryJournalHeader(rj.scratch, header); err != nil {
		return err
	}
	off := int64(slot) * RecoveryJournalHeaderSize
	if err := writeRecoveryJournalFull(
		rj.writeAt, rj.scratch[:RecoveryJournalHeaderSize], off,
	); err != nil {
		return err
	}
	return nil
}

// writeRecoveryJournalFull preserves the journal manager's all-or-nothing
// in-memory cursor contract when a positional writer reports a short write.
// It cannot prove a definite on-disk rejection: a record's complete
// checksummed body can precede unwritten sector padding, so durable callers
// classify unexpected append errors as outcome-unknown.
func writeRecoveryJournalFull(
	writeAt func([]byte, int64) (int, error), p []byte, off int64,
) error {
	n, err := writeAt(p, off)
	if err != nil {
		return err
	}
	if n != len(p) {
		return io.ErrShortWrite
	}
	return nil
}

// UseAdaptiveWorkingCapacity restores the ordinary working window on the
// first growth after a compact close. Read-only opens never preallocate.
func (rj *RecoveryJournal) UseAdaptiveWorkingCapacity() {
	if rj.header.AdaptiveCapacity {
		rj.adaptiveWorkingCapacity = min(RecoveryJournalAdaptiveInitialCapacityBytes, rj.header.MaxCapacity)
	}
}

// RaiseAdaptiveFloor raises an adaptive journal's active capacity and working
// floor to at least target (clamped to MaxCapacity and sector-aligned) so
// populated tables stop paying repeated 4 KiB -> 64 KiB -> 256 KiB growth
// header syncs on autocommit writes. Fresh tables keep their compact 64 KiB
// initial capacity until a caller explicitly crosses its row threshold.
func (rj *RecoveryJournal) RaiseAdaptiveFloor(target uint64, powerSafe bool) error {
	if rj == nil || rj.file == nil {
		return nil
	}
	if !rj.header.AdaptiveCapacity || rj.header.SealedCapacity {
		return nil
	}
	if target > rj.header.MaxCapacity {
		target = rj.header.MaxCapacity
	}
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || target <= rj.header.Capacity {
		return nil
	}
	if remainder := target % sector; remainder != 0 {
		var ok bool
		target, ok = checkedSizeAdd(target, sector-remainder, rj.header.MaxCapacity)
		if !ok {
			target = rj.header.MaxCapacity
		}
	}
	if target <= rj.header.Capacity {
		return nil
	}
	prev := rj.adaptiveWorkingCapacity
	if target > rj.adaptiveWorkingCapacity {
		rj.adaptiveWorkingCapacity = target
	}
	if err := rj.GrowCapacity(target, powerSafe); err != nil {
		rj.adaptiveWorkingCapacity = prev
		return err
	}
	return nil
}

// RaiseAdaptiveMax lets an adaptive journal grow to target, and grows it there
// at once. The live records stay, and so does the size until the journal closes.
func (rj *RecoveryJournal) RaiseAdaptiveMax(target uint64, powerSafe bool) error {
	if rj == nil || !rj.header.AdaptiveCapacity || target <= rj.header.MaxCapacity {
		return nil
	}
	if target > RecoveryJournalMaxCapacityBytes || target%uint64(rj.header.SectorSize) != 0 {
		return fmt.Errorf("%w: journal growth capacity", ErrInvalidWrite)
	}
	prev := rj.header.MaxCapacity
	rj.header.MaxCapacity = target
	if err := rj.RaiseAdaptiveFloor(target, powerSafe); err != nil {
		rj.header.MaxCapacity = prev
		return err
	}
	return nil
}

// GrowCapacity raises the preallocated record-region capacity to at least
// minimum. It never shrinks the journal and never changes the live record
// cursor, sequence, base generation, or record grammar.
//
// Growth is published with the same alternating-header discipline as Recycle:
// the new file tail is reserved first, then the opposite header slot names it,
// and only a successful sync commits the larger geometry to this manager. A
// crash or error before the header write leaves the previous header
// authoritative. If a header or sync error still persists the new candidate,
// that candidate is also safe because preallocation completed before it could
// name the extension. Existing readers already accept any
// sector-aligned capacity through RecoveryJournalMaxCapacityBytes.
//
// powerSafe selects the same sync strength as Recycle. Callers grow before a
// mutation's point of no return, so allocation or header failures reject that
// mutation without consuming cursor or sequence state.
func (rj *RecoveryJournal) GrowCapacity(
	minimum uint64,
	powerSafe bool,
) error {
	if rj == nil || rj.file == nil {
		return fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if rj.header.SealedCapacity {
		return fmt.Errorf("%w: recovery journal is sealed", ErrSealedCapacityMismatch)
	}
	if minimum <= rj.header.Capacity {
		return nil
	}
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || minimum > RecoveryJournalMaxCapacityBytes {
		return fmt.Errorf("%w: journal growth capacity", ErrInvalidWrite)
	}
	if remainder := minimum % sector; remainder != 0 {
		var ok bool
		minimum, ok = checkedSizeAdd(
			minimum,
			sector-remainder,
			RecoveryJournalMaxCapacityBytes,
		)
		if !ok {
			return fmt.Errorf("%w: journal growth capacity", ErrInvalidWrite)
		}
	}
	// Growth publishes through the same alternating recycle generation as a
	// header recycle. Refuse exhaustion before preallocation: growing the file
	// and only then discovering the wrap would violate the method's
	// fail-before-mutation contract.
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	minimum = max(minimum, rj.adaptiveWorkingCapacity)
	if err := rj.Flush(); err != nil {
		return err
	}
	total := int64(recoveryJournalRegionStart) + int64(minimum)
	if minimum > 64<<10 {
		_ = PreallocateFile(rj.file, total)
	}
	if err := recoveryJournalPreallocate(rj.file, total); err != nil {
		return err
	}
	if err := rj.zeroNewSpace(int64(recoveryJournalRegionStart)+int64(rj.header.Capacity), total); err != nil {
		return err
	}
	next := rj.header
	next.Capacity = minimum
	if next.AdaptiveCapacity {
		next.InitialCapacity = max(next.InitialCapacity, rj.adaptiveWorkingCapacity)
	}
	next.RecycleCount++
	slot := rj.headerSlot ^ 1
	if err := rj.writeHeader(slot, next); err != nil {
		return err
	}
	sync := rj.journalSync
	if powerSafe {
		sync = rj.journalDataSync
	}
	if err := rj.fence(sync, rj.syncs.journalHeaderSyncs()); err != nil {
		return err
	}
	rj.header = next
	rj.headerSlot = slot
	return nil
}

// zeroNewSpace writes the file's new space once. A file system marks reserved
// space as unwritten, and the sync after each first write to it would also
// have to commit that it is written now. The header sync covers these zeros.
func (rj *RecoveryJournal) zeroNewSpace(from, to int64) error {
	for from < to {
		n := min(to-from, int64(len(recoveryJournalZeros)))
		if err := writeRecoveryJournalFull(rj.file.WriteAt, recoveryJournalZeros[:n], from); err != nil {
			return err
		}
		from += n
	}
	return nil
}

var recoveryJournalZeros [64 << 10]byte

// ShrinkCapacity lowers an empty, non-sealed recovery journal's record-region
// capacity back to at least target (sector-aligned) and truncates the
// underlying file once the smaller header is durable. It is a no-op when
// target >= the current capacity, and refuses non-empty or sealed journals.
//
// Crash safety: the smaller capacity is written to the alternate header slot
// and synced BEFORE truncating the file. A crash before the header sync leaves
// the larger file under the older header; a crash after the header sync selects
// the newer header whose smaller capacity fits within the file whether or not
// Truncate reached disk.
func (rj *RecoveryJournal) ShrinkCapacity(
	target uint64,
	powerSafe bool,
) error {
	if rj == nil || rj.file == nil {
		return fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if rj.header.SealedCapacity {
		return fmt.Errorf("%w: recovery journal is sealed", ErrSealedCapacityMismatch)
	}
	if rj.cursor != 0 {
		return fmt.Errorf("%w: cannot shrink non-empty recovery journal", ErrInvalidWrite)
	}
	sector := uint64(rj.header.SectorSize)
	if sector == 0 || target == 0 || target > RecoveryJournalMaxCapacityBytes {
		return fmt.Errorf("%w: journal shrink capacity", ErrInvalidWrite)
	}
	if remainder := target % sector; remainder != 0 {
		var ok bool
		target, ok = checkedSizeAdd(
			target,
			sector-remainder,
			RecoveryJournalMaxCapacityBytes,
		)
		if !ok {
			return fmt.Errorf("%w: journal shrink capacity", ErrInvalidWrite)
		}
	}
	if target >= rj.header.Capacity {
		return nil
	}
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	if err := rj.Flush(); err != nil {
		return err
	}
	next := rj.header
	next.Capacity = target
	if next.AdaptiveCapacity && target < next.InitialCapacity {
		next.InitialCapacity = target
	}
	next.RecycleCount++
	rj.imageEpoch.Add(1)
	if err := rj.commitHeader(next, powerSafe, false); err != nil {
		return err
	}
	if cap(rj.scratch) > max(int(target), 64<<10) {
		rj.scratch = make([]byte, RecoveryJournalHeaderSize)
	}
	total := int64(recoveryJournalRegionStart) + int64(target)
	if err := rj.file.Truncate(total); err == nil {
		_ = dataSync(rj.file)
	}
	return nil
}

// fence counts and issues sync on the journal file unless the owner deferred
// barriers.
func (rj *RecoveryJournal) fence(
	sync func(*os.File) error, counter *atomic.Uint64,
) error {
	if rj.deferral.skip() {
		return nil
	}
	countSync(counter)
	return sync(rj.file)
}

// Sync issues the lane's sync on the journal file alone. powerSafe selects the
// F_FULLFSYNC-class barrier that survives sudden power loss; otherwise the
// ordinary filesystem-strength barrier (fdatasync on Linux) that survives
// process failure without the device-cache drain.
func (rj *RecoveryJournal) Sync(powerSafe bool) error {
	if err := rj.Flush(); err != nil {
		return err
	}
	if powerSafe {
		return rj.fence(rj.journalDataSync, rj.syncs.journalSyncs())
	}
	return rj.fence(rj.journalSync, rj.syncs.journalSyncs())
}

// Recycle advances the journal head past a checkpointed generation. It rewrites
// the header with the new base generation and the current durable sequence,
// syncs at the same strength as the checkpoint that made baseGeneration safe,
// and resets the append cursor to the region start. Stale record bytes left in
// the preallocated region are never zeroed: the new BaseSequence anchor makes
// them fail monotonic-sequence validation, so a later recovery treats the
// recycled region as empty until fresh appends overwrite it.
//
// The header rewrite plus its sync is the journal half of the checkpoint's root
// publication. A crash between the store root publication and this sync leaves
// the old header, whose records recovery re-applies idempotently through the
// ordinary mutation path onto the newer root — the replay filter skips any
// record whose generation the root already covers.
func (rj *RecoveryJournal) Recycle(
	baseGeneration uint64,
	powerSafe bool,
) error {
	return rj.recycle(baseGeneration, powerSafe, false)
}

// RecycleForClose publishes a smaller empty adaptive window in the same
// durable header as the checkpoint. Sealed journal geometry never changes.
func (rj *RecoveryJournal) RecycleForClose(baseGeneration uint64, powerSafe bool) error {
	return rj.recycle(baseGeneration, powerSafe, true)
}

func (rj *RecoveryJournal) recycle(baseGeneration uint64, powerSafe, closing bool) error {
	if baseGeneration < rj.header.BaseGeneration {
		return fmt.Errorf("%w: recycle base generation regressed", ErrGenerationOrder)
	}
	if rj.cursor != 0 && baseGeneration < rj.LiveEndGeneration() {
		return fmt.Errorf(
			"%w: recycle generation %d does not cover live journal end %d",
			ErrGenerationOrder, baseGeneration, rj.LiveEndGeneration(),
		)
	}
	return rj.recycleHeader(baseGeneration, powerSafe, closing, false)
}

// RecoveryConditionalResolver supplies the durable outcome of one
// authenticated conditional record while RecycleResolved proves that a
// physical root may discard the live window.
type RecoveryConditionalResolver func(
	header RecoveryConditionalHeader, generation uint64,
) (committed bool, err error)

// RecycleResolved advances the journal head after proving the physical root
// covers every effective record. Nonconditional and delta records must end at
// or below baseGeneration. A conditional above baseGeneration is discardable
// only when resolve proves it aborted; a committed conditional must be covered
// by the physical root. The complete proof runs before either header is
// written, so a resolver or semantic failure leaves the journal unchanged.
func (rj *RecoveryJournal) RecycleResolved(
	baseGeneration uint64,
	powerSafe bool,
	resolve RecoveryConditionalResolver,
) error {
	if baseGeneration < rj.header.BaseGeneration {
		return fmt.Errorf("%w: recycle base generation regressed", ErrGenerationOrder)
	}
	if rj.cursor != 0 {
		logicalGeneration := rj.header.BaseGeneration
		if err := rj.Replay(
			rj.header.BaseGeneration, func(rec RecoveryRecord) error {
				if rec.Kind == recoveryRecordKindDeltaBatch {
					if rec.Generation > baseGeneration {
						return fmt.Errorf(
							"%w: recycle generation %d does not cover delta end %d",
							ErrGenerationOrder, baseGeneration, rec.Generation,
						)
					}
					return nil
				}
				if logicalGeneration == ^uint64(0) ||
					rec.Generation != logicalGeneration+1 {
					return recoveryJournalSemanticError(
						"resolved atomic records do not form one logical generation chain",
					)
				}
				if rec.Kind != recoveryRecordKindConditionalBatch {
					logicalGeneration = rec.Generation
					if logicalGeneration > baseGeneration {
						return fmt.Errorf(
							"%w: recycle generation %d does not cover atomic generation %d",
							ErrGenerationOrder, baseGeneration, logicalGeneration,
						)
					}
					return nil
				}
				if resolve == nil {
					return fmt.Errorf(
						"%w: conditional recycle requires a resolver",
						ErrInvalidWrite,
					)
				}
				committed, err := resolve(rec.Conditional, rec.Generation)
				if err != nil {
					return err
				}
				if committed {
					logicalGeneration = rec.Generation
					if logicalGeneration > baseGeneration {
						return fmt.Errorf(
							"%w: committed conditional generation %d is not covered by recycle generation %d",
							ErrGenerationOrder, logicalGeneration, baseGeneration,
						)
					}
				}
				return nil
			},
		); err != nil {
			return err
		}
	}
	return rj.recycleHeader(baseGeneration, powerSafe, false, false)
}

// RecycleCertifiedPrefix advances the journal head under a stronger prefix
// authority than an ordinary transaction resolver. The live window must
// contain only consecutive conditional prepares. Committed prepares form one
// prefix covered by baseGeneration; every later prepare is an aborted suffix
// whose physical generation is validated but need not be covered by the root.
// This is the narrow primitive used by a checkpoint-group certificate: the
// certificate, rather than txn.vtm, decides one contiguous transaction cut.
func (rj *RecoveryJournal) RecycleCertifiedPrefix(
	baseGeneration uint64,
	powerSafe bool,
	resolve RecoveryConditionalResolver,
) error {
	if baseGeneration < rj.header.BaseGeneration {
		return fmt.Errorf("%w: recycle base generation regressed", ErrGenerationOrder)
	}
	if resolve == nil {
		return fmt.Errorf(
			"%w: certified-prefix recycle requires a resolver",
			ErrInvalidWrite,
		)
	}
	if rj.cursor != 0 {
		preparedGeneration := rj.header.BaseGeneration
		abortedSuffix := false
		if err := rj.Replay(
			rj.header.BaseGeneration, func(rec RecoveryRecord) error {
				if rec.Kind != recoveryRecordKindConditionalBatch {
					return recoveryJournalSemanticError(
						"certified-prefix window contains a nonconditional record",
					)
				}
				if preparedGeneration == ^uint64(0) ||
					rec.Generation != preparedGeneration+1 {
					return recoveryJournalSemanticError(
						"certified-prefix prepares do not form one physical generation chain",
					)
				}
				preparedGeneration = rec.Generation
				committed, err := resolve(rec.Conditional, rec.Generation)
				if err != nil {
					return err
				}
				if !committed {
					abortedSuffix = true
					return nil
				}
				if abortedSuffix {
					return recoveryJournalSemanticError(
						"certified-prefix commit follows an aborted prepare",
					)
				}
				if rec.Generation > baseGeneration {
					return fmt.Errorf(
						"%w: committed conditional generation %d is not covered by recycle generation %d",
						ErrGenerationOrder, rec.Generation, baseGeneration,
					)
				}
				return nil
			},
		); err != nil {
			return err
		}
	}
	return rj.recycleHeader(baseGeneration, powerSafe, false, false)
}

// OrderRecycleBeforeBatch is only for a power-safe, writer-exclusive
// split whose root has already completed its full device sync. Order the
// alternate header before any record overwrite. The caller must complete
// Sync(true) before acknowledgement or physical reclamation, even on abort.
// Ordered recycles preserve the current adaptive working capacity so a split
// burst does not repeatedly shrink back to InitialCapacity mid-workload.
func (rj *RecoveryJournal) OrderRecycleBeforeBatch(base uint64) (bool, error) {
	if base < rj.header.BaseGeneration || base < rj.LiveEndGeneration() {
		return false, ErrGenerationOrder
	}
	if rj.journalBarrier == nil {
		return false, rj.Recycle(base, true)
	}
	err := rj.recycleHeader(base, true, false, true)
	return err == nil, err
}

func (rj *RecoveryJournal) recycleHeader(
	baseGeneration uint64, powerSafe, closing, ordered bool,
) error {
	var shrinkTarget uint64
	if !ordered && rj.header.AdaptiveCapacity &&
		rj.header.InitialCapacity != 0 &&
		rj.header.Capacity > rj.header.InitialCapacity &&
		rj.cursor <= rj.header.Capacity/4 {
		// This window left most of the space unused. One that used it keeps it
		// for the next: growing again takes several syncs, and the first write
		// to new space makes the sync commit file system metadata as well.
		half := rj.header.Capacity / 2
		shrinkTarget = max(half-half%uint64(rj.header.SectorSize), rj.header.InitialCapacity)
	}
	if closing && rj.header.AdaptiveCapacity && !rj.header.SealedCapacity {
		target := max(uint64(rj.header.SectorSize), uint64(4096))
		if rj.header.Capacity > target {
			shrinkTarget = target
		}
	}
	// An empty journal already anchored at the requested durable generation and
	// compact target capacity is the exact target header: cursor zero also proves
	// nextSequence-1 equals the retained BaseSequence, including the terminal
	// Max/zero-sentinel pair. Do not spend an alternating-slot generation or
	// issue a redundant barrier.
	if rj.cursor == 0 && baseGeneration == rj.header.BaseGeneration && shrinkTarget == 0 {
		return nil
	}
	// Stage the advanced header and commit it to memory only after the write and
	// its sync both succeed. On failure the live manager deliberately retains the
	// old base and cursor, but the opposite header may already be observable or
	// durable. Durable callers therefore poison the handle and require reopen to
	// select the authoritative slot before any later append.
	if rj.header.RecycleCount == ^uint64(0) {
		return fmt.Errorf("%w: recycle count exhausted", ErrInvalidWrite)
	}
	next := rj.header
	next.BaseGeneration = baseGeneration
	next.BaseSequence = rj.nextSequence - 1
	if next.BaseGeneration != rj.header.BaseGeneration || next.BaseSequence != rj.header.BaseSequence {
		next.ImageProof = [32]byte{}
		if a := rj.imageAnchor; a != nil && a.position == rj.Position() && a.generation == baseGeneration {
			next.ImageProof = a.proof
			// Leave the previous window readable across a source crash.
			// The next recycle or close can reclaim its space normally.
			if !closing && a.unread && rj.cursor > shrinkTarget {
				shrinkTarget = 0
			}
		} else if rj.openedEnd != 0 && rj.openedEnd == rj.cursor && rj.foldOnReplay &&
			next.BaseGeneration > rj.header.BaseGeneration && next.BaseGeneration-rj.header.BaseGeneration == next.BaseSequence-rj.header.BaseSequence {
			// Bind the first recovery fold to the records accepted on open.
			// A later restart can verify the inactive window before reuse.
			next.ImageProof = rj.openedProof
		}
	}
	if shrinkTarget != 0 {
		next.Capacity = shrinkTarget
		next.InitialCapacity = min(next.InitialCapacity, shrinkTarget)
	}
	next.RecycleCount++
	rj.imageEpoch.Add(1)
	if err := rj.commitHeader(next, powerSafe, ordered); err != nil {
		return err
	}
	rj.foldOnReplay = false
	rj.imageAnchor = nil
	rj.cursor = 0
	rj.windowEnded = false
	if rj.hasBufferedBytes.Load() {
		rj.writeBufMu.Lock()
		rj.writeBuf = rj.writeBuf[:0]
		rj.writeBufErr = nil
		rj.hasBufferedBytes.Store(false)
		rj.writeBufMu.Unlock()
	}
	rj.family = recoveryRecordFamilyEmpty
	rj.deltaEndGeneration = baseGeneration
	rj.atomicLastGeneration = 0
	rj.atomicLastKind = 0
	rj.conditionalChain = recoveryConditionalChain{}
	if shrinkTarget != 0 {
		if cap(rj.scratch) > max(int(shrinkTarget), 64<<10) {
			rj.scratch = make([]byte, RecoveryJournalHeaderSize)
		}
		total := int64(recoveryJournalRegionStart) + int64(shrinkTarget)
		if err := rj.file.Truncate(total); err == nil {
			_ = dataSync(rj.file)
		}
	}
	return nil
}
