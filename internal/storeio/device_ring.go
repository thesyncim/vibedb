package storeio

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"sync/atomic"
	"syscall"
)

const (
	ringDataVectorTag = ^uint64(0) - iota
	ringDataSyncTag
	ringRootTag
	ringRootSyncTag
)

type ringQueue interface {
	submissionCapacity() int
	vectorWriteCapacity() int
	Buffer(index int) ([]byte, error)
	PrepareWriteFixed(file, buffer, length int, offset int64, userData uint64, linked bool) error
	prepareWriteFixedDataSync(file, buffer, length int, offset int64, userData uint64, linked bool, powerSafe bool) error
	prepareWriteVectorDataSync(file int, writes []Write, bufferSize int, frameArena []byte, frameSize int, userData uint64, linked bool, powerSafe bool) (uint32, error)
	prepareWriteBytes(file int, data []byte, offset int64, userData uint64, linked bool) error
	PrepareSync(file int, userData uint64, linked bool) error
	PrepareDataSync(file int, userData uint64, linked bool) error
	SubmitAndWait(min uint32) error
	PopBatch(max uint32) ([]Completion, error)
	Close() error
}

type ringDevice struct {
	ring       *Ring
	queue      ringQueue
	bufferSize int
	buffers    int
	seen       []uint64
	frameArena []byte
	frameSize  int
	powerSafe  bool
	dsyncOff   bool
	closed     bool
	syncs      *SyncCounters
	deferral   *SyncDeferral
}

func (d *ringDevice) ioRing() ringQueue {
	if d.queue != nil {
		return d.queue
	}
	return d.ring
}

func openRingDevice(file *os.File, options DeviceOptions) (*ringDevice, error) {
	ring, err := Open(Config{Entries: uint32(options.QueueDepth), SingleIssuer: options.SingleIssuer})
	if err != nil {
		return nil, err
	}
	if err := ring.RegisterFiles([]int{int(file.Fd())}); err != nil {
		_ = ring.Close()
		return nil, classifyRingSetupError("register file", err)
	}
	if err := ring.RegisterBuffers(options.BufferCount, options.BufferSize); err != nil {
		_ = ring.Close()
		return nil, classifyRingSetupError("register buffers", err)
	}
	return &ringDevice{
		ring:       ring,
		queue:      ring,
		bufferSize: options.BufferSize,
		buffers:    options.BufferCount,
		seen:       make([]uint64, (options.BufferCount+63)/64),
		powerSafe:  options.CheckpointSync == CheckpointSyncPowerSafe,
		syncs:      options.SyncCounters,
		deferral:   options.SyncDeferral,
	}, nil
}

// prepareSync queues one fsync operation and counts it under counter once
// it is queued.
func (d *ringDevice) prepareSync(
	userData uint64, linked bool, counter *atomic.Uint64,
) error {
	ring := d.ioRing()
	var err error
	if d.powerSafe {
		err = ring.PrepareSync(0, userData, linked)
	} else {
		err = ring.PrepareDataSync(0, userData, linked)
	}
	if err == nil {
		countSync(counter)
	}
	return err
}

func (d *ringDevice) submitSync(
	userData uint64, counter *atomic.Uint64,
) error {
	ring := d.ioRing()
	if err := d.prepareSync(userData, false, counter); err != nil {
		return err
	}
	if err := ring.SubmitAndWait(1); err != nil {
		return err
	}
	completions, err := ring.PopBatch(1)
	if err != nil {
		return err
	}
	if len(completions) != 1 || completions[0].UserData != userData {
		return ErrOverflow
	}
	return completionResult(completions[0], 0)
}

func classifyRingSetupError(operation string, err error) error {
	if ringSetupUnavailable(err) {
		return fmt.Errorf("%w: io_uring %s: %v", ErrUnavailable, operation, err)
	}
	return err
}

func (*ringDevice) Backend() Backend { return BackendIOUring }

func (d *ringDevice) bindFrameArena(arena []byte, frameSize int) error {
	if d.closed || len(arena) == 0 || frameSize <= 0 ||
		len(arena)%frameSize != 0 {
		return ErrInvalidWrite
	}
	if len(d.frameArena) != 0 && &d.frameArena[0] != &arena[0] {
		return ErrInvalidWrite
	}
	d.frameArena = arena
	d.frameSize = frameSize
	// Keep the fixed staging/root buffers, but do not register the whole cold
	// cache. Stable-address frame writes pin only their submitted spans. This
	// trades per-I/O pinning work for avoiding eager cache-capacity residency;
	// ownership remains held through the ordinary completion/durability fence.
	return nil
}

func (d *ringDevice) Buffer(index int) ([]byte, error) { return d.ioRing().Buffer(index) }

func (d *ringDevice) Commit(pages []Write, root Write) error {
	if d.closed {
		return ErrClosed
	}
	if err := validateCommit(d.buffers, d.bufferSize, d.seen, pages, root); err != nil {
		return err
	}
	if d.deferral.skip() {
		return d.commitDeferred(pages, root)
	}
	if d.vectorCommitEligible(pages, root) {
		return d.commitVector(pages, root)
	}
	if len(pages) != 0 {
		if err := d.submitDataWrites(pages); err != nil {
			return err
		}
	}
	if d.dsyncOff {
		return d.commitRootWithSync(root, len(pages) != 0)
	}

	ring := d.ioRing()
	if len(pages) != 0 && ring.submissionCapacity() < 2 {
		if err := d.submitSync(ringDataSyncTag, d.syncs.dataBarriers()); err != nil {
			return err
		}
		if err := ring.prepareWriteFixedDataSync(
			0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, false, d.powerSafe,
		); err != nil {
			return err
		}
		countSync(d.syncs.rootSyncs())
		if err := ring.SubmitAndWait(1); err != nil {
			return commitOutcomeUnknown(err)
		}
		completions, err := ring.PopBatch(1)
		if err != nil {
			return commitOutcomeUnknown(err)
		}
		if len(completions) != 1 || completions[0].UserData != ringRootTag {
			return commitOutcomeUnknown(ErrOverflow)
		}
		rootErr := completionResult(completions[0], root.Length)
		if errors.Is(rootErr, syscall.EOPNOTSUPP) {
			d.dsyncOff = true
			return d.commitRootWithSync(root, false)
		}
		return commitOutcomeUnknown(rootErr)
	}

	if len(pages) != 0 {
		if err := d.prepareSync(
			ringDataSyncTag, true, d.syncs.dataBarriers(),
		); err != nil {
			return err
		}
	}
	if err := ring.prepareWriteFixedDataSync(
		0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, false, d.powerSafe,
	); err != nil {
		return err
	}
	countSync(d.syncs.rootSyncs())
	want := uint32(1)
	if len(pages) != 0 {
		want++
	}
	if err := ring.SubmitAndWait(want); err != nil {
		return commitOutcomeUnknown(err)
	}
	completions, err := ring.PopBatch(want)
	if err != nil {
		return commitOutcomeUnknown(err)
	}
	if len(completions) != int(want) {
		return commitOutcomeUnknown(ErrOverflow)
	}
	var dataSyncErr, rootErr error
	for _, completion := range completions {
		switch completion.UserData {
		case ringDataSyncTag:
			dataSyncErr = completionResult(completion, 0)
		case ringRootTag:
			rootErr = completionResult(completion, root.Length)
		default:
			return commitOutcomeUnknown(ErrOverflow)
		}
	}
	if dataSyncErr != nil {
		return commitOutcomeUnknown(errors.Join(dataSyncErr, rootErr))
	}
	if errors.Is(rootErr, syscall.EOPNOTSUPP) {
		d.dsyncOff = true
		return d.commitRootWithSync(root, false)
	}
	return commitOutcomeUnknown(rootErr)
}

// commitDeferred writes the data pages and then the alternate root without any
// barrier, for a Device whose SyncDeferral is on.
func (d *ringDevice) commitDeferred(pages []Write, root Write) error {
	if len(pages) != 0 {
		if err := d.submitDataWrites(pages); err != nil {
			return err
		}
	}
	ring := d.ioRing()
	if err := ring.PrepareWriteFixed(
		0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, false,
	); err != nil {
		return err
	}
	if err := ring.SubmitAndWait(1); err != nil {
		return commitOutcomeUnknown(err)
	}
	completions, err := ring.PopBatch(1)
	if err != nil {
		return commitOutcomeUnknown(err)
	}
	if len(completions) != 1 || completions[0].UserData != ringRootTag {
		return commitOutcomeUnknown(ErrOverflow)
	}
	return commitOutcomeUnknown(completionResult(completions[0], root.Length))
}

// commitRootWithSync is the compatibility path for filesystems that reject
// per-write RWF_DSYNC. It preserves the original optional data barrier,
// linked root write, and final whole-file data sync sequence.
func (d *ringDevice) commitRootWithSync(root Write, dataBarrier bool) error {
	ring := d.ioRing()
	sqCap := ring.submissionCapacity()
	if dataBarrier && sqCap < 3 {
		if err := d.submitSync(ringDataSyncTag, d.syncs.dataBarriers()); err != nil {
			return err
		}
		dataBarrier = false
	}
	if sqCap < 2 {
		if err := ring.PrepareWriteFixed(
			0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, false,
		); err != nil {
			return err
		}
		if err := ring.SubmitAndWait(1); err != nil {
			return commitOutcomeUnknown(err)
		}
		completions, err := ring.PopBatch(1)
		if err != nil {
			return commitOutcomeUnknown(err)
		}
		if len(completions) != 1 || completions[0].UserData != ringRootTag {
			return commitOutcomeUnknown(ErrOverflow)
		}
		if err := completionResult(completions[0], root.Length); err != nil {
			return commitOutcomeUnknown(err)
		}
		return commitOutcomeUnknown(d.submitSync(ringRootSyncTag, d.syncs.rootSyncs()))
	}
	if dataBarrier {
		if err := d.prepareSync(
			ringDataSyncTag, true, d.syncs.dataBarriers(),
		); err != nil {
			return err
		}
	}
	if err := ring.PrepareWriteFixed(
		0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, true,
	); err != nil {
		return err
	}
	if err := d.prepareSync(
		ringRootSyncTag, false, d.syncs.rootSyncs(),
	); err != nil {
		return err
	}
	want := uint32(2)
	if dataBarrier {
		want++
	}
	if err := ring.SubmitAndWait(want); err != nil {
		return commitOutcomeUnknown(err)
	}
	completions, err := ring.PopBatch(want)
	if err != nil {
		return commitOutcomeUnknown(err)
	}
	if len(completions) != int(want) {
		return commitOutcomeUnknown(ErrOverflow)
	}
	var first error
	for _, completion := range completions {
		var expected uint32
		switch completion.UserData {
		case ringDataSyncTag, ringRootSyncTag:
		case ringRootTag:
			expected = root.Length
		default:
			return commitOutcomeUnknown(ErrOverflow)
		}
		if err := completionResult(completion, expected); first == nil && err != nil {
			first = err
		}
	}
	return commitOutcomeUnknown(first)
}

func (d *ringDevice) vectorCommitEligible(pages []Write, root Write) bool {
	ring := d.ioRing()
	if d.dsyncOff || len(pages) == 0 ||
		ring.submissionCapacity() < 2 ||
		len(pages) > ring.vectorWriteCapacity() {
		return false
	}
	nextOffset := pages[0].Offset
	var total uint64
	for _, write := range pages {
		if write.Offset != nextOffset ||
			total+uint64(write.Length) > math.MaxInt32 {
			return false
		}
		if !write.frameNative() && !root.frameNative() &&
			write.Buffer == root.Buffer {
			return false
		}
		total += uint64(write.Length)
		nextOffset += int64(write.Length)
	}
	return true
}

// commitVector collapses a contiguous data extent into one durable WRITEV and
// links the durable root write behind it. A failed or short vector write
// severs the soft link in the kernel, so the root is never executed unless all
// data bytes reached data-integrity completion.
func (d *ringDevice) commitVector(pages []Write, root Write) error {
	ring := d.ioRing()
	var dataLength uint32
	var err error
	if len(pages) == 1 && !pages[0].frameNative() {
		dataLength = pages[0].Length
		err = ring.prepareWriteFixedDataSync(
			0, int(pages[0].Buffer), int(pages[0].Length),
			pages[0].Offset, ringDataVectorTag, true, d.powerSafe,
		)
	} else {
		dataLength, err = ring.prepareWriteVectorDataSync(
			0, pages, d.bufferSize, d.frameArena, d.frameSize,
			ringDataVectorTag, true, d.powerSafe,
		)
	}
	if err != nil {
		return err
	}
	countSync(d.syncs.dataBarriers())
	if err := ring.prepareWriteFixedDataSync(
		0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, false, d.powerSafe,
	); err != nil {
		return err
	}
	countSync(d.syncs.rootSyncs())
	if err := ring.SubmitAndWait(2); err != nil {
		return commitOutcomeUnknown(err)
	}
	completions, err := ring.PopBatch(2)
	if err != nil {
		return commitOutcomeUnknown(err)
	}
	if len(completions) != 2 {
		return commitOutcomeUnknown(ErrOverflow)
	}
	var dataErr, rootErr error
	var dataSeen, rootSeen bool
	for _, completion := range completions {
		switch completion.UserData {
		case ringDataVectorTag:
			if dataSeen {
				return commitOutcomeUnknown(ErrOverflow)
			}
			dataSeen = true
			dataErr = completionResult(completion, dataLength)
		case ringRootTag:
			if rootSeen {
				return commitOutcomeUnknown(ErrOverflow)
			}
			rootSeen = true
			rootErr = completionResult(completion, root.Length)
		default:
			return commitOutcomeUnknown(ErrOverflow)
		}
	}
	if !dataSeen || !rootSeen {
		return commitOutcomeUnknown(ErrOverflow)
	}
	if dataErr != nil {
		if errors.Is(dataErr, syscall.EOPNOTSUPP) &&
			errors.Is(rootErr, syscall.ECANCELED) {
			d.dsyncOff = true
			return d.Commit(pages, root)
		}
		if errors.Is(rootErr, syscall.ECANCELED) {
			return dataErr
		}
		return commitOutcomeUnknown(errors.Join(dataErr, rootErr))
	}
	if errors.Is(rootErr, syscall.EOPNOTSUPP) {
		d.dsyncOff = true
		return d.commitRootWithSync(root, false)
	}
	return commitOutcomeUnknown(rootErr)
}

func (d *ringDevice) Prewrite(pages []Write) error {
	if d.closed {
		return ErrClosed
	}
	if len(pages) == 0 {
		return nil
	}
	return d.submitDataWrites(pages)
}

// submitDataWrites chunks data-page writes by the ring's submission capacity,
// submitting and draining every batch before preparing the next so large
// coalesced checkpoints never overflow the SQ ring with ErrQueueFull or leave
// unsubmitted SQEs stranded.
func (d *ringDevice) submitDataWrites(pages []Write) error {
	if len(pages) == 0 {
		return nil
	}
	ring := d.ioRing()
	batchCap := ring.submissionCapacity()
	if batchCap <= 0 {
		return ErrQueueFull
	}
	for offset := 0; offset < len(pages); offset += batchCap {
		batch := pages[offset:min(offset+batchCap, len(pages))]
		if err := d.validateDataWriteBatch(batch); err != nil {
			return err
		}
		for i, write := range batch {
			if err := d.prepareWrite(write, uint64(i), false); err != nil {
				return err
			}
		}
		want := uint32(len(batch))
		if err := ring.SubmitAndWait(want); err != nil {
			return err
		}
		completions, err := ring.PopBatch(want)
		if err != nil {
			return err
		}
		if len(completions) != len(batch) {
			return ErrOverflow
		}
		var first error
		for _, completion := range completions {
			if completion.UserData >= uint64(len(batch)) {
				return ErrOverflow
			}
			write := batch[completion.UserData]
			if err := completionResult(completion, write.Length); first == nil && err != nil {
				first = err
			}
		}
		if first != nil {
			return first
		}
	}
	return nil
}

// validateDataWriteBatch validates a single submission chunk before any SQE in
// that chunk is prepared, preventing invalid descriptors or duplicate staging
// buffers from stranding earlier prepared SQEs in the ring.
func (d *ringDevice) validateDataWriteBatch(batch []Write) error {
	if len(d.seen) != 0 {
		clear(d.seen)
	}
	for _, write := range batch {
		if _, err := validateWrite(d.buffers, d.bufferSize, write); err != nil {
			return err
		}
		if write.frameNative() {
			if _, err := writeBytes(
				nil, d.bufferSize, d.frameArena, d.frameSize, write,
			); err != nil {
				return err
			}
			continue
		}
		if len(d.seen) != 0 {
			word, bit := int(write.Buffer)>>6, uint(write.Buffer)&63
			mask := uint64(1) << bit
			if d.seen[word]&mask != 0 {
				return ErrDuplicateBuffer
			}
			d.seen[word] |= mask
		}
	}
	return nil
}

func (d *ringDevice) prepareWrite(
	write Write, userData uint64, linked bool,
) error {
	ring := d.ioRing()
	if write.frameNative() {
		data, err := writeBytes(
			nil, d.bufferSize, d.frameArena, d.frameSize, write,
		)
		if err != nil {
			return err
		}
		return ring.prepareWriteBytes(
			0, data, write.Offset, userData, linked,
		)
	}
	return ring.PrepareWriteFixed(
		0, int(write.Buffer), int(write.Length), write.Offset,
		userData, linked,
	)
}

func (d *ringDevice) CommitMaterialized(
	journal Write,
	targets []Write,
	root Write,
	mode materializationCommitMode,
) (materializationCommitResult, error) {
	if d.closed {
		return materializationCommitResult{}, ErrClosed
	}
	if mode != materializationPatchOnly && mode != materializationHybrid {
		return materializationCommitResult{}, ErrInvalidWrite
	}
	if _, err := validateWrite(
		d.buffers, d.bufferSize, journal,
	); err != nil {
		return materializationCommitResult{}, err
	}
	if err := validateCommit(
		d.buffers, d.bufferSize, d.seen, targets, root,
	); err != nil {
		return materializationCommitResult{}, err
	}
	journalPhase := [1]Write{journal}
	if err := d.materializationPhase(
		journalPhase[:], d.syncs.materializationBarriers(),
	); err != nil {
		return materializationCommitResult{}, err
	}
	result := materializationCommitResult{
		CompletedPhases: 1, CompletedBarriers: 1,
	}
	if mode == materializationPatchOnly {
		rootAttempted, barrierCompleted, err :=
			d.materializationCombinedRootPhase(targets, root)
		result.RootAttempted = rootAttempted
		if rootAttempted {
			result.CompletedPhases = 2
		}
		if barrierCompleted {
			result.CompletedPhases = 3
			result.CompletedBarriers = 2
		}
		return result, err
	}
	if err := d.materializationPhase(
		targets, d.syncs.materializationBarriers(),
	); err != nil {
		return result, err
	}
	result.CompletedPhases = 2
	result.CompletedBarriers = 2
	rootPhase := [1]Write{root}
	result.RootAttempted = true
	if err := d.materializationPhase(
		rootPhase[:], d.syncs.materializationRootSyncs(),
	); err != nil {
		return result, err
	}
	result.CompletedPhases = 3
	result.CompletedBarriers = 3
	return result, nil
}

func (d *ringDevice) materializationCombinedRootPhase(
	writes []Write,
	root Write,
) (rootAttempted, barrierCompleted bool, err error) {
	if len(writes) == 0 {
		return false, false, ErrInvalidWrite
	}
	ring := d.ioRing()
	batchCap := ring.submissionCapacity()
	if batchCap <= 0 {
		return false, false, ErrQueueFull
	}
	// Reserve 1 SQE slot for root in the final batch. Whenever remaining writes
	// plus root exceed batchCap (or a write shares root's staging buffer),
	// submit and drain leading chunks first before preparing root.
	remaining := writes
	if len(remaining) >= batchCap {
		prefixLen := len(remaining) - (len(remaining) % batchCap)
		if err := d.submitDataWrites(remaining[:prefixLen]); err != nil {
			return false, false, err
		}
		remaining = remaining[prefixLen:]
	}
	if !root.frameNative() {
		for _, write := range remaining {
			if !write.frameNative() && write.Buffer == root.Buffer {
				if err := d.submitDataWrites(remaining); err != nil {
					return false, false, err
				}
				remaining = nil
				break
			}
		}
	}
	if len(remaining) != 0 {
		if err := d.validateDataWriteBatch(remaining); err != nil {
			return false, false, err
		}
	}
	for rank, write := range remaining {
		if err := d.prepareWrite(write, uint64(rank), false); err != nil {
			return false, false, err
		}
	}
	if err := ring.PrepareWriteFixed(
		0, int(root.Buffer), int(root.Length), root.Offset,
		ringRootTag, false,
	); err != nil {
		return false, false, err
	}
	rootAttempted = true
	want := uint32(len(remaining) + 1)
	if err := ring.SubmitAndWait(want); err != nil {
		return true, false, err
	}
	completions, err := ring.PopBatch(want)
	if err != nil {
		return true, false, err
	}
	if len(completions) != int(want) {
		return true, false, ErrOverflow
	}
	var first error
	for _, completion := range completions {
		var expected uint32
		switch {
		case completion.UserData == ringRootTag:
			expected = root.Length
		case completion.UserData < uint64(len(remaining)):
			expected = remaining[completion.UserData].Length
		default:
			return true, false, ErrOverflow
		}
		if err := completionResult(
			completion, expected,
		); first == nil && err != nil {
			first = err
		}
	}
	if first != nil {
		return true, false, first
	}
	if err := d.submitSync(
		ringDataSyncTag, d.syncs.materializationRootSyncs(),
	); err != nil {
		return true, false, err
	}
	return true, true, nil
}

func (d *ringDevice) materializationPhase(
	writes []Write, barrier *atomic.Uint64,
) error {
	if len(writes) == 0 {
		return ErrInvalidWrite
	}
	if err := d.submitDataWrites(writes); err != nil {
		return err
	}
	return d.submitSync(ringDataSyncTag, barrier)
}

func completionResult(completion Completion, expected uint32) error {
	if err := completion.Err(); err != nil {
		return err
	}
	if uint32(completion.Result) != expected {
		return io.ErrShortWrite
	}
	return nil
}

func (d *ringDevice) Close() error {
	if d == nil || d.closed {
		return nil
	}
	d.closed = true
	d.seen = nil
	d.frameArena = nil
	if d.queue != nil {
		return d.queue.Close()
	}
	if d.ring != nil {
		return d.ring.Close()
	}
	return nil
}
