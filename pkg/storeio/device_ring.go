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

const (
	// MsgRingWakeUserData is the dedicated sentinel CQE UserData accepted as
	// an unsolicited IORING_OP_MSG_RING wakeup on any Ring without tripping
	// ErrOverflow. Callers waking Committer.RingFD() must pass this value as
	// the msg argument to PrepareMsgRing.
	MsgRingWakeUserData = ^uint64(0) - 16
	ringWakePollTag     = ^uint64(0) - 17
)

type ringWakeOps interface {
	openWakeEventFD() (int, error)
	signalWakeEventFD(fd int)
	drainWakeEventFD(fd int)
	closeWakeEventFD(fd int)
	closeFDForIdleMultishot() error
}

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
	ring              *Ring
	queue             ringQueue
	bufferSize        int
	buffers           int
	seen              []uint64
	frameArena        []byte
	frameSize         int
	powerSafe         bool
	dsyncOff          bool
	closed            bool
	syncs             *SyncCounters
	deferral          *SyncDeferral
	wakeOps           ringWakeOps
	wakeEventFD       int
	wakePollArmed     bool
	completionScratch []Completion
}

func (d *ringDevice) ioRing() ringQueue {
	if d.queue != nil {
		return d.queue
	}
	return d.ring
}

func (d *ringDevice) submissionCapacity() int {
	capacity := d.ioRing().submissionCapacity()
	if d.wakePollArmed && capacity > 1 {
		return capacity - 1
	}
	return capacity
}

func isWakeCompletion(userData uint64) bool {
	return userData == MsgRingWakeUserData || userData == ringWakePollTag
}

func (d *ringDevice) observeWakeCompletion(c Completion) bool {
	if c.UserData == MsgRingWakeUserData {
		return true
	}
	if c.UserData == ringWakePollTag {
		if d.wakeOps != nil && d.wakeEventFD >= 0 {
			d.wakeOps.drainWakeEventFD(d.wakeEventFD)
		}
		if c.Flags&CQEFlagMore == 0 {
			d.wakePollArmed = false
		}
		return true
	}
	return false
}

func (d *ringDevice) waitCompletions(want uint32) ([]Completion, error) {
	ring := d.ioRing()
	if err := ring.SubmitAndWait(want); err != nil {
		return nil, err
	}
	completions, err := ring.PopBatch(want)
	if err != nil {
		return nil, err
	}
	hasWake := false
	for _, c := range completions {
		if d.observeWakeCompletion(c) {
			hasWake = true
		}
	}
	if !hasWake {
		return completions, nil
	}
	if cap(d.completionScratch) < int(want) {
		d.completionScratch = make([]Completion, 0, want)
	} else {
		d.completionScratch = d.completionScratch[:0]
	}
	for _, c := range completions {
		if !isWakeCompletion(c.UserData) {
			d.completionScratch = append(d.completionScratch, c)
		}
	}
	for uint32(len(d.completionScratch)) < want {
		rem := want - uint32(len(d.completionScratch))
		if err := ring.SubmitAndWait(rem); err != nil {
			return nil, err
		}
		batch, err := ring.PopBatch(rem)
		if err != nil {
			return nil, err
		}
		if len(batch) == 0 {
			return nil, ErrOverflow
		}
		for _, c := range batch {
			if !d.observeWakeCompletion(c) {
				d.completionScratch = append(d.completionScratch, c)
			}
		}
	}
	return d.completionScratch, nil
}

func (d *ringDevice) enableWakePoll() (int, ringWakeOps, bool, error) {
	if d == nil || d.closed || d.ring == nil || d.ring.submissionCapacity() < 4 {
		return -1, nil, false, nil
	}
	ops, ok := any(d.ring).(ringWakeOps)
	if !ok {
		return -1, nil, false, nil
	}
	fd, err := ops.openWakeEventFD()
	if err != nil {
		return -1, nil, false, nil
	}
	if err := d.ring.PreparePollAdd(fd, PollIn, true, ringWakePollTag); err != nil {
		ops.closeWakeEventFD(fd)
		return -1, nil, false, nil
	}
	if err := d.ring.SubmitAndWait(0); err != nil {
		ops.closeWakeEventFD(fd)
		return -1, nil, false, err
	}
	// Verify the kernel accepted IORING_POLL_ADD_MULTI rather than completing
	// immediately with -EINVAL (pre-5.13 kernels).
	if avail := d.ring.Available(); avail > 0 {
		maxPop := min(avail, uint32(d.ring.submissionCapacity()))
		comps, popErr := d.ring.PopBatch(maxPop)
		if popErr != nil {
			ops.closeWakeEventFD(fd)
			return -1, nil, false, popErr
		}
		for _, c := range comps {
			if c.UserData == ringWakePollTag {
				if c.Result < 0 {
					ops.closeWakeEventFD(fd)
					return -1, nil, false, nil
				}
				ops.drainWakeEventFD(fd)
				if c.Flags&CQEFlagMore == 0 {
					ops.closeWakeEventFD(fd)
					return -1, nil, false, nil
				}
			}
		}
	}
	d.wakeOps = ops
	d.wakeEventFD = fd
	d.wakePollArmed = true
	return fd, ops, true, nil
}

func (d *ringDevice) waitForWake() error {
	if d.wakeOps == nil || d.wakeEventFD < 0 {
		return ErrUnavailable
	}
	if !d.wakePollArmed {
		if err := d.ring.PreparePollAdd(d.wakeEventFD, PollIn, true, ringWakePollTag); err != nil {
			return err
		}
		d.wakePollArmed = true
	}
	var minWait uint32
	if d.ring.Available() == 0 {
		minWait = 1
	}
	if err := d.ring.SubmitAndWait(minWait); err != nil {
		if errors.Is(err, syscall.EINTR) {
			return nil
		}
		return err
	}
	avail := d.ring.Available()
	if avail == 0 {
		return nil
	}
	maxPop := min(avail, uint32(d.ring.submissionCapacity()))
	comps, err := d.ring.PopBatch(maxPop)
	if err != nil {
		return err
	}
	for _, c := range comps {
		d.observeWakeCompletion(c)
	}
	return nil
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
		ring:        ring,
		queue:       ring,
		bufferSize:  options.BufferSize,
		buffers:     options.BufferCount,
		seen:        make([]uint64, (options.BufferCount+63)/64),
		powerSafe:   options.CheckpointSync == CheckpointSyncPowerSafe,
		syncs:       options.SyncCounters,
		deferral:    options.SyncDeferral,
		wakeEventFD: -1,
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
	if err := d.prepareSync(userData, false, counter); err != nil {
		return err
	}
	completions, err := d.waitCompletions(1)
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
	if err := validateFrameArena(d.closed, d.frameArena, arena, frameSize); err != nil {
		return err
	}
	d.frameArena = arena
	d.frameSize = frameSize
	// Keep the fixed staging/root buffers, but do not register the whole cold
	// cache. Stable-address frame writes pin only their submitted spans. This
	// trades per-I/O pinning work for avoiding eager cache-capacity residency;
	// ownership remains held through the ordinary completion/durability fence.
	return nil
}

func (d *ringDevice) awaitSingleRoot(root Write) error {
	completions, err := d.waitCompletions(1)
	if err != nil {
		return err
	}
	if len(completions) != 1 || completions[0].UserData != ringRootTag {
		return ErrOverflow
	}
	return completionResult(completions[0], root.Length)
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
	if len(pages) != 0 && d.submissionCapacity() < 2 {
		if err := d.submitSync(ringDataSyncTag, d.syncs.dataBarriers()); err != nil {
			return err
		}
		if err := ring.prepareWriteFixedDataSync(
			0, int(root.Buffer), int(root.Length), root.Offset, ringRootTag, false, d.powerSafe,
		); err != nil {
			return err
		}
		countSync(d.syncs.rootSyncs())
		rootErr := d.awaitSingleRoot(root)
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
	completions, err := d.waitCompletions(want)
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
	return commitOutcomeUnknown(d.awaitSingleRoot(root))
}

// commitRootWithSync is the compatibility path for filesystems that reject
// per-write RWF_DSYNC. It preserves the original optional data barrier,
// linked root write, and final whole-file data sync sequence.
func (d *ringDevice) commitRootWithSync(root Write, dataBarrier bool) error {
	ring := d.ioRing()
	sqCap := d.submissionCapacity()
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
		if err := d.awaitSingleRoot(root); err != nil {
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
	completions, err := d.waitCompletions(want)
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
		d.submissionCapacity() < 2 ||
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
	completions, err := d.waitCompletions(2)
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
	batchCap := d.submissionCapacity()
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
		completions, err := d.waitCompletions(want)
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
			if err := checkDuplicateBuffer(d.seen, write); err != nil {
				return err
			}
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
	if err := validateMaterializationCommit(
		d.closed, d.buffers, d.bufferSize, d.seen, journal, targets, root, mode,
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
	batchCap := d.submissionCapacity()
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
	completions, err := d.waitCompletions(want)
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
	if completion.Result < 0 || uint64(completion.Result) != uint64(expected) {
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
	d.completionScratch = nil
	var wakeErr error
	if d.wakeOps != nil && d.wakePollArmed && d.ring != nil {
		wakeErr = d.wakeOps.closeFDForIdleMultishot()
		d.wakePollArmed = false
	}
	var err error
	if d.queue != nil {
		err = d.queue.Close()
	} else if d.ring != nil {
		err = d.ring.Close()
	}
	d.wakeEventFD = -1
	return errors.Join(wakeErr, err)
}
