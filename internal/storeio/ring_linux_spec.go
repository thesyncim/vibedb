//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package storeio

import (
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"syscall"

	"golang.org/x/sys/unix"
)

// These layouts and constants are copied from Linux's stable UAPI
// include/uapi/linux/io_uring.h. Compile-time assertions below make an ABI
// drift a build failure rather than memory corruption.
const (
	sysIOUringSetup    = 425
	sysIOUringEnter    = 426
	sysIOUringRegister = 427

	ioUringOffSQRing = 0
	ioUringOffCQRing = 0x08000000
	ioUringOffSQEs   = 0x10000000

	ioUringSetupSQPoll        = 1 << 1
	ioUringSetupSQAff         = 1 << 2
	ioUringSetupCQSize        = 1 << 3
	ioUringSetupSubmitAll     = 1 << 7
	ioUringSetupCoopTaskRun   = 1 << 8
	ioUringSetupSingleIssuer  = 1 << 12
	ioUringSetupDeferTaskRun  = 1 << 13
	ioUringFeatSingleMmap     = 1 << 0
	ioUringFeatNoDrop         = 1 << 1
	ioUringSQNeedWakeup       = 1 << 0
	ioUringEnterGetEvents     = 1 << 0
	ioUringEnterSQWakeup      = 1 << 1
	ioUringRegisterBuffers    = 0
	ioUringUnregisterBuffers  = 1
	ioUringRegisterFiles      = 2
	ioUringUnregisterFiles    = 3
	ioUringRegisterProbe      = 8
	ioUringOpSupported        = 1 << 0
	ioUringOpWriteV           = 2
	ioUringOpFsync            = 3
	ioUringOpWriteFixed       = 5
	ioUringOpPollAdd          = 6
	ioUringOpPollRemove       = 7
	ioUringOpTimeout          = 11
	ioUringOpRead             = 22
	ioUringOpWrite            = 23
	ioUringOpMsgRing          = 40
	ioUringPollAddMulti       = 1 << 0
	ioCQEFlagMore             = 1 << 1
	ioUringFsyncDataSync      = 1 << 0
	rwfDataSync               = 1 << 1
	rwfSync                   = 1 << 2
	ioSQEFixedFile            = 1 << 0
	ioSQEIOLink               = 1 << 2
	ioUringDefaultEntries     = 256
	ioUringMaxEntries         = 32768
	ioUringProbeOperations    = 256
	ioUringProbeHeaderSize    = 16
	ioUringProbeOperationSize = 8
	ioVectorMax               = 1024
)

type ioUringSQRingOffsets struct {
	Head        uint32
	Tail        uint32
	RingMask    uint32
	RingEntries uint32
	Flags       uint32
	Dropped     uint32
	Array       uint32
	Reserved    uint32
	UserAddress uint64
}

type ioUringCQRingOffsets struct {
	Head        uint32
	Tail        uint32
	RingMask    uint32
	RingEntries uint32
	Overflow    uint32
	CQEs        uint32
	Flags       uint32
	Reserved    uint32
	UserAddress uint64
}

type ioUringParams struct {
	SQEntries    uint32
	CQEntries    uint32
	Flags        uint32
	SQThreadCPU  uint32
	SQThreadIdle uint32
	Features     uint32
	WorkQueueFD  uint32
	Reserved     [3]uint32
	SQOffsets    ioUringSQRingOffsets
	CQOffsets    ioUringCQRingOffsets
}

type ioUringSQE struct {
	Opcode      uint8
	Flags       uint8
	IOPriority  uint16
	FD          int32
	Offset      uint64
	Address     uint64
	Length      uint32
	Operation   uint32
	UserData    uint64
	BufferIndex uint16
	Personality uint16
	FileIndex   int32
	Address3    uint64
	Pad         uint64
}

type ioUringCQE struct {
	UserData uint64
	Result   int32
	Flags    uint32
}

type ioVector struct {
	Base uintptr
	Len  uintptr
}

type requestSlot struct {
	token       uint64
	userData    uint64
	buffer      int32
	vectorCount uint32
	outstanding bool
	isPoll      bool
	multishot   bool
}

func normalizeEntries(entries uint32) (uint32, error) {
	if entries == 0 {
		entries = ioUringDefaultEntries
	}
	if entries > ioUringMaxEntries {
		return 0, fmt.Errorf("vibedb: io_uring entries %d exceed %d", entries, ioUringMaxEntries)
	}
	entries--
	entries |= entries >> 1
	entries |= entries >> 2
	entries |= entries >> 4
	entries |= entries >> 8
	entries |= entries >> 16
	return entries + 1, nil
}

type setupAttempt struct {
	flags uint32
	cpu   uint32
	idle  uint32
}

func setupAttempts(cfg Config) []setupAttempt {
	var attempts []setupAttempt
	if cfg.SQPoll {
		// Linux rejects SQPOLL combined with COOP_TASKRUN or DEFER_TASKRUN.
		sqBase := uint32(ioUringSetupCQSize | ioUringSetupSubmitAll | ioUringSetupSQPoll)
		hasCPU := cfg.SQThreadCPU >= 0 && uint64(cfg.SQThreadCPU) <= math.MaxUint32
		cpu := uint32(0)
		if hasCPU {
			cpu = uint32(cfg.SQThreadCPU)
		}
		if cfg.SingleIssuer {
			if hasCPU {
				attempts = append(attempts, setupAttempt{
					flags: sqBase | ioUringSetupSingleIssuer | ioUringSetupSQAff,
					cpu:   cpu,
					idle:  cfg.SQThreadIdleMS,
				})
			}
			attempts = append(attempts, setupAttempt{
				flags: sqBase | ioUringSetupSingleIssuer,
				idle:  cfg.SQThreadIdleMS,
			})
		}
		if hasCPU {
			attempts = append(attempts, setupAttempt{
				flags: sqBase | ioUringSetupSQAff,
				cpu:   cpu,
				idle:  cfg.SQThreadIdleMS,
			})
		}
		attempts = append(attempts, setupAttempt{
			flags: sqBase,
			idle:  cfg.SQThreadIdleMS,
		})
		if hasCPU {
			attempts = append(attempts, setupAttempt{
				flags: ioUringSetupCQSize | ioUringSetupSQPoll | ioUringSetupSQAff,
				cpu:   cpu,
				idle:  cfg.SQThreadIdleMS,
			})
		}
		attempts = append(attempts, setupAttempt{
			flags: ioUringSetupCQSize | ioUringSetupSQPoll,
			idle:  cfg.SQThreadIdleMS,
		})
	}
	base := uint32(ioUringSetupCQSize | ioUringSetupSubmitAll | ioUringSetupCoopTaskRun)
	if cfg.SingleIssuer {
		if cfg.DeferTaskRun {
			attempts = append(attempts, setupAttempt{
				flags: ioUringSetupCQSize | ioUringSetupSubmitAll | ioUringSetupSingleIssuer | ioUringSetupDeferTaskRun,
			})
		}
		// Keep cooperative task execution, but do not defer it unless requested.
		// Synchronous durability owners wait for each chain; DEFER_TASKRUN adds a
		// second enter/wakeup handoff when there is no overlap to exploit.
		attempts = append(attempts,
			setupAttempt{flags: base | ioUringSetupSingleIssuer},
			setupAttempt{flags: base},
		)
	} else {
		attempts = append(attempts, setupAttempt{flags: base})
	}
	attempts = append(attempts,
		setupAttempt{flags: ioUringSetupCQSize},
		setupAttempt{flags: 0},
	)
	return attempts
}

func mappedSize(offset, count uint32, width uint64) (int, bool) {
	size := uint64(offset) + uint64(count)*width
	if size == 0 || size > uint64(maxInt()) {
		return 0, false
	}
	return int(size), true
}

func maxInt() int { return int(^uint(0) >> 1) }

func validU32Offset(mapping []byte, offset uint32) bool {
	return offset&3 == 0 && uint64(offset)+4 <= uint64(len(mapping))
}

func validSlice(mapping []byte, offset, count uint32, width uint64) bool {
	return uint64(offset)+uint64(count)*width <= uint64(len(mapping))
}

func (r *Ring) requireOperations() error {
	supported, err := r.probeOperations()
	if err != nil {
		if errors.Is(err, ErrOverflow) {
			return err
		}
		return fmt.Errorf("%w: opcode probe: %v", ErrUnsupported, err)
	}
	if !supported[ioUringOpWriteFixed] ||
		!supported[ioUringOpWrite] ||
		!supported[ioUringOpFsync] {
		return ErrUnsupported
	}
	return nil
}

// Features returns the setup features accepted by the running kernel.
func (r *Ring) Features() Features { return r.features }

// FD returns the underlying io_uring file descriptor, or -1 if r is nil or
// closed. Callers pass it as targetRingFD to PrepareMsgRing from another ring.
func (r *Ring) FD() int {
	if r == nil || r.closed || r.fd < 0 {
		return -1
	}
	return r.fd
}

// PendingCompletions returns the number of completion entries currently
// visible in userspace without issuing a syscall, or 0 if r is nil or closed.
func (r *Ring) PendingCompletions() uint32 {
	if r == nil || r.closed || r.cqTail == nil || r.cqHead == nil {
		return 0
	}
	return r.available()
}

func (r *Ring) submissionCapacity() int {
	if r == nil || r.closed || r.sqEntries == nil {
		return 0
	}
	return int(*r.sqEntries)
}

func (r *Ring) vectorWriteCapacity() int {
	if !r.writeVectorSupported {
		return 0
	}
	return len(r.writeVectors)
}

// PrepareWriteFixed appends one positional write using a registered file and
// buffer. linked makes failure cancel the immediately following request.
func (r *Ring) PrepareWriteFixed(file, buffer, length int, offset int64, userData uint64, linked bool) error {
	return r.prepareFixed(ioUringOpWriteFixed, file, buffer, length, offset, userData, linked, 0)
}

// prepareWriteFixedDataSync appends a fixed positional write with per-write
// data-integrity completion. RWF_DSYNC has the same completion contract as an
// O_DSYNC write, so a successful CQE makes a following whole-file fdatasync
// redundant for this write.
func (r *Ring) prepareWriteFixedDataSync(
	file, buffer, length int,
	offset int64,
	userData uint64,
	linked bool,
	powerSafe bool,
) error {
	op := uint32(rwfDataSync)
	if powerSafe {
		op = rwfSync
	}
	return r.prepareFixed(
		ioUringOpWriteFixed, file, buffer, length, offset, userData, linked,
		op,
	)
}

// PrepareSync appends a full file fsync barrier (including inode metadata)
// for a registered file. linked makes failure cancel the immediately following
// request.
func (r *Ring) PrepareSync(file int, userData uint64, linked bool) error {
	return r.prepareFsync(file, userData, linked, 0)
}

// PrepareDataSync appends a data-integrity barrier for a registered file.
// linked makes failure cancel the immediately following request.
func (r *Ring) PrepareDataSync(file int, userData uint64, linked bool) error {
	return r.prepareFsync(file, userData, linked, ioUringFsyncDataSync)
}

func (r *Ring) prepareFsync(file int, userData uint64, linked bool, opFlags uint32) error {
	if r.closed {
		return ErrClosed
	}
	if file < 0 || file >= r.files {
		return syscall.EINVAL
	}
	flags := uint8(ioSQEFixedFile)
	if linked {
		flags |= ioSQEIOLink
	}
	return r.prepare(ioUringSQE{
		Opcode:    ioUringOpFsync,
		Flags:     flags,
		FD:        int32(file),
		Operation: opFlags,
	}, userData, -1, 0)
}

// PreparePollAdd appends an IORING_OP_POLL_ADD request for a raw file
// descriptor. When multishot is true, IORING_POLL_ADD_MULTI is set and the
// request slot stays allocated across completions carrying CQEFlagMore until a
// final completion arrives without CQEFlagMore. Callers must cancel active
// multishot polls with PreparePollRemove and drain completions before Close.
func (r *Ring) PreparePollAdd(fd int, pollMask uint32, multishot bool, userData uint64) error {
	if r.closed {
		return ErrClosed
	}
	if r.probed && !r.features.PollAdd {
		return ErrUnsupported
	}
	if fd < 0 || uint64(fd) > math.MaxInt32 {
		return syscall.EBADF
	}
	lenField := uint32(0)
	if multishot {
		lenField = ioUringPollAddMulti
	}
	requestIndex, err := r.prepareSlot(ioUringSQE{
		Opcode:    ioUringOpPollAdd,
		FD:        int32(fd),
		Length:    lenField,
		Operation: pollMask,
	}, userData, -1, 0)
	if err != nil {
		return err
	}
	r.requests[requestIndex].isPoll = true
	if multishot {
		r.requests[requestIndex].multishot = true
		r.activeMultishot++
	}
	return nil
}

// PreparePollRemove appends an IORING_OP_POLL_REMOVE cancelling the active
// poll request originally submitted with targetUserData. It resolves
// targetUserData to the ring's internal request token by scanning active poll
// slots, returning syscall.ENOENT when no matching outstanding poll exists.
func (r *Ring) PreparePollRemove(targetUserData uint64, userData uint64) error {
	if r.closed {
		return ErrClosed
	}
	if r.probed && !r.features.PollAdd {
		return ErrUnsupported
	}
	var targetToken uint64
	found := false
	for i := range r.requests {
		req := &r.requests[i]
		if req.outstanding && req.isPoll && req.userData == targetUserData {
			targetToken = req.token
			found = true
			break
		}
	}
	if !found {
		return syscall.ENOENT
	}
	return r.prepare(ioUringSQE{
		Opcode:  ioUringOpPollRemove,
		Address: targetToken,
	}, userData, -1, 0)
}

// PrepareMsgRing appends an IORING_OP_MSG_RING data-mode request targeting
// targetRingFD. On delivery, the target ring receives a CQE with UserData set
// to msg and Result set to int32(lenField). Target rings that also submit
// local requests should be opened via OpenReactorRing and use msg values that
// do not collide with ring-assigned request tokens.
func (r *Ring) PrepareMsgRing(targetRingFD int, msg uint64, lenField uint32, userData uint64) error {
	if r.closed {
		return ErrClosed
	}
	if r.probed && !r.features.MsgRing {
		return ErrUnsupported
	}
	if targetRingFD < 0 || uint64(targetRingFD) > math.MaxInt32 {
		return syscall.EBADF
	}
	return r.prepare(ioUringSQE{
		Opcode:    ioUringOpMsgRing,
		FD:        int32(targetRingFD),
		Offset:    msg,
		Length:    lenField,
		Operation: 0,
	}, userData, -1, 0)
}

func (r *Ring) prepare(
	sqe ioUringSQE,
	userData uint64,
	buffer int32,
	vectorCount uint32,
) error {
	_, err := r.prepareSlot(sqe, userData, buffer, vectorCount)
	return err
}

func (r *Ring) prepareSlot(
	sqe ioUringSQE,
	userData uint64,
	buffer int32,
	vectorCount uint32,
) (uint32, error) {
	head := atomic.LoadUint32(r.sqHead)
	tail := r.sqTailValue
	if tail-head >= *r.sqEntries || r.freeCount == 0 {
		return 0, ErrQueueFull
	}
	r.freeCount--
	requestIndex := r.freeRequests[r.freeCount]
	r.nextToken++
	if r.nextToken == 0 || r.nextToken > r.maxToken {
		// Token wrap is unreachable in practice, but resetting is safe because a
		// free request slot cannot still have a completion in the queue.
		r.nextToken = 1
	}
	token := r.nextToken*uint64(len(r.requests)) + uint64(requestIndex)
	if token == 0 || token == MsgRingWakeUserData {
		if token == MsgRingWakeUserData {
			r.nextToken = 1
		} else {
			r.nextToken++
		}
		token = r.nextToken*uint64(len(r.requests)) + uint64(requestIndex)
	}
	request := &r.requests[requestIndex]
	if request.outstanding {
		r.freeRequests[r.freeCount] = requestIndex
		r.freeCount++
		return 0, fmt.Errorf("%w: request-token collision", ErrOverflow)
	}
	request.token = token
	request.userData = userData
	request.buffer = buffer
	request.vectorCount = vectorCount
	request.outstanding = true
	request.isPoll = false
	request.multishot = false
	sqe.UserData = token
	index := tail & *r.sqMask
	r.sqes[index] = sqe
	r.sqTailValue = tail + 1
	r.pending++
	r.outstanding++
	return requestIndex, nil
}

// SubmitAndWait submits every prepared request and waits until at least min
// completions are available. min may be zero and cannot exceed the number of
// outstanding requests.
func (r *Ring) SubmitAndWait(min uint32) error {
	if r.closed {
		return ErrClosed
	}
	if min > r.outstanding {
		return syscall.EINVAL
	}
	if r.features.SQPoll {
		hadPending := r.pending != 0
		if hadPending {
			atomic.StoreUint32(r.sqTail, r.sqTailValue)
			r.pending = 0
		}
		if (hadPending || r.available() < min) && atomic.LoadUint32(r.sqFlags)&ioUringSQNeedWakeup != 0 {
			for {
				_, err := ioUringEnterRaw(r.fd, 0, 0, ioUringEnterSQWakeup)
				if errors.Is(err, syscall.EINTR) {
					continue
				}
				if err != nil {
					return fmt.Errorf("io_uring sqpoll wakeup: %w", err)
				}
				break
			}
		}
		for r.available() < min {
			need := min - r.available()
			flags := uint32(ioUringEnterGetEvents)
			if atomic.LoadUint32(r.sqFlags)&ioUringSQNeedWakeup != 0 {
				flags |= ioUringEnterSQWakeup
			}
			_, err := ioUringEnter(r.fd, 0, need, flags)
			if errors.Is(err, syscall.EINTR) {
				continue
			}
			if err != nil {
				return fmt.Errorf("io_uring wait: %w", err)
			}
		}
		return r.checkAccounting()
	}
	if r.pending != 0 {
		// The ring is not SQPOLL-enabled: the kernel cannot consume these SQEs
		// until io_uring_enter. Publishing the tail once for the whole batch
		// avoids one release store per prepared request while retaining the
		// required SQE/array-before-tail ordering.
		atomic.StoreUint32(r.sqTail, r.sqTailValue)
	}
	for r.pending != 0 {
		wait := uint32(0)
		flags := uint32(0)
		if available := r.available(); available < min {
			wait = min - available
			flags = ioUringEnterGetEvents
		}
		var (
			submitted uint32
			err       error
		)
		if wait == 0 && flags == 0 {
			submitted, err = ioUringEnterRaw(r.fd, r.pending, 0, 0)
		} else {
			submitted, err = ioUringEnter(r.fd, r.pending, wait, flags)
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return fmt.Errorf("io_uring submit: %w", err)
		}
		if submitted == 0 {
			return fmt.Errorf("io_uring submit: %w", syscall.EAGAIN)
		}
		if submitted > r.pending {
			return fmt.Errorf("%w: kernel submitted more SQEs than requested", ErrOverflow)
		}
		r.pending -= submitted
	}
	for r.available() < min {
		need := min - r.available()
		_, err := ioUringEnter(r.fd, 0, need, ioUringEnterGetEvents)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if err != nil {
			return fmt.Errorf("io_uring wait: %w", err)
		}
	}
	return r.checkAccounting()
}

// Available returns the number of completion entries ready for Pop.
func (r *Ring) Available() uint32 {
	if r.closed {
		return 0
	}
	return r.available()
}

func (r *Ring) available() uint32 {
	return atomic.LoadUint32(r.cqTail) - atomic.LoadUint32(r.cqHead)
}

// Pop consumes one completion. ok is false when the completion queue is empty.
func (r *Ring) Pop() (completion Completion, ok bool, err error) {
	completions, err := r.PopBatch(1)
	if err != nil {
		return Completion{}, false, err
	}
	if len(completions) == 0 {
		return Completion{}, false, nil
	}
	return completions[0], true, nil
}

// PopBatch consumes up to max ready completions and returns them from a ring
// owned scratch slice. A malformed CQE returns ErrOverflow; callers must treat
// the ring as failed, just as they must for a single Pop accounting error. The
// returned slice is overwritten by the next Pop or PopBatch call.
func (r *Ring) PopBatch(max uint32) ([]Completion, error) {
	if r.closed {
		return nil, ErrClosed
	}
	if max == 0 {
		return nil, nil
	}
	if max > uint32(len(r.popScratch)) {
		return nil, syscall.EINVAL
	}
	if err := r.checkAccounting(); err != nil {
		return nil, err
	}
	head := atomic.LoadUint32(r.cqHead)
	available := atomic.LoadUint32(r.cqTail) - head
	if available == 0 {
		return nil, nil
	}
	if available > max {
		available = max
	}
	if r.freeCount > uint32(len(r.freeRequests)) {
		return nil, fmt.Errorf("%w: free request count corrupted", ErrOverflow)
	}
	if !r.reactor && r.activeMultishot == 0 {
		if available > r.outstanding ||
			available > uint32(len(r.freeRequests))-r.freeCount {
			var nonWake uint32
			for index := uint32(0); index < available; index++ {
				if r.cqes[(head+index)&*r.cqMask].UserData != MsgRingWakeUserData {
					nonWake++
				}
			}
			if nonWake > r.outstanding ||
				nonWake > uint32(len(r.freeRequests))-r.freeCount {
				return nil, fmt.Errorf("%w: completion count exceeds request accounting", ErrOverflow)
			}
		}
	}

	for index := uint32(0); index < available; index++ {
		cqe := r.cqes[(head+index)&*r.cqMask]
		if cqe.UserData == MsgRingWakeUserData {
			// Accept unsolicited IORING_OP_MSG_RING wakeups on any ring without
			// disturbing local request accounting.
			r.popScratch[index] = Completion{
				UserData: cqe.UserData, Result: cqe.Result, Flags: cqe.Flags,
			}
			continue
		}
		requestIndex := r.requestIndex(cqe.UserData)
		request := &r.requests[requestIndex]
		if !request.outstanding || request.token != cqe.UserData {
			if !r.reactor {
				return nil, fmt.Errorf("%w: unknown completion token", ErrOverflow)
			}
			// Reactor rings accept unsolicited CQEs (for example, incoming
			// IORING_OP_MSG_RING messages) whose user_data does not name a
			// locally allocated request token.
			r.popScratch[index] = Completion{
				UserData: cqe.UserData, Result: cqe.Result, Flags: cqe.Flags,
			}
			continue
		}
		r.popScratch[index] = Completion{
			UserData: request.userData, Result: cqe.Result, Flags: cqe.Flags,
		}
		if cqe.Flags&ioCQEFlagMore != 0 {
			// Multishot request stays active until a final CQE arrives without
			// CQEFlagMore; keep its slot and outstanding count intact.
			continue
		}
		if request.buffer >= 0 {
			r.bufferBusy[request.buffer] = false
		}
		if request.vectorCount != 0 {
			if request.vectorCount > uint32(len(r.writeVectorBuffers)) {
				return nil, fmt.Errorf("%w: invalid vector request", ErrOverflow)
			}
			for vectorIndex := range request.vectorCount {
				if buffer := r.writeVectorBuffers[vectorIndex]; buffer >= 0 {
					r.bufferBusy[buffer] = false
				}
			}
			r.writeVectorBusy = false
		}
		if r.outstanding == 0 || r.freeCount >= uint32(len(r.freeRequests)) {
			return nil, fmt.Errorf("%w: completion count exceeds request accounting", ErrOverflow)
		}
		if request.multishot && r.activeMultishot > 0 {
			r.activeMultishot--
		}
		*request = requestSlot{}
		r.freeRequests[r.freeCount] = requestIndex
		r.freeCount++
		r.outstanding--
	}
	atomic.StoreUint32(r.cqHead, head+available)
	return r.popScratch[:available], nil
}

func (r *Ring) requestIndex(token uint64) uint32 {
	if r.requestPow2 {
		return uint32(token & r.requestMask)
	}
	return uint32(token % r.requestCount)
}

func (r *Ring) checkAccounting() error {
	if atomic.LoadUint32(r.sqDropped) != r.droppedBase ||
		atomic.LoadUint32(r.cqOverflow) != r.overflowBase ||
		r.available() > *r.cqEntries {
		return ErrOverflow
	}
	return nil
}

func ioUringEnter(fd int, submit, complete, flags uint32) (uint32, error) {
	n, _, errno := syscall.Syscall6(sysIOUringEnter, uintptr(fd), uintptr(submit),
		uintptr(complete), uintptr(flags), 0, 0)
	if errno != 0 {
		return 0, errno
	}
	return uint32(n), nil
}

func ioUringEnterRaw(fd int, submit, complete, flags uint32) (uint32, error) {
	n, _, errno := syscall.RawSyscall6(sysIOUringEnter, uintptr(fd), uintptr(submit),
		uintptr(complete), uintptr(flags), 0, 0)
	if errno != 0 {
		return 0, errno
	}
	return uint32(n), nil
}

func (*Ring) openWakeEventFD() (int, error) {
	return unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
}

// wakeEventFDValue is the immutable little-endian uint64(1) payload written
// to eventfds (all build-tagged Linux arches here are little-endian). Keeping
// it out of stack locals avoids heap escapes under -race.
var wakeEventFDValue = [8]byte{1}

func (*Ring) signalWakeEventFD(fd int) {
	_, _ = unix.Write(fd, wakeEventFDValue[:])
}

func (r *Ring) drainWakeEventFD(fd int) {
	for {
		n, err := unix.Read(fd, r.wakeDrainBuf[:])
		if n <= 0 || err != nil {
			return
		}
	}
}

func (*Ring) closeWakeEventFD(fd int) {
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}

// closeFDForIdleMultishot closes the io_uring fd first when the only
// outstanding requests are multishot polls (zero file DMA, writes, reads, or
// fsyncs in flight). The kernel synchronously cancels those polls and drops
// registered files/buffers so the subsequent Close call only unmaps arenas.
func (r *Ring) closeFDForIdleMultishot() error {
	if r == nil || r.closed || r.fd < 0 {
		return nil
	}
	if r.outstanding != r.activeMultishot {
		return nil
	}
	if err := syscall.Close(r.fd); err != nil {
		return err
	}
	r.fd = -1
	r.outstanding = 0
	r.pending = 0
	r.activeMultishot = 0
	r.buffers = 0
	r.files = 0
	r.readArena = nil
	return nil
}
