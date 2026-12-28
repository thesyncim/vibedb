// Package storeio provides the bounded page-I/O and automatic commit substrate
// used by Store persistence. It is intentionally not a general io_uring
// binding: constraining the surface keeps kernel pointer lifetimes, queue
// ownership, durability ordering, and completion accounting reviewable.
package storeio

import "errors"

var (
	// ErrUnavailable reports that io_uring is absent, disabled, blocked by the
	// process sandbox, or unavailable on this platform. Callers should select
	// the portable positional-I/O backend.
	ErrUnavailable = errors.New("vibedb: io_uring unavailable")
	// ErrUnsupported reports a ring that cannot execute the fixed-buffer file
	// operations required by the Store page engine.
	ErrUnsupported = errors.New("vibedb: io_uring lacks required operations")
	// ErrQueueFull reports that every submission slot is owned by the kernel or
	// waiting for its completion to be consumed.
	ErrQueueFull = errors.New("vibedb: io_uring submission queue full")
	// ErrBufferBusy reports an attempt to submit a registered staging buffer
	// that is already owned by an in-flight request.
	ErrBufferBusy = errors.New("vibedb: io_uring buffer is in flight")
	// ErrOverflow reports a kernel submission drop, completion overflow, or a
	// completion token that does not name an outstanding request. The caller
	// must treat the ring as failed because request accounting is no longer
	// trustworthy.
	ErrOverflow = errors.New("vibedb: io_uring queue accounting lost")
	// ErrClosed reports use after a Store I/O owner begins closing.
	ErrClosed = errors.New("vibedb: io_uring ring closed")
)

const (
	// CQEFlagMore matches Linux IORING_CQE_F_MORE. When set on a completion,
	// the owning request remains active and will emit at least one more CQE
	// (for example, multishot poll operations).
	CQEFlagMore = uint32(1 << 1)

	// Linux poll(2) event bits accepted by PreparePollAdd and reported in poll
	// completion results.
	PollIn  = uint32(0x0001)
	PollOut = uint32(0x0004)
	PollErr = uint32(0x0008)
	PollHup = uint32(0x0010)
)

// Config fixes the bounded memory owned by a Ring.
type Config struct {
	// Entries is the maximum number of outstanding requests. Zero selects 256.
	// Open rounds it up to a power of two and caps it at 32,768.
	Entries uint32
	// SingleIssuer enables Linux single-issuer and cooperative-task-run hints
	// when the kernel accepts them. The caller must lock its goroutine to one OS
	// thread before Open and keep it locked until Close. Task execution remains
	// prompt because this synchronous owner cannot overlap deferred completions.
	SingleIssuer bool
	// SQPoll requests kernel submission-queue polling (IORING_SETUP_SQPOLL).
	// It defaults to false so synchronous durability rings remain unchanged.
	// Setup falls back cleanly to a non-SQPOLL ring on EPERM or EINVAL.
	SQPoll bool
	// SQThreadIdleMS configures sq_thread_idle (milliseconds) when SQPoll is
	// enabled.
	SQThreadIdleMS uint32
	// SQThreadCPU pins the SQPOLL kernel thread (IORING_SETUP_SQ_AFF) when
	// SQPoll is enabled and SQThreadCPU >= 0. Pass a negative value to leave
	// affinity unset, as Go's zero value 0 targets CPU 0.
	SQThreadCPU int
	// DeferTaskRun requests IORING_SETUP_DEFER_TASKRUN when SingleIssuer is
	// also true. It defaults to false and falls back cleanly on EINVAL.
	DeferTaskRun bool
}

// Features records the setup features actually accepted by the kernel.
type Features struct {
	SingleIssuer bool
	SingleMmap   bool
	NoDrop       bool
	// AsyncRead reports support for IORING_OP_READ into caller-owned stable
	// memory. PageCache uses it to read directly into its mmap arena without
	// registered-buffer pinning or a staging copy.
	AsyncRead    bool
	SQPoll       bool
	DeferTaskRun bool
	MsgRing      bool
	PollAdd      bool
	Timeout      bool
}

// Completion is one consumed completion queue entry. UserData is the opaque
// value supplied at preparation time. Result is a byte count or a negated
// Linux errno.
type Completion struct {
	UserData uint64
	Result   int32
	Flags    uint32
}
