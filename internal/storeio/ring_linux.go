//go:build linux && (amd64 || arm64 || riscv64 || loong64)

package storeio

import (
	"errors"
	"fmt"
	"math"
	"runtime"
	"sync/atomic"
	"syscall"
	"unsafe"
)

const (
	ioUringSQRingOffsetsSize  = int(unsafe.Sizeof(ioUringSQRingOffsets{}))
	ioUringCQRingOffsetsSize  = int(unsafe.Sizeof(ioUringCQRingOffsets{}))
	ioUringParamsSize         = int(unsafe.Sizeof(ioUringParams{}))
	ioUringSQESize            = int(unsafe.Sizeof(ioUringSQE{}))
	ioUringCQESize            = int(unsafe.Sizeof(ioUringCQE{}))
	ioUringParamsSQOffset     = int(unsafe.Offsetof(ioUringParams{}.SQOffsets))
	ioUringParamsCQOffset     = int(unsafe.Offsetof(ioUringParams{}.CQOffsets))
	ioUringSQEOffsetOffset    = int(unsafe.Offsetof(ioUringSQE{}.Offset))
	ioUringSQEAddressOffset   = int(unsafe.Offsetof(ioUringSQE{}.Address))
	ioUringSQELengthOffset    = int(unsafe.Offsetof(ioUringSQE{}.Length))
	ioUringSQEOperationOffset = int(unsafe.Offsetof(ioUringSQE{}.Operation))
	ioUringSQEUserDataOffset  = int(unsafe.Offsetof(ioUringSQE{}.UserData))
	ioUringSQEBufferOffset    = int(unsafe.Offsetof(ioUringSQE{}.BufferIndex))
	ioUringSQEFileOffset      = int(unsafe.Offsetof(ioUringSQE{}.FileIndex))
	ioUringSQEAddress3Offset  = int(unsafe.Offsetof(ioUringSQE{}.Address3))
	ioUringCQEResultOffset    = int(unsafe.Offsetof(ioUringCQE{}.Result))
	ioUringTimespecSize       = int(unsafe.Sizeof(syscall.Timespec{}))
)

var (
	_ [40 - ioUringSQRingOffsetsSize]byte
	_ [ioUringSQRingOffsetsSize - 40]byte
	_ [40 - ioUringCQRingOffsetsSize]byte
	_ [ioUringCQRingOffsetsSize - 40]byte
	_ [120 - ioUringParamsSize]byte
	_ [ioUringParamsSize - 120]byte
	_ [64 - ioUringSQESize]byte
	_ [ioUringSQESize - 64]byte
	_ [16 - ioUringCQESize]byte
	_ [ioUringCQESize - 16]byte
	_ [40 - ioUringParamsSQOffset]byte
	_ [ioUringParamsSQOffset - 40]byte
	_ [80 - ioUringParamsCQOffset]byte
	_ [ioUringParamsCQOffset - 80]byte
	_ [8 - ioUringSQEOffsetOffset]byte
	_ [ioUringSQEOffsetOffset - 8]byte
	_ [16 - ioUringSQEAddressOffset]byte
	_ [ioUringSQEAddressOffset - 16]byte
	_ [24 - ioUringSQELengthOffset]byte
	_ [ioUringSQELengthOffset - 24]byte
	_ [28 - ioUringSQEOperationOffset]byte
	_ [ioUringSQEOperationOffset - 28]byte
	_ [32 - ioUringSQEUserDataOffset]byte
	_ [ioUringSQEUserDataOffset - 32]byte
	_ [40 - ioUringSQEBufferOffset]byte
	_ [ioUringSQEBufferOffset - 40]byte
	_ [44 - ioUringSQEFileOffset]byte
	_ [ioUringSQEFileOffset - 44]byte
	_ [48 - ioUringSQEAddress3Offset]byte
	_ [ioUringSQEAddress3Offset - 48]byte
	_ [8 - ioUringCQEResultOffset]byte
	_ [ioUringCQEResultOffset - 8]byte
	_ [16 - ioUringTimespecSize]byte
	_ [ioUringTimespecSize - 16]byte
)

// Ring is a bounded single-owner submission/completion ring. It contains no
// callbacks and starts no goroutines. A Store I/O worker owns one Ring and all
// its staging buffers, which keeps Go pointers out of kernel-retained state.
type Ring struct {
	fd       int
	features Features
	probed   bool
	reactor  bool
	closed   bool

	sqRing  []byte
	cqRing  []byte
	sqesMap []byte
	sqes    []ioUringSQE
	sqArray []uint32
	cqes    []ioUringCQE

	sqHead       *uint32
	sqTail       *uint32
	sqMask       *uint32
	sqEntries    *uint32
	sqFlags      *uint32
	sqDropped    *uint32
	cqHead       *uint32
	cqTail       *uint32
	cqMask       *uint32
	cqEntries    *uint32
	cqOverflow   *uint32
	droppedBase  uint32
	overflowBase uint32

	requests        []requestSlot
	freeRequests    []uint32
	freeCount       uint32
	nextToken       uint64
	requestCount    uint64
	requestMask     uint64
	requestPow2     bool
	maxToken        uint64
	pending         uint32
	outstanding     uint32
	activeMultishot uint32
	sqTailValue     uint32
	popScratch      []Completion
	timeoutMap      []byte
	timeouts        []syscall.Timespec

	files                int
	bufferMap            []byte
	bufferSize           int
	buffers              int
	bufferBusy           []bool
	writeVectorMap       []byte
	writeVectors         []ioVector
	writeVectorBuffers   []int32
	writeVectorBusy      bool
	writeVectorSupported bool
	readArena            []byte
	wakeDrainBuf         [8]byte
}

// Open constructs and maps a ring, then probes the exact operations needed by
// the Store page engine. ErrUnavailable and ErrUnsupported are signals to use
// portable positional I/O, not fatal process errors.
func Open(config Config) (*Ring, error) {
	r, err := openRing(config)
	if err != nil {
		return nil, err
	}
	if err := r.requireOperations(); err != nil {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

// OpenReactorRing constructs a ring for poll, timeout, and cross-ring msg_ring
// multiplexing without requiring fixed-buffer file write operations. Opcode
// probing is non-fatal so kernels or seccomp profiles that block probing while
// permitting poll/msg_ring remain usable. Unsolicited CQEs (such as incoming
// IORING_OP_MSG_RING messages) are surfaced directly by Pop and PopBatch.
func OpenReactorRing(cfg Config) (*Ring, error) {
	r, err := openRing(cfg)
	if err != nil {
		return nil, err
	}
	r.reactor = true
	if _, err := r.probeOperations(); errors.Is(err, ErrOverflow) {
		_ = r.Close()
		return nil, err
	}
	return r, nil
}

func openRing(config Config) (*Ring, error) {
	entries, err := normalizeEntries(config.Entries)
	if err != nil {
		return nil, err
	}
	params, fd, features, err := setupRing(entries, config)
	if err != nil {
		// Kernel ring allocation can fail under locked-memory or host resource
		// limits before any I/O is submitted. Treat it as unavailable so callers
		// can select the existing portable device path.
		if errors.Is(err, syscall.ENOSYS) || errors.Is(err, syscall.EPERM) ||
			errors.Is(err, syscall.EACCES) || errors.Is(err, syscall.ENOMEM) {
			return nil, fmt.Errorf("%w: %v", ErrUnavailable, err)
		}
		return nil, err
	}
	r := &Ring{fd: fd, features: features}
	if err := r.mapQueues(&params); err != nil {
		_ = syscall.Close(fd)
		return nil, err
	}
	r.requests = make([]requestSlot, params.SQEntries)
	r.freeRequests = make([]uint32, params.SQEntries)
	r.requestCount = uint64(len(r.requests))
	r.requestPow2 = r.requestCount&(r.requestCount-1) == 0
	if r.requestPow2 {
		r.requestMask = r.requestCount - 1
	}
	r.maxToken = (uint64(math.MaxUint64) - (r.requestCount - 1)) / r.requestCount
	r.sqTailValue = atomic.LoadUint32(r.sqTail)
	r.popScratch = make([]Completion, params.SQEntries)
	for i := range r.freeRequests {
		r.freeRequests[i] = uint32(len(r.freeRequests) - 1 - i)
	}
	r.freeCount = params.SQEntries
	return r, nil
}

func setupRing(entries uint32, cfg Config) (ioUringParams, int, Features, error) {
	var last error
	skipSQPoll := false
	for _, attempt := range setupAttempts(cfg) {
		if skipSQPoll && attempt.flags&ioUringSetupSQPoll != 0 {
			continue
		}
		params := ioUringParams{Flags: attempt.flags}
		if attempt.flags&ioUringSetupCQSize != 0 {
			params.CQEntries = entries * 2
		}
		if attempt.flags&ioUringSetupSQPoll != 0 {
			params.SQThreadIdle = attempt.idle
			if attempt.flags&ioUringSetupSQAff != 0 {
				params.SQThreadCPU = attempt.cpu
			}
		}
		fd, err := ioUringSetup(entries, &params)
		if err == nil {
			return params, fd, Features{
				SingleIssuer: attempt.flags&ioUringSetupSingleIssuer != 0,
				SingleMmap:   params.Features&ioUringFeatSingleMmap != 0,
				NoDrop:       params.Features&ioUringFeatNoDrop != 0,
				SQPoll:       attempt.flags&ioUringSetupSQPoll != 0,
				DeferTaskRun: attempt.flags&ioUringSetupDeferTaskRun != 0,
			}, nil
		}
		last = err
		if attempt.flags&ioUringSetupSQPoll != 0 {
			if errors.Is(err, syscall.EPERM) {
				skipSQPoll = true
				continue
			}
			if errors.Is(err, syscall.EINVAL) {
				continue
			}
			break
		}
		if !errors.Is(err, syscall.EINVAL) {
			break
		}
	}
	return ioUringParams{}, -1, Features{}, fmt.Errorf("io_uring_setup: %w", last)
}

func (r *Ring) mapQueues(params *ioUringParams) error {
	sqBytes, ok := mappedSize(params.SQOffsets.Array, params.SQEntries, 4)
	if !ok {
		return fmt.Errorf("%w: invalid SQ mapping", ErrOverflow)
	}
	cqBytes, ok := mappedSize(params.CQOffsets.CQEs, params.CQEntries, uint64(unsafe.Sizeof(ioUringCQE{})))
	if !ok {
		return fmt.Errorf("%w: invalid CQ mapping", ErrOverflow)
	}
	var err error
	if r.features.SingleMmap {
		ringBytes := max(sqBytes, cqBytes)
		r.sqRing, err = syscall.Mmap(r.fd, ioUringOffSQRing, ringBytes,
			syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		r.cqRing = r.sqRing
	} else {
		r.sqRing, err = syscall.Mmap(r.fd, ioUringOffSQRing, sqBytes,
			syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		if err == nil {
			r.cqRing, err = syscall.Mmap(r.fd, ioUringOffCQRing, cqBytes,
				syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
		}
	}
	if err != nil {
		_ = r.unmapQueues()
		return fmt.Errorf("io_uring mmap queues: %w", err)
	}
	sqeBytes64 := uint64(params.SQEntries) * uint64(unsafe.Sizeof(ioUringSQE{}))
	if sqeBytes64 > uint64(maxInt()) {
		_ = r.unmapQueues()
		return fmt.Errorf("%w: invalid SQE mapping", ErrOverflow)
	}
	r.sqesMap, err = syscall.Mmap(r.fd, ioUringOffSQEs, int(sqeBytes64),
		syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		_ = r.unmapQueues()
		return fmt.Errorf("io_uring mmap SQEs: %w", err)
	}

	if !validU32Offset(r.sqRing, params.SQOffsets.Head) ||
		!validU32Offset(r.sqRing, params.SQOffsets.Tail) ||
		!validU32Offset(r.sqRing, params.SQOffsets.RingMask) ||
		!validU32Offset(r.sqRing, params.SQOffsets.RingEntries) ||
		!validU32Offset(r.sqRing, params.SQOffsets.Flags) ||
		!validU32Offset(r.sqRing, params.SQOffsets.Dropped) ||
		!validSlice(r.sqRing, params.SQOffsets.Array, params.SQEntries, 4) ||
		!validU32Offset(r.cqRing, params.CQOffsets.Head) ||
		!validU32Offset(r.cqRing, params.CQOffsets.Tail) ||
		!validU32Offset(r.cqRing, params.CQOffsets.RingMask) ||
		!validU32Offset(r.cqRing, params.CQOffsets.RingEntries) ||
		!validU32Offset(r.cqRing, params.CQOffsets.Overflow) ||
		params.CQOffsets.CQEs&7 != 0 ||
		!validSlice(r.cqRing, params.CQOffsets.CQEs, params.CQEntries, 16) {
		_ = r.unmapQueues()
		return fmt.Errorf("%w: kernel returned invalid ring offsets", ErrOverflow)
	}

	r.sqHead = u32At(r.sqRing, params.SQOffsets.Head)
	r.sqTail = u32At(r.sqRing, params.SQOffsets.Tail)
	r.sqMask = u32At(r.sqRing, params.SQOffsets.RingMask)
	r.sqEntries = u32At(r.sqRing, params.SQOffsets.RingEntries)
	r.sqFlags = u32At(r.sqRing, params.SQOffsets.Flags)
	r.sqDropped = u32At(r.sqRing, params.SQOffsets.Dropped)
	r.cqHead = u32At(r.cqRing, params.CQOffsets.Head)
	r.cqTail = u32At(r.cqRing, params.CQOffsets.Tail)
	r.cqMask = u32At(r.cqRing, params.CQOffsets.RingMask)
	r.cqEntries = u32At(r.cqRing, params.CQOffsets.RingEntries)
	r.cqOverflow = u32At(r.cqRing, params.CQOffsets.Overflow)
	if *r.sqEntries != params.SQEntries || *r.cqEntries != params.CQEntries ||
		*r.sqMask+1 != *r.sqEntries || *r.cqMask+1 != *r.cqEntries {
		_ = r.unmapQueues()
		return fmt.Errorf("%w: inconsistent ring dimensions", ErrOverflow)
	}
	r.sqArray = unsafe.Slice((*uint32)(unsafe.Pointer(&r.sqRing[params.SQOffsets.Array])), params.SQEntries)
	r.sqes = unsafe.Slice((*ioUringSQE)(unsafe.Pointer(&r.sqesMap[0])), params.SQEntries)
	r.cqes = unsafe.Slice((*ioUringCQE)(unsafe.Pointer(&r.cqRing[params.CQOffsets.CQEs])), params.CQEntries)
	for index := range r.sqArray {
		r.sqArray[index] = uint32(index)
	}
	r.droppedBase = atomic.LoadUint32(r.sqDropped)
	r.overflowBase = atomic.LoadUint32(r.cqOverflow)
	return nil
}

func u32At(mapping []byte, offset uint32) *uint32 {
	return (*uint32)(unsafe.Pointer(&mapping[offset]))
}

func (r *Ring) probeOperations() ([ioUringProbeOperations]bool, error) {
	var supported [ioUringProbeOperations]bool
	probe := make([]byte, ioUringProbeHeaderSize+ioUringProbeOperations*ioUringProbeOperationSize)
	if err := ioUringRegister(r.fd, ioUringRegisterProbe, unsafe.Pointer(&probe[0]), ioUringProbeOperations); err != nil {
		return supported, err
	}
	operations := int(probe[1])
	if operations > ioUringProbeOperations {
		return supported, fmt.Errorf("%w: invalid opcode probe", ErrOverflow)
	}
	for i := 0; i < operations; i++ {
		off := ioUringProbeHeaderSize + i*ioUringProbeOperationSize
		op := probe[off]
		flags := uint16(probe[off+2]) | uint16(probe[off+3])<<8
		if flags&ioUringOpSupported != 0 {
			supported[op] = true
		}
	}
	runtime.KeepAlive(probe)
	r.probed = true
	r.features.AsyncRead = supported[ioUringOpRead]
	r.features.MsgRing = supported[ioUringOpMsgRing]
	r.features.PollAdd = supported[ioUringOpPollAdd]
	r.features.Timeout = supported[ioUringOpTimeout]
	r.writeVectorSupported = supported[ioUringOpWriteV]
	return supported, nil
}

// RegisterFiles pins file descriptions into the ring. Closing an original fd
// after successful registration is legal; the ring owns its kernel reference.
func (r *Ring) RegisterFiles(fds []int) error {
	if r.closed {
		return ErrClosed
	}
	if r.files != 0 || len(fds) == 0 || len(fds) > math.MaxInt32 {
		return syscall.EINVAL
	}
	registered := make([]int32, len(fds))
	for i, fd := range fds {
		if fd < 0 || uint64(fd) > math.MaxInt32 {
			return syscall.EBADF
		}
		registered[i] = int32(fd)
	}
	if err := ioUringRegister(r.fd, ioUringRegisterFiles, unsafe.Pointer(&registered[0]), uint32(len(registered))); err != nil {
		return fmt.Errorf("io_uring register files: %w", err)
	}
	runtime.KeepAlive(registered)
	r.files = len(registered)
	return nil
}

// RegisterBuffers allocates page-aligned anonymous memory outside the Go heap
// and registers each equal-sized region as a fixed buffer. size must be a
// multiple of the host page size so every buffer is independently aligned.
func (r *Ring) RegisterBuffers(count, size int) error {
	if r.closed {
		return ErrClosed
	}
	if r.buffers != 0 || len(r.readArena) != 0 || count <= 0 || count > math.MaxUint16+1 || size <= 0 ||
		uint64(size) > math.MaxUint32 || size%syscall.Getpagesize() != 0 {
		return syscall.EINVAL
	}
	if count > maxInt()/size {
		return syscall.EOVERFLOW
	}
	mapping, err := allocateArena(count * size)
	if err != nil {
		return fmt.Errorf("io_uring allocate fixed buffers: %w", err)
	}
	vectors := make([]ioVector, count)
	for i := range vectors {
		vectors[i] = ioVector{Base: uintptr(unsafe.Pointer(&mapping[i*size])), Len: uintptr(size)}
	}
	if err := ioUringRegister(r.fd, ioUringRegisterBuffers, unsafe.Pointer(&vectors[0]), uint32(len(vectors))); err != nil {
		_ = releaseArena(mapping)
		return fmt.Errorf("io_uring register buffers: %w", err)
	}
	runtime.KeepAlive(vectors)
	r.bufferMap = mapping
	r.bufferSize = size
	r.buffers = count
	r.bufferBusy = make([]bool, count)
	if r.writeVectorSupported {
		sqEntries := 0
		if r.sqEntries != nil {
			sqEntries = int(*r.sqEntries)
		}
		vectorCount := min(max(count, sqEntries), ioVectorMax)
		vectorBytes := vectorCount * int(unsafe.Sizeof(ioVector{}))
		vectorMap, vectorErr := allocateArena(vectorBytes)
		if vectorErr == nil {
			r.writeVectorMap = vectorMap
			r.writeVectors = unsafe.Slice(
				(*ioVector)(unsafe.Pointer(&vectorMap[0])), vectorCount,
			)
			r.writeVectorBuffers = make([]int32, vectorCount)
		}
	}
	return nil
}

// Buffer returns one registered staging region. The owner may use it until a
// successful PrepareWriteFixed; it must not retain or touch the slice again
// until the corresponding completion is consumed by Pop.
func (r *Ring) Buffer(index int) ([]byte, error) {
	if r.closed {
		return nil, ErrClosed
	}
	if index < 0 || index >= r.buffers {
		return nil, syscall.EINVAL
	}
	if r.bufferBusy[index] {
		return nil, ErrBufferBusy
	}
	start := index * r.bufferSize
	return r.bufferMap[start : start+r.bufferSize], nil
}

// useReadArena binds the PageCache's stable mmap memory for asynchronous reads.
// Reads use stable-address READ, not whole-arena READ_FIXED registration:
// registering a cold cache faults and pins its entire capacity even when only
// one page is needed. The ring borrows the arena
// until Close; it never unmaps it. Keeping this package-private prevents
// arbitrary Go-heap slices from reaching an asynchronous kernel request.
func (r *Ring) useReadArena(arena []byte) error {
	if r.closed {
		return ErrClosed
	}
	if len(r.readArena) != 0 || len(arena) == 0 ||
		uintptr(unsafe.Pointer(&arena[0]))%uintptr(syscall.Getpagesize()) != 0 {
		return syscall.EINVAL
	}
	r.readArena = arena
	runtime.KeepAlive(arena)
	return nil
}

// prepareWriteVectorDataSync appends one durable vectored write for a
// contiguous file range. The iovec array and every payload live in mmap-backed
// memory that remains stable until Pop consumes the completion.
func (r *Ring) prepareWriteVectorDataSync(
	file int,
	writes []Write,
	bufferSize int,
	frameArena []byte,
	frameSize int,
	userData uint64,
	linked bool,
	powerSafe bool,
) (uint32, error) {
	if r.closed {
		return 0, ErrClosed
	}
	if !r.writeVectorSupported || len(r.writeVectors) == 0 {
		return 0, ErrUnsupported
	}
	if file < 0 || file >= r.files || bufferSize != r.bufferSize ||
		len(writes) == 0 ||
		len(writes) > len(r.writeVectors) || r.writeVectorBusy {
		return 0, syscall.EINVAL
	}
	offset := writes[0].Offset
	nextOffset := offset
	var total uint64
	for index, write := range writes {
		if write.Offset != nextOffset {
			return 0, syscall.EINVAL
		}
		if _, err := validateWrite(r.buffers, bufferSize, write); err != nil {
			return 0, err
		}
		data, err := writeBytes(
			r.bufferMap, bufferSize, frameArena, frameSize, write,
		)
		if err != nil {
			return 0, err
		}
		if len(data) == 0 || total+uint64(len(data)) > math.MaxInt32 {
			return 0, syscall.EINVAL
		}
		buffer := int32(-1)
		if !write.frameNative() {
			buffer = int32(write.Buffer)
			if r.bufferBusy[buffer] {
				return 0, ErrBufferBusy
			}
		}
		r.writeVectors[index] = ioVector{
			Base: uintptr(unsafe.Pointer(&data[0])), Len: uintptr(len(data)),
		}
		r.writeVectorBuffers[index] = buffer
		total += uint64(len(data))
		nextOffset += int64(len(data))
		runtime.KeepAlive(data)
	}
	flags := uint8(ioSQEFixedFile)
	if linked {
		flags |= ioSQEIOLink
	}
	op := uint32(rwfDataSync)
	if powerSafe {
		op = rwfSync
	}
	err := r.prepare(ioUringSQE{
		Opcode:    ioUringOpWriteV,
		Flags:     flags,
		FD:        int32(file),
		Offset:    uint64(offset),
		Address:   uint64(uintptr(unsafe.Pointer(&r.writeVectors[0]))),
		Length:    uint32(len(writes)),
		Operation: op,
	}, userData, -1, uint32(len(writes)))
	if err != nil {
		return 0, err
	}
	for index := range writes {
		if buffer := r.writeVectorBuffers[index]; buffer >= 0 {
			r.bufferBusy[buffer] = true
		}
	}
	r.writeVectorBusy = true
	runtime.KeepAlive(r.writeVectorMap)
	runtime.KeepAlive(frameArena)
	return uint32(total), nil
}

// prepareWriteBytes appends a positional non-fixed write from stable off-heap
// page-cache memory. The committer keeps the owning frame locked until Pop
// consumes the completion.
func (r *Ring) prepareWriteBytes(
	file int,
	data []byte,
	offset int64,
	userData uint64,
	linked bool,
) error {
	if r.closed {
		return ErrClosed
	}
	if file < 0 || file >= r.files || len(data) == 0 ||
		len(data) > math.MaxInt32 || offset < 0 {
		return syscall.EINVAL
	}
	flags := uint8(ioSQEFixedFile)
	if linked {
		flags |= ioSQEIOLink
	}
	err := r.prepare(ioUringSQE{
		Opcode:  ioUringOpWrite,
		Flags:   flags,
		FD:      int32(file),
		Offset:  uint64(offset),
		Address: uint64(uintptr(unsafe.Pointer(&data[0]))),
		Length:  uint32(len(data)),
	}, userData, -1, 0)
	runtime.KeepAlive(data)
	return err
}

// prepareReadArena appends one positional read directly into the stable arena
// supplied to useReadArena. The caller owns non-overlap and must not release or
// reuse the named bytes until Pop returns this request's completion.
func (r *Ring) prepareReadArena(file, arenaOffset, length int, offset int64, userData uint64) error {
	if r.closed {
		return ErrClosed
	}
	if !r.features.AsyncRead {
		return ErrUnsupported
	}
	if file < 0 || file >= r.files || arenaOffset < 0 || length <= 0 ||
		length > math.MaxInt32 || arenaOffset > len(r.readArena)-length || offset < 0 {
		return syscall.EINVAL
	}
	sqe := ioUringSQE{
		Opcode:  ioUringOpRead,
		Flags:   ioSQEFixedFile,
		FD:      int32(file),
		Offset:  uint64(offset),
		Address: uint64(uintptr(unsafe.Pointer(&r.readArena[arenaOffset]))),
		Length:  uint32(length),
	}
	err := r.prepare(sqe, userData, -1, 0)
	runtime.KeepAlive(r.readArena)
	return err
}

func (r *Ring) prepareFixed(
	op uint8,
	file, buffer, length int,
	offset int64,
	userData uint64,
	linked bool,
	rwFlags uint32,
) error {
	if r.closed {
		return ErrClosed
	}
	if file < 0 || file >= r.files || buffer < 0 || buffer >= r.buffers ||
		length < 0 || length > r.bufferSize || offset < 0 {
		return syscall.EINVAL
	}
	if r.bufferBusy[buffer] {
		return ErrBufferBusy
	}
	flags := uint8(ioSQEFixedFile)
	if linked {
		flags |= ioSQEIOLink
	}
	sqe := ioUringSQE{
		Opcode:      op,
		Flags:       flags,
		FD:          int32(file),
		Offset:      uint64(offset),
		Address:     uint64(uintptr(unsafe.Pointer(&r.bufferMap[buffer*r.bufferSize]))),
		Length:      uint32(length),
		Operation:   rwFlags,
		BufferIndex: uint16(buffer),
	}
	if err := r.prepare(sqe, userData, int32(buffer), 0); err != nil {
		return err
	}
	r.bufferBusy[buffer] = true
	return nil
}

func (r *Ring) ensureTimeouts() error {
	if len(r.timeouts) != 0 {
		return nil
	}
	count := len(r.requests)
	if count == 0 {
		return ErrClosed
	}
	timeoutBytes := count * int(unsafe.Sizeof(syscall.Timespec{}))
	mapping, err := allocateArena(timeoutBytes)
	if err != nil {
		return fmt.Errorf("io_uring allocate timeouts: %w", err)
	}
	r.timeoutMap = mapping
	r.timeouts = unsafe.Slice((*syscall.Timespec)(unsafe.Pointer(&mapping[0])), count)
	return nil
}

// PrepareTimeout appends a relative IORING_OP_TIMEOUT request expiring after
// timeoutNS nanoseconds. The timespec lives in an off-heap ring-owned slot
// indexed by the request slot so its address remains valid and pointer-free
// until Pop consumes the completion.
func (r *Ring) PrepareTimeout(timeoutNS int64, userData uint64) error {
	if r.closed {
		return ErrClosed
	}
	if r.probed && !r.features.Timeout {
		return ErrUnsupported
	}
	if timeoutNS < 0 {
		return syscall.EINVAL
	}
	head := atomic.LoadUint32(r.sqHead)
	if r.sqTailValue-head >= *r.sqEntries || r.freeCount == 0 {
		return ErrQueueFull
	}
	if err := r.ensureTimeouts(); err != nil {
		return err
	}
	requestIndex := r.freeRequests[r.freeCount-1]
	r.timeouts[requestIndex] = syscall.NsecToTimespec(timeoutNS)
	err := r.prepare(ioUringSQE{
		Opcode:    ioUringOpTimeout,
		Address:   uint64(uintptr(unsafe.Pointer(&r.timeouts[requestIndex]))),
		Length:    1,
		Operation: 0,
	}, userData, -1, 0)
	runtime.KeepAlive(r.timeoutMap)
	return err
}

// Close drains prepared and in-flight requests, unregisters kernel resources,
// closes the ring, and unmaps all shared and staging memory. It is idempotent.
func (r *Ring) Close() error {
	if r == nil || r.closed {
		return nil
	}
	var result error
	if r.reactor && r.buffers == 0 && r.files == 0 && len(r.readArena) == 0 {
		// Reactor rings hold no file DMA or registered staging buffers;
		// active multishot POLL_ADD requests can stay armed indefinitely
		// (or return -EALREADY to POLL_REMOVE under DEFER_TASKRUN), so close
		// the ring fd first to let the kernel synchronously cancel them.
		if r.fd >= 0 {
			if err := syscall.Close(r.fd); err != nil {
				return err
			}
			r.fd = -1
			r.outstanding = 0
			r.pending = 0
			r.activeMultishot = 0
		}
	} else if r.outstanding != 0 {
		if err := r.SubmitAndWait(r.outstanding); err != nil {
			result = errors.Join(result, err)
		} else {
			for r.outstanding != 0 {
				_, ok, err := r.Pop()
				if err != nil {
					result = errors.Join(result, err)
					break
				}
				if !ok {
					result = errors.Join(result, ErrOverflow)
					break
				}
			}
		}
	}
	// A failed or incomplete drain must leave every mapping and registration
	// alive. The kernel may still dereference request buffers after Submit has
	// returned an error; unmapping them here turns a recoverable Close failure
	// into a use-after-unmap. The caller can retry Close after the ring drains.
	if r.outstanding != 0 {
		if result == nil {
			result = ErrOverflow
		}
		return result
	}
	if r.buffers != 0 {
		if err := ioUringRegister(r.fd, ioUringUnregisterBuffers, nil, 0); err != nil {
			result = errors.Join(result, fmt.Errorf("io_uring unregister buffers: %w", err))
		} else {
			r.buffers = 0
		}
	}
	if r.files != 0 {
		if err := ioUringRegister(r.fd, ioUringUnregisterFiles, nil, 0); err != nil {
			result = errors.Join(result, fmt.Errorf("io_uring unregister files: %w", err))
		} else {
			r.files = 0
		}
	}
	if r.fd >= 0 {
		if err := syscall.Close(r.fd); err != nil {
			result = errors.Join(result, err)
		} else {
			r.fd = -1
		}
	}
	if len(r.bufferMap) != 0 {
		if err := releaseArena(r.bufferMap); err != nil {
			result = errors.Join(result, err)
		} else {
			r.bufferMap = nil
			r.readArena = nil
		}
	}
	if len(r.writeVectorMap) != 0 {
		if err := releaseArena(r.writeVectorMap); err != nil {
			result = errors.Join(result, err)
		} else {
			r.writeVectorMap = nil
			r.writeVectors = nil
			r.writeVectorBuffers = nil
		}
	}
	if len(r.timeoutMap) != 0 {
		if err := releaseArena(r.timeoutMap); err != nil {
			result = errors.Join(result, err)
		} else {
			r.timeoutMap = nil
			r.timeouts = nil
		}
	}
	if err := r.unmapQueues(); err != nil {
		result = errors.Join(result, err)
	}
	if r.fd >= 0 || len(r.bufferMap) != 0 || len(r.writeVectorMap) != 0 ||
		len(r.timeoutMap) != 0 || len(r.sqesMap) != 0 || len(r.sqRing) != 0 || len(r.cqRing) != 0 {
		return result
	}
	r.closed = true
	r.requests = nil
	r.freeRequests = nil
	r.popScratch = nil
	return result
}

func (r *Ring) unmapQueues() error {
	var result error
	if len(r.sqesMap) != 0 {
		if err := syscall.Munmap(r.sqesMap); err != nil {
			result = errors.Join(result, fmt.Errorf("io_uring munmap SQEs: %w", err))
		} else {
			r.sqesMap = nil
		}
	}
	if len(r.sqRing) != 0 && len(r.cqRing) != 0 && &r.sqRing[0] == &r.cqRing[0] {
		if err := syscall.Munmap(r.sqRing); err != nil {
			result = errors.Join(result, fmt.Errorf("io_uring munmap rings: %w", err))
		} else {
			r.sqRing = nil
			r.cqRing = nil
		}
		return result
	}
	if len(r.sqRing) != 0 {
		if err := syscall.Munmap(r.sqRing); err != nil {
			result = errors.Join(result, fmt.Errorf("io_uring munmap SQ ring: %w", err))
		} else {
			r.sqRing = nil
		}
	}
	if len(r.cqRing) != 0 {
		if err := syscall.Munmap(r.cqRing); err != nil {
			result = errors.Join(result, fmt.Errorf("io_uring munmap CQ ring: %w", err))
		} else {
			r.cqRing = nil
		}
	}
	return result
}

func ioUringSetup(entries uint32, params *ioUringParams) (int, error) {
	fd, _, errno := syscall.Syscall(sysIOUringSetup, uintptr(entries), uintptr(unsafe.Pointer(params)), 0)
	runtime.KeepAlive(params)
	if errno != 0 {
		return -1, errno
	}
	return int(fd), nil
}

func ioUringRegister(fd int, opcode uint32, argument unsafe.Pointer, count uint32) error {
	_, _, errno := syscall.Syscall6(sysIOUringRegister, uintptr(fd), uintptr(opcode),
		uintptr(argument), uintptr(count), 0, 0)
	runtime.KeepAlive(argument)
	if errno != 0 {
		return errno
	}
	return nil
}
