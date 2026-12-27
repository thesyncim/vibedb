package raftservice

import (
	"errors"
	"math"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	// Native read responses retain a five-byte frame header and a 309-byte
	// fixed body in addition to the detached store value. Charge each of the
	// two variable-sized allocations for worst-case 8 KiB allocator rounding;
	// this keeps the resident-memory contract conservative across size classes.
	pointReadEncodedFrameFixedBytes int64 = 5 + 309
	pointReadAllocatorSlopBytes     int64 = 2 * ((8 << 10) - 1)
)

// pointReadAdmissionBytes is the phase-one charge of a native point read: the
// fixed response frame plus the fixed scratch the source may decode one
// inline row into before it charges the row's exact length.
const pointReadAdmissionBytes = pointReadEncodedFrameFixedBytes + replicatedstate.PointReadAdmissionScratchBytes

func readResponseCharge(maximum int, copies, fixed int64) (int64, bool) {
	if maximum <= 0 || int64(maximum) > (math.MaxInt64-fixed)/copies {
		return 0, false
	}
	return int64(maximum)*copies + fixed, true
}

func pointReadResponseCharge(maximum int) (int64, bool) {
	return readResponseCharge(maximum, 2, pointReadEncodedFrameFixedBytes+pointReadAllocatorSlopBytes)
}

const transactionRecoveryRecordRetainedBytes int64 = 256

const (
	requestLedgerReadEncodedFrameFixedBytes int64 = 5 + 309 + 12
	requestLedgerReadAllocatorSlopBytes     int64 = 3 * ((8 << 10) - 1)
)

// requestLedgerReadResponseCharge covers all three simultaneously live
// payload-sized buffers: state-machine row arena, typed native value, and the
// final encoded response frame. The lease is released only after the serving
// boundary writes the frame.
func requestLedgerReadResponseCharge(maximum int) (int64, bool) {
	return readResponseCharge(maximum, 3, requestLedgerReadEncodedFrameFixedBytes+requestLedgerReadAllocatorSlopBytes)
}

func transactionReadResponseCharge(
	request replicatedstate.TransactionRecoveryReadRequest,
) (charge int64, records int, scratch int, ok bool) {
	if err := replicatedstate.ValidateTransactionRecoveryReadRequest(request); err != nil {
		return 0, 0, 0, false
	}
	records = 1
	switch request.Kind {
	case replicatedstate.TransactionRecoveryLookupCoordinator,
		replicatedstate.TransactionRecoveryReadManifestPage:
		scratch = replicatedstate.TransactionRecoveryPayloadArenaBytes(request)
	case replicatedstate.TransactionRecoveryLookupTarget:
	case replicatedstate.TransactionRecoveryScanCoordinator:
		records = int(request.MaxRows)
	default:
		return 0, 0, 0, false
	}
	encoded, valid := pointReadResponseCharge(int(request.MaxBytes))
	if !valid || records <= 0 {
		return 0, 0, 0, false
	}
	retained := int64(records)*transactionRecoveryRecordRetainedBytes + int64(scratch)
	if retained < 0 || encoded > math.MaxInt64-retained {
		return 0, 0, 0, false
	}
	return encoded + retained, records, scratch, true
}

// pointReadValueCharge is the phase-two reservation for one located value of
// valueBytes: the detached store copy and the encoded response frame that
// holds a second copy while the first is still live, each with worst-case
// allocator rounding. An empty value allocates neither and costs nothing.
func pointReadValueCharge(valueBytes int) (int64, bool) {
	if valueBytes < 0 || valueBytes > replication.MaxMutationValueBytes {
		return 0, false
	}
	if valueBytes == 0 {
		return 0, true
	}
	return 2*int64(valueBytes) + pointReadAllocatorSlopBytes, true
}

// pointReadLease owns one read's pending-read item and every byte reserved for
// it. bytes is the reservation taken at admission; value is the exact
// value-sized reservation a ReadPoint source adds once the row is located.
// value is written only by the reading goroutine before the lease is handed
// to the caller, so Release observes it through that hand-off.
type pointReadLease struct {
	owner    *Owner
	bytes    int64
	value    int64
	released atomic.Bool
}

func (lease *pointReadLease) Release() {
	if lease != nil && lease.owner != nil && lease.released.CompareAndSwap(false, true) {
		lease.owner.releasePendingRead(lease.bytes + lease.value)
	}
}

// AdmitRead implements replicatedstate.PointReadAdmission: it reserves the
// exact value charge before the source copies the value. It never blocks.
func (lease *pointReadLease) AdmitRead(valueBytes int) bool {
	charge, ok := pointReadValueCharge(valueBytes)
	if !ok {
		return false
	}
	lease.releaseValue()
	if charge == 0 {
		return true
	}
	if !lease.owner.reservePendingReadBytes(charge) {
		return false
	}
	lease.value = charge
	return true
}

// releaseValue returns a discarded attempt's value reservation while keeping
// the item and admission bytes.
func (lease *pointReadLease) releaseValue() {
	if lease.value != 0 {
		lease.owner.pendingReadBytes.Add(-lease.value)
		lease.value = 0
	}
}

// pointReadBatchHeaderBytes is the fixed result header of a batch of count
// points: the count, the found bitmap, and one length per point.
func pointReadBatchHeaderBytes(count int) (int, bool) {
	if count <= 0 || uint64(count) > uint64(^uint32(0)) {
		return 0, false
	}
	header := uint64(4) + (uint64(count)+7)/8 + uint64(count)*4
	return int(header), header <= replicatedstate.MaxPointReadBatchBytes
}

// pointReadBatchLease owns a batch read's pending-read item and every byte
// reserved for it. The source announces the result buffer before each point
// and offers each value's exact length before copying it. A value is charged
// once for its frame copy, and the buffer is charged for any growth that
// value can force: at most twice the larger of the old capacity and the new
// length, plus allocator rounding. Charged capacity only rises, so the
// charge stays at the largest buffer the batch can have held.
type pointReadBatchLease struct {
	owner           *Owner
	header          int
	base            int64
	bytes           int64
	length          int
	capacity        int
	chargedCapacity int64
	released        atomic.Bool
}

func (lease *pointReadBatchLease) Release() {
	if lease != nil && lease.owner != nil && lease.released.CompareAndSwap(false, true) {
		lease.owner.releasePendingRead(lease.bytes)
	}
}

// reset returns every value charge of a discarded attempt, keeping phase one.
func (lease *pointReadBatchLease) reset() {
	if extra := lease.bytes - lease.base; extra != 0 {
		lease.owner.pendingReadBytes.Add(-extra)
		lease.bytes = lease.base
	}
	lease.length, lease.capacity = 0, 0
	lease.chargedCapacity = int64(lease.header)
}

// BatchBuffer implements replicatedstate.PointReadBatchAdmission.
func (lease *pointReadBatchLease) BatchBuffer(length, capacity int) {
	lease.length, lease.capacity = length, capacity
}

// AdmitRead implements replicatedstate.PointReadAdmission for one point.
func (lease *pointReadBatchLease) AdmitRead(valueBytes int) bool {
	if valueBytes < 0 || valueBytes > replication.MaxMutationValueBytes {
		return false
	}
	charge := int64(valueBytes)
	capacity := lease.chargedCapacity
	if need := int64(lease.length) + int64(valueBytes); need > int64(lease.capacity) {
		grown := 2*max(int64(lease.capacity), need) + pointReadAllocatorSlopBytes/2
		if grown > capacity {
			charge += grown - capacity
			capacity = grown
		}
	}
	if charge == 0 {
		return true
	}
	if !lease.owner.reservePendingReadBytes(charge) {
		return false
	}
	lease.bytes += charge
	lease.chargedCapacity = capacity
	return true
}

func (owner *Owner) reservePendingRead(bytes int64) error {
	checkedSlow := false
	if owner.stateAtomic.Load() != uint32(ownerRunning) {
		owner.mu.Lock()
		running := owner.state == ownerRunning
		failure := owner.failure
		owner.mu.Unlock()
		if !running {
			return errors.Join(ErrOwnerClosed, failure)
		}
		checkedSlow = true
	}
	maxItems := int64(owner.limits.MaxPendingReadItems)
	if owner.pendingReadItems.Add(1) > maxItems {
		owner.pendingReadItems.Add(-1)
		return ErrPendingReadsFull
	}
	if bytes > 0 {
		total, ok := owner.addPendingReadBytes(bytes)
		if !ok {
			owner.pendingReadItems.Add(-1)
			return ErrPendingReadsFull
		}
		if hook := pendingReadBytesReservedHook.Load(); hook != nil {
			(*hook)(owner, total)
		}
	}
	if !checkedSlow && owner.stateAtomic.Load() != uint32(ownerRunning) {
		owner.releasePendingRead(bytes)
		owner.mu.Lock()
		failure := owner.failure
		owner.mu.Unlock()
		return errors.Join(ErrOwnerClosed, failure)
	}
	return nil
}

func (owner *Owner) addPendingReadBytes(bytes int64) (int64, bool) {
	total := owner.pendingReadBytes.Add(bytes)
	if total > owner.limits.MaxPendingReadBytes {
		owner.pendingReadBytes.Add(-bytes)
		return 0, false
	}
	return total, true
}

// reservePendingReadBytes adds bytes to a read that already holds its
// pending-read item. It never blocks and never touches the item count.
func (owner *Owner) reservePendingReadBytes(bytes int64) bool {
	total, ok := owner.addPendingReadBytes(bytes)
	if !ok {
		return false
	}
	if hook := pendingReadBytesReservedHook.Load(); hook != nil {
		(*hook)(owner, total)
	}
	return true
}

// pendingReadBytesReservedHook is a package-test seam that observes the
// pending-read byte total after every successful reservation. Every increase
// of the admitted total passes through it, so its maximum is the high-water
// mark. Production leaves it nil.
var pendingReadBytesReservedHook atomic.Pointer[func(*Owner, int64)]

func (owner *Owner) releasePendingRead(bytes int64) {
	if bytes > 0 {
		owner.pendingReadBytes.Add(-bytes)
	}
	owner.pendingReadItems.Add(-1)
}
