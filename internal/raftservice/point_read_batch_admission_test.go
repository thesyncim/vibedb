package raftservice

import (
	"context"
	"encoding/binary"
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
)

// PointReadBatchAdmittedInto behaves like the replicated machine: the result
// starts at the fixed header, every point is announced and its value offered
// before it is copied, and a refusal returns no partial batch.
func (source *admissionTestSource) PointReadBatchAdmittedInto(
	packed []byte, _ uint64, maxResultBytes int, dst []byte,
	admission replicatedstate.PointReadBatchAdmission,
) (replicatedstate.PointReadBatchResult, error) {
	if source.err != nil {
		return replicatedstate.PointReadBatchResult{}, source.err
	}
	request, err := replicatedstate.OpenPointReadBatch(packed)
	if err != nil {
		return replicatedstate.PointReadBatchResult{}, err
	}
	count := request.Count()
	header, _ := pointReadBatchHeaderBytes(count)
	dst = append(dst[:0], make([]byte, header)...)
	binary.LittleEndian.PutUint32(dst, uint32(count))
	bitmap := 4
	lengths := bitmap + (count+7)/8
	for ordinal := 0; ordinal < count; ordinal++ {
		admission.BatchBuffer(len(dst), cap(dst))
		if !admission.AdmitRead(len(source.result.Value)) {
			return replicatedstate.PointReadBatchResult{}, replicatedstate.ErrPointReadNotAdmitted
		}
		source.copies.Add(1)
		dst = append(dst, source.result.Value...)
		dst[bitmap+ordinal/8] |= 1 << uint(ordinal&7)
		binary.LittleEndian.PutUint32(dst[lengths+ordinal*4:], uint32(len(source.result.Value)))
	}
	if len(dst) > maxResultBytes {
		return replicatedstate.PointReadBatchResult{}, replicatedstate.ErrReadBufferBound
	}
	return replicatedstate.PointReadBatchResult{Fence: source.result.Fence, Data: dst}, nil
}

func admissionTestBatch(t testing.TB, points int) []byte {
	t.Helper()
	reads := make([]replicatedstate.PointRead, points)
	for index := range reads {
		reads[index] = replicatedstate.PointRead{Relation: 1, Key: []byte{byte('a' + index%26)}}
	}
	packed, err := replicatedstate.AppendPointReadBatch(nil, reads)
	if err != nil {
		t.Fatal(err)
	}
	return packed
}

func (fixture *admissionTestFixture) batchRequest(t testing.TB, points int) PointReadBatchRequest {
	return PointReadBatchRequest{Fence: fixture.request.Fence, Packed: admissionTestBatch(t, points),
		MinimumApplied: 9, MaxResultBytes: replicatedstate.MaxPointReadBatchBytes}
}

// TestReadPointBatchAdmitsTheProductionItemBudgetOfSmallBatches: under the
// production lane budget the request-ceiling charge (twice 16 MiB) admitted
// one batch at a time; small batches are now charged by what they hold.
func TestReadPointBatchAdmitsTheProductionItemBudgetOfSmallBatches(t *testing.T) {
	worst, _ := pointReadResponseCharge(replicatedstate.MaxPointReadBatchBytes)
	if old := productionPendingReadBytes / worst; old > 1 {
		t.Fatalf("request-ceiling charge admitted %d batches; the premise changed", old)
	}
	fixture := newAdmissionTestFixture(t, 200, productionPendingReadItems, productionPendingReadBytes)
	fixture.serve(fixture.authorized)
	defer fixture.close()
	leases := make([]PointReadLease, productionPendingReadItems)
	errs := make([]error, productionPendingReadItems)
	var wait sync.WaitGroup
	for index := range leases {
		wait.Add(1)
		go func() {
			defer wait.Done()
			var result PointReadBatchResult
			result, leases[index], errs[index] = fixture.owner.ReadPointBatch(context.Background(), fixture.batchRequest(t, 8))
			if errs[index] == nil {
				if _, err := replicatedstate.OpenPointReadBatchValue(result.Data); err != nil {
					errs[index] = err
				}
			}
		}()
	}
	wait.Wait()
	for index, err := range errs {
		if err != nil || leases[index] == nil {
			t.Fatalf("batch %d refused while all are held: %v", index, err)
		}
	}
	for _, lease := range leases {
		lease.Release()
	}
	fixture.assertDrained(t)
}

func TestReadPointBatchFullBudgetRefusesWithNothingCopiedAndReleasesExactly(t *testing.T) {
	const valueBytes = 64 << 10
	fixture := newAdmissionTestFixture(t, valueBytes, 2, 0)
	request := fixture.batchRequest(t, 4)
	header, _ := pointReadBatchHeaderBytes(4)
	base := pointReadAdmissionBytes + 2*int64(header) + pointReadAllocatorSlopBytes
	// Phase one and the first value fit; the second value's growth does not.
	fixture.owner.limits.MaxPendingReadBytes = base + 4*valueBytes
	fixture.serve(fixture.authorized)
	defer fixture.close()
	result, lease, err := fixture.owner.ReadPointBatch(context.Background(), request)
	if !errors.Is(err, ErrPendingReadsFull) || lease != nil || result.Data != nil {
		t.Fatalf("result=%d lease=%T err=%v", len(result.Data), lease, err)
	}
	if copies := fixture.source.copies.Load(); copies != 1 {
		t.Fatalf("copies=%d, want only the admitted first value", copies)
	}
	fixture.assertDrained(t)
	fixture.owner.limits.MaxPendingReadBytes = productionPendingReadBytes
	result, lease, err = fixture.owner.ReadPointBatch(context.Background(), request)
	if err != nil || lease == nil || len(result.Data) != header+4*valueBytes {
		t.Fatalf("admitted result=%d lease=%T err=%v", len(result.Data), lease, err)
	}
	if held := fixture.owner.pendingReadBytes.Load(); held > base+int64(3*len(result.Data))+pointReadAllocatorSlopBytes {
		t.Fatalf("batch holds %d bytes for a %d-byte result", held, len(result.Data))
	}
	lease.Release()
	fixture.assertDrained(t)
}
