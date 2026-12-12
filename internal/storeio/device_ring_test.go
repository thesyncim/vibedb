package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"syscall"
	"testing"
)

type fakeRingOpKind uint8

const (
	fakeRingOpWriteFixed fakeRingOpKind = iota
	fakeRingOpWriteFixedDSync
	fakeRingOpWriteVectorDSync
	fakeRingOpWriteBytes
	fakeRingOpSync
	fakeRingOpDataSync
)

type fakeRingSQE struct {
	kind       fakeRingOpKind
	buffer     int
	offset     int64
	length     int
	userData   uint64
	linked     bool
	powerSafe  bool
	data       []byte
	vecBuffers []int
}

type fakeRingBatch struct {
	ops []fakeRingSQE
}

type fakeRingQueue struct {
	sqEntries     int
	vectorCap     int
	bufferSize    int
	buffers       [][]byte
	bufferBusy    []bool
	vecBusy       bool
	closed        bool
	pending       []fakeRingSQE
	completions   []Completion
	outstanding   int
	batches       []fakeRingBatch
	backing       map[int64][]byte
	failOffset    int64
	failErr       syscall.Errno
	dsyncErr      syscall.Errno
	rootDsyncErr  syscall.Errno
	maxBatchSeen  int
	totalPrepared int
}

func newFakeRingQueue(sqEntries, bufferCount, bufferSize, vectorCap int) *fakeRingQueue {
	buffers := make([][]byte, bufferCount)
	for i := range buffers {
		buffers[i] = make([]byte, bufferSize)
	}
	return &fakeRingQueue{
		sqEntries:  sqEntries,
		vectorCap:  vectorCap,
		bufferSize: bufferSize,
		buffers:    buffers,
		bufferBusy: make([]bool, bufferCount),
		backing:    make(map[int64][]byte),
		failOffset: -1,
	}
}

func (f *fakeRingQueue) submissionCapacity() int {
	if f.closed {
		return 0
	}
	return f.sqEntries
}

func (f *fakeRingQueue) vectorWriteCapacity() int {
	if f.closed {
		return 0
	}
	return f.vectorCap
}

func (f *fakeRingQueue) Buffer(index int) ([]byte, error) {
	if f.closed {
		return nil, ErrClosed
	}
	if index < 0 || index >= len(f.buffers) {
		return nil, syscall.EINVAL
	}
	if f.bufferBusy[index] {
		return nil, ErrBufferBusy
	}
	return f.buffers[index], nil
}

func (f *fakeRingQueue) enqueue(sqe fakeRingSQE) error {
	if f.closed {
		return ErrClosed
	}
	if f.outstanding >= f.sqEntries {
		return ErrQueueFull
	}
	f.pending = append(f.pending, sqe)
	f.outstanding++
	f.totalPrepared++
	return nil
}

func (f *fakeRingQueue) PrepareWriteFixed(
	file, buffer, length int, offset int64, userData uint64, linked bool,
) error {
	if file != 0 || buffer < 0 || buffer >= len(f.buffers) || length < 0 || length > f.bufferSize || offset < 0 {
		return syscall.EINVAL
	}
	if f.bufferBusy[buffer] {
		return ErrBufferBusy
	}
	data := append([]byte(nil), f.buffers[buffer][:length]...)
	if err := f.enqueue(fakeRingSQE{
		kind:     fakeRingOpWriteFixed,
		buffer:   buffer,
		offset:   offset,
		length:   length,
		userData: userData,
		linked:   linked,
		data:     data,
	}); err != nil {
		return err
	}
	f.bufferBusy[buffer] = true
	return nil
}

func (f *fakeRingQueue) prepareWriteFixedDataSync(
	file, buffer, length int, offset int64, userData uint64, linked bool, powerSafe bool,
) error {
	if file != 0 || buffer < 0 || buffer >= len(f.buffers) || length < 0 || length > f.bufferSize || offset < 0 {
		return syscall.EINVAL
	}
	if f.bufferBusy[buffer] {
		return ErrBufferBusy
	}
	data := append([]byte(nil), f.buffers[buffer][:length]...)
	if err := f.enqueue(fakeRingSQE{
		kind:      fakeRingOpWriteFixedDSync,
		buffer:    buffer,
		offset:    offset,
		length:    length,
		userData:  userData,
		linked:    linked,
		powerSafe: powerSafe,
		data:      data,
	}); err != nil {
		return err
	}
	f.bufferBusy[buffer] = true
	return nil
}

func (f *fakeRingQueue) prepareWriteVectorDataSync(
	file int, writes []Write, bufferSize int, frameArena []byte, frameSize int,
	userData uint64, linked bool, powerSafe bool,
) (uint32, error) {
	if f.closed {
		return 0, ErrClosed
	}
	if f.vectorCap == 0 {
		return 0, ErrUnsupported
	}
	if file != 0 || bufferSize != f.bufferSize || len(writes) == 0 ||
		len(writes) > f.vectorCap || f.vecBusy {
		return 0, syscall.EINVAL
	}
	offset := writes[0].Offset
	nextOffset := offset
	var total uint64
	var combined []byte
	var vecBuffers []int
	for _, write := range writes {
		if write.Offset != nextOffset {
			return 0, syscall.EINVAL
		}
		var data []byte
		if write.frameNative() {
			var err error
			data, err = writeBytes(nil, bufferSize, frameArena, frameSize, write)
			if err != nil {
				return 0, err
			}
		} else {
			if int(write.Buffer) >= len(f.buffers) || int(write.Length) > bufferSize {
				return 0, ErrInvalidWrite
			}
			if f.bufferBusy[write.Buffer] {
				return 0, ErrBufferBusy
			}
			data = f.buffers[write.Buffer][:write.Length]
			vecBuffers = append(vecBuffers, int(write.Buffer))
		}
		if len(data) == 0 || total+uint64(len(data)) > math.MaxInt32 {
			return 0, syscall.EINVAL
		}
		combined = append(combined, data...)
		total += uint64(len(data))
		nextOffset += int64(len(data))
	}
	if err := f.enqueue(fakeRingSQE{
		kind:       fakeRingOpWriteVectorDSync,
		buffer:     -1,
		offset:     offset,
		length:     int(total),
		userData:   userData,
		linked:     linked,
		powerSafe:  powerSafe,
		data:       combined,
		vecBuffers: vecBuffers,
	}); err != nil {
		return 0, err
	}
	for _, buf := range vecBuffers {
		f.bufferBusy[buf] = true
	}
	f.vecBusy = true
	return uint32(total), nil
}

func (f *fakeRingQueue) prepareWriteBytes(
	file int, data []byte, offset int64, userData uint64, linked bool,
) error {
	if file != 0 || len(data) == 0 || len(data) > math.MaxInt32 || offset < 0 {
		return syscall.EINVAL
	}
	return f.enqueue(fakeRingSQE{
		kind:     fakeRingOpWriteBytes,
		buffer:   -1,
		offset:   offset,
		length:   len(data),
		userData: userData,
		linked:   linked,
		data:     append([]byte(nil), data...),
	})
}

func (f *fakeRingQueue) PrepareSync(file int, userData uint64, linked bool) error {
	if file != 0 {
		return syscall.EINVAL
	}
	return f.enqueue(fakeRingSQE{kind: fakeRingOpSync, buffer: -1, userData: userData, linked: linked})
}

func (f *fakeRingQueue) PrepareDataSync(file int, userData uint64, linked bool) error {
	if file != 0 {
		return syscall.EINVAL
	}
	return f.enqueue(fakeRingSQE{kind: fakeRingOpDataSync, buffer: -1, userData: userData, linked: linked})
}

func (f *fakeRingQueue) SubmitAndWait(min uint32) error {
	if f.closed {
		return ErrClosed
	}
	if int(min) > f.outstanding {
		return syscall.EINVAL
	}
	if len(f.pending) > f.maxBatchSeen {
		f.maxBatchSeen = len(f.pending)
	}
	batchOps := append([]fakeRingSQE(nil), f.pending...)
	f.batches = append(f.batches, fakeRingBatch{ops: batchOps})
	f.pending = f.pending[:0]

	cancelRest := false
	for _, sqe := range batchOps {
		var res int32
		switch {
		case cancelRest:
			res = -int32(syscall.ECANCELED)
		case sqe.kind == fakeRingOpSync || sqe.kind == fakeRingOpDataSync:
			res = 0
		case (sqe.kind == fakeRingOpWriteFixedDSync || sqe.kind == fakeRingOpWriteVectorDSync) &&
			f.dsyncErr != 0 && sqe.userData != ringRootTag:
			res = -int32(f.dsyncErr)
		case sqe.kind == fakeRingOpWriteFixedDSync && f.rootDsyncErr != 0 && sqe.userData == ringRootTag:
			res = -int32(f.rootDsyncErr)
		case f.failOffset >= 0 && f.failErr != 0 && sqe.offset == f.failOffset:
			res = -int32(f.failErr)
		default:
			f.backing[sqe.offset] = append([]byte(nil), sqe.data...)
			res = int32(sqe.length)
		}
		if res < 0 && sqe.linked {
			cancelRest = true
		}
		if sqe.buffer >= 0 {
			f.bufferBusy[sqe.buffer] = false
		}
		for _, buf := range sqe.vecBuffers {
			f.bufferBusy[buf] = false
		}
		if sqe.kind == fakeRingOpWriteVectorDSync {
			f.vecBusy = false
		}
		f.completions = append(f.completions, Completion{
			UserData: sqe.userData,
			Result:   res,
		})
	}
	return nil
}

func (f *fakeRingQueue) PopBatch(max uint32) ([]Completion, error) {
	if f.closed {
		return nil, ErrClosed
	}
	if max == 0 {
		return nil, nil
	}
	if int(max) > f.sqEntries {
		return nil, syscall.EINVAL
	}
	n := int(max)
	if n > len(f.completions) {
		n = len(f.completions)
	}
	out := append([]Completion(nil), f.completions[:n]...)
	f.completions = f.completions[n:]
	f.outstanding -= n
	return out, nil
}

func (f *fakeRingQueue) Close() error {
	f.closed = true
	return nil
}

func (f *fakeRingQueue) assertDrained(t *testing.T) {
	t.Helper()
	if f.outstanding != 0 || len(f.pending) != 0 || len(f.completions) != 0 || f.vecBusy {
		t.Fatalf("ring not drained: outstanding=%d pending=%d completions=%d vecBusy=%v",
			f.outstanding, len(f.pending), len(f.completions), f.vecBusy)
	}
	for i, busy := range f.bufferBusy {
		if busy {
			t.Fatalf("staging buffer %d remained busy", i)
		}
	}
}

func newTestRingDeviceWithFake(
	t *testing.T, sqEntries, bufferCount, pageSize, vectorCap, frameCount int,
) (*ringDevice, *fakeRingQueue, []byte) {
	t.Helper()
	fake := newFakeRingQueue(sqEntries, bufferCount, pageSize, vectorCap)
	frameArena := make([]byte, frameCount*pageSize)
	dev := &ringDevice{
		queue:      fake,
		bufferSize: pageSize,
		buffers:    bufferCount,
		seen:       make([]uint64, (bufferCount+63)/64),
		powerSafe:  true,
		syncs:      new(SyncCounters),
	}
	if err := dev.bindFrameArena(frameArena, pageSize); err != nil {
		t.Fatal(err)
	}
	return dev, fake, frameArena
}

func TestRingDeviceCommitChunksBeyondSQEntries(t *testing.T) {
	const pageSize = 4096
	for _, sqEntries := range []int{1, 2, 4} {
		for _, dsyncOff := range []bool{false, true} {
			name := fmt.Sprintf("sq=%d/dsyncOff=%v", sqEntries, dsyncOff)
			t.Run(name, func(t *testing.T) {
				const pageCount = 13
				dev, fake, arena := newTestRingDeviceWithFake(t, sqEntries, 4, pageSize, 0, pageCount)
				dev.dsyncOff = dsyncOff
				defer dev.Close()

				pages := make([]Write, pageCount)
				for i := range pageCount {
					fill := bytes.Repeat([]byte{byte(0x20 + i)}, pageSize)
					copy(arena[i*pageSize:], fill)
					// Non-contiguous offsets (2*pageSize stride) force chunked data writes.
					pages[i] = Write{
						Offset:       int64((i*2 + 2) * pageSize),
						Length:       pageSize,
						frameIndex:   uint32(i),
						pendingFlags: pendingWriteFrameNative,
					}
				}
				rootPayload := bytes.Repeat([]byte{0xee}, pageSize)
				rootBuf, err := dev.Buffer(0)
				if err != nil {
					t.Fatal(err)
				}
				copy(rootBuf, rootPayload)
				root := Write{Offset: 0, Length: pageSize, Buffer: 0}

				if err := dev.Commit(pages, root); err != nil {
					t.Fatalf("Commit(%d pages, sqEntries=%d): %v", pageCount, sqEntries, err)
				}
				fake.assertDrained(t)
				if fake.maxBatchSeen > sqEntries {
					t.Fatalf("max SQE batch = %d, exceeded sqEntries %d", fake.maxBatchSeen, sqEntries)
				}

				// Verify every data page completed BEFORE the data barrier, and
				// the data barrier preceded the root write.
				seenData := make(map[int64]bool, pageCount)
				dataBarrierSeen := false
				rootSeen := false
				for _, batch := range fake.batches {
					if len(batch.ops) > sqEntries {
						t.Fatalf("batch len %d > sqEntries %d", len(batch.ops), sqEntries)
					}
					for _, op := range batch.ops {
						switch {
						case op.userData == ringDataSyncTag:
							if len(seenData) != pageCount {
								t.Fatalf("data barrier issued after %d/%d data pages", len(seenData), pageCount)
							}
							if rootSeen {
								t.Fatal("data barrier issued after root write")
							}
							dataBarrierSeen = true
						case op.userData == ringRootTag:
							if !dataBarrierSeen {
								t.Fatal("root write issued before data barrier")
							}
							rootSeen = true
						case op.userData == ringRootSyncTag:
							if !rootSeen {
								t.Fatal("root sync issued before root write")
							}
						default:
							if dataBarrierSeen || rootSeen {
								t.Fatalf("data write offset %d issued after barrier/root", op.offset)
							}
							seenData[op.offset] = true
						}
					}
				}
				if len(seenData) != pageCount || !dataBarrierSeen || !rootSeen {
					t.Fatalf("ordering check incomplete: data=%d/%d barrier=%v root=%v",
						len(seenData), pageCount, dataBarrierSeen, rootSeen)
				}
				for i, w := range pages {
					want := bytes.Repeat([]byte{byte(0x20 + i)}, pageSize)
					if !bytes.Equal(fake.backing[w.Offset], want) {
						t.Fatalf("page %d at offset %d mismatch", i, w.Offset)
					}
				}
				if !bytes.Equal(fake.backing[root.Offset], rootPayload) {
					t.Fatal("root payload mismatch")
				}
			})
		}
	}
}

func TestRingDeviceCommitDataChunkFailureStopsBeforeRoot(t *testing.T) {
	const (
		pageSize  = 4096
		sqEntries = 4
		pageCount = 10
	)
	dev, fake, arena := newTestRingDeviceWithFake(t, sqEntries, 4, pageSize, 0, pageCount)
	defer dev.Close()

	pages := make([]Write, pageCount)
	for i := range pageCount {
		copy(arena[i*pageSize:], bytes.Repeat([]byte{byte(i + 1)}, pageSize))
		pages[i] = Write{
			Offset:       int64((i*2 + 2) * pageSize),
			Length:       pageSize,
			frameIndex:   uint32(i),
			pendingFlags: pendingWriteFrameNative,
		}
	}
	// Fail page 5 (inside chunk 2: pages[4:8]).
	fake.failOffset = pages[5].Offset
	fake.failErr = syscall.EIO

	rootBuf, err := dev.Buffer(0)
	if err != nil {
		t.Fatal(err)
	}
	copy(rootBuf, bytes.Repeat([]byte{0xaa}, pageSize))
	root := Write{Offset: 0, Length: pageSize, Buffer: 0}

	wantErr := Completion{Result: -int32(syscall.EIO)}.Err()
	err = dev.Commit(pages, root)
	if !errors.Is(err, wantErr) {
		t.Fatalf("Commit error = %v, want %v", err, wantErr)
	}
	if errors.Is(err, ErrCommitOutcomeUnknown) {
		t.Fatalf("data-phase failure wrapped in ErrCommitOutcomeUnknown: %v", err)
	}
	fake.assertDrained(t)
	if len(fake.batches) != 2 {
		t.Fatalf("batches submitted = %d, want 2 (stopped after failing chunk 2)", len(fake.batches))
	}
	if _, wroteRoot := fake.backing[root.Offset]; wroteRoot {
		t.Fatal("root was written after data chunk failure")
	}
}

func TestRingDevicePrewriteChunksBeyondSQEntries(t *testing.T) {
	const (
		pageSize  = 4096
		sqEntries = 4
		pageCount = 11
	)
	dev, fake, arena := newTestRingDeviceWithFake(t, sqEntries, 4, pageSize, 0, pageCount)
	defer dev.Close()

	pages := make([]Write, pageCount)
	for i := range pageCount {
		copy(arena[i*pageSize:], bytes.Repeat([]byte{byte(0x40 + i)}, pageSize))
		pages[i] = Write{
			Offset:       int64((i + 1) * pageSize),
			Length:       pageSize,
			frameIndex:   uint32(i),
			pendingFlags: pendingWriteFrameNative,
		}
	}
	if err := dev.Prewrite(pages); err != nil {
		t.Fatalf("Prewrite(%d pages, sqEntries=%d): %v", pageCount, sqEntries, err)
	}
	fake.assertDrained(t)
	if len(fake.batches) != 3 {
		t.Fatalf("Prewrite batch count = %d, want 3 (4+4+3)", len(fake.batches))
	}
	if got := []int{len(fake.batches[0].ops), len(fake.batches[1].ops), len(fake.batches[2].ops)}; got[0] != 4 || got[1] != 4 || got[2] != 3 {
		t.Fatalf("Prewrite chunk sizes = %v, want [4 4 3]", got)
	}
	for i, w := range pages {
		want := bytes.Repeat([]byte{byte(0x40 + i)}, pageSize)
		if !bytes.Equal(fake.backing[w.Offset], want) {
			t.Fatalf("prewritten page %d mismatch", i)
		}
	}
}

func TestRingDeviceCommitMaterializedChunksBeyondSQEntries(t *testing.T) {
	const pageSize = 4096
	for _, mode := range []materializationCommitMode{materializationPatchOnly, materializationHybrid} {
		for _, tc := range []struct {
			sqEntries int
			targets   int
		}{
			{sqEntries: 4, targets: 3},
			{sqEntries: 4, targets: 4},
			{sqEntries: 4, targets: 5},
			{sqEntries: 4, targets: 11},
			{sqEntries: 1, targets: 3},
		} {
			name := fmt.Sprintf("mode=%d/sq=%d/targets=%d", mode, tc.sqEntries, tc.targets)
			t.Run(name, func(t *testing.T) {
				dev, fake, arena := newTestRingDeviceWithFake(
					t, tc.sqEntries, 4, pageSize, 0, tc.targets,
				)
				defer dev.Close()

				journalBuf, _ := dev.Buffer(0)
				rootBuf, _ := dev.Buffer(1)
				journalBytes := bytes.Repeat([]byte{0x11}, pageSize)
				rootBytes := bytes.Repeat([]byte{0x99}, pageSize)
				copy(journalBuf, journalBytes)
				copy(rootBuf, rootBytes)

				journal := Write{Offset: int64(pageSize), Length: pageSize, Buffer: 0}
				root := Write{Offset: 0, Length: pageSize, Buffer: 1}
				targets := make([]Write, tc.targets)
				for i := range tc.targets {
					copy(arena[i*pageSize:], bytes.Repeat([]byte{byte(0x50 + i)}, pageSize))
					targets[i] = Write{
						Offset:       int64((i + 3) * pageSize),
						Length:       pageSize,
						frameIndex:   uint32(i),
						pendingFlags: pendingWriteFrameNative,
					}
				}

				res, err := dev.CommitMaterialized(journal, targets, root, mode)
				if err != nil {
					t.Fatalf("CommitMaterialized: %v", err)
				}
				fake.assertDrained(t)
				if fake.maxBatchSeen > tc.sqEntries {
					t.Fatalf("max SQE batch %d exceeded sqEntries %d", fake.maxBatchSeen, tc.sqEntries)
				}
				wantBarriers := uint8(2)
				if mode == materializationHybrid {
					wantBarriers = 3
				}
				if res.CompletedPhases != 3 || !res.RootAttempted || res.CompletedBarriers != wantBarriers {
					t.Fatalf("result = %+v, want phases=3 rootAttempted=true barriers=%d", res, wantBarriers)
				}
				if !bytes.Equal(fake.backing[journal.Offset], journalBytes) ||
					!bytes.Equal(fake.backing[root.Offset], rootBytes) {
					t.Fatal("journal or root payload mismatch")
				}
				for i, w := range targets {
					want := bytes.Repeat([]byte{byte(0x50 + i)}, pageSize)
					if !bytes.Equal(fake.backing[w.Offset], want) {
						t.Fatalf("target %d payload mismatch", i)
					}
				}
			})
		}
	}

	// Failure in a leading target chunk of patch-only mode must return
	// RootAttempted == false and never submit the root write.
	t.Run("patchOnlyLeadingChunkFailureDoesNotAttemptRoot", func(t *testing.T) {
		dev, fake, arena := newTestRingDeviceWithFake(t, 4, 4, pageSize, 0, 9)
		defer dev.Close()
		journalBuf, _ := dev.Buffer(0)
		rootBuf, _ := dev.Buffer(1)
		copy(journalBuf, bytes.Repeat([]byte{0x11}, pageSize))
		copy(rootBuf, bytes.Repeat([]byte{0x99}, pageSize))
		journal := Write{Offset: int64(pageSize), Length: pageSize, Buffer: 0}
		root := Write{Offset: 0, Length: pageSize, Buffer: 1}
		targets := make([]Write, 9)
		for i := range targets {
			copy(arena[i*pageSize:], bytes.Repeat([]byte{byte(0x60 + i)}, pageSize))
			targets[i] = Write{
				Offset:       int64((i + 3) * pageSize),
				Length:       pageSize,
				frameIndex:   uint32(i),
				pendingFlags: pendingWriteFrameNative,
			}
		}
		fake.failOffset = targets[2].Offset
		fake.failErr = syscall.EIO

		wantErr := Completion{Result: -int32(syscall.EIO)}.Err()
		res, err := dev.CommitMaterialized(journal, targets, root, materializationPatchOnly)
		if !errors.Is(err, wantErr) {
			t.Fatalf("error = %v, want %v", err, wantErr)
		}
		if res.RootAttempted || res.CompletedPhases != 1 || res.CompletedBarriers != 1 {
			t.Fatalf("result = %+v, want RootAttempted=false phases=1 barriers=1", res)
		}
		fake.assertDrained(t)
		if _, wroteRoot := fake.backing[root.Offset]; wroteRoot {
			t.Fatal("root written after leading target chunk failed")
		}
	})
}

func TestRingDeviceVectorCommitUsesFullVectorCapacity(t *testing.T) {
	const (
		pageSize  = 4096
		pageCount = 24
	)
	// Fixed staging buffers = 4 (like FrameNativeStaging clamped to 16), while
	// vectorWriteCapacity = 32 (uncapped to sqEntries up to ioVectorMax).
	dev, fake, arena := newTestRingDeviceWithFake(t, 16, 4, pageSize, 32, pageCount)
	defer dev.Close()

	pages := make([]Write, pageCount)
	for i := range pageCount {
		copy(arena[i*pageSize:], bytes.Repeat([]byte{byte(0x70 + i)}, pageSize))
		pages[i] = Write{
			Offset:       int64((i + 1) * pageSize),
			Length:       pageSize,
			frameIndex:   uint32(i),
			pendingFlags: pendingWriteFrameNative,
		}
	}
	rootBuf, _ := dev.Buffer(0)
	rootBytes := bytes.Repeat([]byte{0xfe}, pageSize)
	copy(rootBuf, rootBytes)
	root := Write{Offset: 0, Length: pageSize, Buffer: 0}

	if !dev.vectorCommitEligible(pages, root) {
		t.Fatal("contiguous 24-page frame-native checkpoint should be vector-eligible")
	}
	if err := dev.Commit(pages, root); err != nil {
		t.Fatalf("vector Commit: %v", err)
	}
	fake.assertDrained(t)
	if len(fake.batches) != 1 || len(fake.batches[0].ops) != 2 {
		t.Fatalf("expected single WRITEV+DSYNC + linked root batch, got %d batches", len(fake.batches))
	}
	if fake.batches[0].ops[0].kind != fakeRingOpWriteVectorDSync ||
		fake.batches[0].ops[0].length != pageCount*pageSize ||
		!fake.batches[0].ops[0].linked {
		t.Fatalf("unexpected vector SQE: %+v", fake.batches[0].ops[0])
	}
	if fake.batches[0].ops[1].userData != ringRootTag {
		t.Fatalf("expected linked root SQE, got %+v", fake.batches[0].ops[1])
	}
}
