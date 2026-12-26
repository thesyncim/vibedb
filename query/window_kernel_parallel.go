package query

import (
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"unsafe"
)

const (
	windowParallelDefaultMinRows = 1024
	windowParallelSortMinRows    = 2048
)

// windowPartitionSpan identifies one contiguous partition [start, end) inside
// windowExecutor.order. Pointer-free (noscan).
type windowPartitionSpan struct {
	start int
	end   int
}

// windowTask identifies one independent (function, partition) work unit.
// Because every input row belongs to exactly one partition and each function
// writes a distinct output column, every (column, row) cell is written by at
// most one worker. Pointer-free (noscan).
type windowTask struct {
	function  int
	start     int
	end       int
	partition int
}

const windowLocalPatchHasExt uint8 = 1 << 7

// windowLocalPatch records a deferred payload write from a parallel worker into
// the output relationSpool. Compact 24-byte layout, 100% pointer-free (noscan).
// Rare escaped strings (windowLocalPatchHasExt set) index extPatches via extIdx.
type windowLocalPatch struct {
	row    uint32
	off    uint32
	length uint32
	ival   int64
	column uint16
	kind   scalarKind
	flags  uint8
}

// windowLocalExtPatch stores decoded text span info for rare escaped strings.
type windowLocalExtPatch struct {
	patchIdx uint32
	dOff     uint32
	dLen     uint32
}

// windowLocalBuf captures variable-length payload cells into a worker-owned
// pointer-free slab while writing inline cells (missing/null/bool/empty
// container) directly to their disjoint dst.columns[col].cells[row] slots.
type windowLocalBuf struct {
	payload []byte
	patches []windowLocalPatch
	ext     []windowLocalExtPatch
}

func (b *windowLocalBuf) reset() {
	b.payload = b.payload[:0]
	b.patches = b.patches[:0]
	b.ext = b.ext[:0]
}

func (b *windowLocalBuf) ensureCap(estPatches, estPayload int) {
	if cap(b.patches) < estPatches {
		b.patches = make([]windowLocalPatch, 0, estPatches)
	}
	if cap(b.payload) < estPayload {
		b.payload = make([]byte, 0, estPayload)
	}
}

func (b *windowLocalBuf) put(s *relationSpool, column, row int, cell Cell, cancel *CancelFlag) error {
	if column > math.MaxUint16 || uint64(row) > math.MaxUint32 {
		return errWindowSize
	}
	col := s.columns[column].cells
	if cell.kind == TypeNull && cell.flag&cellMissing != 0 {
		col[row] = spoolMissingCell()
		return nil
	}
	if len(cell.raw) == 0 {
		switch cell.kind {
		case TypeNull:
			col[row] = spoolMissingCell()
			return nil
		case TypeBool:
			sc := spoolCell{flags: uint8(kindBool), slabID: spoolSlabNone, ival: -1}
			if value, _ := cell.Bool(); value {
				sc.flags |= spoolFlagBoolTrue
			}
			col[row] = sc
			return nil
		case TypeNumber:
			need := encodedCellJSONBytes(cell)
			if uint64(len(b.payload))+uint64(need) > math.MaxUint32 {
				return errWindowSize
			}
			off := uint32(len(b.payload))
			b.payload = growByteSlice(b.payload, need)
			dst := b.payload[off : off+uint32(need)]
			written := cell.AppendJSON(dst[:0])
			if len(written) != need {
				return s.sizingError(0)
			}
			var flags uint8
			var ival int64
			if integer, ok := cell.Int64(); ok {
				flags |= spoolFlagIsInt
				ival = integer
			} else if packed, ok := packCompactDecimal(written); ok {
				flags |= spoolFlagCompactDec
				ival = packed
			}
			b.patches = append(b.patches, windowLocalPatch{
				row:    uint32(row),
				off:    off,
				length: uint32(need),
				ival:   ival,
				column: uint16(column),
				kind:   kindNumber,
				flags:  flags,
			})
			return nil
		case TypeString:
			text, _ := cell.Text()
			encoded, escaped, err := relationEncodedStringBytesCancelable(text, cancel)
			if err != nil {
				return err
			}
			if encoded == math.MaxInt {
				return errWindowSize
			}
			totalNeed := encoded
			if escaped {
				if len(text) > math.MaxInt-encoded {
					return errWindowSize
				}
				totalNeed = encoded + len(text)
			}
			if uint64(len(b.payload))+uint64(totalNeed) > math.MaxUint32 {
				return errWindowSize
			}
			off := uint32(len(b.payload))
			b.payload = growByteSlice(b.payload, encoded)
			raw := b.payload[off : off+uint32(encoded)]
			if err := encodeJSONStringInto(raw, text, escaped, cancel); err != nil {
				return err
			}
			patch := windowLocalPatch{
				row:    uint32(row),
				off:    off,
				length: uint32(len(raw)),
				column: uint16(column),
				kind:   kindString,
			}
			if !escaped && len(raw) >= 2 {
				patch.flags |= spoolFlagSameSval
				b.patches = append(b.patches, patch)
				return nil
			}
			if len(text) != 0 {
				dOff := uint32(len(b.payload))
				b.payload = growByteSlice(b.payload, len(text))
				decoded := b.payload[dOff : dOff+uint32(len(text))]
				if err := copyStringCancelable(decoded, text, cancel); err != nil {
					return err
				}
				patch.flags |= windowLocalPatchHasExt
				b.ext = append(b.ext, windowLocalExtPatch{
					patchIdx: uint32(len(b.patches)),
					dOff:     dOff,
					dLen:     uint32(len(decoded)),
				})
			}
			b.patches = append(b.patches, patch)
			return nil
		default:
			col[row] = spoolCell{flags: uint8(kindContainer), slabID: spoolSlabNone, ival: -1}
			return nil
		}
	}

	if cell.kind == TypeString {
		escaped, err := relationJSONStringEscapedCancelable(cell.raw, cancel)
		if err != nil {
			return err
		}
		needsDecoded := escaped || len(cell.raw) < 2
		totalNeed := len(cell.raw)
		var text string
		if needsDecoded {
			text, _ = cell.Text()
			if len(text) > math.MaxInt-totalNeed {
				return errWindowSize
			}
			totalNeed += len(text)
		}
		if uint64(len(b.payload))+uint64(totalNeed) > math.MaxUint32 {
			return errWindowSize
		}
		off := uint32(len(b.payload))
		b.payload = growByteSlice(b.payload, len(cell.raw))
		raw := b.payload[off : off+uint32(len(cell.raw))]
		if err := copyBytesCancelable(raw, cell.raw, cancel); err != nil {
			return err
		}
		patch := windowLocalPatch{
			row:    uint32(row),
			off:    off,
			length: uint32(len(raw)),
			column: uint16(column),
			kind:   kindString,
		}
		if !needsDecoded {
			patch.flags |= spoolFlagSameSval
			b.patches = append(b.patches, patch)
			return nil
		}
		if len(text) != 0 {
			dOff := uint32(len(b.payload))
			b.payload = growByteSlice(b.payload, len(text))
			decoded := b.payload[dOff : dOff+uint32(len(text))]
			if err := copyStringCancelable(decoded, text, cancel); err != nil {
				return err
			}
			patch.flags |= windowLocalPatchHasExt
			b.ext = append(b.ext, windowLocalExtPatch{
				patchIdx: uint32(len(b.patches)),
				dOff:     dOff,
				dLen:     uint32(len(decoded)),
			})
		}
		b.patches = append(b.patches, patch)
		return nil
	}

	need := len(cell.raw)
	if uint64(len(b.payload))+uint64(need) > math.MaxUint32 {
		return errWindowSize
	}
	off := uint32(len(b.payload))
	b.payload = growByteSlice(b.payload, need)
	raw := b.payload[off : off+uint32(need)]
	if err := copyBytesCancelable(raw, cell.raw, cancel); err != nil {
		return err
	}
	patch := windowLocalPatch{
		row:    uint32(row),
		off:    off,
		length: uint32(need),
		column: uint16(column),
	}
	switch cell.kind {
	case TypeNull:
		patch.kind = kindNull
	case TypeBool:
		patch.kind = kindBool
		if value, _ := cell.Bool(); value {
			patch.flags |= spoolFlagBoolTrue
		}
	case TypeNumber:
		patch.kind = kindNumber
		if integer, ok := cell.Int64(); ok {
			patch.flags |= spoolFlagIsInt
			patch.ival = integer
		} else if packed, ok := packCompactDecimal(raw); ok {
			patch.flags |= spoolFlagCompactDec
			patch.ival = packed
		}
	default:
		patch.kind = kindContainer
	}
	b.patches = append(b.patches, patch)
	return nil
}

func growByteSlice(b []byte, need int) []byte {
	n := len(b)
	total := n + need
	if cap(b) >= total {
		return b[:total]
	}
	newCap := cap(b) * 2
	if newCap < total {
		newCap = total
	}
	if newCap < 4096 {
		newCap = 4096
	}
	grown := make([]byte, total, newCap)
	copy(grown, b)
	return grown
}

// windowParallelWorker is padded to avoid false sharing across 128-byte cache
// lines on Apple Silicon and 64-byte lines on x86-64.
type windowParallelWorker struct {
	_     [64]byte
	exec  windowExecutor
	local windowLocalBuf
	err   error
	errAt int
	_     [64]byte
}

func (w *windowParallelWorker) reset() {
	w.exec.resetTransient()
	w.local.reset()
	w.err = nil
	w.errAt = -1
}

// windowParallelArena retains per-worker scratch slabs across repeated parallel
// window executions so steady-state runs avoid reallocating buffers.
type windowParallelArena struct {
	workers    []windowParallelWorker
	partitions []windowPartitionSpan
	tasks      []windowTask
	nextTask   atomic.Uint64
	wg         sync.WaitGroup
}

func (a *windowParallelArena) prepareWorkers(workers int) {
	if cap(a.workers) < workers {
		a.workers = make([]windowParallelWorker, workers)
	} else {
		a.workers = a.workers[:workers]
	}
	for i := range a.workers {
		a.workers[i].reset()
	}
}

// executeParallel runs window execution using up to workers goroutines.
// When workers <= 1 or the input is below windowParallelDefaultMinRows, it
// delegates directly to execute with zero goroutine overhead.
//
// Results are bit-for-bit identical to execute across any worker count:
// stable merge sort preserves peer ordering, each (function, partition) task
// writes disjoint cells using worker-owned noscan slabs, and payload slabs are
// committed deterministically under frame.intermediate budget enforcement.
func (e *windowExecutor) executeParallel(
	input *relationSpool,
	plan *windowPlan,
	frame *statementFrame,
	cancel *CancelFlag,
	workers int,
	arena *windowParallelArena,
) (charge int64, err error) {
	if workers <= 1 || input == nil || input.rows < windowParallelDefaultMinRows {
		return e.execute(input, plan, frame, cancel)
	}
	if e == nil || frame == nil {
		return 0, fmt.Errorf("%w: nil executor or statement frame", errWindowInput)
	}
	if input == &e.result {
		return 0, errWindowAlias
	}
	resultWasEmpty := cap(e.result.columns) == 0 && e.result.dataCapacity() == 0
	e.result.reset()
	e.resetTransient()
	if err := cancellationError(cancel); err != nil {
		return 0, err
	}
	shape, err := measureWindowExecution(input, plan, cancel)
	if err != nil {
		return 0, err
	}
	if err := frame.intermediate.reserve("window workspace", shape.workCharge); err != nil {
		return 0, err
	}
	workReserved := true
	baseReserved := int64(0)
	var writer windowOutputWriter
	defer func() {
		if err != nil {
			if resultWasEmpty {
				e.result.release()
			} else {
				e.result.reset()
			}
			e.resetTransient()
			if held := baseReserved + writer.reservedPayload; held > 0 {
				frame.intermediate.release(held)
			}
		}
		if workReserved {
			frame.intermediate.release(shape.workCharge)
		}
	}()

	if err = e.prepare(shape, cancel); err != nil {
		return 0, err
	}
	if err = e.sortRowsParallel(input, plan, cancel, workers); err != nil {
		return 0, err
	}
	baseCharge := relationSpoolRetainedBytes(shape.rows, shape.functions, 0)
	if baseCharge == math.MaxInt64 {
		return 0, errWindowSize
	}
	if err = frame.intermediate.reserve("window result", baseCharge); err != nil {
		return 0, err
	}
	baseReserved = baseCharge
	if err = e.result.beginGrow(shape.rows, shape.functions); err != nil {
		return 0, err
	}
	writer = windowOutputWriter{
		dst:        &e.result,
		frame:      frame,
		cancel:     cancel,
		baseCharge: baseCharge,
		initialCap: windowInitialDataHint(shape.rows, shape.functions),
	}
	if err = e.walkParallel(input, plan, shape, &writer, cancel, workers, arena); err != nil {
		return 0, err
	}
	if slack := writer.reservedPayload - writer.payload; slack > 0 {
		frame.intermediate.release(slack)
		writer.reservedPayload -= slack
	}
	if int64(e.result.dataBytes()) != writer.payload {
		return 0, fmt.Errorf(
			"%w: published payload %d, data %d",
			errWindowSize, writer.payload, e.result.dataBytes(),
		)
	}
	charge = relationSpoolRetainedBytes(shape.rows, shape.functions, writer.payload)
	if charge == math.MaxInt64 || charge != baseReserved+writer.reservedPayload {
		return 0, errWindowSize
	}
	if err = cancellationError(cancel); err != nil {
		return 0, err
	}
	e.result.rows = shape.rows
	e.result.plannedData = e.result.dataBytes()
	frame.intermediate.release(shape.workCharge)
	workReserved = false
	e.resetTransient()
	return charge, nil
}

// sortRowsParallel performs a deterministic, stable parallel merge sort over
// e.order using workers goroutines.
func (e *windowExecutor) sortRowsParallel(
	input *relationSpool,
	plan *windowPlan,
	cancel *CancelFlag,
	workers int,
) error {
	rows := len(e.order)
	if workers <= 1 || rows < windowParallelSortMinRows || (len(plan.partition) == 0 && len(plan.order) == 0) {
		return e.sortRows(input, plan, cancel)
	}
	for row := range e.order {
		if err := cancellationCheckpoint(cancel, row); err != nil {
			return err
		}
		e.order[row] = row
	}
	// Fast check for already-ordered input (stops on first inversion).
	ordered := true
	for row := 1; row < rows; row++ {
		comparison, err := compareWindowRows(input, plan, row-1, row, cancel)
		if err != nil {
			return err
		}
		if comparison > 0 {
			ordered = false
			break
		}
	}
	if ordered {
		return cancellationError(cancel)
	}
	if workers > rows/256 {
		workers = max(1, rows/256)
	}
	if workers <= 1 {
		return e.sortRows(input, plan, cancel)
	}
	// Round up chunk count to the next power of two >= workers (cap at 64).
	chunks := 1
	for chunks < workers && chunks < 64 {
		chunks *= 2
	}
	if chunks > rows {
		return e.sortRows(input, plan, cancel)
	}
	// Compute contiguous chunk boundaries.
	type sortSpan struct{ lo, hi int }
	spans := make([]sortSpan, chunks)
	for i := range chunks {
		lo := (i * rows) / chunks
		hi := ((i + 1) * rows) / chunks
		spans[i] = sortSpan{lo: lo, hi: hi}
	}
	errs := make([]error, chunks)
	var wg sync.WaitGroup
	// Phase 1: sort each chunk stably in parallel using disjoint slices of
	// e.order and e.sortScratch.
	sortChunk := func(idx int) {
		sp := spans[idx]
		errs[idx] = mergeSortWindowRange(input, plan, e.order[sp.lo:sp.hi], e.sortScratch[sp.lo:sp.hi], cancel)
	}
	if workers > chunks {
		workers = chunks
	}
	var nextIdx atomic.Uint64
	wg.Add(workers - 1)
	for w := 1; w < workers; w++ {
		go func() {
			defer wg.Done()
			for {
				i := int(nextIdx.Add(1) - 1)
				if i >= chunks {
					break
				}
				sortChunk(i)
			}
		}()
	}
	for {
		i := int(nextIdx.Add(1) - 1)
		if i >= chunks {
			break
		}
		sortChunk(i)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}

	// Phase 2: stable bottom-up pairwise merge across chunks in parallel.
	src, dst := e.order, e.sortScratch
	cur := spans
	for len(cur) > 1 {
		pairs := len(cur) / 2
		next := make([]sortSpan, 0, pairs+(len(cur)&1))
		pairErrs := make([]error, pairs)
		mergeWorkers := min(workers, pairs)
		var nextPair atomic.Uint64
		mergeOne := func(p int) {
			left := cur[p*2]
			right := cur[p*2+1]
			pairErrs[p] = mergeWindowRanges(input, plan, src, dst, left.lo, left.hi, right.hi, cancel)
		}
		if mergeWorkers > 1 {
			wg.Add(mergeWorkers - 1)
			for w := 1; w < mergeWorkers; w++ {
				go func() {
					defer wg.Done()
					for {
						p := int(nextPair.Add(1) - 1)
						if p >= pairs {
							break
						}
						mergeOne(p)
					}
				}()
			}
		}
		for {
			p := int(nextPair.Add(1) - 1)
			if p >= pairs {
				break
			}
			mergeOne(p)
		}
		if mergeWorkers > 1 {
			wg.Wait()
		}
		for _, err := range pairErrs {
			if err != nil {
				return err
			}
		}
		for p := range pairs {
			next = append(next, sortSpan{lo: cur[p*2].lo, hi: cur[p*2+1].hi})
		}
		if len(cur)&1 != 0 {
			odd := cur[len(cur)-1]
			copy(dst[odd.lo:odd.hi], src[odd.lo:odd.hi])
			next = append(next, odd)
		}
		src, dst = dst, src
		cur = next
	}
	if len(src) != 0 && unsafe.SliceData(src) != unsafe.SliceData(e.order) {
		copy(e.order, src)
	}
	return cancellationError(cancel)
}

func mergeSortWindowRange(
	input *relationSpool,
	plan *windowPlan,
	order, scratch []int,
	cancel *CancelFlag,
) error {
	rows := len(order)
	if rows < 2 {
		return cancellationError(cancel)
	}
	src, dst := order, scratch
	for width := 1; width < rows; {
		for left := 0; left < rows; {
			middle := left + min(width, rows-left)
			right := middle + min(width, rows-middle)
			if err := mergeWindowRanges(input, plan, src, dst, left, middle, right, cancel); err != nil {
				return err
			}
			if right == rows {
				break
			}
			left = right
		}
		src, dst = dst, src
		if width > rows/2 {
			width = rows
		} else {
			width *= 2
		}
	}
	if unsafe.SliceData(src) != unsafe.SliceData(order) {
		copy(order, src)
	}
	return cancellationError(cancel)
}

func mergeWindowRanges(
	input *relationSpool,
	plan *windowPlan,
	src, dst []int,
	left, middle, right int,
	cancel *CancelFlag,
) error {
	i, j := left, middle
	for out := left; out < right; out++ {
		if err := cancellationCheckpoint(cancel, out); err != nil {
			return err
		}
		takeLeft := j == right
		if !takeLeft && i < middle {
			comparison, err := compareWindowRows(input, plan, src[i], src[j], cancel)
			if err != nil {
				return err
			}
			takeLeft = comparison <= 0
		}
		if takeLeft {
			dst[out] = src[i]
			i++
		} else {
			dst[out] = src[j]
			j++
		}
	}
	return nil
}

func (e *windowExecutor) walkParallel(
	input *relationSpool,
	plan *windowPlan,
	shape windowExecutionShape,
	writer *windowOutputWriter,
	cancel *CancelFlag,
	workers int,
	arena *windowParallelArena,
) error {
	var localArena windowParallelArena
	if arena == nil {
		arena = &localArena
	}
	arena.partitions = arena.partitions[:0]
	arena.tasks = arena.tasks[:0]

	// Discover contiguous partition spans in a single linear pass.
	maxPartRows := 0
	for start := 0; start < len(e.order); {
		end := start + 1
		for end < len(e.order) {
			equal, err := windowPartitionEqual(
				input, plan.partition, e.order[start], e.order[end], cancel,
			)
			if err != nil {
				return err
			}
			if !equal {
				break
			}
			end++
		}
		arena.partitions = append(arena.partitions, windowPartitionSpan{start: start, end: end})
		if end-start > maxPartRows {
			maxPartRows = end - start
		}
		start = end
	}

	numTasks := len(plan.functions) * len(arena.partitions)
	if numTasks <= 1 || workers <= 1 {
		return e.walk(input, plan, shape, writer, cancel)
	}
	if workers > numTasks {
		workers = numTasks
	}
	arena.prepareWorkers(workers)
	for fnIdx := range plan.functions {
		for pIdx, sp := range arena.partitions {
			arena.tasks = append(arena.tasks, windowTask{
				function:  fnIdx,
				start:     sp.start,
				end:       sp.end,
				partition: pIdx,
			})
		}
	}

	// Size per-worker transient buffers to maxPartRows (never full table rows!).
	workerShape := shape
	workerShape.rows = maxPartRows
	if shape.extremaEntries != 0 {
		if entries, ok := windowExtremaEntries(maxPartRows); ok {
			workerShape.extremaEntries = entries
		}
	}
	if shape.distinctEntries != 0 {
		workerShape.distinctEntries = maxPartRows
		slots, err := windowDistinctCapacity(maxPartRows)
		if err != nil {
			return err
		}
		workerShape.distinctSlots = slots
	}
	estPatches := (shape.rows*shape.functions)/workers + maxPartRows
	estPayload := estPatches * 8
	for wi := range workers {
		we := &arena.workers[wi].exec
		we.order = e.order
		we.distinctSeed = e.distinctSeed
		we.distinctReady = e.distinctReady
		if err := we.preparePartitionScratch(workerShape, cancel); err != nil {
			return err
		}
		we.aggregateBudget.begin(shape.aggregateBytes)
		arena.workers[wi].local.ensureCap(estPatches, estPayload)
	}

	tasks := arena.tasks
	arena.nextTask.Store(0)
	runWorker := func(w *windowParallelWorker) {
		lw := windowOutputWriter{
			dst:    writer.dst,
			cancel: cancel,
			local:  &w.local,
		}
		for {
			tIdx := int(arena.nextTask.Add(1) - 1)
			if tIdx >= len(tasks) {
				break
			}
			t := tasks[tIdx]
			if err := w.exec.walkPartition(
				input, plan.order, plan.functions[t.function],
				t.function, t.start, t.end, &lw, cancel,
			); err != nil {
				if w.err == nil || tIdx < w.errAt {
					w.err = err
					w.errAt = tIdx
				}
				return
			}
		}
	}
	arena.wg.Add(workers - 1)
	for wi := 1; wi < workers; wi++ {
		go func(w *windowParallelWorker) {
			defer arena.wg.Done()
			runWorker(w)
		}(&arena.workers[wi])
	}
	runWorker(&arena.workers[0])
	arena.wg.Wait()

	// Report earliest task error deterministically.
	var firstErr error
	firstAt := len(tasks)
	for wi := range workers {
		w := &arena.workers[wi]
		w.exec.order = nil // Do not retain alias to parent's e.order.
		if w.err != nil && w.errAt < firstAt {
			firstErr = w.err
			firstAt = w.errAt
		}
	}
	if firstErr != nil {
		return firstErr
	}

	// Deterministically commit each worker's pointer-free payload slabs into
	// writer.dst under frame.intermediate budget enforcement.
	dst := writer.dst
	for wi := range workers {
		w := &arena.workers[wi]
		payload := w.local.payload
		ext := w.local.ext
		extCur := 0
		for pIdx, p := range w.local.patches {
			raw := payload[p.off : p.off+p.length]
			hasExt := p.flags&windowLocalPatchHasExt != 0
			var dOff, dLen uint32
			if hasExt && extCur < len(ext) && int(ext[extCur].patchIdx) == pIdx {
				dOff = ext[extCur].dOff
				dLen = ext[extCur].dLen
				extCur++
			}
			need := int64(len(raw)) + int64(dLen)
			if err := writer.reservePayload(need); err != nil {
				return err
			}
			slabID, off, rawDst := writer.allocSpan(len(raw))
			copy(rawDst, raw)
			sc := dst.makeCell(p.kind, len(raw) != 0, slabID, off, uint32(len(raw)))
			sc.flags |= p.flags &^ windowLocalPatchHasExt
			if hasExt {
				dSlab, dSlabOff, dDst := writer.allocSpan(int(dLen))
				copy(dDst, payload[dOff:dOff+dLen])
				sc.ival = dst.addExtString(dSlab, dSlabOff, dLen)
			} else {
				sc.ival = p.ival
			}
			dst.columns[p.column].cells[p.row] = sc
		}
	}
	return cancellationError(cancel)
}

// preparePartitionScratch allocates only the per-partition working buffers on a
// worker executor without touching e.order (which aliases the parent's sorted
// permutation read-only).
func (e *windowExecutor) preparePartitionScratch(shape windowExecutionShape, cancel *CancelFlag) error {
	if cap(e.sortScratch) < shape.rows {
		e.sortScratch = make([]int, shape.rows)
	} else {
		e.sortScratch = e.sortScratch[:shape.rows]
	}
	if shape.needsDeque {
		if cap(e.deque) < shape.rows {
			e.deque = make([]int, 0, shape.rows)
		} else {
			e.deque = e.deque[:0]
		}
	} else {
		e.deque = e.deque[:0]
	}
	if shape.extremaEntries != 0 {
		if cap(e.extrema) < shape.extremaEntries {
			e.extrema = make([]int, shape.extremaEntries)
		} else {
			e.extrema = e.extrema[:shape.extremaEntries]
		}
	} else {
		e.extrema = e.extrema[:0]
	}
	if shape.needsGroups {
		need := shape.rows + 1
		if cap(e.groups) < need {
			e.groups = make([]int, 0, need)
		} else {
			e.groups = e.groups[:0]
		}
	} else {
		e.groups = e.groups[:0]
	}
	if shape.needsNonNull {
		if cap(e.nonNull) < shape.rows {
			e.nonNull = make([]int, 0, shape.rows)
		} else {
			e.nonNull = e.nonNull[:0]
		}
	} else {
		e.nonNull = e.nonNull[:0]
	}
	if shape.distinctEntries != 0 && !e.distinctReady {
		return errWindowSize
	}
	if shape.distinctSlots == 0 {
		e.distinctCtrl = e.distinctCtrl[:0]
		e.distinctSlots = e.distinctSlots[:0]
		e.distinctGroupMask = 0
	} else {
		ctrlLen := shape.distinctSlots + swissGroupWidth
		if cap(e.distinctCtrl) < ctrlLen {
			e.distinctCtrl = make([]byte, ctrlLen)
		} else {
			e.distinctCtrl = e.distinctCtrl[:ctrlLen]
		}
		if cancel == nil {
			fillSwissCtrlEmpty(e.distinctCtrl)
		} else {
			for i := 0; i < ctrlLen; i += 4096 {
				if err := cancellationCheckpoint(cancel, i); err != nil {
					return err
				}
				fillSwissCtrlEmpty(e.distinctCtrl[i:min(i+4096, ctrlLen)])
			}
		}
		if cap(e.distinctSlots) < shape.distinctSlots {
			e.distinctSlots = make([]uint32, shape.distinctSlots)
		} else {
			e.distinctSlots = e.distinctSlots[:shape.distinctSlots]
		}
		e.distinctGroupMask = uint64(shape.distinctSlots/swissGroupWidth - 1)
	}
	if cap(e.distinctEntries) < shape.distinctEntries {
		e.distinctEntries = make([]windowDistinctEntry, 0, shape.distinctEntries)
	} else {
		e.distinctEntries = e.distinctEntries[:0]
	}
	if cap(e.numberOut) < shape.numberOutputBytes {
		e.numberOut = make([]byte, 0, shape.numberOutputBytes)
	} else {
		e.numberOut = e.numberOut[:0]
	}
	if cap(e.negative) < shape.negativeBytes {
		e.negative = make([]byte, 0, shape.negativeBytes)
	} else {
		e.negative = e.negative[:0]
	}
	return nil
}
