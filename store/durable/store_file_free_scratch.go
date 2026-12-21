package durable

import (
	"math"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/store"
)

// fileFreeScratch is the pointer-free free-set planner arena. Keeping all four
// slices in one fixed block avoids placing multi-megabyte, differently lived
// objects in Go's size-class heap for every table.
type fileFreeScratch struct {
	fenced []storeio.FreeExtent
	image  []storeio.FreeExtent
	ranges [][2]int
	order  []freeFoldSlot
}

type fileFreeScratchLayout struct {
	fencedAt, fencedCount uintptr
	imageAt, imageCount   uintptr
	rangesAt, rangesCount uintptr
	orderAt, orderCount   uintptr
	bytes                 uintptr
}

func checkedFileFreeScratchCounts(
	foldLimit, imagePerPage, freeSetLimit, maxRetired, maxTransaction int,
) (fenced, image int, ok bool) {
	foldExtents, ok := checkedFileFreeScratchProduct(foldLimit, imagePerPage)
	if !ok {
		return 0, 0, false
	}
	common, ok := checkedFileFreeScratchSum(
		foldExtents,
		maxRetired,
		maxTransaction,
		fileStorePointPrimaryRetirePages,
		1,
		storeio.FreeLogMaxChainPages,
		storeio.FreeLogMaxIndexPages,
		foldLimit,
	)
	if !ok {
		return 0, 0, false
	}
	image, ok = checkedFileFreeScratchSum(common, freeSetLimit)
	return common, image, ok
}

func checkedFileFreeScratchProduct(left, right int) (int, bool) {
	if left < 0 || right < 0 || left != 0 && right > math.MaxInt/left {
		return 0, false
	}
	return left * right, true
}

func checkedFileFreeScratchSum(parts ...int) (int, bool) {
	total := 0
	for _, part := range parts {
		if part < 0 || part > math.MaxInt-total {
			return 0, false
		}
		total += part
	}
	return total, true
}

func newFileFreeScratch(
	fencedCount, imageCount, rangesCount, orderCount int,
) (*storemem.Block, fileFreeScratch, error) {
	layout, ok := planFileFreeScratch(
		fencedCount, imageCount, rangesCount, orderCount,
	)
	if !ok || layout.bytes > uintptr(math.MaxInt) {
		return nil, fileFreeScratch{}, store.ErrCheckpointTooLarge
	}
	block, err := storemem.Allocate(int(layout.bytes))
	if err != nil {
		return nil, fileFreeScratch{}, err
	}
	bytes := block.Bytes()
	scratch := fileFreeScratch{
		fenced: fileFreeScratchSlice[storeio.FreeExtent](
			bytes, layout.fencedAt, layout.fencedCount,
		),
		image: fileFreeScratchSlice[storeio.FreeExtent](
			bytes, layout.imageAt, layout.imageCount,
		),
		ranges: fileFreeScratchSlice[[2]int](
			bytes, layout.rangesAt, layout.rangesCount,
		),
		order: fileFreeScratchSlice[freeFoldSlot](
			bytes, layout.orderAt, layout.orderCount,
		),
	}
	return block, scratch, nil
}

func planFileFreeScratch(
	fencedCount, imageCount, rangesCount, orderCount int,
) (fileFreeScratchLayout, bool) {
	var layout fileFreeScratchLayout
	var ok bool
	layout.fencedAt, layout.fencedCount, ok = layout.appendRegion(
		fencedCount,
		unsafe.Sizeof(storeio.FreeExtent{}),
		unsafe.Alignof(storeio.FreeExtent{}),
	)
	if !ok {
		return fileFreeScratchLayout{}, false
	}
	layout.imageAt, layout.imageCount, ok = layout.appendRegion(
		imageCount,
		unsafe.Sizeof(storeio.FreeExtent{}),
		unsafe.Alignof(storeio.FreeExtent{}),
	)
	if !ok {
		return fileFreeScratchLayout{}, false
	}
	layout.rangesAt, layout.rangesCount, ok = layout.appendRegion(
		rangesCount,
		unsafe.Sizeof([2]int{}),
		unsafe.Alignof([2]int{}),
	)
	if !ok {
		return fileFreeScratchLayout{}, false
	}
	layout.orderAt, layout.orderCount, ok = layout.appendRegion(
		orderCount,
		unsafe.Sizeof(freeFoldSlot{}),
		unsafe.Alignof(freeFoldSlot{}),
	)
	if !ok {
		return fileFreeScratchLayout{}, false
	}
	return layout, true
}

func fileFreeScratchSlice[T any](bytes []byte, at, count uintptr) []T {
	if count == 0 {
		return nil
	}
	return unsafe.Slice(
		(*T)(unsafe.Pointer(unsafe.SliceData(bytes[at:]))),
		int(count),
	)
}

const (
	// fileFreeScratchInitialFenced and fileFreeScratchInitialImage size the
	// initial lazy off-heap fold arena tier (~160 KiB instead of 4.5-8 MiB) so
	// lightly written tables pay minimal off-heap RAM while heavy churn
	// doubles smoothly up to the full configured MaxRetiredExtents ceiling.
	fileFreeScratchInitialFenced = 2048
	fileFreeScratchInitialImage  = 4096
)

// ensureFreeScratchCapacityLocked lazily allocates (or grows) the off-heap
// free-log planner block under c.writer before a fold, segment promotion, or
// hole-punch sweep borrows it. Any superseded block is detached and closed
// cleanly so Close and Stats accounting stay leak-free and exact.
func (c *Table) ensureFreeScratchCapacityLocked(
	minFenced, minImage int,
) error {
	// Synthetic unit-test Tables without planned off-heap capacity manage
	// their own heap slices directly.
	if c.freeFencedCapacity == 0 && c.freeImageScratchCapacity == 0 {
		return nil
	}
	if c.freeScratchBlock != nil &&
		cap(c.freeFenced) >= minFenced &&
		cap(c.freeImageScratch) >= minImage {
		return nil
	}
	targetFenced := max(
		min(c.freeFencedCapacity, fileFreeScratchInitialFenced),
		cap(c.freeFenced)*2,
		minFenced,
	)
	if c.freeFencedCapacity > 0 && targetFenced > c.freeFencedCapacity &&
		minFenced <= c.freeFencedCapacity {
		targetFenced = c.freeFencedCapacity
	}
	targetImage := max(
		min(c.freeImageScratchCapacity, fileFreeScratchInitialImage),
		cap(c.freeImageScratch)*2,
		minImage,
	)
	if c.freeImageScratchCapacity > 0 && targetImage > c.freeImageScratchCapacity &&
		minImage <= c.freeImageScratchCapacity {
		targetImage = c.freeImageScratchCapacity
	}
	block, scratch, err := newFileFreeScratch(
		targetFenced, targetImage, c.freeFoldLimit, c.freeMaxSegments,
	)
	if err != nil {
		return err
	}
	if c.freeScratchBlock != nil {
		old := c.freeScratchBlock
		c.freeScratchBlock = nil
		c.freeFenced = nil
		c.freeImageScratch = nil
		c.freeFoldRanges = nil
		c.freeFoldOrder = nil
		_ = old.Close()
	}
	c.freeScratchBlock = block
	c.freeFenced = scratch.fenced[:0]
	c.freeImageScratch = scratch.image[:0]
	c.freeFoldRanges = scratch.ranges[:0]
	c.freeFoldOrder = scratch.order[:0]
	return nil
}

func (layout *fileFreeScratchLayout) appendRegion(count int, size, alignment uintptr) (uintptr, uintptr, bool) {
	if count < 0 || size == 0 || alignment == 0 {
		return 0, 0, false
	}
	mask := alignment - 1
	if layout.bytes > ^uintptr(0)-mask {
		return 0, 0, false
	}
	at := (layout.bytes + mask) &^ mask
	if uintptr(count) > (^uintptr(0)-at)/size {
		return 0, 0, false
	}
	layout.bytes = at + uintptr(count)*size
	return at, uintptr(count), true
}

type writerElement interface {
	storeio.FreeSegment | storeio.FreeExtent | storeio.PageRef | storeio.ReuseEdit | storeio.FreeDelta | [2]uint64 | bool
}

// Writer regions share the lifetime of the table's reusable extent block.
// Only pointer-free elements can live in this demand-paged allocation.
type writerRegion[T writerElement] struct {
	at, count uintptr
}

func reserveWriterRegion[T writerElement](layout *fileFreeScratchLayout, count int) writerRegion[T] {
	var v T
	at, n, ok := layout.appendRegion(count, unsafe.Sizeof(v), unsafe.Alignof(v))
	if !ok {
		// Poison the layout so the final MaxInt check rejects the whole plan.
		layout.bytes = ^uintptr(0)
	}
	return writerRegion[T]{at, n}
}

func (r writerRegion[T]) empty(arena []byte) []T {
	return fileFreeScratchSlice[T](arena, r.at, r.count)[:0]
}
