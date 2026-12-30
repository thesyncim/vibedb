package durable

import (
	"math"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storemem"
	"github.com/thesyncim/vibedb/pkg/storeio"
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

func appendTypedRegion[T any](layout *fileFreeScratchLayout, count int) (at, n uintptr, ok bool) {
	var zero T
	return layout.appendRegion(count, unsafe.Sizeof(zero), unsafe.Alignof(zero))
}

func planFileFreeScratch(
	fencedCount, imageCount, rangesCount, orderCount int,
) (fileFreeScratchLayout, bool) {
	var layout fileFreeScratchLayout
	var ok bool
	if layout.fencedAt, layout.fencedCount, ok = appendTypedRegion[storeio.FreeExtent](&layout, fencedCount); !ok {
		return fileFreeScratchLayout{}, false
	}
	if layout.imageAt, layout.imageCount, ok = appendTypedRegion[storeio.FreeExtent](&layout, imageCount); !ok {
		return fileFreeScratchLayout{}, false
	}
	if layout.rangesAt, layout.rangesCount, ok = appendTypedRegion[[2]int](&layout, rangesCount); !ok {
		return fileFreeScratchLayout{}, false
	}
	if layout.orderAt, layout.orderCount, ok = appendTypedRegion[freeFoldSlot](&layout, orderCount); !ok {
		return fileFreeScratchLayout{}, false
	}
	return layout, true
}

func freeScratchGrowthTarget(capacity, initial, current, needed int) int {
	target := max(min(capacity, initial), current*2, needed)
	if capacity > 0 && target > capacity && needed <= capacity {
		return capacity
	}
	return target
}

func fileFreeScratchSlice[T any](bytes []byte, at, count uintptr) []T {
	if count == 0 {
		return nil
	}
	var zero T
	size := unsafe.Sizeof(zero)
	align := unsafe.Alignof(zero)
	tail := bytes[at:]
	if size != 0 && (at%align != 0 || uintptr(len(tail))/size < count) {
		panic("vibedb: free scratch slice alignment or bounds invariant")
	}
	return unsafe.Slice(
		(*T)(unsafe.Pointer(unsafe.SliceData(tail))),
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

func (c *Table) ensureFreeScratchCapacityLocked(
	minFenced, minImage int,
) error {
	if c.freeFencedCapacity == 0 && c.freeImageScratchCapacity == 0 {
		return nil
	}
	if c.freeScratchBlock != nil &&
		cap(c.freeFenced) >= minFenced &&
		cap(c.freeImageScratch) >= minImage {
		return nil
	}
	targetFenced := freeScratchGrowthTarget(c.freeFencedCapacity, fileFreeScratchInitialFenced, cap(c.freeFenced), minFenced)
	targetImage := freeScratchGrowthTarget(c.freeImageScratchCapacity, fileFreeScratchInitialImage, cap(c.freeImageScratch), minImage)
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
