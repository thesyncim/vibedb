package durable

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func fileStoreCheckedAdd(left, right int) (int, bool) {
	if left < 0 || right < 0 || left > math.MaxInt-right {
		return 0, false
	}
	return left + right, true
}

func fileStoreCheckedMul(left, right int) (int, bool) {
	if left < 0 || right < 0 || left != 0 && right > math.MaxInt/left {
		return 0, false
	}
	return left * right, true

}

func fileStoreSaturatingAdd(left, right int) int {
	if sum, ok := fileStoreCheckedAdd(left, right); ok {
		return sum
	}
	return math.MaxInt
}

func fileStoreSaturatingMul(left, right int) int {
	if product, ok := fileStoreCheckedMul(left, right); ok {
		return product
	}
	return math.MaxInt
}

func fileStoreSaturatingByteProduct(count, width int) uint64 {
	if count < 0 || width < 0 ||
		width != 0 && uint64(count) > math.MaxUint64/uint64(width) {
		return math.MaxUint64
	}
	return uint64(count) * uint64(width)
}

func fileStoreSaturatingByteAdd(left, right uint64) uint64 {
	if left > math.MaxUint64-right {
		return math.MaxUint64
	}
	return left + right
}

// batchMetadataBasePages is the worst-case non-overflow page reservation for
// one batched publication before its free-log fold grows past the
// single-document baseline. Each term names the structure it pays for:
//
//   - one rewritten primary leaf per document;
//   - the bounded structural primary path for every mutated key;
//   - rewritten term leaves and catalog paths for each configured exact index;
//   - the free log's fold ceiling.
//
// The alternate publication root has its own Batch buffer and is not part of
// this transaction-page reservation.
//
// It is deliberately a reservation and not an invariant. A pathological tree
// shape can exceed it, in which case the transaction's allocator refuses and
// Update returns ErrBatchTooLarge with nothing published; the caller retries
// with a smaller batch. Making it exact would require reserving for a
// ten-level directory over every key, which is hundreds of times the pages any
// real store uses.
func batchMetadataBasePages(o Options, indexes int) int {
	documents := o.MaxBatchDocuments
	// One rewritten leaf frame per document in the worst case, plus the bounded
	// parent-chain and free-set reservation the point path already sizes, plus,
	// per index, its rewritten term leaves and canonical root. The ordered-primary
	// batch computes its exact reservation at apply time; this is the conservative
	// commit-buffer cap.
	pages := fileStoreSaturatingAdd(
		documents, fileStorePrimaryBatchReservePages(documents),
	)
	if indexes != 0 {
		perIndex := fileStoreSaturatingAdd(documents, 2)
		pages = fileStoreSaturatingAdd(
			pages, fileStoreSaturatingMul(indexes, perIndex),
		)
	}
	return fileStoreSaturatingAdd(pages, fileStoreMetadataReservePages)
}

// fileStorePrimaryBatchReservePages sizes the ordinary atomic-batch
// staging arena without charging every edit for all sixteen theoretical tree
// levels. One edit can contribute a rewritten leaf, a branch, and a split
// output; the fixed point-mutation allowance covers root promotion and the
// empty-tree boundary.
//
// This is intentionally a practical reservation, not
// storeio.PageKeyTreeBatchPages' format-wide adversarial bound. A directory
// deep enough for widely scattered edits to exceed it fails the unpublished
// transaction with ErrBatchTooLarge, as documented by
// batchMetadataBasePages, and succeeds when the caller retries with a smaller
// atomic batch. Reserving the format-wide bound for the default 64-document
// batch would otherwise consume thousands of staging buffers for a mutation
// that normally publishes only a handful of pages.
func fileStorePrimaryBatchReservePages(edits int) int {
	if edits <= 0 {
		return 0
	}
	const fixed = fileStorePointPrimaryStagePages
	if edits > (math.MaxInt-fixed)/3 {
		return math.MaxInt
	}
	return 3*edits + fixed
}

func batchFreeFoldLimit(o Options, indexes int) int {
	// No fold can contain more segments than the complete segment index names.
	// Within that format bound, the batch's existing metadata reservation is a
	// conservative bound on how many independently placed pages it can retire
	// or consume from the free set.
	maxSegments := storeio.FreeLogMaxIndexPages *
		storeio.FreeIndexRecordCapacity(uint32(o.PageSize))
	return min(maxSegments, max(
		storeio.FreeLogMaxFoldSegments, batchMetadataBasePages(o, indexes),
	))
}

func batchMetadataPages(o Options, indexes int) int {
	base := batchMetadataBasePages(o, indexes)
	extra := batchFreeFoldLimit(o, indexes) - storeio.FreeLogMaxFoldSegments
	return fileStoreSaturatingAdd(base, extra)
}

const (
	// A point primary mutation has a sixteen-page maximum path. Root
	// promotion can stage two more pages, while delete compaction may retire
	// the selected page plus one sibling at every level: 2*16-1 = 31.
	// Keeping the staged and retired geometries separate avoids charging the
	// commit-buffer arena for immutable pages that only enter the reclaimer.
	fileStorePointPrimaryStagePages  = 18
	fileStorePointPrimaryRetirePages = 31

	// fileStoreMetadataReservePages is the fixed share of a transaction's page
	// reservation that is not proportional to the batch: the primary tree's
	// 18-page point ceiling, exact-index paths, and the
	// single-document free log's worst commit. A wider batch adds fold pages in
	// batchMetadataPages because it can dirty more free-image segments
	// atomically. Both geometries spend this baseline, which is why it is named
	// once rather than repeated as a literal in each.
	fileStoreMetadataReservePages = 55
)

// fileStoreTransactionExtentBytes converts a descriptor ceiling into a
// physical-byte ceiling by assigning the widest independently possible extent
// classes first. Maximum extents cover overflow, primary leaves, and exact
// pages. One global catalog root is 64 KiB. Each independently dirty primary
// bucket can then own four 8 KiB routing parents. Remaining free-log and state
// metadata are PageSize. Sharing or reusable placement can only reduce the
// resulting append span.
func fileStoreTransactionExtentBytes(
	totalPages, maximumExtentPages, routingParentPages, pageSize, maxPageSize int,
) uint64 {
	remaining := max(0, totalPages)
	take := func(want int) int {
		got := min(max(0, want), remaining)
		remaining -= got
		return got
	}
	root := take(1)
	maximum := take(maximumExtentPages)
	routing := take(routingParentPages)
	bytes := fileStoreSaturatingByteProduct(maximum, maxPageSize)
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(root, storeio.GlobalTabletCatalogRootBytes))
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(routing, storeio.GlobalTabletCatalogNodeBytes))
	return fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(remaining, pageSize))
}

// fileStoreTransactionResidentBytes charges maximum-size dirty frames only for
// page classes that can actually retain that width; every other descriptor is
// a base-page metadata frame. Unlike persisted extent accounting, this excludes
// alignment and routing-parent padding that never enters the resident cache.
func fileStoreTransactionResidentBytes(
	totalPages, maximumPages, pageSize, maxPageSize int,
) uint64 {
	maximum := min(max(0, maximumPages), max(0, totalPages))
	return fileStoreSaturatingByteAdd(
		fileStoreSaturatingByteProduct(maximum, maxPageSize),
		fileStoreSaturatingByteProduct(
			max(0, totalPages-maximum), pageSize,
		),
	)
}

// fileStoreBatchOverflowPages is the tight aggregate ceiling for overflow
// extents in one admitted batch. Producing P extents across N non-empty values
// needs at least 2N+(P-N)*payload admitted bytes: one non-empty key and the
// first value byte per chain, then a full payload for every additional extent.
// MaxBatchBytes bounds their aggregate bytes, while MaxDocumentBytes
// independently caps every chain.
// Inline admission can only reduce the result, so it is intentionally omitted.
func fileStoreBatchOverflowPages(
	documents, maxDocumentBytes, maxBatchBytes, payload int,
) int {
	if documents <= 0 || maxDocumentBytes <= 0 ||
		maxBatchBytes <= 0 || payload <= 0 {
		return 0
	}
	active := min(documents, maxBatchBytes/2)
	firstExtentBytes := 2 * active // one key byte + one value byte per chain
	byAggregateBytes := fileStoreSaturatingAdd(
		active, (maxBatchBytes-firstExtentBytes)/payload,
	)
	perDocument := 1 + (maxDocumentBytes-1)/payload
	return min(
		byAggregateBytes,
		fileStoreSaturatingMul(active, perDocument),
	)
}

// fileStoreMinimumDistinctKeyBytes is the exact minimum arena cost of count
// distinct, non-empty byte keys under maxKeyBytes. Ordered-primary keys are
// arbitrary bytes, so all 256 one-byte spellings are available before a
// second byte is required. A saturated result means the requested cardinality
// is not representable under the key-width bound.
func fileStoreMinimumDistinctKeyBytes(count, maxKeyBytes int) uint64 {
	if count <= 0 {
		return 0
	}
	if maxKeyBytes <= 0 {
		return math.MaxUint64
	}
	remaining := uint64(count)
	spellings := uint64(256)
	total := uint64(0)
	for width := 1; width <= maxKeyBytes && remaining != 0; width++ {
		take := min(remaining, spellings)
		total = fileStoreSaturatingByteAdd(
			total, fileStoreSaturatingByteProduct64(take, uint64(width)),
		)
		remaining -= take
		if spellings > math.MaxUint64/256 {
			spellings = math.MaxUint64
		} else {
			spellings *= 256
		}
	}
	if remaining != 0 {
		return math.MaxUint64
	}
	return total
}

func fileStoreSaturatingByteProduct64(left, right uint64) uint64 {
	if left == 0 || right == 0 {
		return 0
	}
	if left > math.MaxUint64/right {
		return math.MaxUint64
	}
	return left * right
}

func fileStoreOverflowValueExtentBytes(
	valueBytes, pageSize, maxPageSize int,
) uint64 {
	header := primaryOverflowPageOverhead
	payload := maxPageSize - header
	if valueBytes <= 0 || pageSize <= 0 || payload <= 0 {
		return 0
	}
	value := uint64(valueBytes)
	payloadBytes := uint64(payload)
	quantum := uint64(pageSize)
	full := (value - 1) / payloadBytes
	remainder := value - full*payloadBytes
	lastRaw := fileStoreSaturatingByteAdd(uint64(header), remainder)
	lastPadded := fileStoreSaturatingByteAdd(lastRaw, quantum-1)
	if lastPadded == math.MaxUint64 {
		return math.MaxUint64
	}
	last := lastPadded / quantum * quantum
	return fileStoreSaturatingByteAdd(
		fileStoreSaturatingByteProduct64(full, uint64(maxPageSize)), last,
	)
}

// fileStoreBatchOverflowExtentBytes bounds the exact cache-resident and
// physical bytes of every overflow extent in one admitted batch. It is a byte
// classification bound; fileStoreBatchOverflowPages remains the independent
// descriptor ceiling.
//
// For A active chains, admitted value bytes S are bounded by MaxBatchBytes
// minus the exact minimum bytes of A distinct non-empty keys, and by
// A*MaxDocumentBytes. Every value is at least InlineValueBytes+1. The exact
// maximum page count for that S starts with ceil((Inline+1)/payload) pages per
// chain, buys each chain's next page at its first boundary, then buys later
// pages at one full payload apiece. All non-final pages are full MaxPageSize
// extents. Therefore the complete byte sum is at most
//
//	S + pages*overflowHeaderBytes + A*(PageSize-1)
//
// and is PageSize-aligned. Only the final extent of each chain can carry
// rounding slack; charging it per page was the former amplification bug.
func fileStoreBatchOverflowExtentBytes(
	documents, maxKeyBytes, inlineValueBytes, maxDocumentBytes,
	maxBatchBytes, pageSize, maxPageSize int,
) uint64 {
	header := primaryOverflowPageOverhead
	payload := maxPageSize - header
	if documents <= 0 || maxKeyBytes <= 0 || inlineValueBytes < 0 ||
		maxDocumentBytes <= inlineValueBytes || maxBatchBytes <= 0 ||
		pageSize <= 0 || maxPageSize < pageSize || payload <= 0 {
		return 0
	}
	minimumValue := inlineValueBytes + 1
	minimumChainBytes := uint64(minimumValue) + 1 // at least one key byte
	activeLimit := documents
	if uint64(activeLimit) > uint64(maxBatchBytes)/minimumChainBytes {
		activeLimit = int(uint64(maxBatchBytes) / minimumChainBytes)
	}
	// A passing normalized transaction has fewer than 32,768 descriptors, so
	// this cold option-time loop is bounded. Hostile pre-normalized geometry
	// fails saturated rather than turning option validation into unbounded work.
	if activeLimit >= 32768 {
		return math.MaxUint64
	}
	p0 := 1 + (minimumValue-1)/payload
	pmax := 1 + (maxDocumentBytes-1)/payload
	maximum := uint64(0)
	for active := 1; active <= activeLimit; active++ {
		keyBytes := fileStoreMinimumDistinctKeyBytes(active, maxKeyBytes)
		if keyBytes == math.MaxUint64 || keyBytes >= uint64(maxBatchBytes) {
			break
		}
		valueBytes := min(
			uint64(maxBatchBytes)-keyBytes,
			fileStoreSaturatingByteProduct64(uint64(active), uint64(maxDocumentBytes)),
		)
		minimumValues := fileStoreSaturatingByteProduct64(
			uint64(active), uint64(minimumValue),
		)
		if valueBytes < minimumValues {
			continue
		}
		baselinePages := fileStoreSaturatingByteProduct64(uint64(active), uint64(p0))
		pages := baselinePages
		if pmax > p0 {
			extraBytes := valueBytes - minimumValues
			firstPageCost := uint64(p0)*uint64(payload) + 1 - uint64(minimumValue)
			firstPages := min(uint64(active), extraBytes/firstPageCost)
			pages = fileStoreSaturatingByteAdd(pages, firstPages)
			extraBytes -= firstPages * firstPageCost
			pageCapacity := fileStoreSaturatingByteProduct64(
				uint64(active), uint64(pmax-p0),
			)
			// Later pages are reachable only after every active chain has crossed
			// its cheaper first boundary. If not all crossed, the remainder is
			// smaller than firstPageCost <= payload and cannot buy a later page.
			if firstPages == uint64(active) && pages-baselinePages < pageCapacity {
				later := min(
					pageCapacity-firstPages,
					extraBytes/uint64(payload),
				)
				pages = fileStoreSaturatingByteAdd(pages, later)
			}
		}
		bound := valueBytes
		bound = fileStoreSaturatingByteAdd(bound,
			fileStoreSaturatingByteProduct64(pages, uint64(header)))
		bound = fileStoreSaturatingByteAdd(bound,
			fileStoreSaturatingByteProduct64(uint64(active), uint64(pageSize-1)))
		bound = bound / uint64(pageSize) * uint64(pageSize)
		allMaximum := fileStoreSaturatingByteProduct64(pages, uint64(maxPageSize))
		documentMaximum := fileStoreSaturatingByteProduct64(
			uint64(active), fileStoreOverflowValueExtentBytes(
				maxDocumentBytes, pageSize, maxPageSize,
			),
		)
		maximum = max(maximum, min(bound, min(allMaximum, documentMaximum)))
	}
	return maximum
}

func fileStoreTransactionResidentClassBytes(
	totalPages, overflowPages, maximumOtherPages, pageSize, maxPageSize int,
	overflowBytes uint64,
) uint64 {
	remaining := max(0, totalPages)
	overflow := min(max(0, overflowPages), remaining)
	remaining -= overflow
	maximum := min(max(0, maximumOtherPages), remaining)
	remaining -= maximum
	bytes := overflowBytes
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(maximum, maxPageSize))
	return fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(remaining, pageSize))
}

func fileStoreTransactionExtentClassBytes(
	totalPages, overflowPages, maximumOtherPages, routingParentPages,
	pageSize, maxPageSize int, overflowBytes uint64,
) uint64 {
	remaining := max(0, totalPages)
	overflow := min(max(0, overflowPages), remaining)
	remaining -= overflow
	root := min(1, remaining)
	remaining -= root
	maximum := min(max(0, maximumOtherPages), remaining)
	remaining -= maximum
	routing := min(max(0, routingParentPages), remaining)
	remaining -= routing
	bytes := overflowBytes
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(maximum, maxPageSize))
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(root, storeio.GlobalTabletCatalogRootBytes))
	bytes = fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(routing, storeio.GlobalTabletCatalogNodeBytes))
	return fileStoreSaturatingByteAdd(bytes,
		fileStoreSaturatingByteProduct(remaining, pageSize))
}

// fileStoreOverlayPhysicalDirtyBytes returns the largest page-aligned resident
// dirty window whose persisted image fits the caller-supplied physical budget.
// Each admitted dirty bucket can widen its four
// resident PageSize parents to their exact catalog extent classes. The search
// is option-time only and monotone; it preserves the independent descriptor
// bucket ceiling while preventing that physical padding from becoming a sparse
// collision gap beyond ResidentBytes.
func fileStoreOverlayPhysicalDirtyBytes(
	dirtyBytes, physicalBudget, physicalFixedBytes, minimumBucketBytes,
	parentExtentDelta uint64, bucketLimit, pageSize int,
) uint64 {
	if dirtyBytes == 0 || physicalBudget <= physicalFixedBytes ||
		minimumBucketBytes == 0 || bucketLimit <= 0 || pageSize <= 0 {
		return 0
	}
	quantum := uint64(pageSize)
	high := dirtyBytes / quantum
	low := uint64(0)
	for low < high {
		middle := low + (high-low+1)/2
		candidate := middle * quantum
		buckets := min(uint64(bucketLimit), candidate/minimumBucketBytes)
		physical := fileStoreSaturatingByteAdd(
			physicalFixedBytes, candidate,
		)
		physical = fileStoreSaturatingByteAdd(
			physical,
			fileStoreSaturatingByteProduct64(buckets, parentExtentDelta),
		)
		if physical <= physicalBudget {
			low = middle
		} else {
			high = middle - 1
		}
	}
	return low * quantum
}

// initialTablePhysicalFileEnd is the exact generation-one high-water for
// Create's empty ordered-primary graph. Keeping this derivation shared between
// option preflight and creation prevents a too-small sealed ceiling from
// touching the file before the builder discovers it cannot publish.
func initialTablePhysicalFileEnd(
	o normalizedFileStoreOptions,
) (uint64, error) {
	layout, err := storeio.MutableStoreLayout(uint32(o.PageSize))
	if err != nil {
		return 0, err
	}
	segments, ok := o.pageCatalog.SegmentCountFor(uint32(o.PageSize))
	if !ok || segments < 0 {
		return 0, fmt.Errorf(
			"%w: cannot derive initial table catalog geometry",
			ErrPhysicalCapacity,
		)
	}
	result := layout.DataStart + uint64(segments)*uint64(o.PageSize) +
		uint64(storeio.CommonPrimaryLeafNarrowBytes)
	if len(o.indexes) != 0 {
		result += uint64(o.PageSize) // empty exact-index root
	}
	return result, nil
}

const (
	// maxTableBuffers matches the durability device's own staging ceiling.
	// Buffer indexes are uint16 on the wire between the writer and the device.
	maxTableBuffers = 32768
	// defaultCommitDepth is how many worst-case transactions the shipped
	// staging pool holds at once. Depth is the quantity that matters, not the
	// buffer count: at depth one a serialized writer waits for its own
	// predecessor's durability fence before it may begin, so it pays one fence
	// per Put no matter what Durability or the group-commit knobs say.
	defaultCommitDepth = 4
	// defaultCommitStageBytes caps what that depth is allowed to cost. Without
	// it the pool would scale with MaxDocumentBytes, and a store configured for
	// 64 MiB documents would silently reserve half a gigabyte of staging. A
	// configuration whose single worst-case transaction already exceeds this
	// budget keeps the old depth-one geometry, which is the correct
	// degradation: it is the one that fits.
	defaultCommitStageBytes = 32 << 20
	// defaultBatchValueBytes keeps automatic and explicit mutation admission
	// bounded even when the table permits multi-megabyte documents.
	defaultBatchValueBytes = 16 << 20
)

// defaultBufferCount sizes the commit-buffer pool when the caller leaves
// BufferCount zero. It grows the smallest legal pool — a power of two strictly
// greater than one worst-case transaction — toward defaultCommitDepth
// transactions, stopping at the staging budget or the device ceiling.
func defaultBufferCount(maxTransactionPages, maxPageSize int) int {
	count := 1
	for count <= maxTransactionPages {
		count <<= 1
	}
	// maxTransactionPages+1 counts the alternate root buffer a transaction
	// reserves alongside its pages; leaving it out would size the pool a hair
	// short of the depth it claims to provide.
	target := defaultCommitDepth * (maxTransactionPages + 1)
	for count < target && count*2 <= maxTableBuffers &&
		uint64(count*2)*uint64(maxPageSize) <= defaultCommitStageBytes {
		count <<= 1
	}
	return count
}
