package durable

import (
	"math/bits"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/storemem"
)

const (
	// The record/hash window is deliberately wider than the distinct-bucket
	// directory: replacement-heavy workloads can accumulate many generations
	// across the same bounded set of dirty leaves before paying one fold. The
	// hash table remains at 50% load at the record ceiling.
	// A fold of a large table costs less per row the more rows wait for it,
	// because it rewrites each leaf once for all of them. The memory is mapped
	// on demand, so a table that few rows wait for uses little of it. The arena
	// is charged against Options.ResidentBytes.
	primaryUnifiedOverlayRecords = 262144
	primaryUnifiedOverlayBuckets = filePrimaryPendingParentLimit
	primaryUnifiedOverlayTable   = 524288
	// The bucket directory stays at <=50% load at the overlay's hard
	// distinct-bucket limit. Open addressing therefore gives the mutation and
	// scan lanes a bounded, allocation-free bucket lookup without the previous
	// record-window rescans (including the quadratic distinct-bucket census).
	primaryUnifiedOverlayBucketTable = 16384
	primaryUnifiedOverlayLeaves      = 8192
	// The arena is at most primaryUnifiedOverlayMax, and primaryUnifiedOverlaySmall
	// or a quarter of Options.ResidentBytes.
	primaryUnifiedOverlayMax   = 28 << 20
	primaryUnifiedOverlaySmall = 8 << 20

	// Generation-stamped direct hash-slot and compact typed scalar delta caches.
	// Both live in pointer-free slices initialized lazily with the overlay backing
	// (zero bytes for read-only tables, zero GC scan cost).
	primaryUnifiedOverlayDirectSlots     = 4096
	primaryUnifiedOverlayDirectMask      = primaryUnifiedOverlayDirectSlots - 1
	primaryUnifiedOverlayScalarSlots     = 1024
	primaryUnifiedOverlayScalarMask      = primaryUnifiedOverlayScalarSlots - 1
	primaryUnifiedOverlayScalarMaxProj   = 3
	primaryUnifiedOverlayScalarNameBytes = 40

	primaryUnifiedOverlayPut    = 1
	primaryUnifiedOverlayDelete = 2
)

// primaryUnifiedOverlayDirectSlot is a lock-free, pointer-free,
// generation-stamped direct hash-slot cache entry for the newest unfolded
// record published at hash&primaryUnifiedOverlayDirectMask.
//
// Updates are serialized by the writer and bracketed by a seqlock (seq odd
// while updating, even and non-zero when stable). Every field is accessed
// atomically so concurrent reads and updates are race-free. Because publish
// and publishBatch stamp the direct slot BEFORE advancing o.heads[headSlot],
// and because markFolded/markBucketFolded advance o.folds before retiring any
// record or directory entry (and o.folds never resets across recycles), a
// matching direct slot with o.folds == folds is authoritative for the key's
// newest unfolded record without re-reading o.heads[headSlot].
type primaryUnifiedOverlayDirectSlot struct {
	seq           atomic.Uint64
	hash          atomic.Uint64
	generation    atomic.Uint64
	folds         atomic.Uint64
	bucketKeyMeta atomic.Uint64 // bucket(32) | keyLen(16) | kind(8) | slot(8)
	keyOffValOff  atomic.Uint64 // keyOffset(32) | valueOff(32)
	valLenRecIdx  atomic.Uint64 // valueLen(32) | recIdx1(32)
	flags         atomic.Uint64 // bit 0: reservationWide
}

// primaryUnifiedOverlayScalarSlot caches up to one whereKey plus three
// projected pure-value scalar fields (Missing, Null, Bool, Int64) for one
// unfolded overlay record. Strictly pointer-free and seqlock-protected.
//
// Column names are packed little-endian into nameWords so lookups perform
// exact byte-for-byte verification in registers without allocations or Go
// string pointers.
type primaryUnifiedOverlayScalarSlot struct {
	seq           atomic.Uint64
	hash          atomic.Uint64
	generation    atomic.Uint64
	folds         atomic.Uint64
	bucketKeyMeta atomic.Uint64    // bucket(32) | keyLen(16) | projCount(8) | flags(8)
	keyOffRecIdx  atomic.Uint64    // keyOffset(32) | recIdx1(32)
	kindsLens     atomic.Uint64    // kind[0..3](32) | nameLen[0..3](32)
	intVals       [4]atomic.Uint64 // where + proj[0..2]
	nameWords     [5]atomic.Uint64 // 40 bytes packed inline column names
}

const (
	overlayScalarFlagWherePresent = 1 << 0
	overlayScalarFlagWhereFound   = 1 << 1
	overlayScalarFlagBoolShift    = 2
	overlayScalarFlagHasRaw       = 1 << 6
)

type primaryUnifiedOverlayDisposition uint8

const (
	primaryUnifiedOverlayMissing primaryUnifiedOverlayDisposition = iota
	primaryUnifiedOverlayValue
	primaryUnifiedOverlayDeleted
)

// primaryUnifiedOverlayRecord is one immutable replacement linked into the
// fixed overlay table. Offsets address overlay.arena; previous is a one-based
// record index. Fields are written completely before the head's atomic Store
// publishes the record to lock-free point readers.
type primaryUnifiedOverlayRecord struct {
	generation uint64
	hash       uint64
	previous   uint32
	// bucketPrevious links only records for this bucket. The global previous
	// chain remains the point-lookup hash chain; this second chain makes
	// per-bucket deltas, fold replay, scans, and version checks independent of
	// unrelated mutations in the same overlay window.
	bucketPrevious uint32
	bucket         uint32
	keyOffset      uint32
	valueOff       uint32
	valueLen       uint32
	rawDelta       int32
	keyLen         uint16
	countDelta     int8
	kind           uint8
	slot           uint8
	// reservationWide describes this key's final fold shape at generation.
	// Old records remain immutable for readers and recovery; the bucket-wide
	// aggregate is updated from the newest record per key, so a later certified
	// restore can retire an older tombstone's conservative wide reservation.
	reservationWide uint8
	// scalarPatch occupies the record's former six-byte tail padding. It is an
	// opaque, fail-closed certificate against the routed admitted leaf base.
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch
}

const primaryUnifiedOverlayRecordBytes = 56

var (
	_ [primaryUnifiedOverlayRecordBytes - int(unsafe.Sizeof(primaryUnifiedOverlayRecord{}))]byte
	_ [int(unsafe.Sizeof(primaryUnifiedOverlayRecord{})) - primaryUnifiedOverlayRecordBytes]byte
	_ [6 - int(unsafe.Sizeof(storeio.CommonPrimaryUnifiedScalarPatch{}))]byte
	_ [int(unsafe.Sizeof(storeio.CommonPrimaryUnifiedScalarPatch{})) - 6]byte
)

// primaryUnifiedOverlayBucket is one open-addressed directory entry. head is
// the publication word: head==0 means the slot is empty, and publish writes
// bucket plus the aggregates before storing head. The serialized writer owns
// updates, while atomics keep lock-free scans and online-index reconciliation
// race-free.
// The directory lives in an off-heap mapping that the garbage collector does
// not scan, so a bucket must hold no Go pointer.
type primaryUnifiedOverlayBucket struct {
	bucket         atomic.Uint32
	head           atomic.Uint32
	reservedBytes  atomic.Uint32
	fixedBytes     atomic.Uint32
	wideKeys       atomic.Int32
	rawBytes       atomic.Int64
	waitingBytes   atomic.Int64
	rows           atomic.Int32
	insertSlots    [4]atomic.Uint64
	usedSlots      [4]atomic.Uint64
	usedSlotsEpoch atomic.Uint64 // folded + 1; 0 means invalid/untracked
	// scalarBase/shape/hole bind the conservative compact fold envelope to one
	// immutable source leaf and one numeric column for the current pending epoch.
	// They are writer-owned admission metadata; no durable record grammar or
	// lock-free reader state depends on them.
	scalarBase       storeio.PageRef
	scalarShape      uint16
	scalarHole       uint16
	scalarFixedBytes uint32
	scalarSet        bool
	// Per-leaf fold state: records folded into this bucket's leaf page are
	// skipped for newer generations while older concurrent readers keep seeing
	// records up to their own generation. Cleared on full overlay recycle.
	// Boundaries past foldInline live in the overlay's bucketFoldOverflow.
	foldedGen  atomic.Uint64
	foldCount  atomic.Uint32
	foldInline [4]atomic.Uint64
	// multiSlot is set when a largeUnindexed bucket exceeds 256 distinct pending
	// keys in one overlay window. Readers and folds then deduplicate by full key
	// instead of the 256-entry uint8 slot table. Cleared only on full recycle so
	// older snapshot readers always observe it.
	multiSlot atomic.Bool
}

type primaryUnifiedOverlay struct {
	// start is the physical root generation the window began at. The window
	// holds the records of readers whose root is at least as new.
	start uint64
	// end is the root generation that replaced the window, and older the
	// window before it, while a reader may still need that one.
	end   uint64
	older atomic.Pointer[primaryUnifiedOverlay]

	records []primaryUnifiedOverlayRecord
	heads   []atomic.Uint32
	arena   []byte
	// backingBytes is the configured arena capacity even before a read-only
	// table performs its first mutation. backingOnce keeps the sizeable
	// record/hash/byte backing pay-for-use while preserving one immutable,
	// bounded allocation shape after publication starts.
	backingBytes int
	backingOnce  sync.Once
	closed       atomic.Bool
	// Only tables have a close barrier for epochs, leases and writers.
	tableOwned bool
	block      *storemem.Block
	// bucketCount belongs to the writer, but an atomic keeps the directory's
	// reset/publication protocol explicit alongside count and used.
	bucketCount atomic.Uint32
	// bucketLimit is the table's normalized runtime dirty-leaf bound. The
	// fixed directory is the 1,024-bucket maximum; explicit smaller
	// BufferCount or ResidentBytes configurations use only this prefix budget.
	bucketLimit uint32
	// dirtyByteLimit bounds the physical leaf extents plus conservative parent
	// allowance that one fold may stage inside ResidentBytes. Same-shape native
	// patch certificates reserve the routed extent's exact length; every other
	// mutation reserves maxLeafBytes and upgrades an existing bucket if needed.
	dirtyByteLimit uint64
	dirtyBytes     atomic.Uint64
	// inParts lets dirtyBytes pass dirtyByteLimit, for a table whose next
	// checkpoint can take several commits.
	inParts          bool
	waitingByteLimit uint64
	waitingBytes     atomic.Int64
	maxLeafBytes     uint32
	parentBytes      uint32

	// count and used publish initialized record/arena prefixes for stats and
	// fold-side traversal. The serialized writer owns reservations; readers
	// reach records only through heads.
	count atomic.Uint32
	used  atomic.Uint32
	// folded is the newest generation already represented by the durable leaf
	// base. Records remain readable until a reader-free publication can recycle
	// the arena; generations above folded are the next checkpoint's dirty set.
	folded atomic.Uint64
	// folds counts the calls that took records out of the bucket directory. A
	// reader of several leaves compares it to tell whether it missed some.
	folds atomic.Uint64
	// foldCount, foldInline, and foldOverflow record the strictly increasing
	// sequence of non-recycled fold boundaries since the last recycle. Only
	// folds that consumed at least one newer overlay record append a boundary,
	// so at most primaryUnifiedOverlayRecords boundaries accumulate between
	// recycles. A reader at generation G <= folded skips records at or below
	// the largest recorded boundary strictly less than G.
	foldCount     atomic.Uint32
	foldInline    [64]atomic.Uint64
	foldOverflow  atomic.Pointer[[]uint64]
	hasBucketFold atomic.Bool
	// bucketFoldOverflow holds, by directory slot, the fold boundaries that do
	// not fit in a bucket. It is allocated when the first bucket needs it.
	bucketFoldOverflow atomic.Pointer[[primaryUnifiedOverlayBucketTable]atomic.Pointer[[]uint64]]

	// Writer-owned prepareBatch scratch. One unpublished batch is live at a
	// time; abortBatch/publishBatch drop the prepared view, and the backing
	// stays so a warmed Update does not allocate per call.
	prepareBatchRecords   []primaryUnifiedOverlayBatchRecord
	prepareBatchBuckets   []primaryUnifiedOverlayBatchBucket
	prepareBatchHashes    []primaryUnifiedOverlayBatchHash
	prepareBatchKeys      []primaryUnifiedOverlayBatchKey
	prepareBatchEpoch     uint32
	prepareBatchBucketMap []uint64 // direct-indexed by directory slot: (epoch<<32)|(idx+1)
	prepareBatchHashMap   []uint64 // open-addressed by headSlot: (epoch<<32)|(idx+1)
	prepareBatchKeyMap    []uint64 // open-addressed by mutation.hash: (epoch<<32)|(idx+1)

	// Readers may probe an empty directory concurrently with the first
	// writer. Publish the immutable slice header before any bucket head.
	directoryReady atomic.Bool
	buckets        []primaryUnifiedOverlayBucket
	// bucketsUsed has a bit for every place in buckets that got a head since the
	// last full recycle, so that a visit of the waiting leaves costs what they
	// are and not what the directory could hold.
	bucketsUsed []atomic.Uint64

	// Pointer-free generation-stamped direct hash-slot and compact typed scalar
	// delta caches populated lazily in ensureBacking.
	directSlots []primaryUnifiedOverlayDirectSlot
	scalarSlots []primaryUnifiedOverlayScalarSlot

	// runs are the leaves whose waiting rows may need more than one leaf each.
	// The next fold cuts them before it folds the rest.
	runs waitingRuns

	// Writer-owned RAM-only split tracking for sync-journal multi-bucket
	// overlay bursts. Flushed to disk before any checkpoint/snapshot/close.
	ramSplits      []overlayRAMSplitTablet
	ramSplitActive atomic.Bool
	// partial is set from the first part of a checkpoint to its last commit. The
	// checkpoint needs that commit even when no more rows wait.
	partial atomic.Bool
	// ramSplitStart is the durable file end below which no pending split leaf
	// lives. Every leaf at or above it exists only in memory.
	ramSplitStart uint64
	// ramSplitLeaves names every leaf the pending splits wrote, the newest
	// last. It only grows until a flush drops it, so a live snapshot keeps the
	// slice as it was at its cut.
	ramSplitLeaves []ramSplitLeaf
}

type ramSplitLeaf struct {
	bucket storeio.BucketID
	ref    storeio.PageRef
}

type primaryUnifiedOverlayPrepared struct {
	index         uint32
	usedAfter     uint32
	headSlot      uint32
	bucketSlot    uint32
	reservedBytes uint32
	fixedBytes    uint32
	wideKeys      int32
	dirtyAfter    uint64
	newBucket     bool
}

// primaryUnifiedOverlayBatchMutation is the fully resolved input to one
// checkpoint-group row-overlay preparation. The caller has already proved that
// the key is an existing inline row and that the final leaf shape remains
// within the compact geometry envelope. Every mutation in a batch receives the
// same generation; the private cursors below are what make that safe.
type primaryUnifiedOverlayBatchMutation struct {
	bucket          storeio.BucketID
	hash            uint64
	key             []byte
	value           []byte
	rawDelta        int
	countDelta      int
	kind            uint8
	stableSlot      uint8
	fixedLeafBytes  uint32
	reservationWide bool
	// leafPayload, if not 0, is the size of the stored leaf's payload. The
	// overlay then reserves a bound on the folded leaf instead of
	// fixedLeafBytes.
	leafPayload int
	// sharedSlot marks a row whose stableSlot another key of the leaf may have.
	sharedSlot  bool
	scalarPatch storeio.CommonPrimaryUnifiedScalarPatch
	scalarBase  storeio.PageRef
	scalarShape int
	scalarHole  int
}

type primaryUnifiedOverlayBatchRecord struct {
	headSlot   uint32
	bucketSlot uint32
}

type primaryUnifiedOverlayBatchHash struct {
	slot uint32
	head uint32
}

type primaryUnifiedOverlayBatchKey struct {
	bucket storeio.BucketID
	hash   uint64
	key    []byte
	wide   bool
}

type primaryUnifiedOverlayBatchBucket struct {
	bucket           uint32
	slot             uint32
	head             uint32
	baseReserved     uint32
	reservedBytes    uint32
	fixedBytes       uint32
	wideKeys         int32
	rawBytes         int64
	rows             int32
	waitingDelta     int64
	waitingBytes     int64
	leafPayload      int
	insertSlots      [4]uint64
	usedSlots        [4]uint64
	newBucket        bool
	multiSlot        bool
	scalarBase       storeio.PageRef
	scalarShape      uint16
	scalarHole       uint16
	scalarFixedBytes uint32
	scalarSet        bool
}

// primaryUnifiedOverlayBatchPrepared owns a contiguous, unpublished record and
// arena suffix. No reader can reach either suffix until publishBatch installs
// the final count, bucket heads, and hash heads. abortBatch simply abandons
// those private cursors; a later prepare may overwrite the suffix safely.
type primaryUnifiedOverlayBatchPrepared struct {
	records      []primaryUnifiedOverlayBatchRecord
	buckets      []primaryUnifiedOverlayBatchBucket
	hashes       []primaryUnifiedOverlayBatchHash
	countAfter   uint32
	usedAfter    uint32
	dirtyAfter   uint64
	waitingDelta int64
	generation   uint64
	live         bool
}

type primaryUnifiedOverlayBucketInfo struct {
	slot        uint32
	found       bool
	active      bool
	rawBytes    int
	waiting     int64
	rows        int
	insertSlots [4]uint64
}

type primaryUnifiedOverlayStats struct {
	capacityBytes     uint64
	arenaBytes        uint64
	logicalDirtyBytes uint64
	reservedFoldBytes uint64
	retainedRecords   uint64
	dirtyBuckets      uint64
	dirtyBucketLimit  uint64
	dirtyByteLimit    uint64
}

const (
	primaryUnifiedOverlayMaxInt64 = int64(^uint64(0) >> 1)
	primaryUnifiedOverlayMinInt64 = -primaryUnifiedOverlayMaxInt64 - 1
	primaryUnifiedOverlayMaxInt32 = int64(^uint32(0) >> 1)
	primaryUnifiedOverlayMinInt32 = -primaryUnifiedOverlayMaxInt32 - 1
)

func boolToUint8(v bool) uint8 {
	if v {
		return 1
	}
	return 0
}

func addPrimaryUnifiedOverlayInt64(value int64, delta int) (int64, bool) {
	d := int64(delta)
	if d > 0 && value > primaryUnifiedOverlayMaxInt64-d {
		return 0, false
	}
	if d < 0 && value < primaryUnifiedOverlayMinInt64-d {
		return 0, false
	}
	return value + d, true
}

func addPrimaryUnifiedOverlayInt32(value int32, delta int) (int32, bool) {
	d := int64(delta)
	if d > 0 && int64(value) > primaryUnifiedOverlayMaxInt32-d {
		return 0, false
	}
	if d < 0 && int64(value) < primaryUnifiedOverlayMinInt32-d {
		return 0, false
	}
	return int32(int64(value) + d), true
}

func newLazyPrimaryUnifiedOverlay(
	bytes, bucketLimit int,
	dirtyByteLimit uint64,
	maxLeafBytes, parentBytes uint32,
) *primaryUnifiedOverlay {
	if bytes <= 0 || bucketLimit <= 0 ||
		bucketLimit > primaryUnifiedOverlayBuckets ||
		dirtyByteLimit == 0 || maxLeafBytes == 0 || parentBytes == 0 ||
		uint64(maxLeafBytes)+uint64(parentBytes) > uint64(^uint32(0)) {
		return nil
	}
	waitingLimit := uint64(bytes) * 3 / 4
	if minLimit := uint64(maxLeafBytes) * 4; minLimit > waitingLimit && minLimit <= uint64(bytes) {
		waitingLimit = minLimit
	}
	if waitingLimit == 0 {
		waitingLimit = uint64(bytes)
	}
	return &primaryUnifiedOverlay{
		backingBytes:     bytes,
		bucketLimit:      uint32(bucketLimit),
		dirtyByteLimit:   dirtyByteLimit,
		waitingByteLimit: waitingLimit,
		maxLeafBytes:     maxLeafBytes,
		parentBytes:      parentBytes,
	}
}

func (o *primaryUnifiedOverlay) ensureBacking() {
	if o == nil || o.closed.Load() {
		return
	}
	o.backingOnce.Do(func() {
		if o.closed.Load() {
			return
		}
		// A single demand-paged mapping keeps the same admission limits and
		// touches only the record and byte prefixes the table actually uses.
		// Keep standalone overlays and a failed optional mapping on the heap.
		const headsAt = primaryUnifiedOverlayRecords * primaryUnifiedOverlayRecordBytes
		const bucketsAt = headsAt + primaryUnifiedOverlayTable*int(unsafe.Sizeof(atomic.Uint32{}))
		const usedAt = bucketsAt + primaryUnifiedOverlayBucketTable*int(unsafe.Sizeof(primaryUnifiedOverlayBucket{}))
		const arenaAt = usedAt + primaryUnifiedOverlayBucketTable/8
		if o.tableOwned && o.backingBytes <= int(^uint(0)>>1)-arenaAt {
			if block, err := storemem.Allocate(arenaAt + o.backingBytes); err == nil {
				data := block.Bytes()
				o.block = block
				o.records = unsafe.Slice((*primaryUnifiedOverlayRecord)(unsafe.Pointer(&data[0])), primaryUnifiedOverlayRecords)
				o.heads = unsafe.Slice((*atomic.Uint32)(unsafe.Pointer(&data[headsAt])), primaryUnifiedOverlayTable)
				o.buckets = unsafe.Slice((*primaryUnifiedOverlayBucket)(unsafe.Pointer(&data[bucketsAt])), primaryUnifiedOverlayBucketTable)
				o.bucketsUsed = unsafe.Slice((*atomic.Uint64)(unsafe.Pointer(&data[usedAt])), primaryUnifiedOverlayBucketTable/64)
				o.arena = data[arenaAt:]
				o.directSlots = make([]primaryUnifiedOverlayDirectSlot, primaryUnifiedOverlayDirectSlots)
				o.scalarSlots = make([]primaryUnifiedOverlayScalarSlot, primaryUnifiedOverlayScalarSlots)
				o.directoryReady.Store(true)
				return
			}
		}
		o.records = make([]primaryUnifiedOverlayRecord, primaryUnifiedOverlayRecords)
		o.heads = make([]atomic.Uint32, primaryUnifiedOverlayTable)
		o.buckets = make([]primaryUnifiedOverlayBucket, primaryUnifiedOverlayBucketTable)
		o.bucketsUsed = make([]atomic.Uint64, primaryUnifiedOverlayBucketTable/64)
		o.arena = make([]byte, o.backingBytes)
		o.directSlots = make([]primaryUnifiedOverlayDirectSlot, primaryUnifiedOverlayDirectSlots)
		o.scalarSlots = make([]primaryUnifiedOverlayScalarSlot, primaryUnifiedOverlayScalarSlots)
		o.directoryReady.Store(true)
	})
}

// Close releases the overlay's backing memory (off-heap block or heap slices)
// and prevents any future lazy allocation. Idempotent and safe to retry if
// block.Close returns an error.
func (o *primaryUnifiedOverlay) Close() error {
	return o.releaseBacking()
}

func (o *primaryUnifiedOverlay) releaseBacking() error {
	if o == nil {
		return nil
	}
	// Mark closed and synchronize with any in-flight ensureBacking so a lazy
	// overlay cannot allocate a fresh off-heap block after releaseBacking.
	o.closed.Store(true)
	o.backingOnce.Do(func() {})
	o.directoryReady.Store(false)
	if o.block != nil {
		if err := o.block.Close(); err != nil {
			// Retain o.block and views so callers can retry Close/releaseBacking
			// without leaking the mapping.
			return err
		}
		o.block = nil
	}
	o.buckets, o.bucketsUsed = nil, nil
	o.records, o.heads, o.arena = nil, nil, nil
	o.directSlots = nil
	o.scalarSlots = nil
	o.prepareBatchRecords = nil
	o.prepareBatchBuckets = nil
	o.prepareBatchHashes = nil
	o.prepareBatchKeys = nil
	o.prepareBatchBucketMap = nil
	o.prepareBatchHashMap = nil
	o.prepareBatchKeyMap = nil
	o.foldOverflow.Store(nil)
	o.bucketFoldOverflow.Store(nil)
	o.ramSplits = nil
	o.ramSplitLeaves = nil
	o.ramSplitActive.Store(false)
	o.partial.Store(false)
	o.bucketCount.Store(0)
	o.dirtyBytes.Store(0)
	o.waitingBytes.Store(0)
	o.count.Store(0)
	o.used.Store(0)
	return nil
}

func (o *primaryUnifiedOverlay) capacityBytes() int {
	if o == nil {
		return 0
	}
	return o.backingBytes
}

func primaryUnifiedOverlayTargetBytes(
	pageSize, maxKeyBytes, inlineValueBytes int,
) int {
	if pageSize <= 0 || maxKeyBytes <= 0 || inlineValueBytes <= 0 {
		return 0
	}
	target := primaryUnifiedOverlayRecords * (maxKeyBytes + inlineValueBytes)
	target = min(target, primaryUnifiedOverlayMax)
	target = max(target, 64<<10)
	return (target + pageSize - 1) / pageSize * pageSize
}

func (o *primaryUnifiedOverlay) stats() primaryUnifiedOverlayStats {
	if o == nil {
		return primaryUnifiedOverlayStats{}
	}
	resident := uint64(o.used.Load())
	result := primaryUnifiedOverlayStats{
		capacityBytes:     uint64(o.capacityBytes()),
		arenaBytes:        resident,
		retainedRecords:   uint64(o.count.Load()),
		dirtyBuckets:      uint64(o.bucketCount.Load()),
		reservedFoldBytes: o.dirtyBytes.Load(),
		dirtyBucketLimit:  uint64(o.bucketLimit),
		dirtyByteLimit:    o.dirtyByteLimit,
	}
	if o.hasPending() {
		// DirtyBytes is cache-style logical residency. The conservative physical
		// fold reservation is exported separately as dirtyBytes.
		result.logicalDirtyBytes = resident
	}
	return result
}

func (o *primaryUnifiedOverlay) hasPending() bool {
	if o == nil {
		return false
	}
	return o.bucketCount.Load() != 0 || o.ramSplitActive.Load() || o.partial.Load()
}

// foldedLeafBytes bounds the image of a leaf after a fold: its waiting rows as
// they are, and the stored ones, which may compress worse beside them. Most
// leaves are far smaller than the largest one, and reserving that for each
// makes a checkpoint write a few leaves with a few new rows. parentBytes is a
// multiple of the page size.
func (o *primaryUnifiedOverlay) foldedLeafBytes(payload int, waiting int64) uint32 {
	extent, ok := primaryUnifiedOverlayFoldExtent(
		2*payload+int(waiting)+primaryUnifiedFoldSlackBytes, o.parentBytes, o.maxLeafBytes,
	)
	if !ok {
		return o.maxLeafBytes
	}
	return extent
}

// primaryUnifiedFoldSlackBytes covers a leaf's directories.
const primaryUnifiedFoldSlackBytes = 4 << 10

// dirtyBytesExceed reports whether a checkpoint can't write that many bytes.
func (o *primaryUnifiedOverlay) dirtyBytesExceed(dirty uint64) bool {
	return dirty > o.dirtyByteLimit && !o.inParts
}

func (o *primaryUnifiedOverlay) waitingBytesExceeded() bool {
	if o == nil || o.waitingByteLimit == 0 {
		return false
	}
	return o.waitingBytes.Load() >= int64(o.waitingByteLimit)
}

func (o *primaryUnifiedOverlay) nearFull() bool {
	if o == nil {
		return false
	}
	if int(o.count.Load()) >= len(o.records)*3/4 {
		return true
	}
	if len(o.arena) > 0 && int(o.used.Load()) >= len(o.arena)*3/4 {
		return true
	}
	return o.waitingBytesExceeded()
}

func primaryUnifiedOverlayBucketHash(bucket storeio.BucketID) uint32 {
	// Bucket identities carry tablet bits above the local-id field, so masking
	// their low bits directly would collide corresponding leaves from every
	// tablet. This integer finalizer folds all 32 bits before the power-of-two
	// table mask.
	value := uint32(bucket)
	value ^= value >> 16
	value *= 0x7feb352d
	value ^= value >> 15
	value *= 0x846ca68b
	value ^= value >> 16
	return value
}

// usedBuckets visits the places of the directory that got a head since the last
// full recycle.
func (o *primaryUnifiedOverlay) usedBuckets(yield func(slot int) bool) {
	for i := range o.bucketsUsed {
		for word := o.bucketsUsed[i].Load(); word != 0; word &= word - 1 {
			if !yield(i<<6 + bits.TrailingZeros64(word)) {
				return
			}
		}
	}
}

// setBucketHead publishes the newest record of a leaf.
func (o *primaryUnifiedOverlay) setBucketHead(slot, head uint32) {
	if used, bit := &o.bucketsUsed[slot>>6], uint64(1)<<(slot&63); used.Load()&bit == 0 {
		used.Or(bit)
	}
	o.buckets[slot].head.Store(head)
}

// leafLimit is how many leaves may wait for one checkpoint.
func (o *primaryUnifiedOverlay) leafLimit() uint32 {
	if o.inParts {
		return primaryUnifiedOverlayLeaves
	}
	return o.bucketLimit
}

// bucketSlot returns the matching directory slot, or the first empty slot.
// Entries are never deleted individually: markFolded clears the whole table,
// so encountering an empty slot proves the bucket is absent.
func (o *primaryUnifiedOverlay) bucketSlot(
	bucket storeio.BucketID,
) (slot uint32, found bool) {
	if o == nil || !o.directoryReady.Load() {
		return 0, false
	}
	mask := uint32(primaryUnifiedOverlayBucketTable - 1)
	slot = primaryUnifiedOverlayBucketHash(bucket) & mask
	for range primaryUnifiedOverlayBucketTable {
		entry := &o.buckets[slot]
		if entry.head.Load() == 0 && entry.foldedGen.Load() == 0 {
			return slot, false
		}
		if entry.bucket.Load() == uint32(bucket) {
			return slot, true
		}
		slot = (slot + 1) & mask
	}
	return 0, false
}

// pendingBucketInfo resolves a bucket's directory slot and live pending
// aggregates in one probe so Put/Delete do not repeat bucketSlot four times.
func (o *primaryUnifiedOverlay) pendingBucketInfo(
	bucket storeio.BucketID,
) primaryUnifiedOverlayBucketInfo {
	if o == nil {
		return primaryUnifiedOverlayBucketInfo{}
	}
	slot, found := o.bucketSlot(bucket)
	info := primaryUnifiedOverlayBucketInfo{slot: slot, found: found}
	if !found {
		return info
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= o.folded.Load() {
		return info
	}
	info.active = true
	info.rawBytes = int(entry.rawBytes.Load())
	info.waiting = entry.waitingBytes.Load()
	info.rows = int(entry.rows.Load())
	for i := range info.insertSlots {
		info.insertSlots[i] = entry.insertSlots[i].Load()
	}
	return info
}

func (o *primaryUnifiedOverlay) pendingBucketHead(
	bucket storeio.BucketID, folded uint64,
) uint32 {
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0
	}
	head := o.buckets[slot].head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= folded {
		return 0
	}
	return head
}

func (o *primaryUnifiedOverlay) pendingBucket(bucket storeio.BucketID) bool {
	if o == nil {
		return false
	}
	return o.pendingBucketHead(bucket, o.folded.Load()) != 0
}

// bucketVersion is the generation of the newest visible row-overlay record
// for bucket. It is a per-leaf reconciliation token: an unchanged durable
// PageRef is not enough to prove an online-index scan is current because
// VCS1 replaces rows in this append-only overlay between checkpoints.
func (o *primaryUnifiedOverlay) bucketVersion(
	bucket storeio.BucketID, generation uint64,
) uint64 {
	if o == nil {
		return 0
	}
	folded := o.folded.Load()
	head := o.pendingBucketHead(bucket, folded)
	for head != 0 {
		record := &o.records[head-1]
		if record.generation <= folded {
			break
		}
		if record.generation <= generation {
			return record.generation
		}
		head = record.bucketPrevious
	}
	return 0
}

func (o *primaryUnifiedOverlay) pendingBucketDeltas(
	bucket storeio.BucketID,
) (rawBytes, rows int) {
	if o == nil {
		return 0, 0
	}
	folded := o.folded.Load()
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0, 0
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= folded {
		return 0, 0
	}
	return int(entry.rawBytes.Load()), int(entry.rows.Load())
}

// scalarColumnForBatch returns the one numeric shape/hole bound retained for a
// pending bucket. A base-ref mismatch means the routed immutable leaf changed
// underneath the pending epoch and the caller must re-enter the complete COW
// path; it is never safe to reuse the old envelope against a new PageRef.
func (o *primaryUnifiedOverlay) scalarColumnForBatch(
	bucket storeio.BucketID, base storeio.PageRef,
) (shape, hole int, fixedBytes uint32, bound, compatible bool) {
	if o == nil {
		return 0, 0, 0, false, true
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0, 0, 0, false, true
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= o.folded.Load() {
		return 0, 0, 0, false, true
	}
	if !entry.scalarSet {
		return 0, 0, 0, false, true
	}
	if entry.scalarBase != base || entry.scalarFixedBytes == 0 {
		return 0, 0, 0, false, false
	}
	return int(entry.scalarShape), int(entry.scalarHole),
		entry.scalarFixedBytes, true, true
}

// pendingInsertSlots returns every slot claimed by an overlay-native insert
// since the last fold. Deleted insert slots deliberately remain reserved until
// the fold so a different key cannot claim the same stable slot while an old
// generation may still resolve the first key through the overlay.
func (o *primaryUnifiedOverlay) pendingInsertSlots(
	bucket storeio.BucketID,
) (occupied [4]uint64) {
	if o == nil {
		return occupied
	}
	folded := o.folded.Load()
	slot, found := o.bucketSlot(bucket)
	if !found {
		return occupied
	}
	entry := &o.buckets[slot]
	head := entry.head.Load()
	if head == 0 || int(head) > len(o.records) ||
		o.records[head-1].generation <= folded {
		return occupied
	}
	for i := range occupied {
		occupied[i] = entry.insertSlots[i].Load()
	}
	return occupied
}

func (o *primaryUnifiedOverlay) pendingInsertSlotOccupied(
	bucket storeio.BucketID, slot uint8,
) bool {
	occupied := o.pendingInsertSlots(bucket)
	return occupied[slot>>6]&(uint64(1)<<uint(slot&63)) != 0
}

// chooseLargeUnindexedSlot assigns an overlay-local identity for a wide
// unindexed leaf. Up to 256 distinct keys per bucket receive collision-free
// uint8 slots on the fast bitmap path; beyond 256 keys the bucket switches to
// multiSlot (key-deduplicated on fold/scan) so hot largeUnindexed leaves keep
// absorbing writes across the full overlay window instead of forcing early folds.
func (o *primaryUnifiedOverlay) chooseLargeUnindexedSlot(
	bucket storeio.BucketID, hash uint64,
) (uint8, bool) {
	if slot, ok := o.chooseLargeUnindexedSlotWithAdditional(
		bucket, hash, [4]uint64{},
	); ok {
		return slot, true
	}
	if o == nil {
		return 0, false
	}
	bucketSlot, found := o.bucketSlot(bucket)
	if !found || o.buckets[bucketSlot].head.Load() == 0 ||
		o.count.Load() >= uint32(len(o.records)) {
		return 0, false
	}
	o.buckets[bucketSlot].multiSlot.Store(true)
	return uint8(hash), true
}

// chooseLargeUnindexedSlotWithAdditional is the batch form of the large
// unindexed identity allocator. additional contains slots selected earlier in
// the same unpublished batch; the published overlay history is still scanned
// so collisions remain stable across retries and folds.
func (o *primaryUnifiedOverlay) chooseLargeUnindexedSlotWithAdditional(
	bucket storeio.BucketID, hash uint64, additional [4]uint64,
) (uint8, bool) {
	if o == nil {
		return 0, false
	}
	used := additional
	folded := o.folded.Load()
	bucketSlot, found := o.bucketSlot(bucket)
	records := o.records
	recordsLen := uint32(len(records))
	bucket32 := uint32(bucket)
	if found {
		entry := &o.buckets[bucketSlot]
		if head := entry.head.Load(); head != 0 {
			if head > recordsLen {
				return 0, false
			}
			record := &records[head-1]
			if record.bucket == bucket32 && record.generation > folded {
				if entry.usedSlotsEpoch.Load() == folded+1 && entry.head.Load() == head {
					used[0] |= entry.usedSlots[0].Load()
					used[1] |= entry.usedSlots[1].Load()
					used[2] |= entry.usedSlots[2].Load()
					used[3] |= entry.usedSlots[3].Load()
				} else {
					for head != 0 {
						if head > recordsLen {
							return 0, false
						}
						rec := &records[head-1]
						if rec.bucket != bucket32 || rec.generation <= folded {
							break
						}
						used[rec.slot>>6] |= uint64(1) << uint(rec.slot&63)
						if rec.bucketPrevious >= head {
							return 0, false
						}
						head = rec.bucketPrevious
					}
				}
			}
		}
	}
	start := uint8(hash)
	startWord := int(start >> 6)
	startBit := uint(start & 63)
	if w := ^used[startWord] >> startBit; w != 0 {
		return uint8((startWord << 6) + int(startBit) + bits.TrailingZeros64(w)), true
	}
	for step := 1; step < len(used); step++ {
		wordIdx := (startWord + step) & (len(used) - 1)
		if w := ^used[wordIdx]; w != 0 {
			return uint8((wordIdx << 6) + bits.TrailingZeros64(w)), true
		}
	}
	if startBit != 0 {
		mask := (uint64(1) << startBit) - 1
		if w := ^used[startWord] & mask; w != 0 {
			return uint8((startWord << 6) + bits.TrailingZeros64(w)), true
		}
	}
	return 0, false
}

// bucketFoldedGen returns the bucket's newest folded generation, or 0.
func (o *primaryUnifiedOverlay) bucketFoldedGen(bucket storeio.BucketID) uint64 {
	if o == nil || !o.hasBucketFold.Load() {
		return 0
	}
	slot, found := o.bucketSlot(bucket)
	if !found {
		return 0
	}
	return o.buckets[slot].foldedGen.Load()
}
