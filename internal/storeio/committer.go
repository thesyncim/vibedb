package storeio

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/coremesh"
)

const (
	defaultCommitQueueSlots = 64
	defaultCommitGroupLimit = 32
	// MaxCommitDescriptors is the fixed upper bound on the committer's retained
	// page-descriptor arena. Store integrations use the same bound while sizing
	// adaptive transaction windows so option normalization cannot select a wider
	// batch than NewCommitter can represent.
	MaxCommitDescriptors = 1 << 20
	maxCommitDescriptors = MaxCommitDescriptors
	maxCommitCoalesce    = time.Second
	// frameNativeCommitBuffers cover one alternate root plus the maximum
	// journal/patch working set with spare producer/worker overlap. Immutable
	// transaction data pages live in PageCache and do not consume this arena.
	frameNativeCommitBuffers = 16
)

var (
	// ErrBatchState reports use of a free, aborted, or already-published batch.
	ErrBatchState = errors.New("vibedb: Store persistence batch is not owned")
	// ErrTooManyPages reports a transaction larger than its configured bounded
	// page-descriptor capacity.
	ErrTooManyPages = errors.New("vibedb: Store persistence batch has too many pages")
	// ErrGenerationOrder reports a persistence generation that does not advance
	// the preceding published generation.
	ErrGenerationOrder = errors.New("vibedb: Store persistence generation is not increasing")
	// ErrCheckpointRequired reports bounded buffered-visible staging pressure.
	// The caller must checkpoint the generations it has already published
	// before retrying. No rejected batch has been accepted or made visible.
	ErrCheckpointRequired  = errors.New("vibedb: Store buffered checkpoint required")
	ErrPublicationConflict = errors.New("vibedb: Store conditional publication conflict")
)

// CommitterOptions fixes automatic persistence queue memory. Descriptor
// backing is allocated for each claimed batch slot on its first Begin and
// reused at that slot's bounded high-water mark, so a read-only opener does
// not materialize a write queue it never uses and small batches do not pay for
// the configured maximum.
type CommitterOptions struct {
	// FrameNativeStaging declares that WriteTransaction data pages are backed
	// by PageCache frames. It lets NewCommitter cap the Device arena to
	// the fixed root/journal/patch working set. Generic Batch callers that need
	// page buffers leave it false.
	FrameNativeStaging bool
	// QueueSlots bounds reader-visible generations awaiting persistence. Zero
	// selects 64 and explicit values are rounded up to a power of two.
	QueueSlots int
	// MaxPagesPerBatch bounds changed data/directory pages in one generation;
	// the alternate root uses one additional buffer. Zero uses every Device
	// buffer except one.
	MaxPagesPerBatch int
	// GroupLimit bounds adjacent generations collapsed into one durable root.
	// Zero selects 32. Grouping never crosses the available buffer/page scratch,
	// and in practice that scratch and the arrival rate bind long before this
	// cap does.
	GroupLimit int
	// CoalesceDelay is the maximum time the background worker waits after the
	// first queued generation for adjacent publications to arrive. Publication
	// itself remains immediate; zero preserves eager durability. The wait is
	// skipped when nothing is queued and a caller is already blocked in Wait,
	// because that caller's acknowledgement is what the delay would be charged
	// to and it cannot produce the neighbour being waited for.
	CoalesceDelay time.Duration
	// PublicationObserver runs synchronously at the single successful root-
	// publication boundary, after admission/capacity checks and before the
	// generation becomes visible. Descriptor is borrowed for the callback.
	PublicationObserver func(generation uint64, descriptor []byte) error
	// MaterializationDamageGranule explicitly qualifies the largest complete
	// sector a power loss may damage. Zero disables canonical in-place
	// materialization. A non-zero value must be supported by the journal codec;
	// callers must obtain it from the storage stack rather than infer it from
	// logical or filesystem block sizes.
	MaterializationDamageGranule uint32
	// ManualCheckpoint retains accepted copy-on-write generations in the
	// bounded staging pool until Flush or Close requests one physical commit.
	// It is the persistence boundary for buffered-visible stores: Publish
	// performs no device operation, and exhausted staging returns
	// ErrCheckpointRequired instead of waiting on a worker that has not been
	// authorized to write.
	ManualCheckpoint bool
	// prewriteGenerationWatermark preserves the caller's requested grouping
	// pulse before manual checkpoints widen GroupLimit to the complete queue.
	prewriteGenerationWatermark int
	// PinCore optionally pins the committer worker's OS thread to the named
	// CPU core on Linux via runtimeopt.PinCore. A nil pointer leaves thread
	// affinity unchanged.
	PinCore *int
	// WakeByRingFD, when non-nil, is invoked with the worker's io_uring file
	// descriptor to wake the committer ring without a channel lock. Returning
	// a non-nil error falls back to the buffered wake channel. When the ring
	// descriptor is unavailable (non-Linux or portable backend), RingFD
	// returns -1 and WakeByRingFD is not called.
	WakeByRingFD func(ringFD int) error
}

func (o CommitterOptions) normalized(bufferCount int) (CommitterOptions, error) {
	if o.QueueSlots == 0 {
		o.QueueSlots = defaultCommitQueueSlots
	}
	if o.QueueSlots < 1 || o.QueueSlots > 1<<16 {
		return CommitterOptions{}, fmt.Errorf("%w: queue slots %d", ErrInvalidWrite, o.QueueSlots)
	}
	o.QueueSlots = nextPowerOfTwo(o.QueueSlots)
	if o.MaxPagesPerBatch == 0 {
		o.MaxPagesPerBatch = bufferCount - 1
	}
	if o.MaxPagesPerBatch < 0 || o.MaxPagesPerBatch >= bufferCount {
		return CommitterOptions{}, fmt.Errorf("%w: max pages %d for %d buffers", ErrTooManyPages, o.MaxPagesPerBatch, bufferCount)
	}
	if o.MaxPagesPerBatch != 0 && o.QueueSlots > maxCommitDescriptors/o.MaxPagesPerBatch {
		return CommitterOptions{}, fmt.Errorf("%w: %d descriptor slots", ErrTooManyPages, uint64(o.QueueSlots)*uint64(o.MaxPagesPerBatch))
	}
	if o.GroupLimit == 0 {
		o.GroupLimit = min(defaultCommitGroupLimit, o.QueueSlots)
	}
	if o.GroupLimit < 1 || o.GroupLimit > o.QueueSlots {
		return CommitterOptions{}, fmt.Errorf("%w: group limit %d", ErrInvalidWrite, o.GroupLimit)
	}
	if o.CoalesceDelay < 0 || o.CoalesceDelay > maxCommitCoalesce {
		return CommitterOptions{}, fmt.Errorf("%w: coalesce delay %s", ErrInvalidWrite, o.CoalesceDelay)
	}
	if o.MaterializationDamageGranule != 0 &&
		(o.MaterializationDamageGranule < MaterializationJournalMinSectorSize ||
			o.MaterializationDamageGranule&(o.MaterializationDamageGranule-1) != 0 ||
			o.MaterializationDamageGranule > MaterializationJournalMaxData) {
		return CommitterOptions{}, fmt.Errorf(
			"%w: materialization damage granule %d",
			ErrInvalidWrite, o.MaterializationDamageGranule,
		)
	}
	if o.ManualCheckpoint {
		if o.MaterializationDamageGranule != 0 {
			return CommitterOptions{}, fmt.Errorf(
				"%w: manual checkpoint with canonical materialization",
				ErrInvalidWrite,
			)
		}
		o.prewriteGenerationWatermark = o.GroupLimit/2 + 1
		// A requested checkpoint is one root cut, not a sequence of partially
		// durable logical generations. Every retained batch therefore belongs
		// to the same maximal group.
		o.GroupLimit = o.QueueSlots
		o.CoalesceDelay = 0
	}
	return o, nil
}

func nextPowerOfTwo(value int) int {
	value--
	value |= value >> 1
	value |= value >> 2
	value |= value >> 4
	value |= value >> 8
	value |= value >> 16
	if ^uint(0)>>32 != 0 {
		value |= value >> 32
	}
	return value + 1
}

type commitFailure struct{ err error }

type committerCallbacks struct {
	failed  func(error)
	durable func(uint64)
}

const (
	batchFree uint32 = iota
	batchOwned
	batchPublished
)

// Batch is one reusable persistence generation owned by the Committer's
// single producer. Its descriptor and buffer-index storage grows only while
// this slot is exclusively owned by Begin and remains at that slot's bounded
// high-water mark after publication or Abort. After publication or Abort, it
// is invalid until Begin returns that slot again.
type Batch struct {
	committer                     *Committer
	pages                         []Write
	bufferIndexes                 []uint32
	root                          Write
	rootGeneration                uint64
	rootFileEnd                   uint64
	journal                       Write
	journalSequence               uint64
	journalSlot                   uint32
	journalCapsuleChecksum        uint32
	materializationPatchCount     uint16
	materializationTargetMask     uint8
	materializationPatchChecksums [MaterializationJournalMaxPatches]uint32
	materialized                  bool
	dataBufferCount               uint16
	generation                    uint64
	index                         uint32
	state                         atomic.Uint32
	publicationDescriptor         []byte
	expectedPreviousGeneration    uint64
	conditionalPublication        bool
}

// ensureDescriptorStorage grows one exclusively claimed batch slot to the
// requested descriptor and buffer-index reservation. The caller must hold the
// slot returned by freeBatches and must not call this for a published batch.
// Keeping the slices on the slot, rather than in one QueueSlots-wide arena,
// avoids making every queue slot pay for MaxPagesPerBatch. The extra two index
// entries are the root and the optional materialization journal.
func (b *Batch) ensureDescriptorStorage(pageCount, bufferedPageCount int) {
	if cap(b.pages) < pageCount {
		b.pages = make([]Write, pageCount)
	} else {
		b.pages = b.pages[:pageCount]
	}
	indexCount := bufferedPageCount + 2
	if cap(b.bufferIndexes) < indexCount {
		b.bufferIndexes = make([]uint32, indexCount)
	} else {
		b.bufferIndexes = b.bufferIndexes[:indexCount]
	}
}

// SetPublicationDescriptor attaches a canonical logical mutation batch to the
// next publication. The slice is borrowed until Publish or Abort.
func (b *Batch) SetPublicationDescriptor(descriptor []byte) error {
	if b == nil || b.state.Load() != batchOwned || len(descriptor) == 0 {
		return ErrBatchState
	}
	b.publicationDescriptor = descriptor
	return nil
}

func (b *Batch) SetExpectedPreviousGeneration(generation uint64) error {
	if b == nil || b.state.Load() != batchOwned || generation == 0 {
		return ErrBatchState
	}
	b.expectedPreviousGeneration = generation
	b.conditionalPublication = true
	return nil
}

// ResizePages returns unused trailing page buffers before publication. It is
// useful when a bounded copy-on-write operation reserves its worst-case tree
// height before it knows whether a split or prune is required. A batch cannot
// grow after Begin; every retained page must still be initialized with
// SetPage.
func (b *Batch) ResizePages(pageCount int) error {
	if b == nil || b.state.Load() != batchOwned || b.materialized ||
		pageCount < 0 || pageCount > len(b.pages) {
		return ErrBatchState
	}
	releaseStart := min(pageCount, int(b.dataBufferCount))
	releaseEnd := int(b.dataBufferCount)
	released := b.bufferIndexes[:releaseEnd-releaseStart]
	for i := range released {
		released[i] = uint32(b.pages[releaseStart+i].Buffer)
	}
	b.committer.freeBuffers.pushN(released)
	for i := pageCount; i < len(b.pages); i++ {
		b.pages[i] = Write{}
	}
	b.pages = b.pages[:pageCount]
	if b.dataBufferCount > uint16(pageCount) {
		b.dataBufferCount = uint16(pageCount)
	}
	return nil
}

// Abort returns every buffer and descriptor without publishing the batch.
func (b *Batch) Abort() error {
	if b == nil || b.state.Load() != batchOwned {
		return ErrBatchState
	}
	b.committer.release(b)
	return nil
}

// CommitterStats is a lock-free snapshot of automatic persistence progress.
type CommitterStats struct {
	Backend                     Backend
	PublishedGeneration         uint64
	DurableGeneration           uint64
	FallbackGeneration          uint64
	QueuedGenerations           uint64
	DeviceCommits               uint64
	CommittedBatches            uint64
	MaterializedBatches         uint64
	MaterializationJournalBytes uint64
	MaterializationTargetBytes  uint64
	// MaterializationBarriers reports completed durability fences. Patch-only
	// batches complete with two; hybrids containing unjournaled COW pages
	// complete with three.
	MaterializationBarriers uint64
	// MaterializationFullWriteBytes counts immutable copy-on-write pages
	// published in the same data phase as journal-covered canonical patches.
	// Keeping this separate from TargetBytes exposes the exact split between
	// newly allocated data and in-place bytes.
	MaterializationFullWriteBytes uint64
	LargestGroup                  uint32
	SupersededRootWrites          uint64
	SupersededRootBytes           uint64
	// SupersededPageWrites counts buffered copy-on-write pages proved
	// unreachable before their checkpoint and therefore omitted from device
	// submission. TailWitnessWrites are equally unreachable pages retained
	// solely because their write is still needed to extend the file through
	// the newest published FileEnd.
	SupersededPageWrites uint64
	// MergedGenerations counts manual publications coalesced into the
	// previous unauthorized descriptor instead of taking a queue slot.
	MergedGenerations   uint64
	SupersededPageBytes uint64
	TailWitnessWrites   uint64
	TailWitnessBytes    uint64
	// PrewrittenPageWrites/Bytes count sealed frame-native pages written
	// opportunistically while a manual-checkpoint worker was otherwise idle.
	// They exclude barriers and roots and therefore do not advance durability.
	PrewrittenPageWrites uint64
	PrewrittenPageBytes  uint64
	// DeviceBytes counts every payload byte handed to the Device: pre-writes,
	// checkpoint data pages, and the alternate root. It is the
	// write-amplification number: dividing it by CommittedBatches gives bytes
	// per published generation, which is what makes a directory-shape,
	// grouping, or pre-write change visible. File length cannot substitute,
	// because copy-on-write reuses retired extents and so stops growing long
	// before amplification does.
	DeviceBytes uint64
}

// Committer turns synchronous Device commits into automatic asynchronous
// persistence. One serialized Store writer is the producer; one private
// background worker is the consumer and sole Device owner. Readers never load
// Committer state.
type Committer struct {
	deviceOptions DeviceOptions
	options       CommitterOptions
	device        Device

	buffers      [][]byte
	bufferSize   int
	bufferCount  int
	freeBuffers  *indexPool
	freeBatches  *indexPool
	batches      []Batch
	observerMu   sync.RWMutex
	observer     func(uint64, []byte) error
	producerSeen []uint64

	freeBuffersVal      indexPool
	freeBatchesVal      indexPool
	waitCond            sync.Cond
	initDone            sync.WaitGroup
	initResult          committerInit
	batchInline         [1]Batch
	batchPagesInline    [16]Write
	batchIndexesInline  [18]uint32
	groupScratchInline  [1]*Batch
	producerSeenInline  [1]uint64
	commitScratchInline [16]Write

	ingress     *coremesh.MPSC[*Batch]
	peeked      *Batch
	pending     []*Batch
	pendingMask uint64
	pendingCap  uint64
	pinCore     int
	pinCoreSet  bool
	ringFD      atomic.Int64
	wakeFDMu    sync.RWMutex
	wakeFD      atomic.Int64
	wakeOps     ringWakeOps
	wakeRing    *ringDevice
	stopClosed  atomic.Bool
	// manualMu protects producer-side pending-page supersession against a
	// concurrent checkpoint cut and worker release. Automatic durability never
	// takes it.
	manualMu    sync.Mutex
	pendingRoot *Batch
	head        atomic.Uint64
	tail        atomic.Uint64
	wake        chan struct{}
	stop        chan struct{}
	done        chan struct{}
	closeOnce   sync.Once
	closing     atomic.Bool
	workerWait  atomic.Uint32
	publishers  atomic.Uint32

	published atomic.Uint64
	durable   atomic.Uint64
	settled   atomic.Uint64
	fallback  atomic.Uint64
	// checkpointThrough is the newest manually buffered generation a Flush or
	// Close has authorized the worker to persist.
	checkpointThrough atomic.Uint64
	// nextRootSlot is the physical superblock page opposite the last durable
	// root. The worker advances it only after the root fence succeeds. This is
	// deliberately independent of generation parity: a grouped commit can
	// publish generation N+2 directly over durable generation N.
	nextRootSlot      atomic.Uint32
	largestGroup      atomic.Uint32
	slotFileEnd       [superblockCopies]atomic.Uint64
	failure           atomic.Pointer[commitFailure]
	callbacks         atomic.Pointer[committerCallbacks]
	frameCache        atomic.Pointer[PageCache]
	failed            chan struct{}
	failureNotified   chan struct{}
	failureNotifyOnce sync.Once
	failOnce          sync.Once

	waitMu sync.Mutex
	wait   *sync.Cond

	commitScratch                      []Write
	groupPageLimit                     int
	groupScratch                       []*Batch
	deviceCommits                      atomic.Uint64
	batchesDone                        atomic.Uint64
	materializedDone                   atomic.Uint64
	materializationJournalBytes        atomic.Uint64
	materializationTargetBytes         atomic.Uint64
	materializationFullWriteBytes      atomic.Uint64
	materializationBarriers            atomic.Uint64
	supersededRootWrites               atomic.Uint64
	supersededRootBytes                atomic.Uint64
	supersededPageWrites               atomic.Uint64
	mergedGenerations                  atomic.Uint64
	supersededPageBytes                atomic.Uint64
	tailWitnessWrites                  atomic.Uint64
	tailWitnessBytes                   atomic.Uint64
	prewrittenPageWrites               atomic.Uint64
	prewrittenPageBytes                atomic.Uint64
	prewriteDisabled                   atomic.Bool
	prewritePulseDone                  atomic.Bool
	deviceBytes                        atomic.Uint64
	materializationNextSequence        atomic.Uint64
	materializationNextSlot            atomic.Uint32
	materializationPublished           atomic.Bool
	materializationRecoveryInitialized atomic.Bool
	backend                            Backend
	observerRequiresDescriptor         bool
	// waiters counts callers blocked in Wait. It distinguishes the two writers
	// that group commit must treat differently: one whose Put has already
	// returned, for whom a coalescing window costs nothing, and one still
	// blocked on this exact fence, for whom the window is added latency it can
	// never recover.
	waiters atomic.Int64
}

type committerInit struct{ err error }

type deviceOpener func(*os.File, DeviceOptions) (Device, error)

// NewCommitter starts a bounded background writer over file. Construction
// waits until the selected Device and every reusable buffer are ready.
func NewCommitter(file *os.File, deviceOptions DeviceOptions, options CommitterOptions) (*Committer, error) {
	return newCommitter(file, deviceOptions, options, OpenDevice)
}

// NewCommitterWithDevice is NewCommitter with a caller-supplied Device opener.
// It exists so durability crash tests can interpose a fault-injecting Device
// between the committer and the platform backend; a nil opener falls back to
// the platform Device. Production uses NewCommitter.
func NewCommitterWithDevice(
	file *os.File, deviceOptions DeviceOptions, options CommitterOptions,
	open func(*os.File, DeviceOptions) (Device, error),
) (*Committer, error) {
	if open == nil {
		open = OpenDevice
	}
	return newCommitter(file, deviceOptions, options, open)
}

func newCommitter(file *os.File, deviceOptions DeviceOptions, options CommitterOptions, open deviceOpener) (*Committer, error) {
	normalizedDevice, err := deviceOptions.normalized()
	if err != nil {
		return nil, err
	}
	normalizedCommitter, err := options.normalized(normalizedDevice.BufferCount)
	if err != nil {
		return nil, err
	}
	if normalizedCommitter.MaterializationDamageGranule != 0 &&
		uint32(normalizedDevice.BufferSize)%normalizedCommitter.MaterializationDamageGranule != 0 {
		return nil, fmt.Errorf(
			"%w: buffer size %d is not a multiple of materialization damage granule %d",
			ErrInvalidWrite, normalizedDevice.BufferSize,
			normalizedCommitter.MaterializationDamageGranule,
		)
	}
	arenaDevice := normalizedDevice
	if normalizedCommitter.FrameNativeStaging {
		arenaDevice.BufferCount = min(
			normalizedDevice.BufferCount, frameNativeCommitBuffers,
		)
	}
	c := &Committer{
		deviceOptions:   arenaDevice,
		options:         normalizedCommitter,
		bufferSize:      normalizedDevice.BufferSize,
		bufferCount:     arenaDevice.BufferCount,
		pendingCap:      uint64(normalizedCommitter.QueueSlots),
		wake:            make(chan struct{}, 1),
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
		failed:          make(chan struct{}),
		failureNotified: make(chan struct{}),
		groupPageLimit:  normalizedDevice.BufferCount,
	}
	initIndexPool(&c.freeBuffersVal, arenaDevice.BufferCount)
	c.freeBuffers = &c.freeBuffersVal
	initIndexPool(&c.freeBatchesVal, normalizedCommitter.QueueSlots)
	c.freeBatches = &c.freeBatchesVal
	if normalizedCommitter.QueueSlots == len(c.batchInline) {
		c.batches = c.batchInline[:]
		if normalizedCommitter.MaxPagesPerBatch <= len(c.batchPagesInline) {
			c.batches[0].pages = c.batchPagesInline[:0]
			c.batches[0].bufferIndexes = c.batchIndexesInline[:0]
		}
	} else {
		c.batches = make([]Batch, normalizedCommitter.QueueSlots)
	}
	seenWords := (arenaDevice.BufferCount + 63) / 64
	if seenWords <= len(c.producerSeenInline) {
		c.producerSeen = c.producerSeenInline[:seenWords]
	} else {
		c.producerSeen = make([]uint64, seenWords)
	}
	commitCap := min(initialCommitWrites, normalizedDevice.BufferCount)
	if commitCap <= len(c.commitScratchInline) {
		c.commitScratch = c.commitScratchInline[:0]
	} else {
		c.commitScratch = make([]Write, 0, commitCap)
	}
	c.observer = normalizedCommitter.PublicationObserver
	if normalizedCommitter.ManualCheckpoint {
		c.pending = make([]*Batch, normalizedCommitter.QueueSlots)
		c.pendingMask = uint64(normalizedCommitter.QueueSlots - 1)
	} else {
		c.ingress = coremesh.NewMPSC[*Batch](normalizedCommitter.QueueSlots)
	}
	if normalizedCommitter.PinCore != nil {
		c.pinCore = *normalizedCommitter.PinCore
		c.pinCoreSet = true
	}
	c.ringFD.Store(-1)
	c.wakeFD.Store(-1)
	groupCapacity := normalizedCommitter.GroupLimit
	if normalizedCommitter.ManualCheckpoint {
		// A manual checkpoint is one exact root cut. Buffered alternate-root
		// supersession makes every older descriptor unreachable, so the worker
		// must drain the authorized cut under its newest root even when the
		// ordinary automatic group limit is smaller.
		groupCapacity = normalizedCommitter.QueueSlots
	}
	if groupCapacity <= len(c.groupScratchInline) {
		c.groupScratch = c.groupScratchInline[:0]
	} else {
		c.groupScratch = make([]*Batch, 0, groupCapacity)
	}
	c.waitCond.L = &c.waitMu
	c.wait = &c.waitCond
	c.materializationNextSequence.Store(1)
	for i := range c.batches {
		batch := &c.batches[i]
		batch.committer = c
		batch.index = uint32(i)
	}
	c.initDone.Add(1)
	go c.run(file, open)
	c.initDone.Wait()
	if c.initResult.err != nil {
		return nil, c.initResult.err
	}
	return c, nil
}

// PublishedGeneration returns the newest generation accepted by Publish.
func (c *Committer) PublishedGeneration() uint64 {
	if c == nil {
		return 0
	}
	return c.published.Load()
}

// SetPublicationObserver changes the pre-visibility observer. Callers must
// externally exclude producers while installing or removing it; publication
// holds the read side through the callback so removal waits for an in-flight
// capture to finish.
func (c *Committer) SetPublicationObserver(observer func(uint64, []byte) error) error {
	if c == nil || c.closing.Load() {
		return ErrClosed
	}
	c.observerMu.Lock()
	c.observer = observer
	c.observerRequiresDescriptor = false
	c.observerMu.Unlock()
	return nil
}

// SetRequiredPublicationObserver is the migration-capture form: every root
// source must attach a canonical descriptor or publication fails closed.
func (c *Committer) SetRequiredPublicationObserver(observer func(uint64, []byte) error) error {
	if observer == nil {
		return fmt.Errorf("%w: required publication observer", ErrInvalidWrite)
	}
	if c == nil || c.closing.Load() {
		return ErrClosed
	}
	c.observerMu.Lock()
	c.observer = observer
	c.observerRequiresDescriptor = true
	c.observerMu.Unlock()
	return nil
}

// DurableGeneration returns the newest generation whose root passed the final
// data-integrity barrier.
func (c *Committer) DurableGeneration() uint64 {
	if c == nil {
		return 0
	}
	return c.durable.Load()
}

// settleFrameFence releases every cache frame that a published generation
// still holds dirty and that persistence alone can release. It is the writer's
// explicit barrier when a frame-native reservation finds no span.
//
// A self-driving committer persists every published generation without being
// asked, so the writer waits for the newest one: Wait returns only after the
// durable callback ran and the batch's frames dropped their write pins, which
// is the point at which MarkDurable makes them eviction candidates. The caller
// is the single writer and is mid-transaction, so nothing newer can be
// published while it waits and the wait is bounded by one commit.
//
// A manual committer persists only what a checkpoint authorizes, and the
// table owns that decision along with the fences it needs first. Waiting
// here would park the writer on a worker that is deliberately asleep, so that
// lane only refreshes the mark for what is already durable and leaves any
// remaining pressure to the table's checkpoint path.
func (c *Committer) settleFrameFence(cache *PageCache) error {
	if c == nil || cache == nil {
		return ErrInvalidWrite
	}
	if !c.options.ManualCheckpoint {
		if err := c.Wait(c.published.Load()); err != nil {
			return err
		}
	}
	cache.MarkDurable(c.durable.Load())
	return nil
}

var defaultWakeByRingFD atomic.Pointer[func(ringFD int) error]

// RegisterWakeByRingFD installs the process-default cross-ring wakeup
// function used by WakeByRingFD when callers wire storeio committers to
// thread-local io_uring reactor shards. Passing nil clears the hook.
// It returns the previously registered function.
func RegisterWakeByRingFD(fn func(ringFD int) error) func(ringFD int) error {
	var next *func(ringFD int) error
	if fn != nil {
		f := fn
		next = &f
	}
	prev := defaultWakeByRingFD.Swap(next)
	if prev == nil {
		return nil
	}
	return *prev
}

// WakeByRingFD dispatches a cross-ring wakeup to targetRingFD through the
// registered hook (when present). Returns ErrUnavailable on non-Linux
// platforms, portable rings, or when no hook is registered.
func WakeByRingFD(ringFD int) error {
	if ringFD < 0 {
		return ErrUnavailable
	}
	fn := defaultWakeByRingFD.Load()
	if fn == nil || *fn == nil {
		return ErrUnavailable
	}
	return (*fn)(ringFD)
}

// RingFD returns the committer worker's underlying io_uring file descriptor
// when backed by Linux io_uring, or -1 otherwise.
func (c *Committer) RingFD() int {
	if c == nil {
		return -1
	}
	return int(c.ringFD.Load())
}

func (c *Committer) wakeWorker() {
	c.wakeFDMu.RLock()
	if fd := c.RingFD(); fd >= 0 && c.options.WakeByRingFD != nil {
		if err := c.options.WakeByRingFD(fd); err == nil {
			c.wakeFDMu.RUnlock()
			return
		}
	}
	if wakeFD := c.wakeFD.Load(); wakeFD >= 0 && c.wakeOps != nil {
		c.wakeOps.signalWakeEventFD(int(wakeFD))
		c.wakeFDMu.RUnlock()
		return
	}
	c.wakeFDMu.RUnlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *Committer) signalWakeEventFD() {
	c.wakeFDMu.RLock()
	if wakeFD := c.wakeFD.Load(); wakeFD >= 0 && c.wakeOps != nil {
		c.wakeOps.signalWakeEventFD(int(wakeFD))
	}
	c.wakeFDMu.RUnlock()
}

// QueueWindow reports the published generations awaiting persistence and the
// fixed slot count that bounds them. A manual-checkpoint committer refuses a
// publication once the window is full, so an owner that checkpoints at half
// the window never sees that refusal.
func (c *Committer) QueueWindow() (queued, slots uint64) {
	if c == nil {
		return 0, 0
	}
	return c.tail.Load() - c.head.Load(), c.pendingCap
}

// StagingCapacityBytes reports the remaining fixed Device arena. Transaction
// data pages are staged in PageCache and are intentionally excluded.
func (c *Committer) StagingCapacityBytes() uint64 {
	if c == nil {
		return 0
	}
	return uint64(c.bufferCount) * uint64(c.bufferSize)
}

// Failure returns the sticky persistence failure that poisoned the committer,
// or nil while persistence remains healthy. Once non-nil it never changes and
// Begin, Publish, Wait, Flush, and Close all reject further work.
func (c *Committer) Failure() error {
	if c == nil {
		return ErrClosed
	}
	return c.currentFailure()
}

func (c *Committer) currentFailure() error {
	failure := c.failure.Load()
	if failure == nil {
		return nil
	}
	return failure.err
}

func (c *Committer) waitFailure(failure *commitFailure) error {
	if c.failureNotified != nil {
		<-c.failureNotified
	}
	return failure.err
}

func (c *Committer) notifyFailureDrained() {
	if c == nil || c.failureNotified == nil {
		return
	}
	c.failureNotifyOnce.Do(func() { close(c.failureNotified) })
}

// SetCallbacks installs lifecycle notifications used by the durable
// table to move its reader-visible state without polling on read paths.
// It must be called before the first Begin. The callbacks run on the private
// persistence worker and must not call back into Committer methods that wait
// for worker progress.
func (c *Committer) SetCallbacks(
	durable func(uint64),
	failed func(error),
) error {
	if c == nil || c.closing.Load() ||
		c.published.Load() != 0 || c.head.Load() != c.tail.Load() {
		return ErrBatchState
	}
	callbacks := &committerCallbacks{durable: durable, failed: failed}
	if !c.callbacks.CompareAndSwap(nil, callbacks) {
		return ErrBatchState
	}
	return nil
}

// FallbackGeneration returns the generation of the other independently valid
// recovery root after the latest successful physical commit. It can lag the
// durable generation by more than one when group commit collapses logical
// generations. Reclaimers must fence against this exact value.
func (c *Committer) FallbackGeneration() uint64 {
	if c == nil {
		return 0
	}
	return c.fallback.Load()
}

// InitializeRecovery seeds the selected generation, its physical slot, and
// the actual validated fallback generation returned by crash recovery.
func (c *Committer) InitializeRecovery(
	generation uint64, rootSlot int, fallbackGeneration uint64,
) error {
	if c == nil || generation == 0 || c.closing.Load() || c.head.Load() != c.tail.Load() ||
		c.published.Load() != 0 || c.durable.Load() != 0 ||
		rootSlot < 0 || rootSlot >= superblockCopies ||
		fallbackGeneration == 0 || fallbackGeneration > generation {
		return ErrGenerationOrder
	}
	c.published.Store(generation)
	c.durable.Store(generation)
	c.settled.Store(generation)
	c.fallback.Store(fallbackGeneration)
	c.nextRootSlot.Store(uint32(rootSlot ^ 1))
	return nil
}

// InitializeRecoveryFileEnd seeds the durable FileEnd for both physical
// superblock slots after Open recovery so MaxDurableFileEnd never under-reports
// the alternate slot before it is overwritten.
func (c *Committer) InitializeRecoveryFileEnd(
	rootSlot int, rootFileEnd, fallbackFileEnd uint64,
) {
	if c == nil || rootSlot < 0 || rootSlot >= superblockCopies {
		return
	}
	c.slotFileEnd[rootSlot].Store(rootFileEnd)
	c.slotFileEnd[rootSlot^1].Store(fallbackFileEnd)
}

// MaxDurableFileEnd returns the maximum FileEnd currently persisted across both
// physical superblock slots. Truncating the backing file to at least this value
// preserves both the selected root and the alternate recovery fallback.
func (c *Committer) MaxDurableFileEnd() uint64 {
	if c == nil {
		return 0
	}
	return max(c.slotFileEnd[0].Load(), c.slotFileEnd[1].Load())
}

// Wait blocks until generation is durable and its owner lifecycle callback has
// completed, or persistence fails/closes. DurableGeneration may observe the
// physical fence slightly earlier; Wait is the acknowledgement boundary.
func (c *Committer) Wait(generation uint64) error {
	if c == nil {
		return ErrClosed
	}
	if failure := c.failure.Load(); failure != nil {
		return c.waitFailure(failure)
	}
	if generation > c.published.Load() {
		return ErrGenerationOrder
	}
	c.waiters.Add(1)
	defer c.waiters.Add(-1)
	c.waitMu.Lock()
	for {
		if failure := c.failure.Load(); failure != nil {
			// The failing worker broadcasts under waitMu before it drains and
			// signals failureNotified. Waiting for that signal while holding
			// waitMu would deadlock the worker and this waiter forever.
			c.waitMu.Unlock()
			return c.waitFailure(failure)
		}
		if c.settled.Load() >= generation {
			c.waitMu.Unlock()
			return nil
		}
		select {
		case <-c.done:
			c.waitMu.Unlock()
			return ErrClosed
		default:
		}
		c.wait.Wait()
	}
}

// Flush waits for the newest generation published before the call. A manual
// committer first authorizes exactly that buffered root cut for persistence.
func (c *Committer) Flush() error {
	if c == nil {
		return ErrClosed
	}
	generation := c.requestCurrentCheckpoint()
	return c.Wait(generation)
}

// Stats returns current queue and group-commit counters.
func (c *Committer) Stats() CommitterStats {
	if c == nil {
		return CommitterStats{}
	}
	published := c.published.Load()
	durable := c.durable.Load()
	queued := c.tail.Load() - c.head.Load()
	return CommitterStats{
		Backend:                       c.backend,
		PublishedGeneration:           published,
		DurableGeneration:             durable,
		FallbackGeneration:            c.fallback.Load(),
		QueuedGenerations:             queued,
		DeviceCommits:                 c.deviceCommits.Load(),
		CommittedBatches:              c.batchesDone.Load(),
		MaterializedBatches:           c.materializedDone.Load(),
		MaterializationJournalBytes:   c.materializationJournalBytes.Load(),
		MaterializationTargetBytes:    c.materializationTargetBytes.Load(),
		MaterializationFullWriteBytes: c.materializationFullWriteBytes.Load(),
		MaterializationBarriers:       c.materializationBarriers.Load(),
		LargestGroup:                  c.largestGroup.Load(),
		SupersededRootWrites:          c.supersededRootWrites.Load(),
		SupersededRootBytes:           c.supersededRootBytes.Load(),
		SupersededPageWrites:          c.supersededPageWrites.Load(),
		MergedGenerations:             c.mergedGenerations.Load(),
		SupersededPageBytes:           c.supersededPageBytes.Load(),
		TailWitnessWrites:             c.tailWitnessWrites.Load(),
		TailWitnessBytes:              c.tailWitnessBytes.Load(),
		PrewrittenPageWrites:          c.prewrittenPageWrites.Load(),
		PrewrittenPageBytes:           c.prewrittenPageBytes.Load(),
		DeviceBytes:                   c.deviceBytes.Load(),
	}
}

// Close drains every published batch, closes the Device, and returns any
// sticky persistence failure. It is idempotent.
func (c *Committer) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.stopAccepting()
		c.requestCurrentCheckpoint()
		c.stopClosed.Store(true)
		close(c.stop)
		c.signalWakeEventFD()
	})
	<-c.done
	if failure := c.currentFailure(); failure != nil {
		return failure
	}
	return nil
}
