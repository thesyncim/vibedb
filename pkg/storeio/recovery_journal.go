package storeio

import (
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"unsafe"

	"github.com/pierrec/lz4/v4"
)

// RecoveryJournalHeader is the pointer-free format, identity, and geometry of
// one journal file. BaseGeneration is the store root generation the live region
// builds upon; BaseSequence anchors monotonic sequence validation across recycles.
type RecoveryJournalHeader struct {
	Format           uint32
	StoreID          [16]byte
	JournalID        [16]byte
	PageSize         uint32
	SectorSize       uint32
	BaseGeneration   uint64
	BaseSequence     uint64
	Capacity         uint64
	SealedCapacity   bool
	PortableCapacity bool
	AdaptiveCapacity bool
	InitialCapacity  uint64
	MaxCapacity      uint64
	RecycleCount     uint64
	ImageProof       [32]byte `json:",omitzero"`
}

func recoveryBatchEntryArenaFits(entryCount uint64) bool {
	_, ok := checkedSizeMul(
		entryCount,
		uint64(unsafe.Sizeof(RecoveryBatchEntry{})),
		uint64(maxIntValue),
	)
	return ok
}

// RecoveryJournal is the single-writer file-backed manager. It is owned by the
// table's serialized writer and is not safe for concurrent use, exactly
// like the durability device it complements.
type RecoveryJournal struct {
	// Invalidate outstanding image reads before a recycled window can be
	// overwritten. Ordinary appends and capacity growth preserve the prefix.
	// Keep at offset 0 for 8-byte alignment on 32-bit architectures.
	imageEpoch atomic.Uint64
	// Only the opening scan sets this witness. It never advances on write.
	openedEnd   uint64
	imageAnchor *imageAnchor
	file        *os.File
	header      RecoveryJournalHeader
	// deltaEndGeneration is the authenticated end of the current contiguous
	// kind-5 chain. It advances only after a successful append and resets to the
	// new base on recycle.
	deltaEndGeneration   uint64
	atomicLastGeneration uint64
	conditionalChain     recoveryConditionalChain
	// cursor is the in-memory byte offset within the record region (0-based
	// from the region start) where the next record will be appended. It is
	// derived by scanning on Open and reset to zero on Recycle; it is never
	// persisted, so an acknowledgement never writes header metadata.
	cursor uint64
	// nextSequence is the sequence the next appended record will carry.
	nextSequence uint64
	// adaptiveWorkingCapacity tracks the journal's working capacity tier.
	adaptiveWorkingCapacity uint64
	// writeBufOff is the file offset of buffered write bytes.
	writeBufOff   int64
	scratch       []byte
	vjwRaw        []byte
	writeBuf      []byte
	writeBufErr   error // of the last flush that failed
	vjwCompressor *lz4.Compressor
	replayScratch recoveryReplayScratch
	// journalSync and journalDataSync are injected so a fault seam can wrap the
	// real barriers; production wires the platform sync helpers.
	journalSync     func(*os.File) error
	journalDataSync func(*os.File) error
	journalBarrier  func(*os.File) error
	// syncs, when set, counts record and header fences; see SyncCounters.
	syncs *SyncCounters
	// deferral, when set and deferred, suspends record and header fences; see
	// SyncDeferral.
	deferral *SyncDeferral
	// writeAt is injected so a fault seam can intercept the append write.
	writeAt func(p []byte, off int64) (int, error)
	// bufferedWrites coalesces sequential record appends in user space until
	// the buffer fills or Flush/Sync/Replay/GrowCapacity/Close runs. writeBufMu
	// and hasBufferedBytes synchronize Flush called concurrently from group-
	// commit Sync against Recycle/writeEncoded without adding lock overhead
	// when bufferedWrites is disabled.
	bufferedWrites   atomic.Bool
	hasBufferedBytes atomic.Bool
	writeBufMu       sync.Mutex
	// headerSlot is the alternating slot the live header occupies. Recycle and
	// GrowCapacity write the opposite slot and flip this after sync succeeds.
	headerSlot     uint32
	atomicLastKind uint16
	foldOnReplay   bool
	// family is derived exclusively from authenticated live record kinds. One
	// unrecycled window is either atomic (kinds 1/2/3/4) or delta (kind 5), never
	// both; Recycle resets it with the window.
	family      recoveryRecordFamily
	windowEnded bool // see EndWindow
	// adaptivePowerSafe selects the header-sync barrier strength used when an
	// AdaptiveCapacity journal grows automatically on append. Defaults to true
	// (power-safe barrier) so tier transitions preserve full durability.
	adaptivePowerSafe bool
	openedProof       [32]byte
}

// RecoveryJournalPairing is an external exact identity and recovery-epoch
// assertion. Mutable open validates it immediately after header selection,
// before allocation proof or record scanning.
type RecoveryJournalPairing struct {
	StoreID        [16]byte
	JournalID      [16]byte
	PageSize       uint32
	RootGeneration uint64
}

// RecoveryJournalOpenOptions supplies external exact assertions. A zero
// SealedCapacityBytes requires an ordinary unsealed journal. A non-zero value
// requires the persisted sealed bit and an exact record-region byte match.
// Pairing, when non-nil, is checked before either allocation proof or scan.
type RecoveryJournalOpenOptions struct {
	SealedCapacityBytes uint64
	// AllowPortableCapacity also accepts the weaker, explicitly marked allocation.
	AllowPortableCapacity bool
	Pairing               *RecoveryJournalPairing
}

var recoveryJournalScanTail = func(journal *RecoveryJournal) error {
	return journal.scanTail()
}

// RecoveryJournalInspection is a read-only offline scan. It never proves
// physical allocation and exposes no append, sync, recycle, or growth method,
// so it cannot be confused with a qualified mutable journal handle.
type RecoveryJournalInspection struct {
	journal *RecoveryJournal
}

// Pair applies the recovery gate mutable open applies: it fails unless the
// inspected header pairs with the store root described by pairing. Offline
// verification uses it to report a bundle that open would refuse.
func (i *RecoveryJournalInspection) Pair(pairing RecoveryJournalPairing) error {
	return pairRecoveryJournalHeader(i.Header(), pairing)
}

func (i *RecoveryJournalInspection) Header() RecoveryJournalHeader {
	if i == nil || i.journal == nil {
		return RecoveryJournalHeader{}
	}
	return i.journal.Header()
}

func (i *RecoveryJournalInspection) Cursor() uint64 {
	if i == nil || i.journal == nil {
		return 0
	}
	return i.journal.Cursor()
}

func (i *RecoveryJournalInspection) BaseGeneration() uint64 {
	if i == nil || i.journal == nil {
		return 0
	}
	return i.journal.BaseGeneration()
}

// LastConditional returns the last prepare in the accepted window.
// Opening validates that all prepares share a marker and epoch and have
// increasing IDs. This summary carries no commit decision.
func (rj *RecoveryJournal) LastConditional() (RecoveryConditionalHeader, bool) {
	if rj == nil || !rj.conditionalChain.inner.Set {
		return RecoveryConditionalHeader{}, false
	}
	chain := rj.conditionalChain.inner
	return RecoveryConditionalHeader{MarkerID: chain.MarkerID, MarkerEpoch: chain.Epoch, TxnID: chain.LastTxn}, true
}

func (i *RecoveryJournalInspection) LastConditional() (RecoveryConditionalHeader, bool) {
	if i == nil {
		return RecoveryConditionalHeader{}, false
	}
	return i.journal.LastConditional()
}

func (i *RecoveryJournalInspection) Replay(
	afterGeneration uint64,
	apply func(RecoveryRecord) error,
) error {
	if i == nil || i.journal == nil {
		return fmt.Errorf("%w: closed recovery journal inspection", ErrInvalidWrite)
	}
	return i.journal.Replay(afterGeneration, apply)
}

func (i *RecoveryJournalInspection) Close() error {
	if i == nil || i.journal == nil {
		return nil
	}
	err := i.journal.Close()
	i.journal = nil
	return err
}

// CreateAdaptiveRecoveryJournal creates a compact, crash-safe adaptive journal
// that starts at InitialCapacity (defaulting to 64 KiB clamped to MaxCapacity)
// and grows geometrically on demand (64 KiB -> 256 KiB -> 1 MiB -> MaxCapacity)
// before automatically shrinking back on clean Recycle.
func CreateAdaptiveRecoveryJournal(
	file *os.File, h RecoveryJournalHeader,
) (*RecoveryJournal, error) {
	h.AdaptiveCapacity = true
	return CreateRecoveryJournal(file, h)
}

// CreateRecoveryJournal preallocates a fresh journal file, writes its header,
// and syncs both. capacity is the record-region byte budget; it is rounded up
// to a whole sector. The file is preallocated to header+capacity so no append
// extends it or commits filesystem metadata under an acknowledgement sync.
// When AdaptiveCapacity is set, the file starts compact at InitialCapacity
// (default 64 KiB clamped to MaxCapacity) and grows geometrically up to
// MaxCapacity on demand. An ordinary journal may explicitly GrowCapacity before
// a later append reaches its point of no return. A sealed journal is immutable.
func CreateRecoveryJournal(
	file *os.File, h RecoveryJournalHeader,
) (*RecoveryJournal, error) {
	if err := validateRecoveryJournalGeometry(h); err != nil {
		return nil, err
	}
	sector := uint64(h.SectorSize)
	if h.AdaptiveCapacity {
		if h.SealedCapacity || h.PortableCapacity {
			return nil, fmt.Errorf("%w: adaptive capacity conflicts with sealed geometry", ErrRecoveryJournalCorrupt)
		}
		maxCap := h.MaxCapacity
		inferredMax := false
		if maxCap == 0 {
			maxCap = h.Capacity
			inferredMax = true
		}
		roundedMax, ok := roundUpRecoveryCapacity(maxCap, sector)
		if !ok {
			return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
		}
		h.MaxCapacity = roundedMax
		if h.InitialCapacity == 0 {
			h.InitialCapacity = min(h.MaxCapacity, RecoveryJournalAdaptiveInitialCapacityBytes)
		} else {
			roundedInit, ok := roundUpRecoveryCapacity(h.InitialCapacity, sector)
			if !ok || roundedInit > h.MaxCapacity {
				return nil, fmt.Errorf("%w: adaptive initial capacity", ErrRecoveryJournalCorrupt)
			}
			h.InitialCapacity = roundedInit
		}
		if inferredMax || h.Capacity == 0 {
			h.Capacity = h.InitialCapacity
		} else {
			roundedStart, ok := roundUpRecoveryCapacity(h.Capacity, sector)
			if !ok || roundedStart < h.InitialCapacity || roundedStart > h.MaxCapacity {
				return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
			}
			h.Capacity = roundedStart
		}
	} else {
		if h.Capacity == 0 || h.Capacity > RecoveryJournalMaxCapacityBytes {
			return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
		}
		if h.Capacity%sector != 0 {
			if h.SealedCapacity {
				return nil, fmt.Errorf(
					"%w: sealed recovery journal capacity is not sector aligned",
					ErrSealedCapacityMismatch,
				)
			}
			rounded, ok := roundUpRecoveryCapacity(h.Capacity, sector)
			if !ok {
				return nil, fmt.Errorf("%w: capacity", ErrRecoveryJournalCorrupt)
			}
			h.Capacity = rounded
		}
	}
	h.RecycleCount = 1
	if err := validateRecoveryJournalHeader(h); err != nil {
		return nil, err
	}
	total := int64(recoveryJournalRegionStart) + int64(h.Capacity)
	if h.SealedCapacity {
		if err := allocateSealedTargetFile(file, total, h.PortableCapacity, "recovery journal"); err != nil {
			return nil, err
		}
	} else if err := recoveryJournalPreallocate(file, total); err != nil {
		return nil, err
	}
	rj := newRecoveryJournalManager(file, h)
	rj.headerSlot = 0
	if err := rj.writeHeader(0, rj.header); err != nil {
		return nil, err
	}
	syncFile := rj.journalDataSync
	if h.SealedCapacity {
		syncFile = strictAllocationDataSync
	}
	if err := syncFile(file); err != nil {
		return nil, err
	}
	if h.SealedCapacity {
		if err := requireExactRegularFileSize(file, total); err != nil {
			return nil, fmt.Errorf("%w: recovery journal after create sync: %w", ErrSealedCapacityMismatch, err)
		}
	}
	rj.cursor = 0
	rj.nextSequence = h.BaseSequence + 1
	return rj, nil
}

// OpenRecoveryJournal reads and validates the header of an existing journal
// file, then scans the record region to re-derive the append cursor and next
// sequence. Pairing against the store root is the caller's responsibility via
// Pair. A bare Open validates a sealed journal's self-described capacity and
// re-proves physical reservation when its header selects strict allocation.
// GrowCapacity remains unavailable on either kind of sealed handle.
func OpenRecoveryJournal(file *os.File) (*RecoveryJournal, error) {
	return openRecoveryJournal(file, RecoveryJournalOpenOptions{}, true, false)
}

// InspectRecoveryJournal scans a journal through a read-only descriptor without
// changing or qualifying its physical allocation. The returned inspection does
// not expose mutable journal operations.
func InspectRecoveryJournal(file *os.File) (*RecoveryJournalInspection, error) {
	journal, err := openRecoveryJournal(file, RecoveryJournalOpenOptions{}, true, true)
	if err != nil {
		return nil, err
	}
	return &RecoveryJournalInspection{journal: journal}, nil
}

// OpenRecoveryJournalWithOptions selects and validates the authoritative
// header before proving sealed allocation and before scanning any record byte.
func OpenRecoveryJournalWithOptions(
	file *os.File,
	options RecoveryJournalOpenOptions,
) (*RecoveryJournal, error) {
	return openRecoveryJournal(file, options, false, false)
}

func openRecoveryJournal(
	file *os.File,
	options RecoveryJournalOpenOptions,
	allowSelfDescribedSealed bool,
	inspectionOnly bool,
) (*RecoveryJournal, error) {
	if file == nil {
		return nil, fmt.Errorf("%w: nil recovery journal", ErrInvalidWrite)
	}
	if options.SealedCapacityBytes > RecoveryJournalMaxCapacityBytes {
		return nil, fmt.Errorf("%w: recovery journal capacity", ErrSealedCapacityMismatch)
	}
	header, selected, err := selectAlternatingHeader(
		file, RecoveryJournalHeaderSize,
		DecodeRecoveryJournalHeader,
		func(h RecoveryJournalHeader) uint64 { return h.RecycleCount },
		ErrRecoveryJournalCorrupt,
		fmt.Errorf("%w: no valid header slot", ErrRecoveryJournalCorrupt),
	)
	if err != nil {
		return nil, err
	}
	if options.Pairing != nil {
		if err := pairRecoveryJournalHeader(header, *options.Pairing); err != nil {
			return nil, err
		}
	}
	if (header.PortableCapacity && !options.AllowPortableCapacity && !allowSelfDescribedSealed) ||
		(options.SealedCapacityBytes == 0 && header.SealedCapacity &&
			!allowSelfDescribedSealed) ||
		(options.SealedCapacityBytes != 0 &&
			(!header.SealedCapacity || header.Capacity != options.SealedCapacityBytes)) {
		return nil, fmt.Errorf(
			"%w: recovery journal expected=%d actual=%d sealed=%t portable=%t allow-portable=%t",
			ErrSealedCapacityMismatch, options.SealedCapacityBytes,
			header.Capacity, header.SealedCapacity, header.PortableCapacity, options.AllowPortableCapacity,
		)
	}
	if header.SealedCapacity {
		total := int64(recoveryJournalRegionStart) + int64(header.Capacity)
		if err := verifySealedRegularFile(file, total, !inspectionOnly && !header.PortableCapacity, "recovery journal"); err != nil {
			return nil, err
		}
	}
	rj := newRecoveryJournalManager(file, header)
	rj.headerSlot = uint32(selected)
	if err := recoveryJournalScanTail(rj); err != nil {
		return nil, err
	}
	// If a crash occurred right after syncing a shrunk adaptive header and before
	// file.Truncate completed, self-heal the unreferenced trailing suffix on
	// mutable reopen so disk space is reclaimed cleanly.
	if !inspectionOnly && header.AdaptiveCapacity {
		want := int64(recoveryJournalRegionStart) + int64(header.Capacity)
		if info, statErr := file.Stat(); statErr == nil && info.Mode().IsRegular() && info.Size() > want {
			if err := file.Truncate(want); err == nil {
				_ = dataSync(file)
			}
		}
	}
	return rj, nil
}

// The single writer owns this buffer from open through Close. A packed
// journal shares one 4 KiB reservation between headers and direct writes,
// enough for two compression thresholds. Other journals start header-sized.
// Larger records grow privately. Buffered writes and compression input
// must remain disjoint because they can be live during a header rewrite.
func newRecoveryScratch(sector uint32) []byte {
	size := RecoveryJournalHeaderSize
	if sector == RecoveryJournalPackedAlignment {
		size = max(size, 2*vjwBatchMinCompressBytes)
	}
	return make([]byte, size)
}

func newRecoveryJournalManager(file *os.File, h RecoveryJournalHeader) *RecoveryJournal {
	rj := &RecoveryJournal{
		file:              file,
		header:            h,
		scratch:           newRecoveryScratch(h.SectorSize),
		journalSync:       filesystemSync,
		journalDataSync:   dataSync,
		journalBarrier:    dataBarrier,
		adaptivePowerSafe: true,
	}
	rj.writeAt = file.WriteAt
	return rj
}

// SetAdaptiveGrowthPowerSafe selects the header-sync durability strength used
// when an AdaptiveCapacity journal automatically grows on append. By default
// automatic tier growth uses power-safe syncs.
func (rj *RecoveryJournal) SetAdaptiveGrowthPowerSafe(powerSafe bool) {
	if rj != nil {
		rj.adaptivePowerSafe = powerSafe
	}
}

// Capacity reports the current preallocated record-region byte capacity.
func (rj *RecoveryJournal) Capacity() uint64 {
	if rj == nil {
		return 0
	}
	return rj.header.Capacity
}

// MaxCapacity reports the maximum record-region capacity this journal can grow
// to automatically (MaxCapacity for adaptive journals, Capacity otherwise).
func (rj *RecoveryJournal) MaxCapacity() uint64 {
	if rj == nil {
		return 0
	}
	return rj.capacityLimit()
}

// Header returns the value-only journal identity and geometry.
func (rj *RecoveryJournal) Header() RecoveryJournalHeader { return rj.header }

// Pair fails closed unless this journal's header identity matches the selected
// store root. It is the recovery gate that forbids replaying a stray or
// mismatched journal onto a store.
func (rj *RecoveryJournal) Pair(
	storeID, journalID [16]byte, pageSize uint32, rootGeneration uint64,
) error {
	return pairRecoveryJournalHeader(rj.header, RecoveryJournalPairing{
		StoreID: storeID, JournalID: journalID, PageSize: pageSize,
		RootGeneration: rootGeneration,
	})
}

func pairRecoveryJournalHeader(
	header RecoveryJournalHeader,
	pairing RecoveryJournalPairing,
) error {
	if header.StoreID != pairing.StoreID ||
		header.JournalID != pairing.JournalID {
		return ErrRecoveryJournalIdentity
	}
	if header.PageSize != pairing.PageSize {
		return ErrRecoveryJournalGeometry
	}
	if header.BaseGeneration > pairing.RootGeneration {
		return ErrRecoveryJournalEpoch
	}
	return nil
}

// writeHeader encodes and positionally writes one header slot. It is called
// only on create and recycle, never per record. The header is passed by value
// rather than read from rj.header so Recycle can write a staged candidate and
// commit it to memory only after the device accepted it.

// EndWindow leaves no room for another record until the next Recycle. A table
// whose generation moved without a record calls it, because the records of a
// window form one chain of generations.
func (rj *RecoveryJournal) EndWindow() { rj.windowEnded = true }

// WindowEnded reports whether the journal waits for Recycle after EndWindow.
func (rj *RecoveryJournal) WindowEnded() bool { return rj != nil && rj.windowEnded }

// HasPendingBytes reports whether any records have been appended since the last
// recycle. Callers can skip redundant OS fsync calls on clean journals.
func (rj *RecoveryJournal) HasPendingBytes() bool {
	return rj != nil && rj.cursor != 0
}

// SetSyncCounters directs this journal's later record and header fences to
// counters. The owning Store passes the counters it shares with its Device.
// It must be called by the journal owner before concurrent use.
func (rj *RecoveryJournal) SetSyncCounters(counters *SyncCounters) {
	if rj != nil {
		rj.syncs = counters
	}
}

// SetSyncDeferral directs this journal's later record and header fences to
// deferral. The owning Store passes the deferral it shares with its Device. It
// must be called by the journal owner before concurrent use.
func (rj *RecoveryJournal) SetSyncDeferral(deferral *SyncDeferral) {
	if rj != nil {
		rj.deferral = deferral
	}
}

// BaseGeneration reports the generation the current live region builds upon.
func (rj *RecoveryJournal) BaseGeneration() uint64 { return rj.header.BaseGeneration }

// LiveEndGeneration reports the greatest generation described by the current
// authenticated live window. An empty window ends at BaseGeneration. Recycle
// may discard a nonempty window only when its new base covers this value.
func (rj *RecoveryJournal) LiveEndGeneration() uint64 {
	if rj == nil || rj.cursor == 0 {
		if rj == nil {
			return 0
		}
		return rj.header.BaseGeneration
	}
	if rj.family == recoveryRecordFamilyDelta {
		return rj.deltaEndGeneration
	}
	return rj.atomicLastGeneration
}

// NextSequence reports the sequence the next appended record will carry.
func (rj *RecoveryJournal) NextSequence() uint64 { return rj.nextSequence }

// Cursor reports the in-region byte offset of the next append. It is exposed
// for tests and diagnostics.
func (rj *RecoveryJournal) Cursor() uint64 { return rj.cursor }

// Close closes the underlying journal file.
func (rj *RecoveryJournal) Close() error {
	if rj == nil || rj.file == nil {
		return nil
	}
	rj.imageEpoch.Add(1)
	flushErr := rj.Flush()
	rj.replayScratch.close()
	rj.vjwCompressor = nil
	rj.scratch, rj.vjwRaw = nil, nil
	return errors.Join(flushErr, rj.file.Close())
}
