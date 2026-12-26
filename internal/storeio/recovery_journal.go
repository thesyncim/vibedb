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

// file beside the store. It exists only to make a DurabilitySync in-place value
// replacement durable with one bounded append plus one sync, instead of the
// full copy-on-write chain and two ordered barriers a per-mutation root
// publication pays. Readers never consult it: visibility comes from the
// canonical frames exactly as before, and the journal is write-only until crash
// recovery replays it.
//
// It is a separate file, never an in-store region, because fdatasync flushes
// every dirty page of the file it is called on; a journal region inside the
// store file would drag concurrently pre-written checkpoint pages into every
// acknowledgement sync and make the acknowledgement latency unpredictable. A
// dedicated file keeps the sync domain to the journal's own preallocated pages,
// which is the same reason every production WAL is a separate file.
//
// Lifetime: a checkpoint materializes the dirty frames, publishes the alternate
// root, then recycles the journal head past the checkpointed generation in the
// same publication. Steady state without crashes never reads a record back.
//
// Durability protocol per record:
//
//  1. The mutation is applied to the canonical in-memory frames exactly as
//     buffered-visible mode does (an in-place same-size patch). Only that
//     eligibility class uses the journal; a ref-changing write falls back to
//     the ordinary full-chain sync path.
//  2. One redo record — sequence, generation, key, value, CRC — is appended at
//     the write cursor. The record is padded to the durable damage granule so a
//     torn append can only damage its own tail, never the previous record's
//     already-synced bytes.
//  3. The mode's sync primitive runs on the journal file alone
//     (F_FULLFSYNC-class for the power-safe lane, fdatasync-class for the
//     ordinary-filesystem lane). Acknowledgement returns after that single sync.
//
// Recovery selects the newest valid store root, opens the paired journal, and
// validates the complete live window before replay. Record-kind semantics then
// decide which covered prefix can be skipped. A torn or reordered append tail
// truncates before its incomplete record; checksum-authenticated semantic
// failures stop recovery.
//
// An atomic batch record (recoveryRecordKindBatch) is the group-commit form of
// the same protocol: one sequence, one generation, and an ordered list of put
// or delete entries, all under a single CRC and made durable by one append plus
// one sync. A delta batch (recoveryRecordKindDeltaBatch) instead carries one
// put/delete entry per consecutive generation.
// Because the whole record is framed by that one CRC, append recovery admits
// the complete logical record or truncates before it. Applying an admitted
// record may checkpoint in bounded prefixes during private recovery; the live
// journal remains until the full record is consumed.
type RecoveryJournalHeader struct {
	Format         uint32
	StoreID        [16]byte
	JournalID      [16]byte
	PageSize       uint32
	SectorSize     uint32
	BaseGeneration uint64
	BaseSequence   uint64
	Capacity       uint64
	// SealedCapacity requires an exact-size journal; allocation is strict unless
	// PortableCapacity is explicitly set.
	// The bit is immutable across recycle and disables capacity growth.
	SealedCapacity bool
	// PortableCapacity retains the exact sealed size without requiring private
	// physical reservation. It is valid only with SealedCapacity.
	PortableCapacity bool
	// AdaptiveCapacity enables compact initial preallocation (InitialCapacity,
	// defaulting to 64 KiB clamped to MaxCapacity), automatic crash-safe
	// geometric growth on append up to MaxCapacity (64 KiB -> 256 KiB -> 1 MiB
	// -> MaxCapacity), and automatic truncation back to InitialCapacity on clean
	// recycle. It is mutually exclusive with SealedCapacity/PortableCapacity.
	AdaptiveCapacity bool
	// InitialCapacity is the compact starting and post-recycle capacity for an
	// AdaptiveCapacity journal. Must be zero when AdaptiveCapacity is false.
	InitialCapacity uint64
	// MaxCapacity is the upper capacity ceiling for an AdaptiveCapacity journal
	// before Append reports ErrRecoveryJournalFull. Must be zero when
	// AdaptiveCapacity is false.
	MaxCapacity uint64
	// RecycleCount is strictly monotonic across header publications (recycle or
	// capacity growth). Recovery selects the semantically valid header slot with
	// the highest count. A checksum-invalid torn publication may fall back; a
	// checksum-authenticated semantic error fails closed.
	RecycleCount uint64
	// ImageProof binds a recycled base to an exact publisher checkpoint.
	ImageProof [32]byte `json:",omitzero"`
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
	imageEpoch atomic.Uint64
	// Only the opening scan sets this witness. It never advances on write.
	openedProof  [32]byte
	openedEnd    uint64
	foldOnReplay bool
	imageAnchor  *imageAnchor
	file         *os.File
	header       RecoveryJournalHeader
	// family is derived exclusively from authenticated live record kinds. One
	// unrecycled window is either atomic (kinds 1/2/3/4) or delta (kind 5), never
	// both; Recycle resets it with the window.
	family recoveryRecordFamily
	// deltaEndGeneration is the authenticated end of the current contiguous
	// kind-5 chain. It advances only after a successful append and resets to the
	// new base on recycle.
	deltaEndGeneration   uint64
	atomicLastGeneration uint64
	atomicLastKind       uint16
	conditionalChain     recoveryConditionalChain
	windowEnded          bool // see EndWindow
	// cursor is the in-memory byte offset within the record region (0-based
	// from the region start) where the next record will be appended. It is
	// derived by scanning on Open and reset to zero on Recycle; it is never
	// persisted, so an acknowledgement never writes header metadata.
	cursor uint64
	// nextSequence is the sequence the next appended record will carry.
	nextSequence uint64
	// headerSlot is the alternating slot the live header occupies. Recycle and
	// GrowCapacity write the opposite slot and flip this after sync succeeds.
	headerSlot    uint32
	scratch       []byte
	vjwRaw        []byte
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
	writeBuf         []byte
	writeBufOff      int64
	writeBufErr      error // of the last flush that failed
	// adaptivePowerSafe selects the header-sync barrier strength used when an
	// AdaptiveCapacity journal grows automatically on append. Defaults to true
	// (power-safe barrier) so tier transitions preserve full durability.
	adaptivePowerSafe       bool
	adaptiveWorkingCapacity uint64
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
	if rj == nil || !rj.conditionalChain.set {
		return RecoveryConditionalHeader{}, false
	}
	chain := rj.conditionalChain
	return RecoveryConditionalHeader{MarkerID: chain.markerID, MarkerEpoch: chain.epoch, TxnID: chain.lastTxn}, true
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
		if remainder := h.Capacity % sector; remainder != 0 {
			if h.SealedCapacity {
				return nil, fmt.Errorf(
					"%w: sealed recovery journal capacity is not sector aligned",
					ErrSealedCapacityMismatch,
				)
			}
			rounded, ok := checkedSizeAdd(
				h.Capacity,
				sector-remainder,
				RecoveryJournalMaxCapacityBytes,
			)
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
		info, err := file.Stat()
		if err != nil {
			return nil, err
		}
		if !info.Mode().IsRegular() || info.Size() != 0 {
			return nil, fmt.Errorf(
				"%w: sealed journal create requires an empty regular file",
				ErrSealedCapacityMismatch,
			)
		}
		if err := allocateSealedFile(file, total, h.PortableCapacity); err != nil {
			return nil, fmt.Errorf("%w: allocate sealed recovery journal: %w", ErrSealedCapacityMismatch, err)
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
	var slots [recoveryJournalHeaderSlots][RecoveryJournalHeaderSize]byte
	selected := -1
	var header RecoveryJournalHeader
	for slot := 0; slot < recoveryJournalHeaderSlots; slot++ {
		off := int64(slot) * RecoveryJournalHeaderSize
		if _, err := readFullAt(file, slots[slot][:], off); err != nil {
			return nil, err
		}
		h, err := DecodeRecoveryJournalHeader(slots[slot][:])
		if err != nil {
			if recoveryJournalHeaderAuthenticated(slots[slot][:]) {
				return nil, fmt.Errorf(
					"%w: authenticated invalid header slot %d: %v",
					ErrRecoveryJournalCorrupt, slot, err,
				)
			}
			continue
		}
		if selected >= 0 && h.RecycleCount == header.RecycleCount && h != header {
			return nil, fmt.Errorf(
				"%w: conflicting equal-count header slots",
				ErrRecoveryJournalCorrupt,
			)
		}
		if selected < 0 || h.RecycleCount > header.RecycleCount {
			selected = slot
			header = h
		}
	}
	if selected < 0 {
		return nil, fmt.Errorf("%w: no valid header slot", ErrRecoveryJournalCorrupt)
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
		if err := requireExactRegularFileSize(file, total); err != nil {
			return nil, fmt.Errorf("%w: recovery journal: %w", ErrSealedCapacityMismatch, err)
		}
		// Portable files promise fixed geometry, not renewed physical backing.
		// Their successful create/append fences already persist the selected
		// bytes. Opening them performs no allocation repair and needs no sync.
		if !inspectionOnly && !header.PortableCapacity {
			if err := StrictlyAllocateFile(file, total); err != nil {
				return nil, fmt.Errorf("%w: reprove recovery journal: %w", ErrSealedCapacityMismatch, err)
			}
			if err := strictAllocationDataSync(file); err != nil {
				return nil, fmt.Errorf("%w: sync recovery journal allocation: %w", ErrSealedCapacityMismatch, err)
			}
			if err := requireExactRegularFileSize(file, total); err != nil {
				return nil, fmt.Errorf("%w: recovery journal after allocation sync: %w", ErrSealedCapacityMismatch, err)
			}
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

func requireExactRegularFileSize(file *os.File, expected int64) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() != expected {
		return fmt.Errorf(
			"file mode=%v size=%d want regular size=%d",
			info.Mode(), info.Size(), expected,
		)
	}
	return nil
}

func newRecoveryJournalManager(file *os.File, h RecoveryJournalHeader) *RecoveryJournal {
	rj := &RecoveryJournal{
		file:              file,
		header:            h,
		scratch:           make([]byte, RecoveryJournalHeaderSize),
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
	return errors.Join(flushErr, rj.file.Close())
}
