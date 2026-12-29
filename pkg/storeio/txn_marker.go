package storeio

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// The transaction decision log (txn.vtm) is a database-scoped sidecar that
// records cross-table commit decisions and target retirements. It is
// a sibling of the recovery journal: two alternating, independently checksummed
// 512-byte header sectors, a fixed-capacity preallocated record region,
// positional sector-aligned appends, strict sequence validation, and torn-tail
// truncation at the first invalid record. Recovery selects the valid header
// with the greater recycle count.
//
// Creation is fenced: CreateTxnMarker returns success only after file creation,
// both header sectors, region preallocation, file sync, and parent-directory
// fsync have all completed. A failure anywhere in that sequence is a typed
// error and leaves no usable marker — reopen finds the path absent, a
// valid-empty log, or ErrTxnMarkerNoValidHeader. Policy over that residue
// (fresh creation versus fail-closed) belongs to the durable layer, not this package.
//
// Recycle legality ("no target journal still holds current-epoch kind-4
// records") is also the caller's rule; this package only provides Recycle.
const (
	// TxnMarkerHeaderSize is one damage-granule-aligned header sector.
	TxnMarkerHeaderSize = 512
	// txnMarkerHeaderSlots is the number of alternating header sectors.
	txnMarkerHeaderSlots = 2
	// txnMarkerRegionStart is the byte offset of the record region.
	txnMarkerRegionStart = TxnMarkerHeaderSize * txnMarkerHeaderSlots
	// TxnMarkerMinSectorSize is the append/damage granule.
	TxnMarkerMinSectorSize = 512
	// TxnMarkerMaxCapacityBytes is the independent decision-log clamp. It does
	// not inherit recovery-journal envelope overhead: decision records have their
	// own fixed target ceiling, and a checksummed hostile header must not
	// gain allocation authority when the recovery-journal bound changes.
	TxnMarkerMaxCapacityBytes = uint64(16) << 20
	// txnMarkerDefaultCapacityBytes is the create-time default record region.
	txnMarkerDefaultCapacityBytes = uint64(1) << 20

	// TxnMarkerFormat is the sole admitted decision-log grammar.
	TxnMarkerFormat = uint32(0)

	// Sealed capacity fixes the file geometry. Bit 0 alone additionally requires
	// private physical backing; bit 1 explicitly selects portable allocation.
	// Older readers reject bit 1. Every other flag remains invalid.
	txnMarkerFlagSealedCapacity   = uint32(1)
	txnMarkerFlagPortableCapacity = uint32(2)

	txnMarkerMagic       = "VTXNMRK\x00"
	txnMarkerRecordMagic = uint32(0x524d5456) // "VTMR", little-endian.

	// TxnMarkerRecordKindDecision is a committed multi-table transaction.
	TxnMarkerRecordKindDecision = uint16(1)
	// TxnMarkerRecordKindRetirement covers a StoreID dropped after its
	// conditional records were folded past.
	TxnMarkerRecordKindRetirement = uint16(2)

	// TxnMarkerRecordPrefixSize is the fixed framing before kind-specific body
	// bytes that follow the common sequence field.
	TxnMarkerRecordPrefixSize = 32
	// TxnMarkerRecordTrailerSize is the CRC32C and its complement.
	TxnMarkerRecordTrailerSize = 8
	// TxnTableRefSize is the fixed on-disk target tuple.
	TxnTableRefSize = 40

	// TxnMarkerMaxTables is the hard encode-time target ceiling for
	// one decision record. Durable TxnLimits.MaxTables is capped by this.
	TxnMarkerMaxTables = 64
)

var (
	// ErrTxnMarkerCorrupt reports a header whose framing, checksum, or
	// geometry is invalid.
	ErrTxnMarkerCorrupt = errors.New("vibedb: corrupt transaction decision log header")
	// ErrTxnMarkerNoValidHeader reports a file whose header slots are all
	// uninitialized or checksum-invalid. A checksum-authenticated semantic error
	// is ErrTxnMarkerCorrupt instead. The durable layer treats no-valid-header as
	// removable creation residue when no journal holds conditional records, and
	// as fail-closed tampering otherwise — that policy is not this package's.
	ErrTxnMarkerNoValidHeader = errors.New("vibedb: transaction decision log has no valid header")
	// ErrTxnMarkerFull reports that the next record does not fit the
	// preallocated capacity.
	ErrTxnMarkerFull = errors.New("vibedb: transaction decision log is full")
	// ErrTxnMarkerRecord reports a record that failed framing, checksum,
	// monotonic-sequence, or semantic validation. Framing/checksum-invalid
	// tails truncate the scan; checksum-authenticated semantic failures fail
	// Open closed.
	ErrTxnMarkerRecord = errors.New("vibedb: invalid transaction decision log record")
	// errTxnMarkerTruncatableTail distinguishes damage consistent with an
	// incomplete append from a checksum-authenticated semantic error.
	errTxnMarkerTruncatableTail = errors.New("vibedb: truncatable transaction decision log tail")
)

// txnMarkerPreallocate is a package seam so crash tests can induce ENOSPC on
// the mint's up-front preallocation. Production keeps the platform preallocator.
var txnMarkerPreallocate = preallocateRecoveryJournal

// txnMarkerParentDirSync is a package seam for the mint's parent-directory
// fsync fence (L2 / W7). Production Syncs the directory through the same
// pinned root used to create the marker.
var txnMarkerParentDirSync = syncTxnMarkerParentDir

// txnMarkerCreateFileSync is a package seam for the mint's file sync. Production
// uses the power-safe barrier: the mint fence is a durability boundary.
var txnMarkerCreateFileSync = dataSync

func txnMarkerTailError(reason string) error {
	return fmt.Errorf(
		"%w: %w: %s",
		ErrTxnMarkerRecord, errTxnMarkerTruncatableTail, reason,
	)
}

func txnMarkerSemanticError(reason string) error {
	return fmt.Errorf("%w: semantic: %s", ErrTxnMarkerRecord, reason)
}

// TxnMarkerHeader is the pointer-free identity and geometry of one decision
// log. Format gates the record grammar; BaseSequence anchors monotonic
// sequence validation so stale bytes left after a recycle can never be
// mistaken for live records.
type TxnMarkerHeader struct {
	Format       uint32
	MarkerID     [16]byte
	Epoch        uint64
	BaseSequence uint64
	Capacity     uint64
	// SealedCapacity requires an exact-size marker; allocation is strict unless
	// PortableCapacity is explicitly set.
	SealedCapacity bool
	// PortableCapacity retains the exact sealed size without requiring private
	// physical reservation. It is valid only with SealedCapacity.
	PortableCapacity bool
	// RecycleCount is strictly monotonic across recycles. Open selects the
	// semantically valid header slot with the highest count. A checksum-invalid
	// torn publication may fall back; authenticated semantic damage fails closed.
	RecycleCount uint64
}

// TxnTableRef is one table named by a committed decision.
type TxnTableRef struct {
	StoreID            [16]byte
	JournalID          [16]byte
	PreparedGeneration uint64
}

// TxnMarkerOptions configures CreateTxnMarker / OpenTxnMarker. A zero Capacity
// selects the package default at unsealed create time. A non-zero open Capacity
// is an exact assertion. SealedCapacity requires a non-zero, sector-aligned
// Capacity and makes that geometry immutable.
type TxnMarkerOptions struct {
	Capacity       uint64
	SealedCapacity bool
	// PortableCapacity retains the exact sealed size without requiring private
	// physical reservation. It is valid only with SealedCapacity.
	PortableCapacity bool
}

// TxnMarkerRecoveryAnchor identifies the empty marker successor authorized by
// recovery after it has authenticated the logical lineage. Epoch advances the
// retained epoch. BaseSequence anchors the empty record region after the
// certified prefix.
type TxnMarkerRecoveryAnchor struct {
	MarkerID     [16]byte
	Epoch        uint64
	BaseSequence uint64
}

// TxnMarker is the single-writer file-backed manager for txn.vtm. It is not
// safe for concurrent use.
type TxnMarker struct {
	file *os.File
	root *os.Root
	path string
	// fileIdentity is captured from the descriptor only after the entry and
	// descriptor are proven to name the same regular file at open time. The
	// descriptor identity is immutable; EntryCurrent compares it with a fresh
	// lookup of the live name instead of issuing Fstat on every check.
	fileIdentity os.FileInfo
	directory    *os.File
	rawConn      syscall.RawConn
	// sourceDir is canonicalized once at open/create for diagnostics. The
	// physical directory identity is retained separately so decisions cannot be
	// paired with a table through a retargeted path.
	sourceDir     string
	sourceDirInfo os.FileInfo
	header        TxnMarkerHeader
	// cursor is the in-region byte offset of the next append.
	cursor uint64
	// nextSequence is the DCSN the next appended record will carry.
	nextSequence uint64
	// lastTxnID is the greatest decision TxnID in the current epoch. Decision
	// records are strictly increasing in DCSN order; retirement records do not
	// reset it.
	lastTxnID uint64
	retired   map[[16]byte]struct{}
	// headerSlot is the alternating slot the live header occupies.
	headerSlot uint32
	scratch    []byte
	// markerSync and writeAt are injected so a fault seam can wrap the real
	// barriers and appends; production wires the platform helpers.
	markerSync     func(*os.File) error
	writeAt        func(p []byte, off int64) (int, error)
	bufferedWrites bool
	writeBuf       []byte
	writeBufOff    int64
	writeBufErr    error // sticky error of the last failed flush
}

const txnMarkerWriteBufSize = 16 * 1024

// SetBufferedWrites enables or disables 16 KiB user-space write coalescing for
// decision and retirement appends. Disabling flushes buffered bytes first.
func (m *TxnMarker) SetBufferedWrites(enabled bool) error {
	if m == nil {
		return nil
	}
	if !enabled {
		if err := m.Flush(); err != nil {
			return err
		}
	}
	m.bufferedWrites = enabled
	return nil
}

// Flush writes any buffered record bytes to the underlying file descriptor
// without issuing an OS fsync barrier. After a flush failure, the error stays
// sticky across subsequent Flush, Sync, and append calls until Recycle
// publishes a new epoch header covering the dropped records.
func (m *TxnMarker) Flush() error {
	if m == nil {
		return nil
	}
	if m.writeBufErr != nil {
		return m.writeBufErr
	}
	if len(m.writeBuf) == 0 {
		return nil
	}
	m.writeBufErr = writeTxnMarkerFull(m.writeAt, m.writeBuf, m.writeBufOff)
	m.writeBuf = m.writeBuf[:0]
	return m.writeBufErr
}

// writeEncoded encodes directly into m.writeBuf when bufferedWrites is enabled
// and the record fits inside txnMarkerWriteBufSize, avoiding an intermediate
// copy through m.scratch. On error from encode, m.writeBuf is unchanged.
func (m *TxnMarker) writeEncoded(
	padded int, offset int64, encode func(dst []byte) error,
) error {
	if m.writeBufErr != nil {
		return m.writeBufErr
	}
	if !m.bufferedWrites || padded >= txnMarkerWriteBufSize {
		if len(m.writeBuf) > 0 {
			if err := m.Flush(); err != nil {
				return err
			}
		}
		if cap(m.scratch) < padded {
			m.scratch = make([]byte, padded)
		}
		if err := encode(m.scratch[:padded]); err != nil {
			return err
		}
		return writeTxnMarkerFull(m.writeAt, m.scratch[:padded], offset)
	}
	if len(m.writeBuf) > 0 && m.writeBufOff+int64(len(m.writeBuf)) != offset {
		if err := m.Flush(); err != nil {
			return err
		}
	}
	if len(m.writeBuf)+padded > txnMarkerWriteBufSize && len(m.writeBuf) > 0 {
		if err := m.Flush(); err != nil {
			return err
		}
	}
	if m.writeBuf == nil {
		m.writeBuf = make([]byte, 0, txnMarkerWriteBufSize)
	}
	start := len(m.writeBuf)
	if err := encode(m.writeBuf[start : start+padded]); err != nil {
		return err
	}
	if start == 0 {
		m.writeBufOff = offset
	}
	m.writeBuf = m.writeBuf[:start+padded]
	return nil
}

// TxnMarkerInspection is a read-only offline scan. It never proves physical
// allocation and exposes no append, sync, recycle, or removal method.
type TxnMarkerInspection struct {
	marker *TxnMarker
}

func (i *TxnMarkerInspection) Header() TxnMarkerHeader {
	if i == nil || i.marker == nil {
		return TxnMarkerHeader{}
	}
	return i.marker.Header()
}

func (i *TxnMarkerInspection) Cursor() uint64 {
	if i == nil || i.marker == nil {
		return 0
	}
	return i.marker.Cursor()
}

func (i *TxnMarkerInspection) Close() error {
	if i == nil || i.marker == nil {
		return nil
	}
	err := i.marker.Close()
	i.marker = nil
	return err
}

// TxnDecisions is the scan of one open decision log: committed target
// sets keyed by TxnID within the selected header's epoch, the retired StoreID
// set, and the high-water TxnID / DCSN for counter seeding.
type TxnDecisions struct {
	sourceDir     string
	sourceDirInfo os.FileInfo
	markerID      [16]byte
	epoch         uint64
	decisions     map[uint64][]TxnTableRef
	decisionIDs   []uint64
	retired       map[[16]byte]struct{}
	maxTxnID      uint64
	maxDCSN       uint64
}

// RangeDecisions visits committed decisions in authenticated record order.
// Each target slice is a defensive copy. Returning false stops iteration.
func (d *TxnDecisions) RangeDecisions(
	visit func(txnID uint64, targets []TxnTableRef) bool,
) {
	if d == nil || visit == nil {
		return
	}
	for _, txnID := range d.decisionIDs {
		targets := append([]TxnTableRef(nil), d.decisions[txnID]...)
		if !visit(txnID, targets) {
			return
		}
	}
}

// SourceDir returns the canonical directory name captured when the decision
// log was opened. It is diagnostic metadata; table pairing is fenced by
// the retained physical directory identity in MatchesFileDirectory.
func (d *TxnDecisions) SourceDir() string {
	if d == nil {
		return ""
	}
	return d.sourceDir
}

// MatchesFileDirectory proves that file is still the exact entry reached
// through a pinned handle to the same physical directory as this decision
// log. It rejects path retargeting between the caller's open and this check.
func (d *TxnDecisions) MatchesFileDirectory(file *os.File) (bool, error) {
	if d == nil || d.sourceDirInfo == nil || file == nil {
		return false, ErrInvalidWrite
	}
	return matchesTxnMarkerDirectory(d.sourceDirInfo, file)
}

func matchesTxnMarkerDirectory(
	sourceDirInfo os.FileInfo, file *os.File,
) (bool, error) {
	if sourceDirInfo == nil || !sourceDirInfo.IsDir() || file == nil {
		return false, ErrInvalidWrite
	}
	// Open the live parent path directly. OpenRoot pins the directory reached
	// through the caller's current namespace, and the SameFile check below
	// proves that pinned handle is the marker's physical directory. Resolving
	// every path component with EvalSymlinks first adds no identity guarantee:
	// the directory descriptor, not its spelling, is the proof. Avoiding that
	// redundant walk also keeps this per-commit fence allocation-light.
	root, err := os.OpenRoot(filepath.Dir(file.Name()))
	if err != nil {
		return false, err
	}
	defer root.Close()
	dirInfo, err := root.Stat(".")
	if err != nil {
		return false, err
	}
	if !os.SameFile(sourceDirInfo, dirInfo) {
		return false, nil
	}
	entryInfo, err := root.Lstat(filepath.Base(file.Name()))
	if err != nil {
		return false, err
	}
	if !entryInfo.Mode().IsRegular() {
		return false, nil
	}
	fileInfo, err := file.Stat()
	if err != nil {
		return false, err
	}
	return os.SameFile(fileInfo, entryInfo), nil
}

// FileMatchesDirectory proves that file is the exact regular, non-symlink
// entry reached through the same physical directory represented by directory.
// The FileInfo must come from a pinned directory handle's Stat(".").
func FileMatchesDirectory(
	directory os.FileInfo, file *os.File,
) (bool, error) {
	return matchesTxnMarkerDirectory(directory, file)
}

// MarkerID returns the decision-log identity selected at Open.
func (d *TxnDecisions) MarkerID() [16]byte {
	if d == nil {
		return [16]byte{}
	}
	return d.markerID
}

// Epoch returns the decision-log epoch selected at Open.
func (d *TxnDecisions) Epoch() uint64 {
	if d == nil {
		return 0
	}
	return d.epoch
}

// MaxTxnID returns the greatest TxnID observed in a decision record, or zero
// when the log holds none.
func (d *TxnDecisions) MaxTxnID() uint64 {
	if d == nil {
		return 0
	}
	return d.maxTxnID
}

// MaxDCSN returns the greatest durable commit sequence observed, or zero when
// the log holds no records.
func (d *TxnDecisions) MaxDCSN() uint64 {
	if d == nil {
		return 0
	}
	return d.maxDCSN
}

// Lookup reports the committed target set for (markerID, epoch, txnID).
// A mismatched marker identity or epoch returns false — the record is not
// authoritative for that key.
func (d *TxnDecisions) Lookup(
	markerID [16]byte, epoch, txnID uint64,
) ([]TxnTableRef, bool) {
	if d == nil || d.decisions == nil ||
		markerID != d.markerID || epoch != d.epoch {
		return nil, false
	}
	targets, ok := d.decisions[txnID]
	if !ok {
		return nil, false
	}
	out := make([]TxnTableRef, len(targets))
	copy(out, targets)
	return out, true
}

// Retired reports whether a target-retired record covers storeID.
func (d *TxnDecisions) Retired(storeID [16]byte) bool {
	if d == nil || d.retired == nil {
		return false
	}
	_, ok := d.retired[storeID]
	return ok
}

// RetirementCount reports how many target-retirement records survived
// the selected marker epoch. Fixed-membership checkpoint groups reject any
// such record; ordinary transaction recovery retains its existing semantics.
func (d *TxnDecisions) RetirementCount() int {
	if d == nil {
		return 0
	}
	return len(d.retired)
}
