package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"os"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// A CheckpointGroup is the fixed-membership durability owner used by local
// replicated apply. It deliberately has one on-disk format (format 0): there is
// no compatibility ladder and no alternate record grammar.
const (
	checkpointGroupFilename           = "checkpoint.vgc"
	checkpointGroupFormat      uint16 = 0
	checkpointGroupSlotBytes          = 4096
	checkpointGroupSlots              = 2
	checkpointGroupFileBytes          = checkpointGroupSlotBytes * checkpointGroupSlots
	checkpointGroupHeaderBytes        = 168
	// Byte 14 is the authenticated maximum logical apply span represented by any
	// one physical transaction in this certificate's history. Byte 15 remains
	// canonical zero padding. A max-span byte of zero is the sole canonical
	// encoding of effective span one and preserves every
	// legacy format-0 certificate byte-for-byte. Values 2..128 enable the
	// bounded consecutive-update grammar. Encoded one and values above the hard
	// bound are authenticated corruption.
	checkpointGroupMaxApplySpanOffset = 14
	checkpointGroupMemberBytes        = 64
	checkpointGroupChecksumOffset     = checkpointGroupSlotBytes - sha256.Size
	// The final 24 authenticated bytes before the checksum are outside even the
	// maximum member and retention banks. Legacy format-0 files keep them all
	// zero. A widened max span uses them as the exact transaction/range witness
	// that prevents a checksum-valid certificate from merely widening its
	// applied/transaction sanity envelope.
	checkpointGroupMaxSpanWitnessTxnOffset   = checkpointGroupChecksumOffset - 24
	checkpointGroupMaxSpanWitnessFirstOffset = checkpointGroupChecksumOffset - 16
	checkpointGroupMaxSpanWitnessLastOffset  = checkpointGroupChecksumOffset - 8
	// The retention seal occupies the authenticated 32 bytes immediately before
	// the max-span witness. The maximum 60-member bank ends at its applied field.
	checkpointGroupRetentionEndOffset     = checkpointGroupMaxSpanWitnessTxnOffset
	checkpointGroupRetentionCommitOffset  = checkpointGroupRetentionEndOffset - 24
	checkpointGroupRetentionAppliedOffset = checkpointGroupRetentionCommitOffset - 8
	checkpointGroupMaxMembers             = (checkpointGroupRetentionAppliedOffset - checkpointGroupHeaderBytes) / checkpointGroupMemberBytes
	defaultCheckpointEvery                = 128
	// MaxCheckpointGroupUpdateEntries bounds the logical index range one
	// physical group transaction may certify. It matches the replicated apply
	// port's independent bound without importing that higher layer.
	MaxCheckpointGroupUpdateEntries = 128
	checkpointGroupDigestDomainStr  = "vibedb/checkpoint-group/format-0\x00"
)

var checkpointGroupMagic = [8]byte{'V', 'I', 'B', 'E', 'C', 'P', 'G', 0}
var checkpointGroupDigestDomain = []byte(checkpointGroupDigestDomainStr)
var checkpointGroupSeedDomain = []byte("vibedb/checkpoint-group/seed-state-envelope/format-0\x00")
var checkpointGroupLineageDomain = []byte("vibedb/checkpoint-group/lineage/format-0\x00")
var checkpointRetentionSealDomain = []byte("vibedb/checkpoint-group/retention-seal/format-0\x00")
var checkpointRetentionWitnessDomain = []byte(
	"vibedb/checkpoint-group/retention-witness/format-0\x00",
)

var (
	// ErrCheckpointGroupOwned reports a direct generic mutation, Flush, Close,
	// or UpdateTables call against a table/TxnLog exclusively attached
	// to a CheckpointGroup.
	ErrCheckpointGroupOwned = errors.New(
		"vibedb: table and transaction log are exclusively owned by a checkpoint group",
	)
	// ErrCheckpointGroupPressure is a pre-publication signal. A physical
	// checkpoint would otherwise persist a reader-visible replicated suffix past
	// the certified cut. CheckpointGroup catches it, checkpoints the group, and
	// retries; callers outside the group may treat it as bounded admission.
	ErrCheckpointGroupPressure = errors.New(
		"vibedb: checkpoint group must advance before this mutation can be admitted",
	)
	// errCheckpointGroupCertificationRequired is emitted only when a primary
	// structural split reaches the table's physical fence with a visible
	// group suffix that is not yet certified. The group handles this exact
	// sentinel after the inner commit attempt has unwound, certifies the existing
	// cut, and retries the unchanged transition. Other pressure errors retain
	// their full-checkpoint path.
	errCheckpointGroupCertificationRequired = fmt.Errorf(
		"%w: structural split requires certification", ErrCheckpointGroupPressure,
	)
	// ErrCheckpointGroupCorrupt reports a missing, torn, mismatched, or
	// non-contiguous format-0 certificate/decision prefix.
	ErrCheckpointGroupCorrupt = errors.New(
		"vibedb: corrupt checkpoint group certificate or decision prefix",
	)
	// ErrCheckpointGroupMissing distinguishes a clean pre-activation replicated
	// store from a checkpoint-group reopen. Callers may create format 0 only when
	// every intended member is empty and the marker has no decision or recycled
	// BaseSequence.
	ErrCheckpointGroupMissing = errors.New(
		"vibedb: checkpoint group certificate is missing",
	)
	// ErrCheckpointGroupRecoveryRequired reports use of NewCheckpointGroup
	// beside an existing certificate. Existing format 0 must be opened through
	// OpenTablesWithCheckpointGroup so no generic recovery can commit an
	// uncertified marker suffix before the certificate is consulted.
	ErrCheckpointGroupRecoveryRequired = errors.New(
		"vibedb: checkpoint group requires certificate-authoritative recovery",
	)
	// ErrCheckpointGroupSequence reports a non-consecutive replicated apply cut
	// or exhausted internal transaction sequence. Update permits same-index
	// metadata publications or an advance of exactly +1. UpdateConsecutive
	// permits one bounded range beginning exactly at the next apply index.
	ErrCheckpointGroupSequence = errors.New(
		"vibedb: invalid checkpoint group apply sequence",
	)
	// ErrCheckpointGroupSeedChanged reports that an imported member image moved
	// after it was authenticated but before fixed group ownership could be
	// attached. No certificate is published for this pre-activation refusal.
	ErrCheckpointGroupSeedChanged = errors.New(
		"vibedb: checkpoint group seed image changed before activation",
	)
	// ErrCheckpointRetentionWitness reports a zero, stale, foreign, or otherwise
	// non-current two-slot retention witness. It is a caller qualification
	// failure, not evidence that the checkpoint group itself is corrupt.
	ErrCheckpointRetentionWitness = errors.New(
		"vibedb: checkpoint retention witness is not current",
	)
)

// isExactCheckpointGroupCertificationRequired deliberately uses identity,
// rather than errors.Is: a wrapped or joined sentinel also carries the
// unwinding/storage failure and must remain terminal.
func isExactCheckpointGroupCertificationRequired(err error) bool {
	return err == errCheckpointGroupCertificationRequired
}

// CheckpointGroupOptions fixes the periodic certificate cadence in physical
// group transactions. Zero selects 128 transactions. Since one consecutive
// update may cover MaxCheckpointGroupUpdateEntries logical apply indices, the
// default certificate lag can reach 128*MaxCheckpointGroupUpdateEntries
// logical indices. Pressure may checkpoint earlier. It never checkpoints after
// publishing the mutation that encountered pressure.
type CheckpointGroupOptions struct {
	// BootstrapTable is the sole verified image allowed at WAL cut zero.
	// Leave nil for all ordinary creates and recovery.
	BootstrapTable  *Table
	CheckpointEvery uint64
	// CheckpointBytes is a WAL-backed group's byte budget. The group
	// checkpoints before an update once any member holds this many bytes of
	// copy-on-write pages superseded since its last durable root (they stay
	// fenced from reuse until the next exact-root vector), or once the group
	// has applied CheckpointBytes*walBackedLogicalBudgetFactor logical bytes
	// since its last checkpoint. It also checkpoints at half of any member's
	// committer queue or dirty page-cache window, so the bounded staging
	// never refuses a publication. Zero selects 4 MiB.
	CheckpointBytes       uint64
	BufferedJournalWrites bool
	OverlaySlotGeometry   bool
	// WALBacked disables per-member .rjournal redo sidecars and txn.vtm
	// decision logging, relying on an external authoritative WAL (such as
	// Raft's NodeStore WAL) to replay committed entries after the last durable
	// exact-root-vector checkpoint (checkpoint.roots).
	WALBacked bool
	// WALBackedAdoptExisting permits NewCheckpointGroup(WALBacked: true) to
	// adopt primary-layout tables that were originally opened with a
	// recovery journal (detaching and truncating their .rjournal sidecars) and
	// an unused freshly-minted txn.vtm marker. Direct callers using fresh
	// journal-less buffered tables leave this false.
	WALBackedAdoptExisting bool
	// WALBackedGroupID and WALBackedLineage optionally bind the exact-root
	// vector's group and lineage identity when WALBacked is true. Zero values
	// mint fresh random 32-byte identities on creation.
	WALBackedGroupID [sha256.Size]byte
	WALBackedLineage [sha256.Size]byte
}

// CheckpointGroupSeed binds already durable member images to the one imported
// replicated-state row that may establish a group above cut one.
// Envelope is borrowed only for the constructor call. Its domain-separated
// commitment, the exact member name, and Applied are authenticated by the
// format-0 certificate before any group-owned mutation is admitted.
type CheckpointGroupSeed struct {
	Applied  uint64
	Member   string
	Envelope []byte
	// Images form the transient activation fence for every already durable
	// imported member. They are never encoded in format 0: the constructor checks
	// the exact generations while it holds every member writer, then publishes
	// group ownership before releasing those writers. Images must name every fixed
	// member except Member exactly once; a streamed snapshot whose Member already
	// contains the exact seed row may additionally name Member. The slice is
	// borrowed for the constructor call and is ignored by Seed and ValidateSeedState.
	Images []CheckpointGroupSeedImage
}

// CheckpointGroupSeedImage binds one imported table handle to the exact
// generation authenticated by its preparation scan. Table identity avoids
// a second string-keyed membership domain at the scan-to-ownership handoff.
type CheckpointGroupSeedImage struct {
	Table      *Table
	Generation uint64
}

func (o CheckpointGroupOptions) normalized() (CheckpointGroupOptions, error) {
	if o.CheckpointEvery == 0 {
		if o.WALBacked {
			o.CheckpointEvery = defaultWALBackedCheckpointEvery
		} else {
			o.CheckpointEvery = defaultCheckpointEvery
		}
	}
	if o.CheckpointEvery == math.MaxUint64 {
		return CheckpointGroupOptions{}, ErrCheckpointGroupSequence
	}
	if o.CheckpointBytes == 0 {
		o.CheckpointBytes = defaultWALBackedCheckpointBytes
	}
	if o.CheckpointBytes > math.MaxUint64/walBackedLogicalBudgetFactor {
		return CheckpointGroupOptions{}, ErrCheckpointGroupSequence
	}
	return o, nil
}

func checkpointGroupSeedProfile(seed CheckpointGroupSeed) (
	applied uint64,
	state [sha256.Size]byte,
	member [sha256.Size]byte,
	err error,
) {
	if seed.Applied <= 1 || seed.Applied == math.MaxUint64 ||
		seed.Member == "" || len(seed.Envelope) == 0 {
		return 0, [sha256.Size]byte{}, [sha256.Size]byte{}, ErrCheckpointGroupSequence
	}
	h := sha256.New()
	_, _ = h.Write(checkpointGroupSeedDomain)
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(seed.Envelope)))
	_, _ = h.Write(length[:])
	_, _ = h.Write(seed.Envelope)
	_ = h.Sum(state[:0])
	member = sha256.Sum256([]byte(seed.Member))
	return seed.Applied, state, member, nil
}

// CheckpointGroupStats is a detached counter snapshot. Checkpoints counts
// authenticated certificate advancements, while PhysicalCheckpoints counts
// the successful per-member physical folds attempted by a full checkpoint. A
// structural admission certificate can therefore advance Checkpoints without
// advancing PhysicalCheckpoints. BarrierSyncs counts the K target-journal
// Syncs plus the one certificate Sync used by ordinary checkpoints. MarkerSyncs
// counts only exceptional marker recycling; the marker is not commit authority
// and is never synced by the normal barrier. A normal transition leaves every
// Sync counter unchanged.
type CheckpointGroupStats struct {
	AppliedIndex           uint64
	CheckpointAppliedIndex uint64
	TransactionHighWater   uint64
	CheckpointTransactions uint64
	Updates                uint64
	// LargestUpdateSpan is the largest number of consecutive logical applied
	// indices represented by one successful physical Update transaction. It is
	// zero before the first transaction and one for legacy/single-entry history.
	// Updates itself retains its physical-transaction meaning.
	LargestUpdateSpan   uint64
	Checkpoints         uint64
	JournalSyncs        uint64
	MarkerSyncs         uint64
	CertificateSyncs    uint64
	BarrierSyncs        uint64
	PhysicalCheckpoints uint64
	ExplicitCheckpoints uint64
	PeriodicCheckpoints uint64
	PressureCheckpoints uint64
	// BudgetCheckpoints counts WAL-backed checkpoints taken before an update
	// because a member reached its byte budget or half of its bounded staging.
	BudgetCheckpoints uint64
	// The Budget* fields split BudgetCheckpoints by the budget that fired:
	// logical bytes applied since the last checkpoint, half the committer
	// queue, half the dirty page-cache window, half the retired-extent
	// capacity, and the superseded-bytes budget.
	BudgetLogicalCheckpoints    uint64
	BudgetQueueCheckpoints      uint64
	BudgetDirtyCheckpoints      uint64
	BudgetRetiredCheckpoints    uint64
	BudgetSupersededCheckpoints uint64
	// PeakSupersededBytes is the most copy-on-write bytes any WAL-backed
	// member had superseded since its previous durable root when a checkpoint
	// began: the peak space the byte budget let accumulate.
	PeakSupersededBytes uint64
	MarkerCheckpoints   uint64
}

// CheckpointRetentionWitness is the fixed-width authenticated evidence that
// both checkpoint certificate slots carry the same retained applied floor in
// one live group lineage. It is intentionally opaque: an applied index without
// exact revalidation through the owning group is not WAL-retention authority.
//
// Witness values are comparable and contain no borrowed storage. Only the
// owning CheckpointGroup can validate one against its still-live certificate
// descriptor and current publication.
type CheckpointRetentionWitness struct {
	applied    uint64
	commitment [24]byte
}

// BindsAppliedIndex reports whether the complete witness certifies applied.
// It deliberately does not expose a detachable scalar retention authority.
func (w CheckpointRetentionWitness) BindsAppliedIndex(applied uint64) bool {
	return applied != 0 && w.applied == applied && !w.IsZero()
}

// Commitment returns the canonical fixed-width commitment suitable for
// binding into a future WAL generation lineage record. It is not independently
// valid without ValidateRetentionWitness on the owning checkpoint group.
func (w CheckpointRetentionWitness) Commitment() [sha256.Size]byte {
	return checkpointRetentionWitnessCommitment(w)
}

// IsZero reports the invalid zero witness.
func (w CheckpointRetentionWitness) IsZero() bool {
	return w == (CheckpointRetentionWitness{})
}

type checkpointGroupMember struct {
	name       string
	nameDigest [sha256.Size]byte
	collection *Table
	storeID    [16]byte
	journalID  [16]byte
	// joinedAt and leftAt are the replicated indexes at which a WAL-backed
	// member joins or leaves the group (zero: none pending). A root vector at
	// cut names the member iff joinedAt <= cut < leftAt; checkpoints settle
	// both once a published cut reaches them.
	joinedAt uint64
	leftAt   uint64
}

type checkpointGroupCertificate struct {
	sequence            uint64
	applied             uint64
	txnHighWater        uint64
	txnBase             uint64
	maxApplySpan        uint8
	maxSpanTxn          uint64
	maxSpanFirst        uint64
	maxSpanLast         uint64
	markerEpoch         uint64
	markerID            [16]byte
	seedApplied         uint64
	seedState           [sha256.Size]byte
	seedMember          [sha256.Size]byte
	retentionApplied    uint64
	retentionCommitment [24]byte
	members             []checkpointGroupMember
}

// CheckpointGroup exclusively owns one TxnLog and a fixed table set. It
// uses an internal transaction ordinal, separate from the Raft index, so a
// same-index snapshot-base metadata publication can be certified without
// weakening consecutive Raft apply validation.
type CheckpointGroup struct {
	mu sync.Mutex

	// certificateSync replaces the certificate file's durability barrier in
	// tests. It is nil in production; see SetCertificateSyncForTesting.
	certificateSync atomic.Pointer[func(*os.File) error]

	log              *TxnLog
	members          []checkpointGroupMember
	retentionMembers [checkpointGroupSlots][]checkpointGroupMember
	// walBackedOrder and walBackedVector are checkpointWALBackedLocked's
	// reusable snapshot-order and published-member buffers; guarded by mu.
	walBackedOrder  []*Table
	walBackedVector []checkpointGroupMember
	// memberIntents mirrors the durable member-intent file: the files of
	// members whose join or leave no published vector has settled yet.
	memberIntents []checkpointMemberIntent
	namedMembers  []NamedTable
	nameIdx       bytemap.Table[uint32]
	opts          CheckpointGroupOptions
	file          *os.File
	fileInfo      os.FileInfo
	batch         checkpointGroupBatchWorkspace
	certBuf       [checkpointGroupSlotBytes]byte

	walBacked              bool
	walBackedCheckpointing atomic.Bool
	rootVectorCheckpoint   *ExactRootVectorCheckpoint
	walGroupID             [sha256.Size]byte
	walLineage             [sha256.Size]byte
	rootVectorSequence     uint64

	sequence            uint64
	txnBase             uint64
	markerEpoch         uint64
	markerID            [16]byte
	txn                 uint64
	applied             uint64
	maxApplySpan        uint8
	maxSpanTxn          uint64
	maxSpanFirst        uint64
	maxSpanLast         uint64
	certMaxApplySpan    uint8
	certMaxSpanTxn      uint64
	certMaxSpanFirst    uint64
	certMaxSpanLast     uint64
	seedApplied         uint64
	seedState           [sha256.Size]byte
	seedMember          [sha256.Size]byte
	retentionApplied    uint64
	retentionCommitment [24]byte
	closed              bool
	closeErr            error
	poison              error
	// Only successful local publication or an explicit recovery fence may
	// make a membership retry device-silent. Readable bytes alone do not.
	membershipDurableSequence uint64

	visibleApplied atomic.Uint64
	visibleTxn     atomic.Uint64
	certApplied    atomic.Uint64
	certTxn        atomic.Uint64
	foldedTxn      atomic.Uint64

	updates             atomic.Uint64
	checkpoints         atomic.Uint64
	journalSyncs        atomic.Uint64
	markerSyncs         atomic.Uint64
	certificateSyncs    atomic.Uint64
	barrierSyncs        atomic.Uint64
	physicalCheckpoints atomic.Uint64
	explicitCheckpoints atomic.Uint64
	periodicCheckpoints atomic.Uint64
	pressureCheckpoints atomic.Uint64
	budgetCheckpoints   atomic.Uint64
	budgetTriggers      [walBackedTriggers]atomic.Uint64
	peakSupersededBytes atomic.Uint64
	markerCheckpoints   atomic.Uint64
	// walBackedLogicalBytes counts logical bytes applied since the last
	// WAL-backed checkpoint (the replay a crash would cost). It is protected
	// by mu.
	walBackedLogicalBytes uint64
}

func (g *CheckpointGroup) rebuildNameIndex() {
	g.nameIdx.Reset()
	g.nameIdx.Reserve(len(g.members))
	for i := range g.members {
		if g.members[i].leftAt == 0 {
			g.nameIdx.PutString(g.members[i].name, uint32(i))
		}
	}
}

func (g *CheckpointGroup) memberByName(name string) *Table {
	if idx, ok := g.nameIdx.GetString(name); ok && int(idx) < len(g.members) {
		m := &g.members[idx]
		if m.leftAt == 0 && m.name == name {
			return m.collection
		}
	}
	return nil
}

// checkpointGroupFaultPoint is a package test seam. Production leaves the hook
// nil. Each point is after the named operation has completed.
type checkpointGroupFaultPoint uint8

const (
	checkpointGroupAfterJournalSync checkpointGroupFaultPoint = iota + 1
	checkpointGroupAfterMarkerSync
	checkpointGroupAfterCertificateWrite
	checkpointGroupAfterCertificateSync
	checkpointGroupAfterPhysicalCheckpoint
	checkpointGroupAfterCertificateRename
	checkpointGroupAfterPrepareAppend
	checkpointGroupAfterDecisionAppend
	checkpointGroupAfterMembershipWrite
	checkpointGroupAfterMembershipSync
	checkpointGroupAfterMembershipDirectorySync
)

var (
	checkpointGroupFaultHook                         func(checkpointGroupFaultPoint) error
	checkpointGroupAfterInitialValidationHook        func()
	checkpointGroupAfterDirectoryMembershipHook      func()
	checkpointGroupAfterActivationBaselineRemoveHook func(*TxnLog) error
	checkpointGroupCertificateCloseHook              func(*os.File) error
	checkpointGroupGenericDatabaseAfterPrecheckHook  func()
	// checkpointGroupNamespaceLease serializes the in-process engine entry
	// points that can create/open a table with the activation scan and
	// fixed-name certificate publication. It is intentionally process-global:
	// activation is rare, and avoiding a path-keyed lease keeps symlink/rename
	// aliases from splitting the fence. Cross-process catalog ownership remains
	// the caller's existing exclusive-directory responsibility.
	checkpointGroupNamespaceLease sync.RWMutex
)

// Owns reports whether the exact name/handle set is the group's fixed
// membership. It performs no I/O.
func (g *CheckpointGroup) Owns(members []NamedTable) bool {
	if g == nil {
		return false
	}
	var ordered []checkpointGroupMember
	var err error
	if g.walBacked && g.opts.WALBackedAdoptExisting {
		ordered, err = checkpointGroupMembersForWALBackedAdopt(members)
	} else {
		ordered, err = checkpointGroupMembersForMode(members, g.walBacked)
	}
	if err != nil || len(ordered) != len(g.members) {
		return false
	}
	for i := range ordered {
		if ordered[i].name != g.members[i].name || ordered[i].collection != g.members[i].collection {
			return false
		}
	}
	return true
}

// SeedPending reports an authenticated format-0 seed certificate whose state
// transition has not yet reached the certified cut. It performs no I/O and is
// used only to keep staged images non-serving until exact activation resumes.
func (g *CheckpointGroup) SeedPending() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	pending := !g.closed && g.seedApplied > 1 && g.certApplied.Load() == 0
	g.mu.Unlock()
	return pending
}

// SeedAppliedIndex reports the imported cut authenticated by this group. The
// boolean is false for an ordinary format-0 group.
func (g *CheckpointGroup) SeedAppliedIndex() (uint64, bool) {
	if g == nil {
		return 0, false
	}
	g.mu.Lock()
	applied := g.seedApplied
	seeded := !g.closed && applied > 1
	g.mu.Unlock()
	return applied, seeded
}

// SeedStateAuthoritative reports the unique certified transaction that wrote
// the seed envelope itself. The later snapshot-base binding is a second
// same-Applied group transition, so its State envelope must not be compared to
// the original seed commitment.
func (g *CheckpointGroup) SeedStateAuthoritative() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	authoritative := !g.closed && g.seedApplied > 1 &&
		g.applied == g.seedApplied && g.txn == 1 &&
		g.certApplied.Load() == g.seedApplied && g.certTxn.Load() == 1
	g.mu.Unlock()
	return authoritative
}

// SeedActivationPending reports either the C0 seed interval or a certified
// prefix that does not yet include the required second same-index immutable
// snapshot-base transition. It deliberately reads certificate high-water, not
// the newer visible suffix: a crash discards any published but uncertified
// second transition and must reopen non-serving.
func (g *CheckpointGroup) SeedActivationPending() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	pending := !g.closed && g.seedApplied > 1 &&
		(g.certTxn.Load() < 2 || g.certApplied.Load() < g.seedApplied)
	g.mu.Unlock()
	return pending
}

// ValidateSeedState proves that an imported State envelope is exactly the one
// committed by this group's seed certificate. seeded is false for an ordinary
// format-0 group; callers must not infer seed authority from cut shape alone.
func (g *CheckpointGroup) ValidateSeedState(
	applied uint64,
	member string,
	envelope []byte,
) (seeded bool, err error) {
	if g == nil {
		return false, nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return false, err
	}
	if g.seedApplied == 0 {
		return false, nil
	}
	wantApplied, wantState, wantMember, err := checkpointGroupSeedProfile(
		CheckpointGroupSeed{Applied: applied, Member: member, Envelope: envelope},
	)
	if err != nil || wantApplied != g.seedApplied || wantState != g.seedState ||
		wantMember != g.seedMember {
		return true, fmt.Errorf("%w: imported state differs from seed certificate", ErrCheckpointGroupCorrupt)
	}
	return true, nil
}

// qualifyLog is the read-only qualification half of TxnLog.EnsureMinted for an
// authenticated active group. It retains the canonical g.mu -> log.commitMu
// order through every certificate descriptor and membership read, including
// the close interval after terminal retirement releases commitMu but before it
// closes and clears the certificate descriptor.
func (g *CheckpointGroup) qualifyLog(log *TxnLog) error {
	if g == nil || log == nil {
		return ErrCheckpointGroupOwned
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	log.commitMu.Lock()
	defer log.commitMu.Unlock()
	if g.walBacked {
		if g.log != log || log.checkpointGroup != g || g.rootVectorCheckpoint == nil {
			return ErrCheckpointGroupOwned
		}
		if err := g.checkUsableLocked(); err != nil {
			return err
		}
		if err := log.verifyRootDirectoryLocked(); err != nil {
			return err
		}
		if err := log.validateTablesLocked(g.namedMembers); err != nil {
			return err
		}
		return validateCheckpointGroupDirectoryMembership(log, g.members)
	}
	if g == nil || log == nil || g.log != log || log.checkpointGroup != g ||
		g.file == nil || g.fileInfo == nil || log.marker == nil {
		return ErrCheckpointGroupOwned
	}
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	header := log.marker.Header()
	if header.MarkerID != g.markerID || header.Epoch != g.markerEpoch {
		return fmt.Errorf("%w: transaction marker identity", ErrCheckpointGroupCorrupt)
	}
	current, err := log.root.Lstat(checkpointGroupFilename)
	if err != nil {
		return err
	}
	descriptor, err := g.file.Stat()
	if err != nil {
		return err
	}
	if !current.Mode().IsRegular() || !descriptor.Mode().IsRegular() ||
		!os.SameFile(current, descriptor) || !os.SameFile(current, g.fileInfo) {
		return fmt.Errorf("%w: certificate entry changed", ErrCheckpointGroupCorrupt)
	}
	log.regMu.Lock()
	if len(log.registered) != len(g.members) {
		log.regMu.Unlock()
		return fmt.Errorf("%w: fixed checkpoint registration count", ErrTxnTable)
	}
	for _, member := range g.members {
		if _, ok := log.registered[member.collection]; !ok ||
			member.collection.checkpointGroup.Load() != g {
			log.regMu.Unlock()
			return fmt.Errorf("%w: fixed checkpoint member %q", ErrTxnTable, member.name)
		}
	}
	log.regMu.Unlock()
	if err := log.validateTablesLocked(g.namedMembers); err != nil {
		return err
	}
	return validateCheckpointGroupDirectoryMembership(log, g.members)
}

// AppliedIndex is the current reader-visible group cut.
func (g *CheckpointGroup) AppliedIndex() uint64 {
	if g == nil {
		return 0
	}
	return g.visibleApplied.Load()
}

// CheckpointAppliedIndex is the certificate-backed contiguous apply cut. It
// moves immediately after the authenticated certificate Sync, even if a later
// physical fold must be retried; the synced target journals and decision
// prefix already make that cut replayable. WAL deletion requires additional
// Raft term, configuration, lineage, witness, and retained-suffix proofs.
func (g *CheckpointGroup) CheckpointAppliedIndex() uint64 {
	if g == nil {
		return 0
	}
	return g.certApplied.Load()
}

// Stats returns a detached counter snapshot.
func (g *CheckpointGroup) Stats() CheckpointGroupStats {
	if g == nil {
		return CheckpointGroupStats{}
	}
	g.mu.Lock()
	applied, txn, maxApplySpan := g.applied, g.txn, g.maxApplySpan
	g.mu.Unlock()
	largestUpdateSpan := uint64(maxApplySpan)
	if largestUpdateSpan == 0 && txn != 0 {
		largestUpdateSpan = 1
	}
	journal := g.journalSyncs.Load()
	marker := g.markerSyncs.Load()
	certificate := g.certificateSyncs.Load()
	return CheckpointGroupStats{
		AppliedIndex: applied, CheckpointAppliedIndex: g.certApplied.Load(),
		TransactionHighWater: txn, CheckpointTransactions: g.certTxn.Load(),
		Updates: g.updates.Load(), LargestUpdateSpan: largestUpdateSpan,
		Checkpoints:  g.checkpoints.Load(),
		JournalSyncs: journal, MarkerSyncs: marker,
		CertificateSyncs: certificate, BarrierSyncs: g.barrierSyncs.Load(),
		PhysicalCheckpoints: g.physicalCheckpoints.Load(),
		ExplicitCheckpoints: g.explicitCheckpoints.Load(),
		PeriodicCheckpoints: g.periodicCheckpoints.Load(),
		PressureCheckpoints: g.pressureCheckpoints.Load(),
		BudgetCheckpoints:   g.budgetCheckpoints.Load(),

		BudgetLogicalCheckpoints:    g.budgetTriggers[walBackedTriggerLogical].Load(),
		BudgetQueueCheckpoints:      g.budgetTriggers[walBackedTriggerQueue].Load(),
		BudgetDirtyCheckpoints:      g.budgetTriggers[walBackedTriggerDirty].Load(),
		BudgetRetiredCheckpoints:    g.budgetTriggers[walBackedTriggerRetired].Load(),
		BudgetSupersededCheckpoints: g.budgetTriggers[walBackedTriggerSuperseded].Load(),
		PeakSupersededBytes:         g.peakSupersededBytes.Load(),
		MarkerCheckpoints:           g.markerCheckpoints.Load(),
	}
}

// SetCertificateSyncForTesting installs a deterministic fault and latency seam
// for the authenticated certificate's durability barrier. The hook runs exactly
// where the real Sync runs, under the group lock and every lock its caller
// holds, and must perform the Sync itself (or fail). Nil restores the real
// barrier.
func (g *CheckpointGroup) SetCertificateSyncForTesting(sync func(*os.File) error) {
	if g == nil {
		return
	}
	if sync == nil {
		g.certificateSync.Store(nil)
		return
	}
	g.certificateSync.Store(&sync)
}

func (g *CheckpointGroup) checkUsableLocked() error {
	if g.closed || g.log == nil || g.log.checkpointGroup != g {
		return ErrCheckpointGroupOwned
	}
	if g.poison != nil {
		return fmt.Errorf("%w: %w", ErrTxnLogPoisoned, g.poison)
	}
	if g.walBacked {
		if g.rootVectorCheckpoint == nil {
			return fmt.Errorf("%w: exact-root vector checkpoint is not open", ErrCheckpointGroupCorrupt)
		}
		return nil
	}
	if g.log.marker == nil || g.log.marker.Header().MarkerID != g.markerID ||
		g.log.marker.Header().Epoch != g.markerEpoch ||
		g.log.marker.Header().BaseSequence != g.txnBase {
		return fmt.Errorf("%w: transaction marker lineage", ErrCheckpointGroupCorrupt)
	}
	return nil
}

func (g *CheckpointGroup) poisonLocked(err error) error {
	if err == nil {
		return nil
	}
	if g.poison == nil {
		g.poison = err
	}
	if g.log != nil && g.log.poison == nil {
		g.log.poison = err
	}
	return err
}

// Close gracefully checkpoints and then replaces exclusive ownership with a
// terminal mutation fence. It does not close the caller-owned tables or
// TxnLog; their resource Close paths become legal only after this succeeds,
// while generic mutation can never resume beside the persistent certificate.
func (g *CheckpointGroup) Close() error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return g.closeErr
	}
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if err := g.checkpointLocked(); err != nil {
		return err
	}
	g.log.commitMu.Lock()
	order := make([]*Table, len(g.members))
	for i := range g.members {
		order[i] = g.members[i].collection
	}
	sortTableSnapshotOrder(order)
	for _, collection := range order {
		collection.writer.Lock()
	}
	for _, member := range g.members {
		if member.collection.checkpointGroup.Load() != g {
			for i := len(order) - 1; i >= 0; i-- {
				order[i].writer.Unlock()
			}
			g.log.commitMu.Unlock()
			return ErrCheckpointGroupOwned
		}
	}
	for _, member := range g.members {
		member.collection.checkpointGroupRetired.Store(true)
		member.collection.checkpointGroup.Store(nil)
	}
	for i := len(order) - 1; i >= 0; i-- {
		order[i].writer.Unlock()
	}
	g.log.checkpointGroupRetired = true
	g.log.checkpointGroup = nil
	g.log.commitMu.Unlock()
	g.closed = true
	if g.walBacked {
		g.closeErr = g.rootVectorCheckpoint.Close()
		g.rootVectorCheckpoint = nil
		return g.closeErr
	}
	if checkpointGroupCertificateCloseHook != nil {
		g.closeErr = checkpointGroupCertificateCloseHook(g.file)
	} else {
		g.closeErr = g.file.Close()
	}
	g.file = nil
	return g.closeErr
}

// CloseCompleted reports whether Close completed the terminal ownership
// transition. A certificate-descriptor Close error is sticky, but the member
// resources are already safe to close once this returns true.
func (g *CheckpointGroup) CloseCompleted() bool {
	if g == nil {
		return true
	}
	g.mu.Lock()
	closed := g.closed
	g.mu.Unlock()
	return closed
}

func (c *Table) checkpointGroupPhysicalFence() error {
	if c == nil {
		return ErrClosed
	}
	group := c.checkpointGroup.Load()
	if group == nil {
		return nil
	}
	if group.walBacked && group.walBackedCheckpointing.Load() {
		return nil
	}
	if group.visibleTxn.Load() > group.certTxn.Load() {
		return ErrCheckpointGroupPressure
	}
	return nil
}

func (c *Table) rejectCheckpointGroupOwner() error {
	if c != nil && (c.checkpointGroup.Load() != nil || c.checkpointGroupRetired.Load()) {
		return ErrCheckpointGroupOwned
	}
	return nil
}

func (c *Table) rejectActiveCheckpointGroupOwner() error {
	if c != nil && c.checkpointGroup.Load() != nil {
		return ErrCheckpointGroupOwned
	}
	return nil
}
