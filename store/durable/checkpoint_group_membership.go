package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A membership transition is deliberately a separate, two-slot certificate.
// checkpoint.vgc remains the sole authority for the serving membership until
// the catalog has published the target generation.  This file only proves that
// the target was prepared from an exact, fully checkpointed source cut.
//
// The file is two equal slots. A slot holds one certificate (its header,
// members and checksum) followed by zero fill; its size is a multiple of
// checkpointMembershipSlotAlign large enough for the certificate. A
// certificate that outgrows the file's slots replaces the file atomically with
// larger ones, carrying the newest prior certificate, so membership size is
// bounded only by the root vector's encoding.
const (
	checkpointMembershipFilename            = "checkpoint-membership.vgm"
	checkpointMembershipTempFilename        = checkpointMembershipFilename + ".tmp"
	checkpointMembershipFormat       uint16 = 0
	checkpointMembershipSlotAlign           = 4096
	checkpointMembershipSlots               = 2
	checkpointMembershipHeaderBytes         = 304
	checkpointMembershipMemberBytes         = 104
	checkpointMembershipMaxMembers          = storeio.RootVectorMaxMembers
)

// checkpointMembershipCertificateBytes is the encoded size of a certificate
// with count members, checksum included.
func checkpointMembershipCertificateBytes(count int) int {
	return checkpointMembershipHeaderBytes + count*checkpointMembershipMemberBytes + sha256.Size
}

// checkpointMembershipSlotBytes is the smallest slot holding a certificate
// of the given encoded size.
func checkpointMembershipSlotBytes(certificateBytes int) int {
	return (certificateBytes + checkpointMembershipSlotAlign - 1) &^ (checkpointMembershipSlotAlign - 1)
}

// checkpointMembershipFileSlotBytes validates a certificate file's size and
// returns its slot size.
func checkpointMembershipFileSlotBytes(size int64) (int, error) {
	maxSlot := checkpointMembershipSlotBytes(checkpointMembershipCertificateBytes(checkpointMembershipMaxMembers))
	if size <= 0 || size%(checkpointMembershipSlots*checkpointMembershipSlotAlign) != 0 ||
		size/checkpointMembershipSlots > int64(maxSlot) {
		return 0, ErrCheckpointMembershipTransition
	}
	return int(size / checkpointMembershipSlots), nil
}

var checkpointMembershipMagic = [8]byte{'V', 'I', 'B', 'E', 'C', 'P', 'M', 0}
var checkpointMembershipDigestDomain = []byte("vibedb/checkpoint-membership/format-0\x00")
var checkpointMembershipSourceDomain = []byte("vibedb/checkpoint-membership/source/format-0\x00")
var checkpointMembershipTargetDomain = []byte("vibedb/checkpoint-membership/target/format-0\x00")

// ErrCheckpointMembershipTransition reports a stale, substituted, torn, or
// otherwise noncanonical membership transition. It never grants serving
// authority; checkpoint.vgc and the caller's catalog publication still do.
var ErrCheckpointMembershipTransition = errors.New("vibedb: invalid checkpoint membership transition")

// CheckpointMembershipWitness is the compact authenticated receipt returned by
// PrepareMembershipTransition. It is safe to persist in a catalog operation.
type CheckpointMembershipWitness struct {
	Sequence uint64
	Source   [sha256.Size]byte
	Target   [sha256.Size]byte
}

type checkpointMembershipMember struct {
	nameDigest [sha256.Size]byte
	pathDigest [sha256.Size]byte
	storeID    [16]byte
	journalID  [16]byte
	generation uint64
}

type checkpointMembershipCertificate struct {
	sequence       uint64
	sourceSequence uint64
	applied        uint64
	txnHighWater   uint64
	markerEpoch    uint64
	markerID       [16]byte
	source         [sha256.Size]byte
	target         [sha256.Size]byte
	authorization  [sha256.Size]byte
	// prepared remains the original Raft-command witness after the exact
	// committed control entry advances the shared source tables once.
	prepared      CheckpointMembershipWitness
	commandDigest [sha256.Size]byte
	members       []checkpointMembershipMember
}

type checkpointMembershipRecoveryAuthority struct {
	witness       CheckpointMembershipWitness
	authorization [sha256.Size]byte
}

// ObserveMembershipTransition settles an outcome-unknown prepare against the
// exact current checkpoint owner and rollout authorization. The source may
// have applied entries that changed no table since it was prepared. It does
// not activate the target membership.
func (g *CheckpointGroup) ObserveMembershipTransition(
	witness CheckpointMembershipWitness,
	authorization [sha256.Size]byte,
) error {
	if g == nil || witness.Sequence == 0 || witness.Source == ([sha256.Size]byte{}) ||
		witness.Target == ([sha256.Size]byte{}) || authorization == ([sha256.Size]byte{}) {
		return ErrCheckpointMembershipTransition
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return err
	}
	if g.walBacked && !g.opts.WALBackedAdoptExisting {
		return ErrCheckpointMembershipTransition
	}
	sourceCert := g.certificateLocked()
	if g.walBacked {
		sourceCert = g.walBackedCertificateLocked()
	}
	record, err := openCheckpointMembershipCertificate(g.log)
	if err != nil || checkpointMembershipWitness(record) != witness ||
		record.authorization != authorization {
		return errors.Join(ErrCheckpointMembershipTransition, err)
	}
	if record.prepared.Sequence == 0 && sourceCert.applied > record.applied &&
		sourceCert.txnHighWater >= record.txnHighWater &&
		sourceCert.txnHighWater-record.txnHighWater == sourceCert.applied-record.applied {
		sourceCert.applied, sourceCert.txnHighWater = record.applied, record.txnHighWater
	}
	if record.source != checkpointMembershipSourceDigest(sourceCert) {
		return ErrCheckpointMembershipTransition
	}
	return g.ensureMembershipDurableLocked(record)
}

// PrepareMembershipTransition durably stages one exact replacement membership
// from the current fully folded cut. authorization must be the caller's
// authenticated catalog-rollout digest. The target tables are borrowed;
// they remain non-serving and outside the CheckpointGroup after this returns.
//
// The cold path performs one checkpoint as needed, an empty marker rollover,
// and one transition-file fsync. Retry of the same target is device-silent.
func (g *CheckpointGroup) PrepareMembershipTransition(
	target []NamedTable,
	authorization [sha256.Size]byte,
) (CheckpointMembershipWitness, error) {
	if g == nil || authorization == ([sha256.Size]byte{}) {
		return CheckpointMembershipWitness{}, ErrCheckpointMembershipTransition
	}
	if g.walBacked && !g.opts.WALBackedAdoptExisting {
		return CheckpointMembershipWitness{}, ErrCheckpointMembershipTransition
	}
	var ordered []checkpointGroupMember
	var err error
	if g.walBacked {
		ordered, err = checkpointGroupMembersForWALBackedAdopt(target)
	} else {
		ordered, err = checkpointGroupMembers(target)
	}
	if err != nil || len(ordered) > checkpointMembershipMaxMembers {
		return CheckpointMembershipWitness{}, errors.Join(ErrCheckpointMembershipTransition, err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if err := g.checkUsableLocked(); err != nil {
		return CheckpointMembershipWitness{}, err
	}
	if g.walBacked {
		if g.rootVectorSequence >= math.MaxUint64-2 {
			return CheckpointMembershipWitness{}, ErrCheckpointGroupSequence
		}
	} else if g.sequence >= math.MaxUint64-1 || g.markerEpoch == math.MaxUint64 {
		return CheckpointMembershipWitness{}, ErrCheckpointGroupSequence
	}
	currentCert := func() checkpointGroupCertificate {
		if g.walBacked {
			return g.walBackedCertificateLocked()
		}
		return g.certificateLocked()
	}
	order := checkpointMembershipLockOrder(ordered)
	lockCheckpointMembershipTables(order)
	fast, fastErr := buildCheckpointMembershipCertificate(
		g, currentCert(), ordered, authorization,
	)
	if fastErr == nil {
		if prior, openErr := openCheckpointMembershipCertificate(g.log); openErr == nil &&
			prior.source == fast.source && prior.target == fast.target &&
			prior.authorization == fast.authorization {
			unlockCheckpointMembershipTables(order)
			if err := g.ensureMembershipDurableLocked(prior); err != nil {
				return CheckpointMembershipWitness{}, err
			}
			return checkpointMembershipWitness(prior), nil
		}
	}
	unlockCheckpointMembershipTables(order)
	if g.walBacked {
		if err := g.checkpointWALBackedLocked(); err != nil {
			return CheckpointMembershipWitness{}, err
		}
	} else {
		if err := g.checkpointLocked(); err != nil {
			return CheckpointMembershipWitness{}, err
		}
		// An empty marker is essential: after a catalog-selected target reopen there
		// must be no retained decision whose participants name the old stores.
		if err := g.recycleMarkerLocked(); err != nil {
			return CheckpointMembershipWitness{}, err
		}
	}
	lockCheckpointMembershipTables(order)
	defer unlockCheckpointMembershipTables(order)
	cert := currentCert()
	record, err := buildCheckpointMembershipCertificate(g, cert, ordered, authorization)
	if err != nil {
		return CheckpointMembershipWitness{}, err
	}
	witness, err := writeCheckpointMembershipCertificate(g.log, record)
	if err != nil {
		return CheckpointMembershipWitness{}, g.poisonLocked(journalCommitOutcomeUnknown(err))
	}
	g.membershipDurableSequence = witness.Sequence
	return witness, nil
}

func checkpointMembershipLockOrder(members []checkpointGroupMember) []*Table {
	order := make([]*Table, len(members))
	for i := range members {
		order[i] = members[i].collection
	}
	sortTableSnapshotOrder(order)
	return order
}

func lockCheckpointMembershipTables(order []*Table) {
	for _, collection := range order {
		collection.writer.Lock()
	}
}

func unlockCheckpointMembershipTables(order []*Table) {
	for i := len(order) - 1; i >= 0; i-- {
		order[i].writer.Unlock()
	}
}

func buildCheckpointMembershipCertificate(
	owner *CheckpointGroup,
	source checkpointGroupCertificate,
	target []checkpointGroupMember,
	authorization [sha256.Size]byte,
) (checkpointMembershipCertificate, error) {
	if len(target) == 0 || len(target) > checkpointMembershipMaxMembers ||
		authorization == ([sha256.Size]byte{}) {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	record := checkpointMembershipCertificate{
		sequence: 1, sourceSequence: source.sequence, applied: source.applied,
		txnHighWater: source.txnHighWater, markerEpoch: source.markerEpoch,
		markerID: source.markerID, source: checkpointMembershipSourceDigest(source),
		authorization: authorization,
		members:       make([]checkpointMembershipMember, len(target)),
	}
	for i, member := range target {
		journalInvalid := member.collection == nil ||
			(member.collection.journal == nil && !(owner != nil && owner.walBacked && owner.opts.WALBackedAdoptExisting)) ||
			(member.collection.journal != nil && member.collection.journal.Cursor() != 0)
		if member.collection == nil || member.collection.file == nil ||
			member.collection.closed || member.collection.Generation() == 0 ||
			member.collection.Generation() != member.collection.DurableGeneration() ||
			journalInvalid ||
			(member.collection.checkpointGroup.Load() != nil &&
				member.collection.checkpointGroup.Load() != owner) ||
			member.collection.checkpointGroupRetired.Load() {
			return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
		}
		record.members[i] = checkpointMembershipMember{
			nameDigest: member.nameDigest,
			pathDigest: sha256.Sum256([]byte(filepath.Base(member.collection.file.Name()))),
			storeID:    member.storeID, journalID: member.journalID,
			generation: member.collection.DurableGeneration(),
		}
	}
	record.target = checkpointMembershipTargetDigest(record.members)
	return record, nil
}

func checkpointMembershipSourceDigest(c checkpointGroupCertificate) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(checkpointMembershipSourceDomain)
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], c.applied)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], c.txnHighWater)
	_, _ = h.Write(scalar[:])
	_, _ = h.Write([]byte{c.maxApplySpan})
	binary.LittleEndian.PutUint64(scalar[:], c.maxSpanTxn)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], c.maxSpanFirst)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], c.maxSpanLast)
	_, _ = h.Write(scalar[:])
	_, _ = h.Write(c.markerID[:])
	binary.LittleEndian.PutUint64(scalar[:], c.seedApplied)
	_, _ = h.Write(scalar[:])
	_, _ = h.Write(c.seedState[:])
	_, _ = h.Write(c.seedMember[:])
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(c.members)))
	_, _ = h.Write(scalar[:])
	for _, member := range c.members {
		_, _ = h.Write(member.nameDigest[:])
		_, _ = h.Write(member.storeID[:])
		_, _ = h.Write(member.journalID[:])
	}
	var out [sha256.Size]byte
	_ = h.Sum(out[:0])
	return out
}

func checkpointMembershipTargetDigest(members []checkpointMembershipMember) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(checkpointMembershipTargetDomain)
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(members)))
	_, _ = h.Write(scalar[:])
	for _, member := range members {
		_, _ = h.Write(member.nameDigest[:])
		_, _ = h.Write(member.pathDigest[:])
		_, _ = h.Write(member.storeID[:])
		_, _ = h.Write(member.journalID[:])
		binary.LittleEndian.PutUint64(scalar[:], member.generation)
		_, _ = h.Write(scalar[:])
	}
	var out [sha256.Size]byte
	_ = h.Sum(out[:0])
	return out
}

func checkpointMembershipMembersFromTables(
	members []checkpointGroupMember,
) ([]checkpointMembershipMember, error) {
	target := make([]checkpointMembershipMember, len(members))
	for i, member := range members {
		if member.collection == nil || member.collection.file == nil ||
			member.collection.Generation() == 0 ||
			member.collection.Generation() != member.collection.DurableGeneration() {
			return nil, ErrCheckpointMembershipTransition
		}
		target[i] = checkpointMembershipMember{
			nameDigest: member.nameDigest,
			pathDigest: sha256.Sum256([]byte(filepath.Base(member.collection.file.Name()))),
			storeID:    member.storeID, journalID: member.journalID,
			generation: member.collection.DurableGeneration(),
		}
	}
	return target, nil
}

func selectCheckpointMembershipForRecovery(
	log *TxnLog,
	file *os.File,
	source checkpointGroupCertificate,
	members []checkpointGroupMember,
	authority checkpointMembershipRecoveryAuthority,
) (checkpointGroupCertificate, error) {
	if file == nil || source.sequence == math.MaxUint64 ||
		authority.authorization == ([sha256.Size]byte{}) {
		return checkpointGroupCertificate{}, ErrCheckpointMembershipTransition
	}
	record, err := openCheckpointMembershipCertificate(log)
	if err != nil || checkpointMembershipWitness(record) != authority.witness ||
		record.authorization != authority.authorization ||
		record.source != checkpointMembershipSourceDigest(source) {
		return checkpointGroupCertificate{}, errors.Join(ErrCheckpointMembershipTransition, err)
	}
	target, err := checkpointMembershipMembersFromTables(members)
	if err != nil || record.target != checkpointMembershipTargetDigest(target) ||
		!slices.EqualFunc(record.members, target, func(a, b checkpointMembershipMember) bool {
			return a == b
		}) {
		return checkpointGroupCertificate{}, errors.Join(ErrCheckpointMembershipTransition, err)
	}
	selected := source
	selected.sequence++
	selected.members = members
	// Retention seals bind membership lineage and cannot cross replacement.
	selected.retentionApplied = 0
	selected.retentionCommitment = [24]byte{}
	if err := validateCheckpointGroupCertificateMembers(selected, members); err != nil {
		return checkpointGroupCertificate{}, errors.Join(ErrCheckpointMembershipTransition, err)
	}
	encoded, err := encodeCheckpointGroupCertificate(selected)
	if err != nil {
		return checkpointGroupCertificate{}, errors.Join(ErrCheckpointMembershipTransition, err)
	}
	// A process restart may see a complete membership write whose caller
	// never observed Sync. Fence that authority before publishing its target.
	if err := syncCheckpointMembershipCertificate(log, record); err != nil {
		return checkpointGroupCertificate{}, err
	}
	if _, err := file.WriteAt(
		encoded, int64(selected.sequence%checkpointGroupSlots)*checkpointGroupSlotBytes,
	); err != nil {
		return checkpointGroupCertificate{}, journalCommitOutcomeUnknown(err)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterCertificateWrite); err != nil {
			return checkpointGroupCertificate{}, err
		}
	}
	if err := file.Sync(); err != nil {
		return checkpointGroupCertificate{}, journalCommitOutcomeUnknown(err)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterCertificateSync); err != nil {
			return checkpointGroupCertificate{}, err
		}
	}
	return selected, nil
}

func validateSelectedCheckpointMembership(
	log *TxnLog,
	selected checkpointGroupCertificate,
	members []checkpointGroupMember,
	authority checkpointMembershipRecoveryAuthority,
) error {
	record, err := openCheckpointMembershipCertificate(log)
	if err != nil || checkpointMembershipWitness(record) != authority.witness ||
		record.authorization != authority.authorization ||
		record.applied > selected.applied ||
		record.txnHighWater > selected.txnHighWater ||
		record.markerID != selected.markerID {
		return errors.Join(ErrCheckpointMembershipTransition, err)
	}
	target, err := checkpointMembershipMembersFromTables(members)
	// The checkpoint has already selected this exact membership. Ordinary
	// target writes may advance its generations and applied cut; they cannot
	// substitute a different member/path. The source-to-target selection above
	// still requires the byte-exact prepared/finalized target generations.
	if err != nil || !checkpointMembershipFinalizedMembers(record.members, target) {
		return errors.Join(ErrCheckpointMembershipTransition, err)
	}
	return nil
}

func validCheckpointMembershipCertificateSuccessor(
	log *TxnLog,
	previous, selected checkpointGroupCertificate,
) bool {
	if previous.sequence == math.MaxUint64 || previous.sequence+1 != selected.sequence ||
		previous.applied != selected.applied ||
		previous.txnHighWater != selected.txnHighWater ||
		previous.txnBase != selected.txnBase ||
		previous.markerEpoch != selected.markerEpoch ||
		previous.markerID != selected.markerID ||
		previous.seedApplied != selected.seedApplied ||
		previous.seedState != selected.seedState ||
		previous.seedMember != selected.seedMember ||
		previous.maxApplySpan != selected.maxApplySpan ||
		previous.maxSpanTxn != selected.maxSpanTxn ||
		previous.maxSpanFirst != selected.maxSpanFirst ||
		previous.maxSpanLast != selected.maxSpanLast ||
		selected.retentionApplied != 0 || selected.retentionCommitment != ([24]byte{}) {
		return false
	}
	record, err := openCheckpointMembershipCertificate(log)
	if err != nil || record.source != checkpointMembershipSourceDigest(previous) ||
		len(record.members) != len(selected.members) {
		return false
	}
	for i := range selected.members {
		member := selected.members[i]
		if record.members[i].nameDigest != member.nameDigest ||
			record.members[i].storeID != member.storeID ||
			record.members[i].journalID != member.journalID {
			return false
		}
	}
	return true
}

func encodeCheckpointMembershipCertificate(c checkpointMembershipCertificate) ([]byte, error) {
	if c.sequence == 0 || c.sourceSequence == 0 || c.markerEpoch == 0 ||
		c.markerID == ([16]byte{}) || c.source == ([sha256.Size]byte{}) ||
		c.authorization == ([sha256.Size]byte{}) || len(c.members) == 0 ||
		len(c.members) > checkpointMembershipMaxMembers ||
		c.target != checkpointMembershipTargetDigest(c.members) {
		return nil, ErrCheckpointMembershipTransition
	}
	if c.prepared.Sequence == 0 {
		if c.prepared != (CheckpointMembershipWitness{}) || c.commandDigest != ([sha256.Size]byte{}) {
			return nil, ErrCheckpointMembershipTransition
		}
	} else if c.prepared.Sequence == math.MaxUint64 || c.sequence != c.prepared.Sequence+1 ||
		c.prepared.Source == ([sha256.Size]byte{}) || c.prepared.Target == ([sha256.Size]byte{}) ||
		c.commandDigest == ([sha256.Size]byte{}) || c.applied == 0 {
		return nil, ErrCheckpointMembershipTransition
	}
	buf := make([]byte, checkpointMembershipCertificateBytes(len(c.members)))
	checksumOffset := len(buf) - sha256.Size
	copy(buf[:8], checkpointMembershipMagic[:])
	binary.LittleEndian.PutUint16(buf[8:10], checkpointMembershipFormat)
	binary.LittleEndian.PutUint16(buf[10:12], checkpointMembershipHeaderBytes)
	binary.LittleEndian.PutUint32(buf[12:16], uint32(len(c.members)))
	binary.LittleEndian.PutUint64(buf[16:24], c.sequence)
	binary.LittleEndian.PutUint64(buf[24:32], c.sourceSequence)
	binary.LittleEndian.PutUint64(buf[32:40], c.applied)
	binary.LittleEndian.PutUint64(buf[40:48], c.txnHighWater)
	binary.LittleEndian.PutUint64(buf[48:56], c.markerEpoch)
	copy(buf[56:72], c.markerID[:])
	copy(buf[72:104], c.source[:])
	copy(buf[104:136], c.target[:])
	copy(buf[136:168], c.authorization[:])
	binary.LittleEndian.PutUint64(buf[168:176], c.prepared.Sequence)
	copy(buf[176:208], c.prepared.Source[:])
	copy(buf[208:240], c.prepared.Target[:])
	copy(buf[240:272], c.commandDigest[:])
	for i, member := range c.members {
		off := checkpointMembershipHeaderBytes + i*checkpointMembershipMemberBytes
		copy(buf[off:off+32], member.nameDigest[:])
		copy(buf[off+32:off+64], member.pathDigest[:])
		copy(buf[off+64:off+80], member.storeID[:])
		copy(buf[off+80:off+96], member.journalID[:])
		binary.LittleEndian.PutUint64(buf[off+96:off+104], member.generation)
	}
	h := sha256.New()
	_, _ = h.Write(checkpointMembershipDigestDomain)
	_, _ = h.Write(buf[:checksumOffset])
	copy(buf[checksumOffset:], h.Sum(nil))
	return buf, nil
}

// decodeCheckpointMembershipCertificate opens one slot: a canonical
// certificate followed only by zero fill.
func decodeCheckpointMembershipCertificate(buf []byte) (checkpointMembershipCertificate, error) {
	size, ok := checkpointMembershipChecksummed(buf)
	if !ok || !slices.Equal(buf[:8], checkpointMembershipMagic[:]) ||
		binary.LittleEndian.Uint16(buf[8:10]) != checkpointMembershipFormat ||
		binary.LittleEndian.Uint16(buf[10:12]) != checkpointMembershipHeaderBytes ||
		slices.ContainsFunc(buf[size:], func(b byte) bool { return b != 0 }) {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	count := int(binary.LittleEndian.Uint32(buf[12:16]))
	c := checkpointMembershipCertificate{
		sequence:       binary.LittleEndian.Uint64(buf[16:24]),
		sourceSequence: binary.LittleEndian.Uint64(buf[24:32]),
		applied:        binary.LittleEndian.Uint64(buf[32:40]),
		txnHighWater:   binary.LittleEndian.Uint64(buf[40:48]),
		markerEpoch:    binary.LittleEndian.Uint64(buf[48:56]),
		members:        make([]checkpointMembershipMember, count),
	}
	copy(c.markerID[:], buf[56:72])
	copy(c.source[:], buf[72:104])
	copy(c.target[:], buf[104:136])
	copy(c.authorization[:], buf[136:168])
	c.prepared.Sequence = binary.LittleEndian.Uint64(buf[168:176])
	copy(c.prepared.Source[:], buf[176:208])
	copy(c.prepared.Target[:], buf[208:240])
	copy(c.commandDigest[:], buf[240:272])
	for i := range c.members {
		off := checkpointMembershipHeaderBytes + i*checkpointMembershipMemberBytes
		copy(c.members[i].nameDigest[:], buf[off:off+32])
		copy(c.members[i].pathDigest[:], buf[off+32:off+64])
		copy(c.members[i].storeID[:], buf[off+64:off+80])
		copy(c.members[i].journalID[:], buf[off+80:off+96])
		c.members[i].generation = binary.LittleEndian.Uint64(buf[off+96 : off+104])
	}
	canonical, err := encodeCheckpointMembershipCertificate(c)
	if err != nil || !slices.Equal(canonical, buf[:size]) {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	return c, nil
}

func writeCheckpointMembershipCertificate(
	log *TxnLog, c checkpointMembershipCertificate,
) (CheckpointMembershipWitness, error) {
	if log == nil || log.root == nil {
		return CheckpointMembershipWitness{}, ErrCheckpointMembershipTransition
	}
	path := checkpointMembershipFilename
	info, statErr := log.root.Lstat(path)
	if errors.Is(statErr, os.ErrNotExist) {
		encoded, err := encodeCheckpointMembershipCertificate(c)
		if err != nil {
			return CheckpointMembershipWitness{}, err
		}
		if err := replaceCheckpointMembershipFile(log, encoded, c.sequence, nil, 0); err != nil {
			return CheckpointMembershipWitness{}, err
		}
		return checkpointMembershipWitness(c), nil
	}
	if statErr != nil {
		return CheckpointMembershipWitness{}, statErr
	}
	file, err := log.root.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		return CheckpointMembershipWitness{}, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil {
		return CheckpointMembershipWitness{}, err
	}
	if !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		return CheckpointMembershipWitness{}, ErrCheckpointMembershipTransition
	}
	slotBytes, err := checkpointMembershipFileSlotBytes(opened.Size())
	if err != nil {
		return CheckpointMembershipWitness{}, err
	}
	prior, err := readCheckpointMembershipFile(file)
	if err != nil {
		return CheckpointMembershipWitness{}, err
	}
	if prior.source == c.source && prior.target == c.target &&
		prior.authorization == c.authorization && prior.prepared == c.prepared &&
		prior.commandDigest == c.commandDigest {
		return checkpointMembershipWitness(prior), nil
	}
	c.sequence = prior.sequence + 1
	if c.sequence == 0 {
		return CheckpointMembershipWitness{}, ErrCheckpointGroupSequence
	}
	encoded, err := encodeCheckpointMembershipCertificate(c)
	if err != nil {
		return CheckpointMembershipWitness{}, err
	}
	if len(encoded) > slotBytes {
		// The certificate outgrows the file's slots: replace the file with
		// larger ones holding the newest prior certificate and this one.
		priorEncoded, err := encodeCheckpointMembershipCertificate(prior)
		if err != nil {
			return CheckpointMembershipWitness{}, err
		}
		if err := replaceCheckpointMembershipFile(log, encoded, c.sequence, priorEncoded, prior.sequence); err != nil {
			return CheckpointMembershipWitness{}, err
		}
		return checkpointMembershipWitness(c), nil
	}
	// The whole slot is written so the zero fill after a smaller
	// certificate is canonical.
	slot := make([]byte, slotBytes)
	copy(slot, encoded)
	if _, err := file.WriteAt(slot, int64(c.sequence%checkpointMembershipSlots)*int64(slotBytes)); err != nil {
		return CheckpointMembershipWitness{}, journalCommitOutcomeUnknown(err)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterMembershipWrite); err != nil {
			return CheckpointMembershipWitness{}, err
		}
	}
	if err := file.Sync(); err != nil {
		return CheckpointMembershipWitness{}, journalCommitOutcomeUnknown(err)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterMembershipSync); err != nil {
			return CheckpointMembershipWitness{}, err
		}
	}
	return checkpointMembershipWitness(c), nil
}

// replaceCheckpointMembershipFile publishes a certificate file whose slots fit
// encoded: a temporary file holding encoded (and prior, when given) in their
// sequence slots is synced, renamed over the current file and the directory is
// synced. A crash leaves either the previous file or the new one.
func replaceCheckpointMembershipFile(
	log *TxnLog, encoded []byte, sequence uint64, prior []byte, priorSequence uint64,
) error {
	slotBytes := checkpointMembershipSlotBytes(len(encoded))
	image := make([]byte, checkpointMembershipSlots*slotBytes)
	copy(image[int(sequence%checkpointMembershipSlots)*slotBytes:], encoded)
	if prior != nil {
		if len(prior) > slotBytes || priorSequence%checkpointMembershipSlots == sequence%checkpointMembershipSlots {
			return ErrCheckpointMembershipTransition
		}
		copy(image[int(priorSequence%checkpointMembershipSlots)*slotBytes:], prior)
	}
	if err := log.root.Remove(checkpointMembershipTempFilename); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	file, err := log.root.OpenFile(checkpointMembershipTempFilename, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.WriteAt(image, 0)
	if writeErr == nil && checkpointGroupFaultHook != nil {
		writeErr = checkpointGroupFaultHook(checkpointGroupAfterMembershipWrite)
	}
	if writeErr == nil {
		writeErr = file.Sync()
	}
	if err := errors.Join(writeErr, file.Close()); err != nil {
		return errors.Join(err, log.root.Remove(checkpointMembershipTempFilename))
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterMembershipSync); err != nil {
			return err
		}
	}
	if err := log.root.Rename(checkpointMembershipTempFilename, checkpointMembershipFilename); err != nil {
		return journalCommitOutcomeUnknown(err)
	}
	if err := syncTxnLogDirectory(log.root); err != nil {
		return journalCommitOutcomeUnknown(err)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterMembershipDirectorySync); err != nil {
			return err
		}
	}
	return nil
}

func openCheckpointMembershipCertificate(log *TxnLog) (checkpointMembershipCertificate, error) {
	if log == nil || log.root == nil {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	info, err := log.root.Lstat(checkpointMembershipFilename)
	if err != nil {
		return checkpointMembershipCertificate{}, err
	}
	if !info.Mode().IsRegular() {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	file, err := log.root.OpenFile(checkpointMembershipFilename, os.O_RDONLY, 0)
	if err != nil {
		return checkpointMembershipCertificate{}, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	return readCheckpointMembershipFile(file)
}

func checkpointMembershipWitness(c checkpointMembershipCertificate) CheckpointMembershipWitness {
	if c.prepared.Sequence != 0 {
		return c.prepared
	}
	return CheckpointMembershipWitness{Sequence: c.sequence, Source: c.source, Target: c.target}
}

func readCheckpointMembershipFile(file *os.File) (checkpointMembershipCertificate, error) {
	info, err := file.Stat()
	if err != nil {
		return checkpointMembershipCertificate{}, err
	}
	slotBytes, err := checkpointMembershipFileSlotBytes(info.Size())
	if err != nil {
		return checkpointMembershipCertificate{}, err
	}
	valid := make([]checkpointMembershipCertificate, 0, checkpointMembershipSlots)
	buf := make([]byte, slotBytes)
	for slot := 0; slot < checkpointMembershipSlots; slot++ {
		clear(buf)
		_, err := file.ReadAt(buf, int64(slot*slotBytes))
		if err != nil && !errors.Is(err, io.EOF) {
			return checkpointMembershipCertificate{}, err
		}
		candidate, err := decodeCheckpointMembershipCertificate(buf)
		if err != nil {
			if checkpointMembershipChecksumValid(buf) {
				return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
			}
			continue
		}
		if int(candidate.sequence%checkpointMembershipSlots) != slot {
			return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
		}
		valid = append(valid, candidate)
	}
	if len(valid) == 0 {
		return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
	}
	slices.SortFunc(valid, func(a, b checkpointMembershipCertificate) int {
		if a.sequence < b.sequence {
			return -1
		}
		if a.sequence > b.sequence {
			return 1
		}
		return 0
	})
	if len(valid) == 2 {
		previous, selected := valid[0], valid[1]
		if previous.sequence == math.MaxUint64 || previous.sequence+1 != selected.sequence ||
			selected.sourceSequence < previous.sourceSequence ||
			selected.markerEpoch < previous.markerEpoch ||
			selected.applied < previous.applied ||
			selected.txnHighWater < previous.txnHighWater {
			return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
		}
		if selected.prepared.Sequence != 0 &&
			(previous.prepared.Sequence != 0 || selected.prepared != checkpointMembershipWitness(previous) ||
				selected.authorization != previous.authorization ||
				!checkpointMembershipFinalizedAdvance(previous, selected) ||
				!checkpointMembershipFinalizedMembers(previous.members, selected.members)) {
			return checkpointMembershipCertificate{}, ErrCheckpointMembershipTransition
		}
	}
	return valid[len(valid)-1], nil
}

func checkpointMembershipFinalizedAdvance(previous, selected checkpointMembershipCertificate) bool {
	if selected.applied <= previous.applied || selected.txnHighWater < previous.txnHighWater {
		return false
	}
	return selected.applied-previous.applied == selected.txnHighWater-previous.txnHighWater
}

func checkpointMembershipChecksumValid(buf []byte) bool {
	_, ok := checkpointMembershipChecksummed(buf)
	return ok
}

// checkpointMembershipChecksummed reports the size of the certificate a slot
// holds when its checksum matches. The member count locating the checksum is
// trusted only once the checksum it locates verifies.
func checkpointMembershipChecksummed(buf []byte) (int, bool) {
	if len(buf) < checkpointMembershipCertificateBytes(1) {
		return 0, false
	}
	count := uint64(binary.LittleEndian.Uint32(buf[12:16]))
	if count == 0 || count > checkpointMembershipMaxMembers ||
		uint64(checkpointMembershipCertificateBytes(int(count))) > uint64(len(buf)) {
		return 0, false
	}
	size := checkpointMembershipCertificateBytes(int(count))
	h := sha256.New()
	_, _ = h.Write(checkpointMembershipDigestDomain)
	_, _ = h.Write(buf[:size-sha256.Size])
	return size, slices.Equal(buf[size-sha256.Size:size], h.Sum(nil))
}
