package storeio

// This file contains the exact-root recovery vector format.  It is deliberately
// independent of the existing transaction marker and recovery-journal formats:
// callers must opt into it explicitly, and the ordinary root selector never
// consults this file.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/imageblock"
)

const (
	// RootVectorBankHeaderBytes leaves enough room for the fixed cut and
	// identity commitments while keeping every member descriptor and root image
	// at a deterministic offset.
	RootVectorBankHeaderBytes     = 256
	RootVectorSeedBankHeaderBytes = 384
	RootVectorMemberBytes         = 64
	RootVectorRootBytes           = InlineSuperblockSize
	RootVectorBankChecksum        = sha256.Size
	RootVectorFormat              = uint16(1)
	RootVectorFormatSeed          = uint16(2)
	// RootVectorMaxMembers is the encoding's own bound, not a policy: the
	// largest member count whose page-aligned bank size still fits the
	// header's 32-bit bank-size field.
	RootVectorMaxMembers = (math.MaxUint32&^(InlineSuperblockSize-1) - RootVectorBankHeaderBytes) /
		(RootVectorMemberBytes + RootVectorRootBytes)
)

var rootVectorMagic = [8]byte{'V', 'I', 'B', 'E', 'R', 'V', 'C', 0}

var (
	ErrRootVectorCorrupt        = errors.New("vibedb: corrupt exact-root vector bank")
	ErrRootVectorMissing        = errors.New("vibedb: exact-root vector has no complete bank")
	ErrRootVectorIdentity       = errors.New("vibedb: exact-root vector identity mismatch")
	ErrRootVectorSequence       = errors.New("vibedb: exact-root vector sequence mismatch")
	ErrRootVectorMember         = errors.New("vibedb: exact-root vector member mismatch")
	ErrRootVectorCut            = errors.New("vibedb: exact-root vector cut mismatch")
	ErrRootVectorBufferTooSmall = errors.New("vibedb: exact-root vector buffer too small")
)

// RootVectorCut is the authenticated logical cut shared by every member root
// in one bank.  Applied is the state-machine cut; Term and EntryDigest bind it
// to the authenticated Raft history.  Lineage and GroupID fence membership and
// ownership transitions.
type RootVectorCut struct {
	Applied     uint64
	Term        uint64
	EntryDigest [sha256.Size]byte
	Lineage     [sha256.Size]byte
	GroupID     [sha256.Size]byte
}

// RootVectorMember is a complete member descriptor and its exact 4 KiB inline
// root image.  NameDigest is the canonical catalog name commitment; raw names
// are intentionally outside the recovery format.
type RootVectorMember struct {
	NameDigest [sha256.Size]byte
	StoreID    [16]byte
	JournalID  [16]byte
	Root       InlineSuperblock
}

// RootVectorSeed records the immutable seed provenance and monotonic txn
// high-water for a seeded exact-root vector (encoded in RootVectorFormatSeed).
// A zero RootVectorSeed marks an unseeded RootVectorFormat bank.
type RootVectorSeed struct {
	Applied uint64
	State   [sha256.Size]byte
	Member  [sha256.Size]byte
	Txn     uint64
}

// RootVector is one complete, self-authenticating bank payload.  Sequence is a
// bank publication sequence and is not part of the logical cut.
type RootVector struct {
	Sequence uint64
	Cut      RootVectorCut
	Seed     RootVectorSeed
	Members  []RootVectorMember
}

// HasSeed reports whether vector carries seed provenance metadata.
func (v RootVector) HasSeed() bool {
	return v.Seed.Applied != 0 || v.Seed.State != ([sha256.Size]byte{}) ||
		v.Seed.Member != ([sha256.Size]byte{}) || v.Seed.Txn != 0
}

// RootVectorMemberFloor is the minimum exact-root generation and maximum
// FileEnd retained for one member across all still-selectable banks.
type RootVectorMemberFloor struct {
	NameDigest [sha256.Size]byte
	StoreID    [16]byte
	Generation uint64
	MaxFileEnd uint64
}

const (
	rootVectorBankBytesOffset      = 12
	rootVectorMemberCountOffset    = 16
	rootVectorSequenceOffset       = 20
	rootVectorAppliedOffset        = 28
	rootVectorTermOffset           = 36
	rootVectorEntryDigestOffset    = 44
	rootVectorLineageOffset        = 76
	rootVectorGroupIDOffset        = 108
	rootVectorIdentityOffset       = 140
	rootVectorRootCommitmentOffset = 172
	rootVectorChecksumOffset       = 204
	rootVectorReservedOffset       = rootVectorChecksumOffset + RootVectorBankChecksum
	rootVectorDescriptorOffset     = RootVectorBankHeaderBytes
	rootVectorSeedAppliedOffset    = RootVectorBankHeaderBytes
	rootVectorSeedStateOffset      = rootVectorSeedAppliedOffset + 8
	rootVectorSeedMemberOffset     = rootVectorSeedStateOffset + sha256.Size
	rootVectorSeedTxnOffset        = rootVectorSeedMemberOffset + sha256.Size
	rootVectorSeedReservedOffset   = rootVectorSeedTxnOffset + 8
)

func rootVectorBankBytesForHeader(headerBytes, memberCount int) (int, error) {
	if memberCount <= 0 || memberCount > RootVectorMaxMembers {
		return 0, fmt.Errorf("%w: member count %d", ErrRootVectorMember, memberCount)
	}
	used := uint64(headerBytes) + uint64(memberCount)*(RootVectorMemberBytes+RootVectorRootBytes)
	aligned := (used + InlineSuperblockSize - 1) &^ (InlineSuperblockSize - 1)
	if aligned > uint64(math.MaxUint32&^(InlineSuperblockSize-1)) {
		return 0, fmt.Errorf("%w: member count %d exceeds 32-bit bank size", ErrRootVectorMember, memberCount)
	}
	return int(aligned), nil
}

// RootVectorBankBytes returns the exact fixed bank size for an unseeded bank.
func RootVectorBankBytes(memberCount int) (int, error) {
	return rootVectorBankBytesForHeader(RootVectorBankHeaderBytes, memberCount)
}

// RootVectorSeedBankBytes returns the exact fixed bank size for a seeded bank.
func RootVectorSeedBankBytes(memberCount int) (int, error) {
	return rootVectorBankBytesForHeader(RootVectorSeedBankHeaderBytes, memberCount)
}

// RootVectorBankBytesForVector returns the exact fixed bank size for vector.
func RootVectorBankBytesForVector(vector RootVector) (int, error) {
	if vector.HasSeed() {
		return RootVectorSeedBankBytes(len(vector.Members))
	}
	return RootVectorBankBytes(len(vector.Members))
}

func rootVectorHeaderGeometry(vector RootVector) (uint16, int) {
	if vector.HasSeed() {
		return RootVectorFormatSeed, RootVectorSeedBankHeaderBytes
	}
	return RootVectorFormat, RootVectorBankHeaderBytes
}

// RootVectorFileBytes returns the two-bank file size for memberCount.

// EncodeRootVectorBank writes the canonical complete bank into dst.  The
// caller may provide a larger scratch buffer; only the exact bank size is
// returned and any unused tail is left untouched.
func EncodeRootVectorBank(dst []byte, vector RootVector) ([]byte, error) {
	if err := validateRootVector(vector); err != nil {
		return nil, err
	}
	format, headerBytes := rootVectorHeaderGeometry(vector)
	bankBytes, err := rootVectorBankBytesForHeader(headerBytes, len(vector.Members))
	if err != nil {
		return nil, err
	}
	if len(dst) < bankBytes {
		return nil, fmt.Errorf("%w: have=%d need=%d", ErrRootVectorBufferTooSmall, len(dst), bankBytes)
	}
	dst = dst[:bankBytes]
	clear(dst)
	copy(dst[:8], rootVectorMagic[:])
	binary.LittleEndian.PutUint16(dst[8:10], format)
	binary.LittleEndian.PutUint16(dst[10:12], uint16(headerBytes))
	binary.LittleEndian.PutUint32(dst[rootVectorBankBytesOffset:rootVectorBankBytesOffset+4], uint32(bankBytes))
	binary.LittleEndian.PutUint32(dst[rootVectorMemberCountOffset:rootVectorMemberCountOffset+4], uint32(len(vector.Members)))
	binary.LittleEndian.PutUint64(dst[rootVectorSequenceOffset:rootVectorSequenceOffset+8], vector.Sequence)
	binary.LittleEndian.PutUint64(dst[rootVectorAppliedOffset:rootVectorAppliedOffset+8], vector.Cut.Applied)
	binary.LittleEndian.PutUint64(dst[rootVectorTermOffset:rootVectorTermOffset+8], vector.Cut.Term)
	copy(dst[rootVectorEntryDigestOffset:rootVectorEntryDigestOffset+sha256.Size], vector.Cut.EntryDigest[:])
	copy(dst[rootVectorLineageOffset:rootVectorLineageOffset+sha256.Size], vector.Cut.Lineage[:])
	copy(dst[rootVectorGroupIDOffset:rootVectorGroupIDOffset+sha256.Size], vector.Cut.GroupID[:])
	if format == RootVectorFormatSeed {
		binary.LittleEndian.PutUint64(dst[rootVectorSeedAppliedOffset:rootVectorSeedAppliedOffset+8], vector.Seed.Applied)
		copy(dst[rootVectorSeedStateOffset:rootVectorSeedStateOffset+sha256.Size], vector.Seed.State[:])
		copy(dst[rootVectorSeedMemberOffset:rootVectorSeedMemberOffset+sha256.Size], vector.Seed.Member[:])
		binary.LittleEndian.PutUint64(dst[rootVectorSeedTxnOffset:rootVectorSeedTxnOffset+8], vector.Seed.Txn)
	}

	identity := rootVectorIdentityCommitment(vector.Members)
	copy(dst[rootVectorIdentityOffset:rootVectorIdentityOffset+sha256.Size], identity[:])

	for index, member := range vector.Members {
		descriptorOffset := headerBytes + index*RootVectorMemberBytes
		copy(dst[descriptorOffset:descriptorOffset+32], member.NameDigest[:])
		copy(dst[descriptorOffset+32:descriptorOffset+48], member.StoreID[:])
		copy(dst[descriptorOffset+48:descriptorOffset+64], member.JournalID[:])
		rootOffset := headerBytes + len(vector.Members)*RootVectorMemberBytes + index*RootVectorRootBytes
		if _, err := EncodeInlineSuperblock(dst[rootOffset:rootOffset+RootVectorRootBytes], member.Root); err != nil {
			return nil, fmt.Errorf("%w: member %d root: %v", ErrRootVectorCorrupt, index, err)
		}
	}
	rootCommitment := rootVectorRootsCommitment(vector, headerBytes, dst)
	copy(dst[rootVectorRootCommitmentOffset:rootVectorRootCommitmentOffset+sha256.Size], rootCommitment[:])
	checksum := rootVectorChecksum(dst)
	copy(dst[rootVectorChecksumOffset:rootVectorReservedOffset], checksum[:])
	return dst, nil
}

// DecodeRootVectorBank validates one complete bank independently.  A checksum
// valid but semantically mixed bank is rejected before any root image is
// returned.
func DecodeRootVectorBank(src []byte) (RootVector, error) {
	return decodeRootVectorBank(src, nil)
}

func decodeRootVectorBank(src []byte, members []RootVectorMember) (RootVector, error) {
	if len(src) < RootVectorBankHeaderBytes+RootVectorBankChecksum {
		return RootVector{}, fmt.Errorf("%w: short bank", ErrRootVectorCorrupt)
	}
	if string(src[:8]) != string(rootVectorMagic[:]) {
		return RootVector{}, fmt.Errorf("%w: magic/version/header", ErrRootVectorCorrupt)
	}
	format := binary.LittleEndian.Uint16(src[8:10])
	headerBytes := int(binary.LittleEndian.Uint16(src[10:12]))
	switch {
	case format == RootVectorFormat && headerBytes == RootVectorBankHeaderBytes:
	case format == RootVectorFormatSeed && headerBytes == RootVectorSeedBankHeaderBytes:
	default:
		return RootVector{}, fmt.Errorf("%w: magic/version/header", ErrRootVectorCorrupt)
	}
	memberCount := int(binary.LittleEndian.Uint32(src[rootVectorMemberCountOffset : rootVectorMemberCountOffset+4]))
	bankBytes, err := rootVectorBankBytesForHeader(headerBytes, memberCount)
	if err != nil {
		return RootVector{}, err
	}
	if len(src) != bankBytes || int(binary.LittleEndian.Uint32(src[rootVectorBankBytesOffset:rootVectorBankBytesOffset+4])) != bankBytes {
		return RootVector{}, fmt.Errorf("%w: bank geometry", ErrRootVectorCorrupt)
	}
	storedChecksum := src[rootVectorChecksumOffset:rootVectorReservedOffset]
	checksum := rootVectorChecksum(src)
	if !bytes.Equal(storedChecksum, checksum[:]) {
		return RootVector{}, fmt.Errorf("%w: bank checksum", ErrRootVectorCorrupt)
	}
	if !allZero(src[rootVectorReservedOffset:RootVectorBankHeaderBytes]) {
		return RootVector{}, fmt.Errorf("%w: reserved header bytes", ErrRootVectorCorrupt)
	}
	if format == RootVectorFormatSeed && !allZero(src[rootVectorSeedReservedOffset:RootVectorSeedBankHeaderBytes]) {
		return RootVector{}, fmt.Errorf("%w: reserved seed header bytes", ErrRootVectorCorrupt)
	}
	contentEnd := headerBytes + memberCount*(RootVectorMemberBytes+RootVectorRootBytes)
	if !allZero(src[contentEnd:]) {
		return RootVector{}, fmt.Errorf("%w: noncanonical bank padding", ErrRootVectorCorrupt)
	}
	if cap(members) < memberCount {
		members = make([]RootVectorMember, memberCount)
	}
	vector := RootVector{
		Sequence: binary.LittleEndian.Uint64(src[rootVectorSequenceOffset : rootVectorSequenceOffset+8]),
		Cut: RootVectorCut{
			Applied: binary.LittleEndian.Uint64(src[rootVectorAppliedOffset : rootVectorAppliedOffset+8]),
			Term:    binary.LittleEndian.Uint64(src[rootVectorTermOffset : rootVectorTermOffset+8]),
		},
		Members: members[:memberCount:memberCount],
	}
	copy(vector.Cut.EntryDigest[:], src[rootVectorEntryDigestOffset:rootVectorEntryDigestOffset+sha256.Size])
	copy(vector.Cut.Lineage[:], src[rootVectorLineageOffset:rootVectorLineageOffset+sha256.Size])
	copy(vector.Cut.GroupID[:], src[rootVectorGroupIDOffset:rootVectorGroupIDOffset+sha256.Size])
	if format == RootVectorFormatSeed {
		vector.Seed.Applied = binary.LittleEndian.Uint64(src[rootVectorSeedAppliedOffset : rootVectorSeedAppliedOffset+8])
		copy(vector.Seed.State[:], src[rootVectorSeedStateOffset:rootVectorSeedStateOffset+sha256.Size])
		copy(vector.Seed.Member[:], src[rootVectorSeedMemberOffset:rootVectorSeedMemberOffset+sha256.Size])
		vector.Seed.Txn = binary.LittleEndian.Uint64(src[rootVectorSeedTxnOffset : rootVectorSeedTxnOffset+8])
		if !vector.HasSeed() {
			return RootVector{}, fmt.Errorf("%w: empty seed metadata in format 2 bank", ErrRootVectorCorrupt)
		}
	}
	if err := validateRootVectorHeader(vector); err != nil {
		return RootVector{}, err
	}
	for index := range vector.Members {
		descriptorOffset := headerBytes + index*RootVectorMemberBytes
		member := &vector.Members[index]
		copy(member.NameDigest[:], src[descriptorOffset:descriptorOffset+32])
		copy(member.StoreID[:], src[descriptorOffset+32:descriptorOffset+48])
		copy(member.JournalID[:], src[descriptorOffset+48:descriptorOffset+64])
		rootOffset := headerBytes + memberCount*RootVectorMemberBytes + index*RootVectorRootBytes
		member.Root, err = DecodeInlineSuperblock(src[rootOffset : rootOffset+RootVectorRootBytes])
		if err != nil {
			return RootVector{}, fmt.Errorf("%w: member %d root: %v", ErrRootVectorCorrupt, index, err)
		}
		if member.Root.StoreID != member.StoreID || member.Root.State.StoreID != member.StoreID ||
			member.Root.State.JournalID != member.JournalID {
			return RootVector{}, fmt.Errorf("%w: member %d root identity", ErrRootVectorMember, index)
		}
	}
	identity := rootVectorIdentityCommitment(vector.Members)
	if !bytes.Equal(src[rootVectorIdentityOffset:rootVectorIdentityOffset+sha256.Size], identity[:]) {
		return RootVector{}, fmt.Errorf("%w: member identity commitment", ErrRootVectorIdentity)
	}
	rootCommitment := rootVectorRootsCommitment(vector, headerBytes, nil)
	if !bytes.Equal(src[rootVectorRootCommitmentOffset:rootVectorRootCommitmentOffset+sha256.Size], rootCommitment[:]) {
		return RootVector{}, fmt.Errorf("%w: root commitment", ErrRootVectorCorrupt)
	}
	if err := validateRootVector(vector); err != nil {
		return RootVector{}, err
	}
	return vector, nil
}

// RootVectorScratch holds both independent decodes and the retention floors.
// Results borrow this storage until the next use. Never share a live scratch.
type RootVectorScratch struct {
	members [2][]RootVectorMember
	floors  []RootVectorMemberFloor
}

func (s *RootVectorScratch) decode(slot int, src []byte) (RootVector, error) {
	v, err := decodeRootVectorBank(src, s.members[slot])
	if err == nil && cap(s.members[slot]) < len(v.Members) {
		s.members[slot] = v.Members
	}
	return v, err
}

// SelectRootVectorBanks independently validates both complete banks and picks
// the newest compatible one. A torn newer bank is simply unavailable and the
// older complete bank is returned. Two complete banks with a foreign identity,
// a sequence gap, or a same-sequence disagreement fail closed.
func SelectRootVectorBanks(first, second []byte) (RootVector, int, error) {
	var scratch RootVectorScratch
	return scratch.Select(first, second)
}

// Select returns the same choice as SelectRootVectorBanks in reusable storage.
func (s *RootVectorScratch) Select(first, second []byte) (RootVector, int, error) {
	left, leftErr := s.decode(0, first)
	right, rightErr := s.decode(1, second)
	return selectDecodedRootVectors(left, leftErr, right, rightErr)
}

func selectDecodedRootVectors(left RootVector, leftErr error, right RootVector, rightErr error) (RootVector, int, error) {
	if leftErr != nil && rightErr != nil {
		return RootVector{}, -1, errors.Join(ErrRootVectorMissing, leftErr, rightErr)
	}
	if leftErr != nil {
		if !rootVectorSequenceMatchesSlot(right.Sequence, 1) {
			return RootVector{}, -1, ErrRootVectorSequence
		}
		return right, 1, nil
	}
	if rightErr != nil {
		if !rootVectorSequenceMatchesSlot(left.Sequence, 0) {
			return RootVector{}, -1, ErrRootVectorSequence
		}
		return left, 0, nil
	}
	if !rootVectorSequenceMatchesSlot(left.Sequence, 0) ||
		!rootVectorSequenceMatchesSlot(right.Sequence, 1) {
		return RootVector{}, -1, ErrRootVectorSequence
	}
	if !RootVectorSameIdentity(left, right) {
		return RootVector{}, -1, ErrRootVectorIdentity
	}
	if left.Sequence == right.Sequence {
		if !RootVectorSameContent(left, right) {
			return RootVector{}, -1, ErrRootVectorSequence
		}
		return left, 0, nil
	}
	if left.Sequence > right.Sequence {
		if left.Sequence != right.Sequence+1 {
			return RootVector{}, -1, ErrRootVectorSequence
		}
		if err := ValidateRootVectorSuccessor(right, left); err != nil {
			return RootVector{}, -1, err
		}
		return left, 0, nil
	}
	if right.Sequence != left.Sequence+1 {
		return RootVector{}, -1, ErrRootVectorSequence
	}
	if err := ValidateRootVectorSuccessor(left, right); err != nil {
		return RootVector{}, -1, err
	}
	return right, 1, nil
}

// Inspect derives the selected vector, retention floors and
// convergence from one validation of each bank. A torn peer contributes no
// floors and cannot prove convergence. Selection checks member identity and
// order before the two sets of roots can be compared by ordinal.
func (s *RootVectorScratch) Inspect(first, second []byte) (RootVector, []RootVectorMemberFloor, int, bool, error) {
	left, leftErr := s.decode(0, first)
	right, rightErr := s.decode(1, second)
	selected, slot, err := selectDecodedRootVectors(left, leftErr, right, rightErr)
	if err != nil {
		return RootVector{}, nil, -1, false, err
	}
	both := leftErr == nil && rightErr == nil
	n := len(selected.Members)
	if cap(s.floors) < n {
		s.floors = make([]RootVectorMemberFloor, n)
	}
	floors := s.floors[:n:n]
	for i, m := range selected.Members {
		floor := RootVectorMemberFloor{NameDigest: m.NameDigest, StoreID: m.StoreID, Generation: m.Root.Generation, MaxFileEnd: m.Root.FileEnd}
		if both {
			floor.Generation = min(left.Members[i].Root.Generation, right.Members[i].Root.Generation)
			floor.MaxFileEnd = max(left.Members[i].Root.FileEnd, right.Members[i].Root.FileEnd)
		}
		floors[i] = floor
	}
	return selected, floors, slot, both && RootVectorSameContent(left, right), nil
}

func validateRootVectorHeader(vector RootVector) error {
	if vector.Sequence == 0 || vector.Cut.GroupID == ([sha256.Size]byte{}) ||
		vector.Cut.Lineage == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: sequence or cut identity", ErrRootVectorCut)
	}
	if vector.Cut.Applied == 0 {
		if vector.Cut.Term != 0 || vector.Cut.EntryDigest != ([sha256.Size]byte{}) {
			return fmt.Errorf("%w: zero applied cut has Raft identity", ErrRootVectorCut)
		}
	} else if vector.Cut.Term == 0 || vector.Cut.EntryDigest == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: applied cut lacks Raft identity", ErrRootVectorCut)
	}
	if vector.HasSeed() {
		if vector.Seed.Applied <= 1 || vector.Seed.State == ([sha256.Size]byte{}) ||
			vector.Seed.Member == ([sha256.Size]byte{}) {
			return fmt.Errorf("%w: invalid seed metadata", ErrRootVectorCut)
		}
		switch {
		case vector.Cut.Applied == 0:
			if vector.Seed.Txn != 0 {
				return fmt.Errorf("%w: zero cut has nonzero seed txn", ErrRootVectorCut)
			}
		case vector.Cut.Applied < vector.Seed.Applied:
			return fmt.Errorf("%w: cut below seed applied index", ErrRootVectorCut)
		case vector.Cut.Applied == vector.Seed.Applied && vector.Seed.Txn == 0:
			return fmt.Errorf("%w: seeded cut missing txn", ErrRootVectorCut)
		case vector.Cut.Applied > vector.Seed.Applied && vector.Seed.Txn < 2:
			return fmt.Errorf("%w: post-seed cut missing bind txn", ErrRootVectorCut)
		}
	}
	return nil
}

func validateRootVector(vector RootVector) error {
	if err := validateRootVectorHeader(vector); err != nil {
		return err
	}
	if len(vector.Members) == 0 || len(vector.Members) > RootVectorMaxMembers {
		return fmt.Errorf("%w: member count %d", ErrRootVectorMember, len(vector.Members))
	}
	for index, member := range vector.Members {
		if member.NameDigest == ([sha256.Size]byte{}) || member.StoreID == ([16]byte{}) ||
			member.Root.StoreID != member.StoreID || member.Root.State.StoreID != member.StoreID ||
			member.Root.State.JournalID != member.JournalID {
			return fmt.Errorf("%w: member %d identity", ErrRootVectorMember, index)
		}
		if member.Root.Generation == 0 {
			return fmt.Errorf("%w: member %d root generation", ErrRootVectorMember, index)
		}
		for previous := 0; previous < index; previous++ {
			other := vector.Members[previous]
			if other.NameDigest == member.NameDigest || other.StoreID == member.StoreID ||
				member.JournalID != ([16]byte{}) && other.JournalID == member.JournalID {
				return fmt.Errorf("%w: duplicate member identity", ErrRootVectorMember)
			}
		}
	}
	for i := 1; i < len(vector.Members); i++ {
		if compareRootVectorMembers(vector.Members[i-1], vector.Members[i]) >= 0 {
			return fmt.Errorf("%w: noncanonical member order", ErrRootVectorMember)
		}
	}
	return nil
}

func compareRootVectorMembers(left, right RootVectorMember) int {
	if result := bytes.Compare(left.NameDigest[:], right.NameDigest[:]); result != 0 {
		return result
	}
	if result := bytes.Compare(left.StoreID[:], right.StoreID[:]); result != 0 {
		return result
	}
	return bytes.Compare(left.JournalID[:], right.JournalID[:])
}

func rootVectorIdentityCommitment(members []RootVectorMember) [sha256.Size]byte {
	const domain = "vibedb/exact-root-vector/identity/v1\x00"
	const memberBytes = sha256.Size + 16 + 16
	if n := len(domain) + 8 + len(members)*memberBytes; n <= 1088 {
		var buf [1088]byte
		off := copy(buf[:], domain)
		binary.LittleEndian.PutUint64(buf[off:off+8], uint64(len(members)))
		off += 8
		for _, member := range members {
			off += copy(buf[off:], member.NameDigest[:])
			off += copy(buf[off:], member.StoreID[:])
			off += copy(buf[off:], member.JournalID[:])
		}
		return sha256.Sum256(buf[:n])
	}
	h := sha256.New()
	_, _ = h.Write([]byte(domain))
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], uint64(len(members)))
	_, _ = h.Write(scalar[:])
	for _, member := range members {
		_, _ = h.Write(member.NameDigest[:])
		_, _ = h.Write(member.StoreID[:])
		_, _ = h.Write(member.JournalID[:])
	}
	var result [sha256.Size]byte
	h.Sum(result[:0])
	return result
}

var (
	rootVectorRootsDomain  = []byte("vibedb/exact-root-vector/roots/v1\x00")
	rootVectorBankDomain   = []byte("vibedb/exact-root-vector/bank/v1\x00")
	rootVectorChecksumZero [RootVectorBankChecksum]byte
)

func rootVectorRootsCommitment(vector RootVector, headerBytes int, encoded []byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(rootVectorRootsDomain)
	var scalar [8]byte
	binary.LittleEndian.PutUint64(scalar[:], vector.Sequence)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], vector.Cut.Applied)
	_, _ = h.Write(scalar[:])
	binary.LittleEndian.PutUint64(scalar[:], vector.Cut.Term)
	_, _ = h.Write(scalar[:])
	_, _ = h.Write(vector.Cut.EntryDigest[:])
	_, _ = h.Write(vector.Cut.Lineage[:])
	_, _ = h.Write(vector.Cut.GroupID[:])
	if vector.HasSeed() {
		binary.LittleEndian.PutUint64(scalar[:], vector.Seed.Applied)
		_, _ = h.Write(scalar[:])
		_, _ = h.Write(vector.Seed.State[:])
		_, _ = h.Write(vector.Seed.Member[:])
		binary.LittleEndian.PutUint64(scalar[:], vector.Seed.Txn)
		_, _ = h.Write(scalar[:])
	}
	var image []byte
	if encoded == nil {
		block := imageblock.Borrow()
		defer block.Release()
		image = block[:RootVectorRootBytes]
	}
	for i, member := range vector.Members {
		_, _ = h.Write(member.NameDigest[:])
		_, _ = h.Write(member.StoreID[:])
		_, _ = h.Write(member.JournalID[:])
		if encoded != nil {
			// The encoder just wrote the canonical image. The decoder still
			// reconstructs it independently to verify the commitment.
			start := headerBytes + len(vector.Members)*RootVectorMemberBytes + i*RootVectorRootBytes
			_, _ = h.Write(encoded[start : start+RootVectorRootBytes])
			continue
		}
		if _, err := EncodeInlineSuperblock(image[:], member.Root); err != nil {
			// validateRootVector has already checked the root. A zero image here
			// makes the commitment deterministic even if a future caller bypasses
			// that check and then observes the resulting validation error.
			clear(image[:])
		}
		_, _ = h.Write(image[:])
	}
	var result [sha256.Size]byte
	h.Sum(result[:0])
	return result
}

func rootVectorChecksum(bank []byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(rootVectorBankDomain)
	_, _ = h.Write(bank[:rootVectorChecksumOffset])
	_, _ = h.Write(rootVectorChecksumZero[:])
	_, _ = h.Write(bank[rootVectorReservedOffset:])
	var result [sha256.Size]byte
	h.Sum(result[:0])
	return result
}

func rootVectorSequenceMatchesSlot(sequence uint64, slot int) bool {
	return sequence != 0 && slot >= 0 && slot < 2 && int((sequence-1)&1) == slot
}

// ValidateRootVectorSuccessor proves that newer can safely replace older while
// both banks remain selectable. Same-cut physical refreshes are allowed, but a
// Raft cut, term, or member root generation may never move backwards.
func ValidateRootVectorSuccessor(older, newer RootVector) error {
	if !RootVectorSameIdentity(older, newer) {
		return ErrRootVectorIdentity
	}
	if newer.Cut.Applied < older.Cut.Applied || newer.Cut.Term < older.Cut.Term {
		return ErrRootVectorCut
	}
	if newer.Cut.Applied == older.Cut.Applied &&
		(newer.Cut.Term != older.Cut.Term || newer.Cut.EntryDigest != older.Cut.EntryDigest) {
		return ErrRootVectorCut
	}
	if newer.HasSeed() && newer.Seed.Txn < older.Seed.Txn {
		return ErrRootVectorSequence
	}
	for index := range older.Members {
		if newer.Members[index].Root.Generation < older.Members[index].Root.Generation {
			return ErrRootVectorSequence
		}
	}
	return nil
}

// RootVectorSameIdentity checks group lineage, seed identity, and ordered member identities.
func RootVectorSameIdentity(left, right RootVector) bool {
	if left.Cut.GroupID != right.Cut.GroupID || left.Cut.Lineage != right.Cut.Lineage ||
		left.HasSeed() != right.HasSeed() ||
		left.Seed.Applied != right.Seed.Applied || left.Seed.State != right.Seed.State ||
		left.Seed.Member != right.Seed.Member ||
		len(left.Members) != len(right.Members) {
		return false
	}
	for i := range left.Members {
		if left.Members[i].NameDigest != right.Members[i].NameDigest ||
			left.Members[i].StoreID != right.Members[i].StoreID ||
			left.Members[i].JournalID != right.Members[i].JournalID {
			return false
		}
	}
	return true
}

// RootVectorSameContent compares the logical cut, seed metadata, and canonical
// member images, ignoring the bank publication sequence.
func RootVectorSameContent(left, right RootVector) bool {
	if !RootVectorSameIdentity(left, right) || left.Cut.Applied != right.Cut.Applied ||
		left.Cut.Term != right.Cut.Term || left.Cut.EntryDigest != right.Cut.EntryDigest ||
		left.Seed.Txn != right.Seed.Txn {
		return false
	}
	block := imageblock.Borrow()
	defer block.Release()
	l, r := block[:RootVectorRootBytes], block[RootVectorRootBytes:2*RootVectorRootBytes]
	for i := range left.Members {
		if _, err := EncodeInlineSuperblock(l[:], left.Members[i].Root); err != nil {
			return false
		}
		if _, err := EncodeInlineSuperblock(r[:], right.Members[i].Root); err != nil {
			return false
		}
		if !bytes.Equal(l[:], r[:]) {
			return false
		}
	}
	return true
}
