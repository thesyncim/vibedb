package raftstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"io"
	"math"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

const (
	generationSealPayloadBytes = 512
	retainedPayloadHeaderBytes = 24
)

var (
	generationSealMagic = [8]byte{'V', 'D', 'B', 'R', 'G', 'E', 'N', 0}
	retainedMagic       = [8]byte{'V', 'D', 'B', 'R', 'K', 'E', 'E', 'P'}

	generationFamilyDomain   = []byte("vibedb/raft-wal/family/fixed\x00")
	generationIdentityDomain = []byte(
		"vibedb/raft-wal/generation-identity/fixed\x00",
	)
	generationConfDomain = []byte(
		"vibedb/raft-wal/generation-conf-state/fixed\x00",
	)
	generationSuffixDomain = []byte(
		"vibedb/raft-wal/retained-suffix/fixed\x00",
	)
	generationBindingDomain = []byte(
		"vibedb/raft-wal/generation-binding/fixed\x00",
	)
)

// generationSeal is the authenticated, fixed-width handoff from one selected
// source cut to one staged compacted generation. The target static
// header independently seals the complete member identity, bounds, key
// locator, topology epoch, and snapshot base. This record binds those target
// facts to the exact source current slot and retained semantic suffix.
type generationSeal struct {
	familyID                 [16]byte
	generation               uint64
	parentBindingDigest      [sha256.Size]byte
	identityDigest           [sha256.Size]byte
	sourceFileID             [16]byte
	sourceHeaderDigest       [sha256.Size]byte
	sourceCurrentGeneration  uint64
	sourceWALEnd             uint64
	sourceRecordSequence     uint64
	sourceChainDigest        [sha256.Size]byte
	sourceCurrentIncarnation uint64
	topologyRecoveryEpoch    uint64
	baseIndex                uint64
	baseTerm                 uint64
	bootstrapDigest          [sha256.Size]byte
	snapshotBaseDigest       [sha256.Size]byte
	confDigest               [sha256.Size]byte
	retentionCommitment      [sha256.Size]byte
	hard                     *pb.HardState
	suffixFirst              uint64
	suffixLast               uint64
	suffixCount              uint64
	suffixBytes              uint64
	suffixDigest             [sha256.Size]byte
	sourceFirst              uint64
	sourceLast               uint64
	sourceReadyID            uint64
	bindingDigest            [sha256.Size]byte
}

func marshalGenerationSeal(seal generationSeal) ([]byte, error) {
	return appendGenerationSeal(make([]byte, 0, generationSealPayloadBytes), seal)
}

// appendGenerationSeal appends the canonical fixed-width generationSeal
// envelope to dst without allocating when cap(dst)-len(dst) >= generationSealPayloadBytes.
func appendGenerationSeal(dst []byte, seal generationSeal) ([]byte, error) {
	if err := validateGenerationSealStatic(seal); err != nil {
		return nil, err
	}
	wantBinding := generationBindingDigest(seal)
	if seal.bindingDigest != wantBinding {
		return nil, fmt.Errorf("%w: generation binding digest", ErrInvalid)
	}
	start := len(dst)
	if cap(dst)-start < generationSealPayloadBytes {
		grown := make([]byte, start, start+generationSealPayloadBytes)
		copy(grown, dst)
		dst = grown
	}
	result := dst
	result = append(result, generationSealMagic[:]...)
	result = appendUint16(result, codecVersion)
	result = appendUint16(result, 0)
	result = append(result, seal.familyID[:]...)
	result = appendUint64(result, seal.generation)
	result = append(result, seal.parentBindingDigest[:]...)
	result = append(result, seal.identityDigest[:]...)
	result = append(result, seal.sourceFileID[:]...)
	result = append(result, seal.sourceHeaderDigest[:]...)
	result = appendUint64(result, seal.sourceCurrentGeneration)
	result = appendUint64(result, seal.sourceWALEnd)
	result = appendUint64(result, seal.sourceRecordSequence)
	result = append(result, seal.sourceChainDigest[:]...)
	result = appendUint64(result, seal.sourceCurrentIncarnation)
	result = appendUint64(result, seal.topologyRecoveryEpoch)
	result = appendUint64(result, seal.baseIndex)
	result = appendUint64(result, seal.baseTerm)
	result = append(result, seal.bootstrapDigest[:]...)
	result = append(result, seal.snapshotBaseDigest[:]...)
	result = append(result, seal.confDigest[:]...)
	result = append(result, seal.retentionCommitment[:]...)
	result = appendUint64(result, seal.hard.GetTerm())
	result = appendUint64(result, seal.hard.GetVote())
	result = appendUint64(result, seal.hard.GetCommit())
	result = appendUint64(result, seal.suffixFirst)
	result = appendUint64(result, seal.suffixLast)
	result = appendUint64(result, seal.suffixCount)
	result = appendUint64(result, seal.suffixBytes)
	result = append(result, seal.suffixDigest[:]...)
	result = appendUint64(result, seal.sourceFirst)
	result = appendUint64(result, seal.sourceLast)
	result = appendUint64(result, seal.sourceReadyID)
	result = append(result, seal.bindingDigest[:]...)
	result = appendUint32(result, 0)
	if len(result)-start != generationSealPayloadBytes {
		return nil, fmt.Errorf("%w: generation seal width %d", ErrInvalid, len(result)-start)
	}
	return result, nil
}

func unmarshalGenerationSeal(data []byte) (generationSeal, error) {
	if len(data) != generationSealPayloadBytes || !bytes.Equal(data[:8], generationSealMagic[:]) {
		return generationSeal{}, fmt.Errorf("%w: generation seal envelope", ErrCorrupt)
	}
	reader := decoder{data: data[8:]}
	version, err := reader.u16()
	if err != nil || version != codecVersion {
		return generationSeal{}, fmt.Errorf("%w: generation seal version", ErrCorrupt)
	}
	flags, err := reader.u16()
	if err != nil || flags != 0 {
		return generationSeal{}, fmt.Errorf("%w: generation seal flags", ErrCorrupt)
	}
	var seal generationSeal
	if err := readGenerationFixed(&reader, seal.familyID[:]); err != nil {
		return generationSeal{}, err
	}
	seal.generation, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.parentBindingDigest[:]); err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.identityDigest[:]); err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.sourceFileID[:]); err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.sourceHeaderDigest[:]); err != nil {
		return generationSeal{}, err
	}
	seal.sourceCurrentGeneration, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.sourceWALEnd, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.sourceRecordSequence, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.sourceChainDigest[:]); err != nil {
		return generationSeal{}, err
	}
	seal.sourceCurrentIncarnation, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.topologyRecoveryEpoch, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.baseIndex, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.baseTerm, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.bootstrapDigest[:]); err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.snapshotBaseDigest[:]); err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.confDigest[:]); err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.retentionCommitment[:]); err != nil {
		return generationSeal{}, err
	}
	hardTerm, err := reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	hardVote, err := reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	hardCommit, err := reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	var hardSlab struct {
		hs     pb.HardState
		term   uint64
		vote   uint64
		commit uint64
	}
	hardSlab.term = hardTerm
	hardSlab.vote = hardVote
	hardSlab.commit = hardCommit
	hardSlab.hs.Term = &hardSlab.term
	hardSlab.hs.Vote = &hardSlab.vote
	hardSlab.hs.Commit = &hardSlab.commit
	seal.hard = &hardSlab.hs
	seal.suffixFirst, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.suffixLast, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.suffixCount, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.suffixBytes, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.suffixDigest[:]); err != nil {
		return generationSeal{}, err
	}
	seal.sourceFirst, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.sourceLast, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	seal.sourceReadyID, err = reader.u64()
	if err != nil {
		return generationSeal{}, err
	}
	if err := readGenerationFixed(&reader, seal.bindingDigest[:]); err != nil {
		return generationSeal{}, err
	}
	reserved, err := reader.u32()
	if err != nil || reserved != 0 {
		return generationSeal{}, fmt.Errorf("%w: generation seal reserved", ErrCorrupt)
	}
	if err := reader.done(); err != nil {
		return generationSeal{}, err
	}
	if err := validateGenerationSealStatic(seal); err != nil {
		return generationSeal{}, fmt.Errorf("%w: generation seal: %v", ErrCorrupt, err)
	}
	if seal.bindingDigest != generationBindingDigest(seal) {
		return generationSeal{}, fmt.Errorf("%w: generation binding digest", ErrCorrupt)
	}
	return seal, nil
}

func readGenerationFixed(reader *decoder, destination []byte) error {
	value, err := reader.take(len(destination))
	if err != nil {
		return err
	}
	copy(destination, value)
	return nil
}

func validateGenerationSealStatic(seal generationSeal) error {
	if seal.familyID == ([16]byte{}) || seal.generation == 0 ||
		seal.identityDigest == ([sha256.Size]byte{}) || seal.sourceFileID == ([16]byte{}) ||
		seal.sourceHeaderDigest == ([sha256.Size]byte{}) || seal.sourceCurrentGeneration == 0 ||
		seal.sourceWALEnd < HeaderBytes+recordDamageGranule ||
		seal.sourceRecordSequence == 0 || seal.sourceChainDigest == ([sha256.Size]byte{}) ||
		seal.sourceCurrentIncarnation == 0 || seal.topologyRecoveryEpoch == 0 ||
		seal.baseIndex == 0 || seal.baseIndex == math.MaxUint64 || seal.baseTerm == 0 ||
		seal.baseTerm == math.MaxUint64 || seal.bootstrapDigest == ([sha256.Size]byte{}) ||
		seal.snapshotBaseDigest == ([sha256.Size]byte{}) ||
		seal.confDigest == ([sha256.Size]byte{}) || seal.retentionCommitment == ([sha256.Size]byte{}) ||
		seal.hard == nil || seal.hard.GetTerm() == 0 || seal.hard.GetTerm() == math.MaxUint64 ||
		seal.hard.GetCommit() < seal.baseIndex || seal.suffixFirst != seal.baseIndex+1 ||
		seal.suffixLast < seal.baseIndex || seal.suffixCount != seal.suffixLast-seal.baseIndex ||
		seal.suffixDigest == ([sha256.Size]byte{}) || seal.sourceFirst == 0 ||
		seal.sourceLast < seal.suffixLast || seal.bindingDigest == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: impossible generation seal", ErrInvalid)
	}
	if seal.generation == FirstWALGeneration {
		if seal.parentBindingDigest != ([sha256.Size]byte{}) {
			return fmt.Errorf("%w: first generation has a parent", ErrInvalid)
		}
	} else if seal.parentBindingDigest == ([sha256.Size]byte{}) {
		return fmt.Errorf("%w: later generation lacks a parent", ErrInvalid)
	}
	if seal.hard.GetVote() != 0 && raft.IsLocalMsgTarget(seal.hard.GetVote()) {
		return fmt.Errorf("%w: generation HardState vote", ErrInvalid)
	}
	return nil
}

func generationBindingDigest(seal generationSeal) [sha256.Size]byte {
	var buf [512]byte
	off := copy(buf[:], generationBindingDomain)
	off += copy(buf[off:], seal.familyID[:])
	binary.LittleEndian.PutUint64(buf[off:], seal.generation)
	off += 8
	off += copy(buf[off:], seal.parentBindingDigest[:])
	off += copy(buf[off:], seal.identityDigest[:])
	off += copy(buf[off:], seal.sourceFileID[:])
	off += copy(buf[off:], seal.sourceHeaderDigest[:])
	binary.LittleEndian.PutUint64(buf[off:], seal.sourceCurrentGeneration)
	binary.LittleEndian.PutUint64(buf[off+8:], seal.sourceWALEnd)
	binary.LittleEndian.PutUint64(buf[off+16:], seal.sourceRecordSequence)
	off += 24
	off += copy(buf[off:], seal.sourceChainDigest[:])
	binary.LittleEndian.PutUint64(buf[off:], seal.sourceCurrentIncarnation)
	binary.LittleEndian.PutUint64(buf[off+8:], seal.topologyRecoveryEpoch)
	binary.LittleEndian.PutUint64(buf[off+16:], seal.baseIndex)
	binary.LittleEndian.PutUint64(buf[off+24:], seal.baseTerm)
	off += 32
	off += copy(buf[off:], seal.bootstrapDigest[:])
	off += copy(buf[off:], seal.snapshotBaseDigest[:])
	off += copy(buf[off:], seal.confDigest[:])
	off += copy(buf[off:], seal.retentionCommitment[:])
	binary.LittleEndian.PutUint64(buf[off:], seal.hard.GetTerm())
	binary.LittleEndian.PutUint64(buf[off+8:], seal.hard.GetVote())
	binary.LittleEndian.PutUint64(buf[off+16:], seal.hard.GetCommit())
	binary.LittleEndian.PutUint64(buf[off+24:], seal.suffixFirst)
	binary.LittleEndian.PutUint64(buf[off+32:], seal.suffixLast)
	binary.LittleEndian.PutUint64(buf[off+40:], seal.suffixCount)
	binary.LittleEndian.PutUint64(buf[off+48:], seal.suffixBytes)
	off += 56
	off += copy(buf[off:], seal.suffixDigest[:])
	binary.LittleEndian.PutUint64(buf[off:], seal.sourceFirst)
	binary.LittleEndian.PutUint64(buf[off+8:], seal.sourceLast)
	binary.LittleEndian.PutUint64(buf[off+16:], seal.sourceReadyID)
	off += 24
	return sha256.Sum256(buf[:off])
}

func generationIdentityDigest(identity Identity) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(generationIdentityDomain)
	_, _ = h.Write(identity.ClusterID[:])
	_, _ = h.Write(identity.ClusterIncarnation[:])
	writeGenerationString(h, identity.Distribution)
	writeGenerationString(h, identity.Shard)
	writeGenerationU64(h, identity.AllocationGeneration)
	_, _ = h.Write(identity.ShardIncarnation[:])
	_, _ = h.Write(identity.GroupID[:])
	writeGenerationU64(h, identity.MemberID)
	_, _ = h.Write(identity.StoreID[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

func generationFamilyID(base string, identity Identity) [16]byte {
	h := sha256.New()
	_, _ = h.Write(generationFamilyDomain)
	writeGenerationString(h, base)
	identityDigest := generationIdentityDigest(identity)
	_, _ = h.Write(identityDigest[:])
	var digest [sha256.Size]byte
	_ = h.Sum(digest[:0])
	var result [16]byte
	copy(result[:], digest[:len(result)])
	return result
}

func generationConfDigest(conf *pb.ConfState) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(generationConfDomain)
	writeGenerationIDs(h, conf.GetVoters())
	writeGenerationIDs(h, conf.GetLearners())
	writeGenerationIDs(h, conf.GetVotersOutgoing())
	writeGenerationIDs(h, conf.GetLearnersNext())
	var presence [2]byte
	if conf != nil && conf.AutoLeave != nil {
		presence[0] = 1
		if conf.GetAutoLeave() {
			presence[1] = 1
		}
	}
	_, _ = h.Write(presence[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

func writeGenerationIDs(h hash.Hash, values []uint64) {
	writeGenerationU64(h, uint64(len(values)))
	for _, value := range values {
		writeGenerationU64(h, value)
	}
}

func writeGenerationString(h hash.Hash, value string) {
	writeGenerationU64(h, uint64(len(value)))
	_, _ = io.WriteString(h, value)
}

func writeGenerationU64(h hash.Hash, value uint64) {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], value)
	_, _ = h.Write(encoded[:])
}

type retainedSuffixHasher struct {
	hash  hash.Hash
	frame [32]byte
}

func newRetainedSuffixHash(baseIndex, baseTerm uint64) *retainedSuffixHasher {
	h := &retainedSuffixHasher{hash: sha256.New()}
	_, _ = h.hash.Write(generationSuffixDomain)
	writeGenerationU64(h.hash, baseIndex)
	writeGenerationU64(h.hash, baseTerm)
	return h
}

func (h *retainedSuffixHasher) add(entry *pb.Entry) {
	h.addFields(entry.GetType(), entry.GetTerm(), entry.GetIndex(), entry.GetData())
}

func (h *retainedSuffixHasher) addRetained(entry retainedEntry, data []byte) {
	h.addFields(entry.entryType, entry.term, entry.index, data)
}

func (h *retainedSuffixHasher) addFields(entryType pb.EntryType, term, index uint64, data []byte) {
	binary.LittleEndian.PutUint32(h.frame[0:4], uint32(entryType))
	binary.LittleEndian.PutUint64(h.frame[8:16], term)
	binary.LittleEndian.PutUint64(h.frame[16:24], index)
	binary.LittleEndian.PutUint64(h.frame[24:32], uint64(len(data)))
	_, _ = h.hash.Write(h.frame[:])
	_, _ = h.hash.Write(data)
}

func (h *retainedSuffixHasher) finish() [sha256.Size]byte {
	var result [sha256.Size]byte
	_ = h.hash.Sum(result[:0])
	return result
}

// retainedEntry is a pointer-free descriptor pointing into retainedEntryBatch.data.
type retainedEntry struct {
	entryType pb.EntryType
	term      uint64
	index     uint64
	dataOff   uint32
	dataLen   uint32
}

// retainedEntryBatch holds retained entries in a noscan descriptor slice and a
// contiguous byte slab so offline replay and compaction avoid per-entry heap
// allocations and GC pointer scanning.
type retainedEntryBatch struct {
	entries  []retainedEntry
	data     []byte
	borrowed bool
}

func (b *retainedEntryBatch) len() int {
	if b == nil {
		return 0
	}
	return len(b.entries)
}

func (b *retainedEntryBatch) reset() {
	b.entries = b.entries[:0]
	if b.borrowed {
		b.data = nil
		b.borrowed = false
		return
	}
	b.data = b.data[:0]
}

func (b *retainedEntryBatch) clear() {
	b.entries = b.entries[:0]
	if b.borrowed {
		b.data = nil
		b.borrowed = false
		return
	}
	clear(b.data[:cap(b.data)])
	b.data = b.data[:0]
}

func (b *retainedEntryBatch) dataOf(i int) []byte {
	entry := b.entries[i]
	if entry.dataLen == 0 {
		return nil
	}
	off := int(entry.dataOff)
	end := off + int(entry.dataLen)
	return b.data[off:end:end]
}

func (b *retainedEntryBatch) footprint() int64 {
	return b.footprintFrom(0)
}

func (b *retainedEntryBatch) footprintFrom(start int) int64 {
	var total int64
	for i := start; i < len(b.entries); i++ {
		total += 32 + int64(b.entries[i].dataLen)
	}
	return total
}

func (b *retainedEntryBatch) truncate(keep int) {
	b.entries = b.entries[:keep]
	if keep == 0 {
		if b.borrowed {
			b.data = nil
			b.borrowed = false
		} else {
			b.data = b.data[:0]
		}
		return
	}
	if !b.borrowed {
		last := b.entries[keep-1]
		b.data = b.data[:int(last.dataOff)+int(last.dataLen)]
	}
}

func (b *retainedEntryBatch) appendRaw(entryType pb.EntryType, term, index uint64, payload []byte) error {
	if b.borrowed {
		b.data = nil
		b.borrowed = false
	}
	if uint64(len(payload)) > math.MaxUint32 || uint64(len(b.data)) > math.MaxUint32-uint64(len(payload)) {
		return ErrBounds
	}
	off := uint32(len(b.data))
	if len(payload) > 0 {
		b.data = append(b.data, payload...)
	}
	b.entries = append(b.entries, retainedEntry{
		entryType: entryType,
		term:      term,
		index:     index,
		dataOff:   off,
		dataLen:   uint32(len(payload)),
	})
	return nil
}

func (b *retainedEntryBatch) entrySemanticallyEqual(i int, right retainedEntry, rightData []byte) bool {
	left := b.entries[i]
	return left.entryType == right.entryType &&
		left.term == right.term &&
		left.index == right.index &&
		bytes.Equal(b.dataOf(i), rightData)
}

// appendRetainedEntryBatch encodes batch directly into dst without allocating
// when cap(dst)-len(dst) fits the header and entry payloads.
func appendRetainedEntryBatch(dst []byte, batch *retainedEntryBatch) ([]byte, error) {
	count := batch.len()
	if count == 0 || count > MaxReadyEntries {
		return nil, fmt.Errorf("%w: retained entry count", ErrBounds)
	}
	capacity := retainedPayloadHeaderBytes
	var dataBytes uint64
	for i := range count {
		entry := batch.entries[i]
		if entry.entryType < pb.EntryNormal || entry.entryType > pb.EntryConfChangeV2 ||
			entry.index == 0 || entry.index == math.MaxUint64 ||
			entry.term == 0 || entry.term == math.MaxUint64 ||
			uint64(entry.dataLen) > raftmodel.MaxProposalBytes ||
			uint64(entry.dataOff) > uint64(len(batch.data)) ||
			uint64(entry.dataLen) > uint64(len(batch.data))-uint64(entry.dataOff) ||
			capacity > math.MaxInt-32-int(entry.dataLen) {
			return nil, fmt.Errorf("%w: retained entry geometry", ErrBounds)
		}
		capacity += 32 + int(entry.dataLen)
		dataBytes += uint64(entry.dataLen)
	}
	start := len(dst)
	if cap(dst)-start < capacity {
		grown := make([]byte, start+capacity)
		copy(grown, dst)
		dst = grown
	} else {
		dst = dst[:start+capacity]
	}
	out := dst[start:]
	copy(out[0:8], retainedMagic[:])
	binary.LittleEndian.PutUint16(out[8:10], codecVersion)
	binary.LittleEndian.PutUint16(out[10:12], 0)
	binary.LittleEndian.PutUint32(out[12:16], uint32(count))
	binary.LittleEndian.PutUint64(out[16:24], dataBytes)
	off := retainedPayloadHeaderBytes
	for i := range count {
		entry := batch.entries[i]
		data := batch.dataOf(i)
		binary.LittleEndian.PutUint32(out[off:], uint32(entry.entryType))
		binary.LittleEndian.PutUint32(out[off+4:], 0)
		binary.LittleEndian.PutUint64(out[off+8:], entry.term)
		binary.LittleEndian.PutUint64(out[off+16:], entry.index)
		binary.LittleEndian.PutUint32(out[off+24:], entry.dataLen)
		binary.LittleEndian.PutUint32(out[off+28:], 0)
		off += 32
		off += copy(out[off:], data)
	}
	return dst, nil
}

func marshalRetainedEntries(entries []*pb.Entry) ([]byte, error) {
	if len(entries) == 0 || len(entries) > MaxReadyEntries {
		return nil, fmt.Errorf("%w: retained entry count", ErrBounds)
	}
	capacity := retainedPayloadHeaderBytes
	var dataBytes uint64
	for _, entry := range entries {
		if entry == nil || len(entry.ProtoReflect().GetUnknown()) != 0 ||
			entry.GetType() < pb.EntryNormal || entry.GetType() > pb.EntryConfChangeV2 ||
			entry.GetIndex() == 0 || entry.GetIndex() == math.MaxUint64 ||
			entry.GetTerm() == 0 || entry.GetTerm() == math.MaxUint64 ||
			len(entry.GetData()) > raftmodel.MaxProposalBytes ||
			capacity > math.MaxInt-32-len(entry.GetData()) {
			return nil, fmt.Errorf("%w: retained entry geometry", ErrBounds)
		}
		capacity += 32 + len(entry.GetData())
		dataBytes += uint64(len(entry.GetData()))
	}
	result := make([]byte, capacity)
	copy(result[0:8], retainedMagic[:])
	binary.LittleEndian.PutUint16(result[8:10], codecVersion)
	binary.LittleEndian.PutUint32(result[12:16], uint32(len(entries)))
	binary.LittleEndian.PutUint64(result[16:24], dataBytes)
	off := retainedPayloadHeaderBytes
	for _, entry := range entries {
		data := entry.GetData()
		binary.LittleEndian.PutUint32(result[off:], uint32(entry.GetType()))
		binary.LittleEndian.PutUint64(result[off+8:], entry.GetTerm())
		binary.LittleEndian.PutUint64(result[off+16:], entry.GetIndex())
		binary.LittleEndian.PutUint32(result[off+24:], uint32(len(data)))
		off += 32
		off += copy(result[off:], data)
	}
	return result, nil
}

func parseRetainedHeader(data []byte, options normalizedOptions) (decoder, uint32, uint64, error) {
	if len(data) < retainedPayloadHeaderBytes || !bytes.Equal(data[:8], retainedMagic[:]) {
		return decoder{}, 0, 0, fmt.Errorf("%w: retained payload envelope", ErrCorrupt)
	}
	reader := decoder{data: data[8:]}
	version, err := reader.u16()
	if err != nil || version != codecVersion {
		return decoder{}, 0, 0, fmt.Errorf("%w: retained payload version", ErrCorrupt)
	}
	flags, err := reader.u16()
	if err != nil || flags != 0 {
		return decoder{}, 0, 0, fmt.Errorf("%w: retained payload flags", ErrCorrupt)
	}
	count, err := reader.u32()
	if err != nil || count == 0 || count > MaxReadyEntries || uint64(count) > options.maxEntries {
		return decoder{}, 0, 0, fmt.Errorf("%w: retained entry count", ErrCorrupt)
	}
	wantDataBytes, err := reader.u64()
	if err != nil || wantDataBytes > uint64(options.maxLiveBytes) ||
		uint64(count) > uint64(len(data)-retainedPayloadHeaderBytes)/32 ||
		wantDataBytes > uint64(len(data)-retainedPayloadHeaderBytes)-uint64(count)*32 {
		return decoder{}, 0, 0, fmt.Errorf("%w: retained payload geometry", ErrCorrupt)
	}
	return reader, count, wantDataBytes, nil
}

func readRetainedEntry(
	reader *decoder,
	options normalizedOptions,
	dataBytes uint64,
) (pb.EntryType, uint64, uint64, []byte, error) {
	entryType, decodeErr := reader.u32()
	if decodeErr != nil {
		return 0, 0, 0, nil, decodeErr
	}
	reservedType, decodeErr := reader.u32()
	if decodeErr != nil || reservedType != 0 || entryType > uint32(pb.EntryConfChangeV2) {
		return 0, 0, 0, nil, fmt.Errorf("%w: retained entry type", ErrCorrupt)
	}
	term, decodeErr := reader.u64()
	if decodeErr != nil {
		return 0, 0, 0, nil, decodeErr
	}
	index, decodeErr := reader.u64()
	if decodeErr != nil {
		return 0, 0, 0, nil, decodeErr
	}
	length, decodeErr := reader.u32()
	if decodeErr != nil || length > raftmodel.MaxProposalBytes ||
		dataBytes > uint64(options.maxLiveBytes)-uint64(length) {
		return 0, 0, 0, nil, fmt.Errorf("%w: retained entry bytes", ErrCorrupt)
	}
	reservedEntry, decodeErr := reader.u32()
	if decodeErr != nil || reservedEntry != 0 {
		return 0, 0, 0, nil, fmt.Errorf("%w: retained entry reserved", ErrCorrupt)
	}
	payload, decodeErr := reader.take(int(length))
	if decodeErr != nil {
		return 0, 0, 0, nil, decodeErr
	}
	return pb.EntryType(entryType), term, index, payload, nil
}

// unmarshalRetainedEntryBatchInto decodes retained entries into dst without
// allocating entry pointer or entrySlab slices. When detach is false, dst.data
// aliases data and no payload bytes are copied.
func unmarshalRetainedEntryBatchInto(
	dst *retainedEntryBatch,
	data []byte,
	options normalizedOptions,
	detach bool,
) error {
	dst.reset()
	reader, count, wantDataBytes, err := parseRetainedHeader(data, options)
	if err != nil {
		return err
	}
	n := int(count)
	if cap(dst.entries) < n {
		dst.entries = make([]retainedEntry, n)
	} else {
		dst.entries = dst.entries[:n]
	}
	if detach {
		dst.borrowed = false
		if wantDataBytes > 0 {
			if cap(dst.data) < int(wantDataBytes) {
				dst.data = make([]byte, int(wantDataBytes))
			} else {
				dst.data = dst.data[:int(wantDataBytes)]
			}
		} else {
			dst.data = dst.data[:0]
		}
	} else {
		dst.data = data
		dst.borrowed = true
	}
	var dataBytes uint64
	arenaOff := 0
	for position := range n {
		payloadOff := 8 + reader.offset + 32
		entryType, term, index, payload, decodeErr := readRetainedEntry(&reader, options, dataBytes)
		if decodeErr != nil {
			dst.reset()
			return decodeErr
		}
		var dataOff uint32
		if detach {
			if len(payload) > 0 {
				if arenaOff+len(payload) > len(dst.data) || uint64(arenaOff) > math.MaxUint32 {
					dst.reset()
					return fmt.Errorf("%w: retained data length", ErrCorrupt)
				}
				dataOff = uint32(arenaOff)
				copied := copy(dst.data[arenaOff:arenaOff+len(payload)], payload)
				arenaOff += copied
			}
		} else if len(payload) > 0 {
			if payloadOff < 0 || uint64(payloadOff) > math.MaxUint32 {
				dst.reset()
				return fmt.Errorf("%w: retained payload offset", ErrCorrupt)
			}
			dataOff = uint32(payloadOff)
		}
		dst.entries[position] = retainedEntry{
			entryType: entryType,
			term:      term,
			index:     index,
			dataOff:   dataOff,
			dataLen:   uint32(len(payload)),
		}
		dataBytes += uint64(len(payload))
	}
	if err := reader.done(); err != nil {
		dst.reset()
		return err
	}
	if dataBytes != wantDataBytes {
		dst.reset()
		return fmt.Errorf("%w: retained data length", ErrCorrupt)
	}
	return nil
}

func unmarshalRetainedEntries(data []byte, options normalizedOptions) ([]*pb.Entry, error) {
	return unmarshalRetainedEntriesMode(data, options, true)
}

// unmarshalRetainedEntriesView avoids a second payload copy while an offline
// generation validates or compacts its private scratch stream. Returned entry
// data aliases data.
func unmarshalRetainedEntriesView(data []byte, options normalizedOptions) ([]*pb.Entry, error) {
	return unmarshalRetainedEntriesMode(data, options, false)
}

func unmarshalRetainedEntriesMode(
	data []byte,
	options normalizedOptions,
	detach bool,
) ([]*pb.Entry, error) {
	reader, count, wantDataBytes, err := parseRetainedHeader(data, options)
	if err != nil {
		return nil, err
	}
	slabs := make([]entrySlab, int(count))
	var payloadArena []byte
	if detach && wantDataBytes > 0 {
		payloadArena = make([]byte, int(wantDataBytes))
	}
	entries := make([]*pb.Entry, int(count))
	var dataBytes uint64
	arenaOff := 0
	for position := range entries {
		entryType, term, index, payload, decodeErr := readRetainedEntry(&reader, options, dataBytes)
		if decodeErr != nil {
			return nil, decodeErr
		}
		slab := &slabs[position]
		slab.entryType = entryType
		slab.term = term
		slab.index = index
		slab.entry.Type = &slab.entryType
		slab.entry.Term = &slab.term
		slab.entry.Index = &slab.index
		if detach {
			if len(payload) > 0 {
				if arenaOff+len(payload) > len(payloadArena) {
					return nil, fmt.Errorf("%w: retained data length", ErrCorrupt)
				}
				n := copy(payloadArena[arenaOff:arenaOff+len(payload)], payload)
				slab.entry.Data = payloadArena[arenaOff : arenaOff+n : arenaOff+n]
				arenaOff += n
			}
		} else {
			slab.entry.Data = payload
		}
		entries[position] = &slab.entry
		dataBytes += uint64(len(payload))
	}
	if err := reader.done(); err != nil {
		return nil, err
	}
	if dataBytes != wantDataBytes {
		return nil, fmt.Errorf("%w: retained data length", ErrCorrupt)
	}
	return entries, nil
}
