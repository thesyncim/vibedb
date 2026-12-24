package durable

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func equalCheckpointGroupCertificateBody(
	left checkpointGroupCertificate,
	right checkpointGroupCertificate,
) bool {
	if left.applied != right.applied || left.txnHighWater != right.txnHighWater ||
		left.txnBase != right.txnBase || left.markerEpoch != right.markerEpoch ||
		left.markerID != right.markerID || left.seedApplied != right.seedApplied ||
		left.seedState != right.seedState || left.seedMember != right.seedMember ||
		left.maxApplySpan != right.maxApplySpan ||
		left.maxSpanTxn != right.maxSpanTxn ||
		left.maxSpanFirst != right.maxSpanFirst ||
		left.maxSpanLast != right.maxSpanLast ||
		left.retentionApplied != right.retentionApplied ||
		left.retentionCommitment != right.retentionCommitment ||
		len(left.members) != len(right.members) {
		return false
	}
	for i := range left.members {
		if left.members[i].nameDigest != right.members[i].nameDigest ||
			left.members[i].storeID != right.members[i].storeID ||
			left.members[i].journalID != right.members[i].journalID {
			return false
		}
	}
	return true
}

const (
	checkpointGroupLineageStackMax = 8
	checkpointGroupLineageStackCap = 128 + checkpointGroupLineageStackMax*checkpointGroupMemberBytes
)

func checkpointGroupCertificateLineageDigest(
	certificate checkpointGroupCertificate,
) [sha256.Size]byte {
	need := len(checkpointGroupLineageDomain) + 8 + sha256.Size + sha256.Size + 8 +
		len(certificate.members)*checkpointGroupMemberBytes
	var stack [checkpointGroupLineageStackCap]byte
	var buf []byte
	if need <= len(stack) {
		buf = stack[:need]
	} else {
		buf = make([]byte, need)
	}
	pos := copy(buf, checkpointGroupLineageDomain)
	binary.LittleEndian.PutUint64(buf[pos:pos+8], certificate.seedApplied)
	pos += 8
	pos += copy(buf[pos:], certificate.seedState[:])
	pos += copy(buf[pos:], certificate.seedMember[:])
	binary.LittleEndian.PutUint64(buf[pos:pos+8], uint64(len(certificate.members)))
	pos += 8
	for i := range certificate.members {
		pos += copy(buf[pos:], certificate.members[i].nameDigest[:])
		pos += copy(buf[pos:], certificate.members[i].storeID[:])
		pos += copy(buf[pos:], certificate.members[i].journalID[:])
	}
	return sha256.Sum256(buf[:pos])
}

func checkpointRetentionWitnessCommitment(
	witness CheckpointRetentionWitness,
) [sha256.Size]byte {
	var buf [128]byte
	pos := copy(buf[:], checkpointRetentionWitnessDomain)
	binary.LittleEndian.PutUint64(buf[pos:pos+8], witness.applied)
	pos += 8
	pos += copy(buf[pos:], witness.commitment[:])
	return sha256.Sum256(buf[:pos])
}

func checkpointRetentionSealCommitment(
	certificate checkpointGroupCertificate,
	applied uint64,
) [24]byte {
	var buf [128]byte
	pos := copy(buf[:], checkpointRetentionSealDomain)
	binary.LittleEndian.PutUint64(buf[pos:pos+8], applied)
	pos += 8
	pos += copy(buf[pos:], certificate.markerID[:])
	lineage := checkpointGroupCertificateLineageDigest(certificate)
	pos += copy(buf[pos:], lineage[:])
	sum := sha256.Sum256(buf[:pos])
	var result [24]byte
	copy(result[:], sum[:24])
	return result
}

func checkpointCertificateResolver(
	markerID [16]byte,
	markerEpoch, txnBase, txnHighWater uint64,
) recoveryJournalDecisionResolver {
	return func(recordMarkerID [16]byte, epoch, txnID, _ uint64) (bool, error) {
		if recordMarkerID != markerID || epoch != markerEpoch {
			return false, fmt.Errorf(
				"%w: conditional transaction marker identity",
				ErrCheckpointGroupCorrupt,
			)
		}
		if txnID <= txnBase {
			return false, fmt.Errorf(
				"%w: conditional transaction %d is not after epoch base %d",
				ErrCheckpointGroupCorrupt, txnID, txnBase,
			)
		}
		return txnID <= txnHighWater, nil
	}
}

// validateCheckpointMarkerRecords validates every implementation-log record
// which happened to survive. It deliberately does not require the log to reach
// the certified high-water: txn.vtm is not synced by a group checkpoint, so a
// crash may retain any valid prefix (including none). The authenticated
// certificate is the authority that the in-memory transition ordinals through
// its high-water were consecutive and committed.
func validateCheckpointMarkerRecords(
	decisions *storeio.TxnDecisions,
	base uint64,
	members []checkpointGroupMember,
) error {
	if decisions == nil {
		return ErrCheckpointGroupCorrupt
	}
	if decisions.RetirementCount() != 0 {
		return fmt.Errorf(
			"%w: fixed-membership marker contains retirement records",
			ErrCheckpointGroupCorrupt,
		)
	}
	memberByStore := make(map[[16]byte]checkpointGroupMember, len(members))
	for _, member := range members {
		memberByStore[member.storeID] = member
	}
	expected := base + 1
	if expected == 0 {
		if decisions.MaxDCSN() != 0 || decisions.MaxTxnID() != 0 {
			return fmt.Errorf(
				"%w: exhausted marker transaction prefix is not empty",
				ErrCheckpointGroupCorrupt,
			)
		}
		return nil
	}
	var result error
	decisions.RangeDecisions(func(txnID uint64, targets []storeio.TxnTableRef) bool {
		if txnID != expected {
			result = fmt.Errorf(
				"%w: marker transaction prefix wants %d, found %d",
				ErrCheckpointGroupCorrupt, expected, txnID,
			)
			return false
		}
		if len(targets) == 0 || len(targets) > len(members) {
			result = fmt.Errorf("%w: transaction %d participant count", ErrCheckpointGroupCorrupt, txnID)
			return false
		}
		seen := make(map[[16]byte]struct{}, len(targets))
		for _, target := range targets {
			member, ok := memberByStore[target.StoreID]
			if !ok || member.journalID != target.JournalID {
				result = fmt.Errorf("%w: transaction %d participant binding", ErrCheckpointGroupCorrupt, txnID)
				return false
			}
			if _, duplicate := seen[target.StoreID]; duplicate {
				result = fmt.Errorf("%w: transaction %d duplicate participant", ErrCheckpointGroupCorrupt, txnID)
				return false
			}
			seen[target.StoreID] = struct{}{}
		}
		expected++
		if expected == 0 {
			result = fmt.Errorf(
				"%w: exhausted marker transaction prefix",
				ErrCheckpointGroupCorrupt,
			)
			return false
		}
		return true
	})
	if result != nil {
		return result
	}
	return nil
}

func encodeCheckpointGroupCertificate(c checkpointGroupCertificate) ([]byte, error) {
	buf := make([]byte, checkpointGroupSlotBytes)
	var h hash.Hash
	if err := encodeCheckpointGroupCertificateInto((*[checkpointGroupSlotBytes]byte)(buf), &h, c); err != nil {
		return nil, err
	}
	return buf, nil
}

func encodeCheckpointGroupCertificateInto(
	buf *[checkpointGroupSlotBytes]byte,
	reusableHash *hash.Hash,
	c checkpointGroupCertificate,
) error {
	if len(c.members) == 0 || len(c.members) > checkpointGroupMaxMembers ||
		checkpointGroupHeaderBytes+len(c.members)*checkpointGroupMemberBytes > checkpointGroupRetentionAppliedOffset ||
		c.sequence == 0 || c.markerID == ([16]byte{}) || c.markerEpoch == 0 ||
		c.txnBase > c.txnHighWater || !validCheckpointGroupSeedCertificate(c) ||
		!validCheckpointGroupRetentionSeal(c) {
		return ErrCheckpointGroupCorrupt
	}
	clear(buf[:])
	copy(buf[0:8], checkpointGroupMagic[:])
	binary.LittleEndian.PutUint16(buf[8:10], checkpointGroupFormat)
	binary.LittleEndian.PutUint16(buf[10:12], checkpointGroupHeaderBytes)
	binary.LittleEndian.PutUint16(buf[12:14], uint16(len(c.members)))
	buf[checkpointGroupMaxApplySpanOffset] = c.maxApplySpan
	binary.LittleEndian.PutUint64(buf[16:24], c.sequence)
	binary.LittleEndian.PutUint64(buf[24:32], c.applied)
	binary.LittleEndian.PutUint64(buf[32:40], c.txnHighWater)
	binary.LittleEndian.PutUint64(buf[40:48], c.txnBase)
	binary.LittleEndian.PutUint64(buf[48:56], c.markerEpoch)
	copy(buf[56:72], c.markerID[:])
	binary.LittleEndian.PutUint64(buf[72:80], c.seedApplied)
	copy(buf[80:112], c.seedState[:])
	copy(buf[112:144], c.seedMember[:])
	for i, member := range c.members {
		off := checkpointGroupHeaderBytes + i*checkpointGroupMemberBytes
		copy(buf[off:off+32], member.nameDigest[:])
		copy(buf[off+32:off+48], member.storeID[:])
		copy(buf[off+48:off+64], member.journalID[:])
	}
	membershipSum := sha256.Sum256(
		buf[checkpointGroupHeaderBytes : checkpointGroupHeaderBytes+len(c.members)*checkpointGroupMemberBytes],
	)
	copy(buf[144:168], membershipSum[:24])
	binary.LittleEndian.PutUint64(
		buf[checkpointGroupRetentionAppliedOffset:checkpointGroupRetentionCommitOffset],
		c.retentionApplied,
	)
	copy(
		buf[checkpointGroupRetentionCommitOffset:checkpointGroupRetentionEndOffset],
		c.retentionCommitment[:],
	)
	binary.LittleEndian.PutUint64(
		buf[checkpointGroupMaxSpanWitnessTxnOffset:checkpointGroupMaxSpanWitnessFirstOffset],
		c.maxSpanTxn,
	)
	binary.LittleEndian.PutUint64(
		buf[checkpointGroupMaxSpanWitnessFirstOffset:checkpointGroupMaxSpanWitnessLastOffset],
		c.maxSpanFirst,
	)
	binary.LittleEndian.PutUint64(
		buf[checkpointGroupMaxSpanWitnessLastOffset:checkpointGroupChecksumOffset],
		c.maxSpanLast,
	)
	var msg [len(checkpointGroupDigestDomainStr) + checkpointGroupChecksumOffset]byte
	n := copy(msg[:], checkpointGroupDigestDomainStr)
	copy(msg[n:], buf[:checkpointGroupChecksumOffset])
	sum := sha256.Sum256(msg[:])
	copy(buf[checkpointGroupChecksumOffset:], sum[:])
	return nil
}

func bytesAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func decodeCheckpointGroupCertificate(buf []byte) (checkpointGroupCertificate, error) {
	c, _, _, err := decodeCheckpointGroupCertificateInto(buf, nil)
	return c, err
}

func decodeCheckpointGroupCertificateInto(
	buf []byte,
	memberDst []checkpointGroupMember,
) (checkpointGroupCertificate, []checkpointGroupMember, bool, error) {
	if len(buf) != checkpointGroupSlotBytes {
		return checkpointGroupCertificate{}, memberDst, false, ErrCheckpointGroupCorrupt
	}
	checksum := checkpointGroupCertificateChecksumValid(buf)
	if !checksum ||
		!slices.Equal(buf[:8], checkpointGroupMagic[:]) ||
		binary.LittleEndian.Uint16(buf[8:10]) != checkpointGroupFormat ||
		binary.LittleEndian.Uint16(buf[10:12]) != checkpointGroupHeaderBytes ||
		buf[15] != 0 {
		return checkpointGroupCertificate{}, memberDst, checksum, ErrCheckpointGroupCorrupt
	}
	count := int(binary.LittleEndian.Uint16(buf[12:14]))
	if count == 0 || count > checkpointGroupMaxMembers ||
		checkpointGroupHeaderBytes+count*checkpointGroupMemberBytes > checkpointGroupRetentionAppliedOffset {
		return checkpointGroupCertificate{}, memberDst, checksum, ErrCheckpointGroupCorrupt
	}
	memberDst = slices.Grow(memberDst[:0], count)[:count]
	c := checkpointGroupCertificate{
		sequence:     binary.LittleEndian.Uint64(buf[16:24]),
		applied:      binary.LittleEndian.Uint64(buf[24:32]),
		txnHighWater: binary.LittleEndian.Uint64(buf[32:40]),
		txnBase:      binary.LittleEndian.Uint64(buf[40:48]),
		maxApplySpan: buf[checkpointGroupMaxApplySpanOffset],
		maxSpanTxn: binary.LittleEndian.Uint64(
			buf[checkpointGroupMaxSpanWitnessTxnOffset:checkpointGroupMaxSpanWitnessFirstOffset],
		),
		maxSpanFirst: binary.LittleEndian.Uint64(
			buf[checkpointGroupMaxSpanWitnessFirstOffset:checkpointGroupMaxSpanWitnessLastOffset],
		),
		maxSpanLast: binary.LittleEndian.Uint64(
			buf[checkpointGroupMaxSpanWitnessLastOffset:checkpointGroupChecksumOffset],
		),
		markerEpoch: binary.LittleEndian.Uint64(buf[48:56]),
		seedApplied: binary.LittleEndian.Uint64(buf[72:80]),
		retentionApplied: binary.LittleEndian.Uint64(
			buf[checkpointGroupRetentionAppliedOffset:checkpointGroupRetentionCommitOffset],
		),
		members: memberDst,
	}
	copy(c.markerID[:], buf[56:72])
	copy(c.seedState[:], buf[80:112])
	copy(c.seedMember[:], buf[112:144])
	copy(
		c.retentionCommitment[:],
		buf[checkpointGroupRetentionCommitOffset:checkpointGroupRetentionEndOffset],
	)
	memberEnd := checkpointGroupHeaderBytes + count*checkpointGroupMemberBytes
	if c.sequence == 0 || c.markerEpoch == 0 || c.markerID == ([16]byte{}) ||
		c.txnBase > c.txnHighWater || !validCheckpointGroupSeedCertificate(c) ||
		!bytesAllZero(buf[memberEnd:checkpointGroupRetentionAppliedOffset]) {
		return checkpointGroupCertificate{}, memberDst, checksum, ErrCheckpointGroupCorrupt
	}
	for i := range c.members {
		off := checkpointGroupHeaderBytes + i*checkpointGroupMemberBytes
		var member checkpointGroupMember
		copy(member.nameDigest[:], buf[off:off+32])
		copy(member.storeID[:], buf[off+32:off+48])
		copy(member.journalID[:], buf[off+48:off+64])
		c.members[i] = member
	}
	membershipSum := sha256.Sum256(buf[checkpointGroupHeaderBytes:memberEnd])
	if !slices.Equal(buf[144:168], membershipSum[:24]) ||
		!validCheckpointGroupRetentionSeal(c) {
		return checkpointGroupCertificate{}, memberDst, checksum, ErrCheckpointGroupCorrupt
	}
	return c, memberDst, checksum, nil
}

func validCheckpointGroupRetentionSeal(c checkpointGroupCertificate) bool {
	zeroCommitment := c.retentionCommitment == ([24]byte{})
	if c.retentionApplied == 0 {
		return zeroCommitment
	}
	return c.retentionApplied != math.MaxUint64 &&
		c.retentionApplied <= c.applied &&
		c.retentionCommitment == checkpointRetentionSealCommitment(
			c,
			c.retentionApplied,
		)
}

func validCheckpointGroupSeedCertificate(c checkpointGroupCertificate) bool {
	// Zero is the legacy and sole canonical representation of span one. The
	// authenticated field records only an actual widening of the format-0
	// applied/transaction sanity envelope.
	if c.maxApplySpan == 1 || c.maxApplySpan > MaxCheckpointGroupUpdateEntries {
		return false
	}
	span := uint64(c.maxApplySpan)
	if span == 0 {
		if c.maxSpanTxn != 0 || c.maxSpanFirst != 0 || c.maxSpanLast != 0 {
			return false
		}
		span = 1
	} else if c.maxSpanTxn == 0 || c.maxSpanTxn > c.txnHighWater ||
		c.maxSpanFirst == 0 || c.maxSpanLast < c.maxSpanFirst ||
		c.maxSpanLast > c.applied ||
		c.maxSpanLast-c.maxSpanFirst+1 != span {
		return false
	}
	zeroState := c.seedState == ([sha256.Size]byte{})
	zeroMember := c.seedMember == ([sha256.Size]byte{})
	if c.seedApplied == 0 {
		if c.maxApplySpan > 1 {
			if c.applied < span ||
				!checkpointGroupAppliedWithin(
					c.maxSpanFirst-1, c.maxSpanTxn-1, span,
				) || !checkpointGroupAppliedWithin(
				c.applied-c.maxSpanLast,
				c.txnHighWater-c.maxSpanTxn, span,
			) {
				return false
			}
		}
		return zeroState && zeroMember && c.applied != math.MaxUint64 &&
			checkpointGroupAppliedWithin(c.applied, c.txnHighWater, span)
	}
	if c.seedApplied <= 1 || c.seedApplied == math.MaxUint64 || zeroState || zeroMember {
		return false
	}
	if c.applied == 0 {
		return c.maxApplySpan == 0 && c.txnHighWater == 0 && c.txnBase == 0
	}
	if c.maxApplySpan > 1 {
		if c.applied-c.seedApplied < span || c.maxSpanTxn <= 2 ||
			c.maxSpanFirst <= c.seedApplied ||
			!checkpointGroupAppliedWithin(
				c.maxSpanFirst-c.seedApplied-1, c.maxSpanTxn-3, span,
			) || !checkpointGroupAppliedWithin(
			c.applied-c.maxSpanLast,
			c.txnHighWater-c.maxSpanTxn, span,
		) {
			return false
		}
	}
	if c.applied == math.MaxUint64 || c.applied < c.seedApplied ||
		c.txnHighWater == 0 {
		return false
	}
	if c.applied == c.seedApplied {
		return true
	}
	return c.txnHighWater >= 3 && checkpointGroupAppliedWithin(
		c.applied-c.seedApplied, c.txnHighWater-2, span,
	)
}

func checkpointGroupAppliedWithin(applied, transactions, span uint64) bool {
	if span == 0 {
		return false
	}
	if transactions > math.MaxUint64/span {
		return true
	}
	return applied <= transactions*span
}

// checkpointGroupCertificateChecksumValid distinguishes an unauthenticated
// torn slot (which may be ignored in favor of the other slot) from a
// checksum-valid format-0 payload that violates the one canonical grammar.
// The latter is a hard corruption: silently falling back would turn an
// authenticated malformed newest certificate into rollback authority.
func checkpointGroupCertificateChecksumValid(buf []byte) bool {
	if len(buf) != checkpointGroupSlotBytes {
		return false
	}
	var msg [len(checkpointGroupDigestDomainStr) + checkpointGroupChecksumOffset]byte
	n := copy(msg[:], checkpointGroupDigestDomainStr)
	copy(msg[n:], buf[:checkpointGroupChecksumOffset])
	sum := sha256.Sum256(msg[:])
	return slices.Equal(buf[checkpointGroupChecksumOffset:], sum[:])
}

func validateCheckpointGroupCertificate(
	c checkpointGroupCertificate,
	header storeio.TxnMarkerHeader,
	members []checkpointGroupMember,
) error {
	if err := validateCheckpointGroupCertificateMembers(c, members); err != nil {
		return err
	}
	if c.markerID != header.MarkerID {
		return fmt.Errorf("%w: marker identity", ErrCheckpointGroupCorrupt)
	}
	return validateCheckpointMarkerLineage(c, header)
}

func validateCheckpointMarkerLineage(
	c checkpointGroupCertificate,
	header storeio.TxnMarkerHeader,
) error {
	wantBase := c.txnBase
	switch {
	case c.markerEpoch == header.Epoch:
	case c.markerEpoch != math.MaxUint64 && c.markerEpoch+1 == header.Epoch:
		wantBase = c.txnHighWater
	default:
		return fmt.Errorf("%w: marker epoch", ErrCheckpointGroupCorrupt)
	}
	if header.BaseSequence != wantBase {
		return fmt.Errorf(
			"%w: marker base sequence %d, want %d",
			ErrCheckpointGroupCorrupt, header.BaseSequence, wantBase,
		)
	}
	return nil
}

func validateCheckpointGroupCertificateMembers(
	c checkpointGroupCertificate,
	members []checkpointGroupMember,
) error {
	if len(c.members) != len(members) {
		return fmt.Errorf("%w: membership count", ErrCheckpointGroupCorrupt)
	}
	for i := range members {
		if c.members[i].nameDigest != members[i].nameDigest ||
			c.members[i].storeID != members[i].storeID ||
			c.members[i].journalID != members[i].journalID {
			return fmt.Errorf("%w: member %d", ErrCheckpointGroupCorrupt, i)
		}
	}
	if c.seedApplied != 0 {
		found := false
		for i := range members {
			if members[i].nameDigest == c.seedMember {
				if found {
					return fmt.Errorf("%w: duplicate seed member", ErrCheckpointGroupCorrupt)
				}
				found = true
			}
		}
		if !found {
			return fmt.Errorf("%w: seed member", ErrCheckpointGroupCorrupt)
		}
	}
	return nil
}

func openCheckpointGroupCertificate(log *TxnLog) (*os.File, checkpointGroupCertificate, error) {
	return openCheckpointGroupCertificateFlags(log, os.O_RDWR)
}

func openCheckpointGroupCertificateFlags(log *TxnLog, flags int) (*os.File, checkpointGroupCertificate, error) {
	if log == nil || log.root == nil {
		return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
	}
	info, err := log.root.Lstat(checkpointGroupFilename)
	if err != nil {
		return nil, checkpointGroupCertificate{}, err
	}
	if !info.Mode().IsRegular() || info.Size() != checkpointGroupFileBytes {
		return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
	}
	file, err := log.root.OpenFile(checkpointGroupFilename, flags, 0)
	if err != nil {
		return nil, checkpointGroupCertificate{}, err
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		_ = file.Close()
		if err != nil {
			return nil, checkpointGroupCertificate{}, err
		}
		return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
	}
	type slottedCertificate struct {
		slot        int
		certificate checkpointGroupCertificate
	}
	var validBuf [checkpointGroupSlots]slottedCertificate
	valid := validBuf[:0]
	var buf [checkpointGroupSlotBytes]byte
	for slot := 0; slot < checkpointGroupSlots; slot++ {
		clear(buf[:])
		if _, err := file.ReadAt(buf[:], int64(slot*checkpointGroupSlotBytes)); err != nil && !errors.Is(err, io.EOF) {
			_ = file.Close()
			return nil, checkpointGroupCertificate{}, err
		}
		certificate, _, checksum, err := decodeCheckpointGroupCertificateInto(buf[:], nil)
		if err != nil {
			if checksum {
				_ = file.Close()
				return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
			}
			continue
		}
		if int(certificate.sequence%checkpointGroupSlots) != slot {
			_ = file.Close()
			return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
		}
		valid = append(valid, slottedCertificate{slot: slot, certificate: certificate})
	}
	if len(valid) == 0 {
		_ = file.Close()
		return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
	}
	slices.SortFunc(valid, func(a, b slottedCertificate) int {
		switch {
		case a.certificate.sequence < b.certificate.sequence:
			return -1
		case a.certificate.sequence > b.certificate.sequence:
			return 1
		default:
			return 0
		}
	})
	selected := valid[len(valid)-1].certificate
	if len(valid) > 1 {
		previous := valid[len(valid)-2].certificate
		if !validCheckpointGroupCertificateSuccessor(previous, selected) &&
			!validCheckpointMembershipCertificateSuccessor(log, previous, selected) {
			_ = file.Close()
			return nil, checkpointGroupCertificate{}, ErrCheckpointGroupCorrupt
		}
	}
	return file, selected, nil
}

func validCheckpointGroupCertificateSuccessor(
	previous, selected checkpointGroupCertificate,
) bool {
	if previous.sequence == math.MaxUint64 ||
		previous.sequence+1 != selected.sequence ||
		previous.markerID != selected.markerID ||
		previous.seedApplied != selected.seedApplied ||
		previous.seedState != selected.seedState ||
		previous.seedMember != selected.seedMember ||
		previous.maxApplySpan > selected.maxApplySpan ||
		len(previous.members) != len(selected.members) {
		return false
	}
	for index := range previous.members {
		left, right := previous.members[index], selected.members[index]
		if left.nameDigest != right.nameDigest || left.storeID != right.storeID ||
			left.journalID != right.journalID {
			return false
		}
	}

	sameEpoch := false
	rollover := false
	switch {
	case selected.markerEpoch == previous.markerEpoch:
		if selected.txnBase != previous.txnBase {
			return false
		}
		sameEpoch = true
	case previous.markerEpoch != math.MaxUint64 &&
		selected.markerEpoch == previous.markerEpoch+1:
		if selected.txnBase != previous.txnHighWater {
			return false
		}
		rollover = true
	default:
		return false
	}
	if selected.txnHighWater < previous.txnHighWater ||
		selected.applied < previous.applied {
		return false
	}
	deltaTransactions := selected.txnHighWater - previous.txnHighWater
	deltaApplied := selected.applied - previous.applied
	retentionExact := selected.retentionApplied == previous.retentionApplied &&
		selected.retentionCommitment == previous.retentionCommitment
	spanExact := selected.maxApplySpan == previous.maxApplySpan &&
		selected.maxSpanTxn == previous.maxSpanTxn &&
		selected.maxSpanFirst == previous.maxSpanFirst &&
		selected.maxSpanLast == previous.maxSpanLast
	if deltaTransactions == 0 {
		if deltaApplied != 0 || !spanExact {
			return false
		}
		if rollover {
			return retentionExact
		}
		if !sameEpoch {
			return false
		}
		if retentionExact {
			// A same-cut duplicate is only the second slot of an existing seal.
			return selected.retentionApplied != 0
		}
		// A same-cut seal transition installs the current applied cut or
		// deliberately advances an older retained floor to that exact cut.
		return selected.retentionApplied == selected.applied &&
			selected.retentionApplied > previous.retentionApplied &&
			validCheckpointGroupRetentionSeal(selected)
	}
	if !sameEpoch || !retentionExact {
		return false
	}
	// Seed is the one certified transition whose applied index is imported
	// rather than advanced from zero by ordinary Update. Its exact immutable
	// seed profile was compared above. The first transaction must publish that
	// cut without also advertising batching.
	if previous.seedApplied > 1 && previous.applied == 0 &&
		previous.txnHighWater == 0 && selected.txnHighWater == 1 &&
		selected.applied == selected.seedApplied &&
		selected.markerEpoch == previous.markerEpoch &&
		selected.txnBase == 0 && selected.maxApplySpan == 0 {
		return true
	}
	widened := selected.maxApplySpan > previous.maxApplySpan
	if widened {
		if selected.maxSpanTxn <= previous.txnHighWater ||
			selected.maxSpanTxn > selected.txnHighWater ||
			selected.maxSpanFirst <= previous.applied ||
			selected.maxSpanLast > selected.applied {
			return false
		}
	} else if selected.maxSpanTxn != previous.maxSpanTxn ||
		selected.maxSpanFirst != previous.maxSpanFirst ||
		selected.maxSpanLast != previous.maxSpanLast {
		return false
	}
	span := uint64(selected.maxApplySpan)
	if span == 0 {
		span = 1
	}
	if !checkpointGroupAppliedWithin(deltaApplied, deltaTransactions, span) {
		return false
	}
	if widened && (!checkpointGroupAppliedWithin(
		selected.maxSpanFirst-previous.applied-1,
		selected.maxSpanTxn-previous.txnHighWater-1, span,
	) || !checkpointGroupAppliedWithin(
		selected.applied-selected.maxSpanLast,
		selected.txnHighWater-selected.maxSpanTxn, span,
	)) {
		return false
	}
	return true
}

func createCheckpointGroupCertificate(
	log *TxnLog, certificate checkpointGroupCertificate,
) (*os.File, bool, error) {
	var encoded [checkpointGroupSlotBytes]byte
	if err := encodeCheckpointGroupCertificateInto(&encoded, nil, certificate); err != nil {
		return nil, false, err
	}
	var nonce [8]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, false, err
	}
	temporary := fmt.Sprintf(".%s.%x.tmp", checkpointGroupFilename, nonce)
	file, err := log.root.OpenFile(temporary, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, false, err
	}
	cleanup := func(cause error) (*os.File, bool, error) {
		return nil, false, errors.Join(cause, file.Close(), log.root.Remove(temporary))
	}
	if err := file.Truncate(checkpointGroupFileBytes); err != nil {
		return cleanup(err)
	}
	if _, err := file.WriteAt(encoded[:], int64((certificate.sequence%checkpointGroupSlots)*checkpointGroupSlotBytes)); err != nil {
		return cleanup(err)
	}
	if err := pageio.DataSync(file); err != nil {
		return cleanup(err)
	}
	if err := file.Close(); err != nil {
		_ = log.root.Remove(temporary)
		return nil, false, err
	}
	if err := log.root.Rename(temporary, checkpointGroupFilename); err != nil {
		_, statErr := log.root.Lstat(checkpointGroupFilename)
		mayBePublished := statErr == nil || !errors.Is(statErr, os.ErrNotExist)
		removeErr := log.root.Remove(temporary)
		if errors.Is(removeErr, os.ErrNotExist) {
			removeErr = nil
		}
		return nil, mayBePublished, errors.Join(err, statErr, removeErr)
	}
	if checkpointGroupFaultHook != nil {
		if err := checkpointGroupFaultHook(checkpointGroupAfterCertificateRename); err != nil {
			return nil, true, journalCommitOutcomeUnknown(err)
		}
	}
	if err := syncTxnLogDirectory(log.root); err != nil {
		return nil, true, journalCommitOutcomeUnknown(err)
	}
	opened, _, err := openCheckpointGroupCertificate(log)
	return opened, true, err
}
