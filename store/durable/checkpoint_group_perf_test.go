package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
)

func TestCheckpointGroupCertificateDecodeRejectsNonCanonicalPadding(t *testing.T) {
	c := checkpointGroupCertificate{
		sequence:    1,
		markerEpoch: 1,
		markerID:    [16]byte{1, 2, 3},
		members: []checkpointGroupMember{
			{
				nameDigest: sha256.Sum256([]byte("t1")),
				storeID:    [16]byte{4},
				journalID:  [16]byte{5},
			},
		},
	}
	raw, err := encodeCheckpointGroupCertificate(c)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeCheckpointGroupCertificate(raw); err != nil {
		t.Fatalf("valid cert rejected: %v", err)
	}
	reseal := func(buf []byte) {
		var sum [sha256.Size]byte
		h := sha256.New()
		_, _ = h.Write(checkpointGroupDigestDomain)
		_, _ = h.Write(buf[:checkpointGroupChecksumOffset])
		copy(buf[checkpointGroupChecksumOffset:], h.Sum(sum[:0]))
	}
	// Non-zero reserved byte 15.
	bad15 := append([]byte(nil), raw...)
	bad15[15] = 1
	reseal(bad15)
	if _, _, checksum, err := decodeCheckpointGroupCertificateInto(bad15, nil); !checksum || err == nil {
		t.Fatalf("bad byte 15: checksum=%v err=%v want=(true,non-nil)", checksum, err)
	}
	// Non-zero trailing member bank padding.
	badPad := append([]byte(nil), raw...)
	badPad[checkpointGroupHeaderBytes+checkpointGroupMemberBytes] = 0xff
	reseal(badPad)
	if _, _, checksum, err := decodeCheckpointGroupCertificateInto(badPad, nil); !checksum || err == nil {
		t.Fatalf("bad member padding: checksum=%v err=%v want=(true,non-nil)", checksum, err)
	}
	// Also test maxApplySpan == 1 rejection.
	badSpan := append([]byte(nil), raw...)
	badSpan[checkpointGroupMaxApplySpanOffset] = 1
	reseal(badSpan)
	if _, _, checksum, err := decodeCheckpointGroupCertificateInto(badSpan, nil); !checksum || err == nil {
		t.Fatalf("bad maxApplySpan=1: checksum=%v err=%v want=(true,non-nil)", checksum, err)
	}
	// Verify zero-alloc decode into reused member slice.
	var members [checkpointGroupMaxMembers]checkpointGroupMember
	memberDst := members[:0]
	if allocs := alloctest.PerRun(100, func() {
		var err error
		_, memberDst, _, err = decodeCheckpointGroupCertificateInto(raw, memberDst)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("decodeCheckpointGroupCertificateInto allocs=%v want=0", allocs)
	}
	// Keep binary import used via explicit count check.
	if int(binary.LittleEndian.Uint16(raw[12:14])) != 1 {
		t.Fatal("unexpected member count")
	}
}

func TestCheckpointGroupRetentionCommitmentsZeroAllocs(t *testing.T) {
	c := checkpointGroupCertificate{
		sequence:     2,
		applied:      10,
		txnHighWater: 10,
		markerEpoch:  1,
		markerID:     [16]byte{7, 8, 9},
		members: []checkpointGroupMember{
			{
				nameDigest: sha256.Sum256([]byte("a")),
				storeID:    [16]byte{1},
				journalID:  [16]byte{2},
			},
		},
	}
	w := CheckpointRetentionWitness{applied: 10, commitment: [24]byte{1, 2, 3}}
	if allocs := alloctest.PerRun(100, func() {
		_ = checkpointRetentionWitnessCommitment(w)
	}); allocs != 0 {
		t.Fatalf("checkpointRetentionWitnessCommitment allocs=%v want=0", allocs)
	}
	if allocs := alloctest.PerRun(100, func() {
		_ = checkpointRetentionSealCommitment(c, 10)
	}); allocs != 0 {
		t.Fatalf("checkpointRetentionSealCommitment allocs=%v want=0", allocs)
	}
}

func TestDatabaseSnapshotTableBinarySearchParity(t *testing.T) {
	names := []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf", "hotel"}
	entries := make([]databaseSnapshotEntry, len(names))
	snaps := make([]Snapshot, len(names))
	for i, name := range names {
		entries[i] = databaseSnapshotEntry{name: name, snapshot: &snaps[i]}
	}
	ds := DatabaseSnapshot{entries: entries}
	for i, name := range names {
		got, ok := ds.Table(name)
		if !ok || got != &snaps[i] {
			t.Fatalf("Table(%q) = (%p,%v) want=(%p,true)", name, got, ok, &snaps[i])
		}
	}
	for _, miss := range []string{"", "a", "brav", "charlie0", "zzz"} {
		if got, ok := ds.Table(miss); ok || got != nil {
			t.Fatalf("Table(%q) = (%p,%v) want=(nil,false)", miss, got, ok)
		}
	}
	if allocs := alloctest.PerRun(100, func() {
		_, ok := ds.Table("echo")
		if !ok {
			t.Fatal("miss")
		}
	}); allocs != 0 {
		t.Fatalf("DatabaseSnapshot.Table allocs=%v want=0", allocs)
	}
}

func TestEncodeCheckpointGroupCertificateIntoZeroAllocs(t *testing.T) {
	c := checkpointGroupCertificate{
		sequence:     7,
		applied:      42,
		txnHighWater: 42,
		markerEpoch:  2,
		markerID:     [16]byte{1, 2, 3, 4},
		members: []checkpointGroupMember{
			{
				nameDigest: sha256.Sum256([]byte("system")),
				storeID:    [16]byte{10},
				journalID:  [16]byte{11},
			},
			{
				nameDigest: sha256.Sum256([]byte("user")),
				storeID:    [16]byte{20},
				journalID:  [16]byte{21},
			},
		},
	}
	want, err := encodeCheckpointGroupCertificate(c)
	if err != nil {
		t.Fatal(err)
	}
	var dst [checkpointGroupSlotBytes]byte
	var h hash.Hash
	if err := encodeCheckpointGroupCertificateInto(&dst, &h, c); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(dst[:], want) {
		t.Fatal("encodeCheckpointGroupCertificateInto mismatch")
	}
	if allocs := alloctest.PerRun(100, func() {
		if err := encodeCheckpointGroupCertificateInto(&dst, &h, c); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("encodeCheckpointGroupCertificateInto allocs=%v want=0", allocs)
	}
}

func TestCheckpointGroupUpdateConsecutivePrivateMatchesAndZeroHandleAlloc(t *testing.T) {
	_, members, _, group := newCheckpointGroupTestStore(t, 128)
	// Warm up backing buffers so steady-state UpdateConsecutivePrivate measures handle reuse only.
	for i := range 2 {
		if err := group.UpdateConsecutivePrivate(uint64(i+1), uint64(i+1), members, defaultTxnLimits(),
			func(tx *DatabaseBatch) error {
				for _, m := range members {
					wb, err := tx.Table(m.Name)
					if err != nil {
						return err
					}
					if err := wb.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
			t.Fatal(err)
		}
	}
	if group.batch.private {
		t.Fatal("batch.private remained true after UpdateConsecutivePrivate")
	}
	next := uint64(3)
	allocs := alloctest.PerRun(16, func() {
		idx := next
		next++
		if err := group.UpdateConsecutivePrivate(idx, idx, members, defaultTxnLimits(),
			func(tx *DatabaseBatch) error {
				for _, m := range members {
					wb, err := tx.Table(m.Name)
					if err != nil {
						return err
					}
					if err := wb.Put([]byte("k"), []byte(`{"n":2}`)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
			t.Fatal(err)
		}
	})
	if !raceDetectorEnabled && allocs != 0 {
		t.Fatalf("UpdateConsecutivePrivate allocs=%v want=0", allocs)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
}
