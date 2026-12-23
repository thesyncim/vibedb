package durable

import (
	"crypto/sha256"
	"encoding/binary"
	"testing"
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
	if allocs := testing.AllocsPerRun(100, func() {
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
	if allocs := testing.AllocsPerRun(100, func() {
		_ = checkpointRetentionWitnessCommitment(w)
	}); allocs != 0 {
		t.Fatalf("checkpointRetentionWitnessCommitment allocs=%v want=0", allocs)
	}
	if allocs := testing.AllocsPerRun(100, func() {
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
	if allocs := testing.AllocsPerRun(100, func() {
		_, ok := ds.Table("echo")
		if !ok {
			t.Fatal("miss")
		}
	}); allocs != 0 {
		t.Fatalf("DatabaseSnapshot.Table allocs=%v want=0", allocs)
	}
}
