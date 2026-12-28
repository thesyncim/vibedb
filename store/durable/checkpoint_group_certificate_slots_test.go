package durable

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

func TestCheckpointGroupCertificateMaxApplySpanCanonicalGrammar(t *testing.T) {
	_, _, _, group := newCheckpointGroupTestStore(t, 8)
	base := group.certificateLocked()

	t.Run("legacy zero bytes round trip", func(t *testing.T) {
		encoded, err := encodeCheckpointGroupCertificate(base)
		if err != nil {
			t.Fatal(err)
		}
		if got := encoded[checkpointGroupMaxApplySpanOffset]; got != 0 {
			t.Fatalf("legacy reserved bytes = %d", got)
		}
		if !checkpointGroupTestAllZero(encoded[checkpointGroupMaxSpanWitnessTxnOffset:checkpointGroupChecksumOffset]) {
			t.Fatal("legacy format-0 certificate populated max-span witness tail")
		}
		legacyHeader := [16]byte{
			'V', 'I', 'B', 'E', 'C', 'P', 'G', 0,
			0, 0, 168, 0, 2, 0, 0, 0,
		}
		if !bytes.Equal(encoded[:len(legacyHeader)], legacyHeader[:]) {
			t.Fatalf("legacy format-0 header = %x, want %x",
				encoded[:len(legacyHeader)], legacyHeader)
		}
		decoded, err := decodeCheckpointGroupCertificate(encoded)
		if err != nil || decoded.maxApplySpan != 0 {
			t.Fatalf("legacy decode = %+v, %v", decoded, err)
		}
		roundTrip, err := encodeCheckpointGroupCertificate(decoded)
		if err != nil || !bytes.Equal(encoded, roundTrip) {
			t.Fatalf("legacy round trip changed bytes: %v", err)
		}
	})

	t.Run("maximum membership remains disjoint from witness tail", func(t *testing.T) {
		certificate := base
		certificate.members = make([]checkpointGroupMember, checkpointGroupMaxMembers)
		for index := range certificate.members {
			name := sha256.Sum256([]byte("member-" + strconv.Itoa(index)))
			store := sha256.Sum256([]byte("store-" + strconv.Itoa(index)))
			journal := sha256.Sum256([]byte("journal-" + strconv.Itoa(index)))
			certificate.members[index].nameDigest = name
			copy(certificate.members[index].storeID[:], store[:])
			copy(certificate.members[index].journalID[:], journal[:])
		}
		encoded, err := encodeCheckpointGroupCertificate(certificate)
		if err != nil {
			t.Fatal(err)
		}
		memberEnd := checkpointGroupHeaderBytes +
			checkpointGroupMaxMembers*checkpointGroupMemberBytes
		if memberEnd > checkpointGroupMaxSpanWitnessTxnOffset ||
			!checkpointGroupTestAllZero(encoded[memberEnd:checkpointGroupMaxSpanWitnessTxnOffset]) ||
			!checkpointGroupTestAllZero(encoded[checkpointGroupMaxSpanWitnessTxnOffset:checkpointGroupChecksumOffset]) {
			t.Fatalf("max member bank overlaps noncanonical tail: end=%d witness=%d",
				memberEnd, checkpointGroupMaxSpanWitnessTxnOffset)
		}
		decoded, err := decodeCheckpointGroupCertificate(encoded)
		if err != nil || len(decoded.members) != checkpointGroupMaxMembers {
			t.Fatalf("max-member decode = %d, %v", len(decoded.members), err)
		}
	})

	for _, test := range []struct {
		name       string
		span       uint8
		applied    uint64
		txn        uint64
		wantErr    bool
		wantStored uint8
	}{
		{name: "two", span: 2, applied: 2, txn: 1, wantStored: 2},
		{name: "maximum", span: MaxCheckpointGroupUpdateEntries, applied: MaxCheckpointGroupUpdateEntries, txn: 1, wantStored: MaxCheckpointGroupUpdateEntries},
		{name: "explicit one is noncanonical", span: 1, applied: 1, txn: 1, wantErr: true},
		{name: "one over maximum", span: MaxCheckpointGroupUpdateEntries + 1, applied: MaxCheckpointGroupUpdateEntries + 1, txn: 1, wantErr: true},
		{name: "span exceeds history", span: 2, applied: 1, txn: 1, wantErr: true},
		{name: "apply exceeds span envelope", span: 2, applied: 3, txn: 1, wantErr: true},
		{name: "c0 cannot advertise batching", span: 2, applied: 0, txn: 0, wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			certificate := base
			certificate.setTestMaxSpan(test.span, test.txn, test.applied)
			certificate.applied = test.applied
			certificate.txnHighWater = test.txn
			encoded, err := encodeCheckpointGroupCertificate(certificate)
			if test.wantErr {
				if !errors.Is(err, ErrCheckpointGroupCorrupt) {
					t.Fatalf("encode = %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			decoded, err := decodeCheckpointGroupCertificate(encoded)
			if err != nil || decoded.maxApplySpan != test.wantStored ||
				(test.wantStored > 1 &&
					(decoded.maxSpanTxn != test.txn || decoded.maxSpanLast != test.applied ||
						decoded.maxSpanFirst+uint64(test.wantStored)-1 != decoded.maxSpanLast)) {
				t.Fatalf("decode span/witness = %d/%d:[%d,%d], %v",
					decoded.maxApplySpan, decoded.maxSpanTxn,
					decoded.maxSpanFirst, decoded.maxSpanLast, err)
			}
		})
	}

	if !checkpointGroupAppliedWithin(math.MaxUint64-1, math.MaxUint64, 128) ||
		checkpointGroupAppliedWithin(257, 2, 128) {
		t.Fatal("overflow-safe applied/transaction span sanity changed")
	}

	seeded := base
	seeded.seedApplied = 9
	seeded.seedState = sha256.Sum256([]byte("seed-state"))
	seeded.seedMember = sha256.Sum256([]byte("seed-member"))
	seeded.applied = 11
	seeded.txnHighWater = 3
	seeded.setTestMaxSpan(2, 3, 11)
	if !validCheckpointGroupSeedCertificate(seeded) {
		t.Fatalf("reachable seeded batch rejected: %+v", seeded)
	}
	belowSeed := seeded
	belowSeed.maxSpanFirst = 1
	belowSeed.maxSpanLast = 2
	if validCheckpointGroupSeedCertificate(belowSeed) {
		t.Fatal("seeded certificate accepted a max-span witness below the imported cut")
	}
	baseBinding := seeded
	baseBinding.maxSpanTxn = 2
	if validCheckpointGroupSeedCertificate(baseBinding) {
		t.Fatal("seeded certificate treated the same-index base binding as a batch witness")
	}
	seeded.applied = 0
	seeded.txnHighWater = 0
	if validCheckpointGroupSeedCertificate(seeded) {
		t.Fatal("seed cut zero advertised a batched history")
	}
}

func TestCheckpointGroupCertificateMaxApplySpanTamperIsAuthenticatedCorruption(t *testing.T) {
	_, _, _, group := newCheckpointGroupTestStore(t, 8)
	certificate := group.certificateLocked()
	certificate.applied = 2
	certificate.txnHighWater = 1
	certificate.setTestMaxSpan(2, 1, 2)
	encoded, err := encodeCheckpointGroupCertificate(certificate)
	if err != nil {
		t.Fatal(err)
	}
	for _, span := range []uint8{0, 1, MaxCheckpointGroupUpdateEntries + 1} {
		tampered := bytes.Clone(encoded)
		tampered[checkpointGroupMaxApplySpanOffset] = span
		h := sha256.New()
		_, _ = h.Write(checkpointGroupDigestDomain)
		_, _ = h.Write(tampered[:checkpointGroupChecksumOffset])
		copy(tampered[checkpointGroupChecksumOffset:], h.Sum(nil))
		if _, err := decodeCheckpointGroupCertificate(tampered); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("checksum-valid malformed span %d = %v", span, err)
		}
	}
	for _, test := range []struct {
		name   string
		offset int
		value  uint64
	}{
		{name: "zero transaction", offset: checkpointGroupMaxSpanWitnessTxnOffset, value: 0},
		{name: "future transaction", offset: checkpointGroupMaxSpanWitnessTxnOffset, value: 2},
		{name: "zero first", offset: checkpointGroupMaxSpanWitnessFirstOffset, value: 0},
		{name: "short range", offset: checkpointGroupMaxSpanWitnessLastOffset, value: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			tampered := bytes.Clone(encoded)
			binary.LittleEndian.PutUint64(tampered[test.offset:test.offset+8], test.value)
			h := sha256.New()
			_, _ = h.Write(checkpointGroupDigestDomain)
			_, _ = h.Write(tampered[:checkpointGroupChecksumOffset])
			copy(tampered[checkpointGroupChecksumOffset:], h.Sum(nil))
			if _, err := decodeCheckpointGroupCertificate(tampered); !errors.Is(err, ErrCheckpointGroupCorrupt) {
				t.Fatalf("checksum-valid malformed witness = %v", err)
			}
		})
	}
}

func TestCheckpointGroupThreeMemberBarrierAndRecovery(t *testing.T) {
	names := []string{"system", "user", "aux"}
	dir, members, _, group := newCheckpointGroupTestStoreWithNames(
		t, 8, names...,
	)
	err := group.Update(
		1, members, defaultTxnLimits(), func(transaction *DatabaseBatch) error {
			for _, name := range names[:2] {
				write, err := transaction.Table(name)
				if err != nil {
					return err
				}
				if err := write.Put([]byte("one"), []byte(`{"n":1}`)); err != nil {
					return err
				}
			}
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	if stats := group.Stats(); stats.BarrierSyncs != 0 || stats.MarkerSyncs != 0 {
		t.Fatalf("per-index path synced: %+v", stats)
	}
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	stats := group.Stats()
	if stats.JournalSyncs != 3 || stats.CertificateSyncs != 1 ||
		stats.BarrierSyncs != 4 || stats.MarkerSyncs != 0 {
		t.Fatalf("three-member checkpoint stats = %+v", stats)
	}
	crashImage := copyCheckpointGroupDirectory(t, dir)
	collections, _, reopened := openCheckpointGroupTestCopyNames(
		t, crashImage, names...,
	)
	if reopened.AppliedIndex() != 1 || reopened.CheckpointAppliedIndex() != 1 {
		t.Fatalf("three-member recovered cut = %d/%d",
			reopened.AppliedIndex(), reopened.CheckpointAppliedIndex())
	}
	for i, collection := range collections {
		_, ok := collectionDoc(t, collection, "one")
		if want := i < 2; ok != want {
			t.Fatalf("member %q key presence = %v, want %v", names[i], ok, want)
		}
	}
}

func TestCheckpointGroupCertificateCanonicalSlots(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 8)
	checkpointGroupPut(t, group, 1, members, "one")
	if err := group.Checkpoint(); err != nil {
		t.Fatal(err)
	}
	if err := group.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, checkpointGroupFilename))
	if err != nil {
		t.Fatal(err)
	}
	type slotCertificate struct {
		slot        int
		certificate checkpointGroupCertificate
	}
	valid := make([]slotCertificate, 0, checkpointGroupSlots)
	for slot := 0; slot < checkpointGroupSlots; slot++ {
		start := slot * checkpointGroupSlotBytes
		certificate, decodeErr := decodeCheckpointGroupCertificate(
			raw[start : start+checkpointGroupSlotBytes],
		)
		if decodeErr == nil {
			valid = append(valid, slotCertificate{slot: slot, certificate: certificate})
		}
	}
	if len(valid) != 2 {
		t.Fatalf("valid certificate slots = %d, want 2", len(valid))
	}
	if valid[0].certificate.sequence > valid[1].certificate.sequence {
		valid[0], valid[1] = valid[1], valid[0]
	}
	older, newer := valid[0], valid[1]
	if older.certificate.sequence+1 != newer.certificate.sequence {
		t.Fatalf("test certificate history = %d, %d",
			older.certificate.sequence, newer.certificate.sequence)
	}

	resign := func(slot []byte) {
		h := sha256.New()
		_, _ = h.Write(checkpointGroupDigestDomain)
		_, _ = h.Write(slot[:checkpointGroupChecksumOffset])
		copy(slot[checkpointGroupChecksumOffset:], h.Sum(nil))
	}
	openRaw := func(t *testing.T, data []byte) (checkpointGroupCertificate, error) {
		t.Helper()
		openDir := t.TempDir()
		if err := os.WriteFile(
			filepath.Join(openDir, checkpointGroupFilename), data, 0o600,
		); err != nil {
			t.Fatal(err)
		}
		log, err := newTxnLogDirectory(openDir, TxnLogOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer log.Close()
		file, certificate, err := log.openCheckpointGroupCertificate(os.O_RDWR)
		if file != nil {
			_ = file.Close()
		}
		return certificate, err
	}
	newestBytes := func(data []byte) []byte {
		start := newer.slot * checkpointGroupSlotBytes
		return data[start : start+checkpointGroupSlotBytes]
	}
	pairImage := func(
		t *testing.T,
		previous, selected checkpointGroupCertificate,
	) []byte {
		t.Helper()
		image := make([]byte, checkpointGroupFileBytes)
		for _, item := range []struct {
			slot        int
			certificate checkpointGroupCertificate
		}{
			{slot: older.slot, certificate: previous},
			{slot: newer.slot, certificate: selected},
		} {
			encoded, err := encodeCheckpointGroupCertificate(item.certificate)
			if err != nil {
				t.Fatal(err)
			}
			copy(
				image[item.slot*checkpointGroupSlotBytes:(item.slot+1)*checkpointGroupSlotBytes],
				encoded,
			)
		}
		return image
	}

	t.Run("authenticated-reserved", func(t *testing.T) {
		image := bytes.Clone(raw)
		slot := newestBytes(image)
		slot[14] = 1
		resign(slot)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("reserved-byte certificate = %v", err)
		}
	})
	t.Run("authenticated-reserved-tail", func(t *testing.T) {
		image := bytes.Clone(raw)
		slot := newestBytes(image)
		slot[15] = 1
		resign(slot)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("reserved-tail certificate = %v", err)
		}
	})
	t.Run("authenticated-padding", func(t *testing.T) {
		image := bytes.Clone(raw)
		slot := newestBytes(image)
		padding := checkpointGroupHeaderBytes +
			len(newer.certificate.members)*checkpointGroupMemberBytes
		slot[padding] = 1
		resign(slot)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("padding-byte certificate = %v", err)
		}
	})
	t.Run("authenticated-witness-neighbor-padding", func(t *testing.T) {
		image := bytes.Clone(raw)
		slot := newestBytes(image)
		slot[checkpointGroupMaxSpanWitnessTxnOffset-1] = 1
		resign(slot)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("witness-neighbor padding certificate = %v", err)
		}
	})
	t.Run("authenticated-witness-with-legacy-span", func(t *testing.T) {
		image := bytes.Clone(raw)
		slot := newestBytes(image)
		binary.LittleEndian.PutUint64(
			slot[checkpointGroupMaxSpanWitnessTxnOffset:checkpointGroupMaxSpanWitnessFirstOffset],
			1,
		)
		resign(slot)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("legacy span with witness = %v", err)
		}
	})
	t.Run("checksum-boundary-is-not-padding", func(t *testing.T) {
		slot := bytes.Clone(newestBytes(raw))
		slot[checkpointGroupChecksumOffset] ^= 1
		if _, err := decodeCheckpointGroupCertificate(slot); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("checksum boundary tamper = %v", err)
		}
	})
	t.Run("slot-parity", func(t *testing.T) {
		image := make([]byte, checkpointGroupFileBytes)
		wrong := (newer.slot + 1) % checkpointGroupSlots
		copy(
			image[wrong*checkpointGroupSlotBytes:(wrong+1)*checkpointGroupSlotBytes],
			newestBytes(raw),
		)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("wrong-slot certificate = %v", err)
		}
	})
	t.Run("nonconsecutive-history", func(t *testing.T) {
		image := bytes.Clone(raw)
		gap := newer.certificate
		gap.sequence = older.certificate.sequence + 3
		encoded, err := encodeCheckpointGroupCertificate(gap)
		if err != nil {
			t.Fatal(err)
		}
		copy(newestBytes(image), encoded)
		if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("gapped certificate history = %v", err)
		}
	})
	for _, test := range []struct {
		name string
		span uint8
	}{
		{name: "two", span: 2},
		{name: "legacy-zero", span: 0},
	} {
		t.Run("max-apply-span-regression-"+test.name, func(t *testing.T) {
			image := make([]byte, checkpointGroupFileBytes)
			historical := older.certificate
			historical.applied = MaxCheckpointGroupUpdateEntries
			historical.txnHighWater = 1
			historical.txnBase = 0
			historical.setTestMaxSpan(MaxCheckpointGroupUpdateEntries, 1,
				MaxCheckpointGroupUpdateEntries,
			)
			encoded, err := encodeCheckpointGroupCertificate(historical)
			if err != nil {
				t.Fatal(err)
			}
			copy(
				image[older.slot*checkpointGroupSlotBytes:(older.slot+1)*checkpointGroupSlotBytes],
				encoded,
			)

			regressed := newer.certificate
			regressed.applied = MaxCheckpointGroupUpdateEntries
			regressed.txnHighWater = MaxCheckpointGroupUpdateEntries
			regressed.txnBase = 0
			regressed.setTestMaxSpan(test.span, MaxCheckpointGroupUpdateEntries,
				MaxCheckpointGroupUpdateEntries,
			)
			encoded, err = encodeCheckpointGroupCertificate(regressed)
			if err != nil {
				t.Fatal(err)
			}
			copy(
				image[newer.slot*checkpointGroupSlotBytes:(newer.slot+1)*checkpointGroupSlotBytes],
				encoded,
			)
			if _, err := openRaw(t, image); !errors.Is(err, ErrCheckpointGroupCorrupt) {
				t.Fatalf("regressed max apply span %d = %v", test.span, err)
			}
		})
	}
	t.Run("max-apply-span-first-widening-needs-new-range-witness", func(t *testing.T) {
		historical := older.certificate
		historical.applied = 100
		historical.txnHighWater = 100
		historical.txnBase = 0
		selected := newer.certificate
		selected.applied = MaxCheckpointGroupUpdateEntries
		selected.txnHighWater = 101
		selected.txnBase = 0
		selected.setTestMaxSpan(MaxCheckpointGroupUpdateEntries, 101,
			MaxCheckpointGroupUpdateEntries,
		)
		if _, err := openRaw(t, pairImage(t, historical, selected)); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("stale max-span witness = %v", err)
		}
	})
	t.Run("max-apply-span-exact-new-range-witness", func(t *testing.T) {
		historical := older.certificate
		historical.applied = 100
		historical.txnHighWater = 100
		historical.txnBase = 0
		selected := newer.certificate
		selected.applied = 100 + MaxCheckpointGroupUpdateEntries
		selected.txnHighWater = 101
		selected.txnBase = 0
		selected.setTestMaxSpan(MaxCheckpointGroupUpdateEntries, 101,
			selected.applied,
		)
		certificate, err := openRaw(t, pairImage(t, historical, selected))
		if err != nil || certificate.maxSpanFirst != 101 ||
			certificate.maxSpanLast != selected.applied {
			t.Fatalf("exact max-span witness = %+v, %v", certificate, err)
		}
	})
	t.Run("max-apply-span-witness-respects-transaction-partition", func(t *testing.T) {
		historical := older.certificate
		historical.applied = 100
		historical.txnHighWater = 100
		historical.txnBase = 0
		selected := newer.certificate
		selected.applied = 101 + MaxCheckpointGroupUpdateEntries
		selected.txnHighWater = 102
		selected.txnBase = 0
		selected.setTestMaxSpan(MaxCheckpointGroupUpdateEntries, 101,
			selected.applied,
		)
		if _, err := openRaw(t, pairImage(t, historical, selected)); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("chronologically false max-span witness = %v", err)
		}
	})
	t.Run("marker-rollover-cannot-combine-new-transaction", func(t *testing.T) {
		historical := older.certificate
		historical.applied = 10
		historical.txnHighWater = 10
		historical.txnBase = 0
		selected := newer.certificate
		selected.applied = 11
		selected.txnHighWater = 11
		selected.txnBase = 10
		selected.markerEpoch = historical.markerEpoch + 1
		if _, err := openRaw(t, pairImage(t, historical, selected)); !errors.Is(err, ErrCheckpointGroupCorrupt) {
			t.Fatalf("combined rollover transaction = %v", err)
		}
	})
	t.Run("exact-empty-marker-rollover", func(t *testing.T) {
		historical := older.certificate
		historical.applied = 10
		historical.txnHighWater = 10
		historical.txnBase = 0
		selected := newer.certificate
		selected.applied = historical.applied
		selected.txnHighWater = historical.txnHighWater
		selected.txnBase = historical.txnHighWater
		selected.markerEpoch = historical.markerEpoch + 1
		if _, err := openRaw(t, pairImage(t, historical, selected)); err != nil {
			t.Fatalf("exact rollover = %v", err)
		}
	})
	t.Run("torn-newest-falls-back", func(t *testing.T) {
		image := bytes.Clone(raw)
		slot := newestBytes(image)
		slot[checkpointGroupHeaderBytes] ^= 0xff
		certificate, err := openRaw(t, image)
		if err != nil {
			t.Fatal(err)
		}
		if certificate.sequence != older.certificate.sequence {
			t.Fatalf("fallback sequence = %d, want %d",
				certificate.sequence, older.certificate.sequence)
		}
	})
}
