package durable

import (
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestCheckpointMembershipCertificateCanonicalRoundTrip(t *testing.T) {
	_, members, _, group := newCheckpointGroupTestStore(t, 1)
	authorization := sha256.Sum256([]byte("schema-rollout-authority"))
	witness, err := group.PrepareMembershipTransition(members, authorization)
	if err != nil {
		t.Fatal(err)
	}
	if witness.Sequence == 0 || witness.Source == ([sha256.Size]byte{}) ||
		witness.Target == ([sha256.Size]byte{}) {
		t.Fatalf("invalid witness: %+v", witness)
	}
	record, err := group.log.openCheckpointMembershipCertificate()
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := encodeCheckpointMembershipCertificate(record)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeCheckpointMembershipCertificate(encoded)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := encodeCheckpointMembershipCertificate(decoded)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(encoded, reencoded) {
		t.Fatal("decode/re-encode changed canonical bytes")
	}
}

func TestCheckpointMembershipPrepareIsDeviceSilentOnExactRetry(t *testing.T) {
	_, members, _, group := newCheckpointGroupTestStore(t, 128)
	checkpointGroupPut(t, group, 1, members, "one")
	authorization := sha256.Sum256([]byte("catalog-generation-7"))
	first, err := group.PrepareMembershipTransition(members, authorization)
	if err != nil {
		t.Fatal(err)
	}
	markerEpoch := group.markerEpoch
	sequence := group.sequence
	stats := group.Stats()
	second, err := group.PrepareMembershipTransition(members, authorization)
	if err != nil {
		t.Fatal(err)
	}
	if second != first {
		t.Fatalf("retry witness changed: %+v != %+v", second, first)
	}
	if group.markerEpoch != markerEpoch || group.sequence != sequence || group.Stats() != stats {
		t.Fatal("exact retry performed durability work")
	}
	if group.log.marker != nil && group.log.marker.Cursor() != 0 {
		t.Fatalf("prepared marker cursor = %d", group.log.marker.Cursor())
	}
	if err := group.ObserveMembershipTransition(first, authorization); err != nil {
		t.Fatalf("observe exact prepare: %v", err)
	}
	wrong := authorization
	wrong[0] ^= 0xff
	if err := group.ObserveMembershipTransition(first, wrong); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("observe wrong authorization = %v", err)
	}
}

func TestCheckpointMembershipReopenFallsBackFromTornNewestSlot(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 1)
	firstAuth := sha256.Sum256([]byte("first"))
	first, err := group.PrepareMembershipTransition(members, firstAuth)
	if err != nil {
		t.Fatal(err)
	}
	base, err := group.log.openCheckpointMembershipCertificate()
	if err != nil {
		t.Fatal(err)
	}
	base.authorization = sha256.Sum256([]byte("second"))
	second, err := group.log.writeCheckpointMembershipCertificate(base)
	if err != nil {
		t.Fatal(err)
	}
	if second.Sequence != first.Sequence+1 {
		t.Fatalf("second sequence = %d, want %d", second.Sequence, first.Sequence+1)
	}
	file, err := os.OpenFile(filepath.Join(dir, checkpointMembershipFilename), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{0xff}, int64(second.Sequence%2)*checkpointMembershipTestSlotBytes(t, file)); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	recovered, err := group.log.openCheckpointMembershipCertificate()
	if err != nil {
		t.Fatal(err)
	}
	if got := checkpointMembershipWitness(recovered); got != first {
		t.Fatalf("recovered witness = %+v, want %+v", got, first)
	}
}

func TestCheckpointMembershipPreparedSourceReopensServingOldMembership(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 1)
	checkpointGroupPut(t, group, 1, members, "one")
	authorization := sha256.Sum256([]byte("catalog-not-published"))
	witness, err := group.PrepareMembershipTransition(members, authorization)
	if err != nil {
		t.Fatal(err)
	}
	crashImage := copyCheckpointGroupDirectory(t, dir)
	requests, files := checkpointGroupTestOpenRequests(t, crashImage)
	collections, log, reopened, err := OpenTablesWithCheckpointGroup(
		crashImage, TxnLogOptions{}, requests, []string{"system", "user"},
		CheckpointGroupOptions{},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = reopened.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
	}()
	if err := reopened.ObserveMembershipTransition(witness, authorization); err != nil {
		t.Fatalf("observe after crash reopen: %v", err)
	}
}

func TestCheckpointMembershipCatalogAuthorizedTargetRecovery(t *testing.T) {
	dir, source, _, group := newCheckpointGroupTestStore(t, 1)
	checkpointGroupPut(t, group, 1, source, "one")
	staging := t.TempDir()
	target := []NamedTable{
		openTxnNamedTable(t, staging, "system", txnTestOptions()),
		openTxnNamedTable(t, staging, "user", txnTestOptions()),
	}
	authorization := sha256.Sum256([]byte("catalog-generation-2"))
	witness, err := group.PrepareMembershipTransition(target, authorization)
	if err != nil {
		t.Fatal(err)
	}

	// Model the namespace transaction's target-selected crash image: catalog
	// authority names the target and the canonical member paths hold its exact
	// prepared primary/journal images.
	image := copyCheckpointGroupDirectory(t, dir)
	for _, member := range target {
		for _, sourcePath := range []string{
			member.Table.file.Name(),
			RecoveryJournalPath(member.Table.file.Name()),
		} {
			data, err := os.ReadFile(sourcePath)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(image, filepath.Base(sourcePath)), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	wrong := authorization
	wrong[0] ^= 0xff
	requests, files := checkpointGroupTestOpenRequests(t, image)
	collections, log, activated, err := OpenTablesWithCheckpointMembershipTransition(
		image, TxnLogOptions{}, requests, []string{"system", "user"},
		witness, wrong, CheckpointGroupOptions{},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if collections != nil || log != nil || activated != nil ||
		!errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("wrong authority selected target: collections=%v log=%v group=%v err=%v",
			collections, log, activated, err)
	}
	requests, files = checkpointGroupTestOpenRequests(t, image)
	collections, log, activated, err = OpenTablesWithCheckpointMembershipTransition(
		image, TxnLogOptions{}, requests, []string{"system", "user"},
		witness, authorization, CheckpointGroupOptions{},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	if !activated.Owns([]NamedTable{
		{Name: "system", Table: collections[0]},
		{Name: "user", Table: collections[1]},
	}) {
		t.Fatal("recovered group does not own selected target")
	}
	if err := activated.Close(); err != nil {
		t.Fatal(err)
	}
	for _, collection := range collections {
		if err := collection.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}

	// Once the target checkpoint certificate is synced, the ordinary opener is
	// sufficient; transition authority is needed only to cross the catalog seam.
	requests, files = checkpointGroupTestOpenRequests(t, image)
	collections, log, activated, err = OpenTablesWithCheckpointGroup(
		image, TxnLogOptions{}, requests, []string{"system", "user"},
		CheckpointGroupOptions{},
	)
	for _, file := range files {
		_ = file.Close()
	}
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = activated.Close()
		for _, collection := range collections {
			_ = collection.Close()
		}
		_ = log.Close()
	}()
}

func TestCheckpointMembershipPrepareSettlesEveryPublicationBoundary(t *testing.T) {
	points := []checkpointGroupFaultPoint{
		checkpointGroupAfterMembershipWrite,
		checkpointGroupAfterMembershipSync,
		checkpointGroupAfterMembershipDirectorySync,
	}
	for _, point := range points {
		t.Run(string(rune('0'+point)), func(t *testing.T) {
			dir, members, _, group := newCheckpointGroupTestStore(t, 1)
			authorization := sha256.Sum256([]byte("boundary"))
			injected := errors.New("injected membership publication stop")
			checkpointGroupFaultHook = func(got checkpointGroupFaultPoint) error {
				if got == point {
					return injected
				}
				return nil
			}
			_, err := group.PrepareMembershipTransition(members, authorization)
			checkpointGroupFaultHook = nil
			if !errors.Is(err, injected) {
				t.Fatalf("prepare boundary error = %v", err)
			}
			if _, err := group.PrepareMembershipTransition(members, authorization); !errors.Is(err, ErrTxnLogPoisoned) {
				t.Fatalf("uncertain publication remained retryable: %v", err)
			}
			image := copyCheckpointGroupDirectory(t, dir)
			collections, _, recovered := openCheckpointGroupTestCopy(t, image)
			target := []NamedTable{{Name: "system", Table: collections[0]}, {Name: "user", Table: collections[1]}}
			fences := 0
			checkpointGroupFaultHook = func(got checkpointGroupFaultPoint) error {
				if got == checkpointGroupAfterMembershipSync {
					fences++
				}
				return nil
			}
			witness, err := recovered.PrepareMembershipTransition(target, authorization)
			checkpointGroupFaultHook = nil
			if err != nil || fences != 1 {
				t.Fatalf("recovery did not fence readable record exactly once: fences=%d err=%v", fences, err)
			}
			if err := recovered.ObserveMembershipTransition(witness, authorization); err != nil {
				t.Fatalf("observe settled prepare: %v", err)
			}
		})
	}
}

func TestCheckpointMembershipRejectsAuthenticatedNoncanonicalNewest(t *testing.T) {
	dir, members, _, group := newCheckpointGroupTestStore(t, 1)
	authorization := sha256.Sum256([]byte("first"))
	first, err := group.PrepareMembershipTransition(members, authorization)
	if err != nil {
		t.Fatal(err)
	}
	base, err := group.log.openCheckpointMembershipCertificate()
	if err != nil {
		t.Fatal(err)
	}
	base.authorization = sha256.Sum256([]byte("second"))
	second, err := group.log.writeCheckpointMembershipCertificate(base)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, checkpointMembershipFilename)
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	slotBytes := checkpointMembershipTestSlotBytes(t, file)
	buf := make([]byte, slotBytes)
	offset := int64(second.Sequence%2) * slotBytes
	if _, err := file.ReadAt(buf, offset); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	size, ok := checkpointMembershipChecksummed(buf)
	if !ok {
		t.Fatal("newest slot does not verify")
	}
	buf[checkpointMembershipHeaderBytes-1] = 1 // authenticated reserved byte
	h := sha256.New()
	_, _ = h.Write(checkpointMembershipDigestDomain)
	_, _ = h.Write(buf[:size-sha256.Size])
	copy(buf[size-sha256.Size:size], h.Sum(nil))
	if _, err := file.WriteAt(buf, offset); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := group.log.openCheckpointMembershipCertificate(); !errors.Is(err, ErrCheckpointMembershipTransition) {
		t.Fatalf("authenticated noncanonical newest = %v", err)
	}
	_ = first
}

func checkpointMembershipTestSlotBytes(t *testing.T, file *os.File) int64 {
	t.Helper()
	info, err := file.Stat()
	if err != nil {
		t.Fatal(err)
	}
	slotBytes, err := checkpointMembershipFileSlotBytes(info.Size())
	if err != nil {
		t.Fatal(err)
	}
	return int64(slotBytes)
}

// A certificate larger than the file's slots replaces the file with larger
// ones carrying the newest prior certificate, so the target membership is
// bounded only by the root vector. Smaller certificates then reuse the larger
// slots in place.
func TestCheckpointMembershipCertificateGrowsPastOneSlot(t *testing.T) {
	dir := t.TempDir()
	log, err := NewTxnLog(dir, TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	certificate := func(count int, authorization string) checkpointMembershipCertificate {
		c := checkpointMembershipCertificate{
			sequence: 1, sourceSequence: 3, applied: 7, txnHighWater: 7, markerEpoch: 1,
			markerID:      [16]byte{1},
			source:        sha256.Sum256([]byte("source")),
			authorization: sha256.Sum256([]byte(authorization)),
			members:       make([]checkpointMembershipMember, count),
		}
		for i := range c.members {
			name := []byte{byte(i >> 8), byte(i)}
			c.members[i] = checkpointMembershipMember{
				nameDigest: sha256.Sum256(name), pathDigest: sha256.Sum256(append(name, 'p')),
				storeID: [16]byte{byte(i >> 8), byte(i), 1}, journalID: [16]byte{byte(i >> 8), byte(i), 2},
				generation: uint64(i + 1),
			}
		}
		c.target = checkpointMembershipTargetDigest(c.members)
		return c
	}
	path := filepath.Join(dir, checkpointMembershipFilename)
	fileSize := func() int64 {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		return info.Size()
	}
	write := func(c checkpointMembershipCertificate) CheckpointMembershipWitness {
		witness, err := log.writeCheckpointMembershipCertificate(c)
		if err != nil {
			t.Fatal(err)
		}
		got, err := log.openCheckpointMembershipCertificate()
		if err != nil || got.sequence != witness.Sequence || got.target != c.target || len(got.members) != len(c.members) {
			t.Fatalf("read back %d members at %d: %v", len(got.members), got.sequence, err)
		}
		return witness
	}

	write(certificate(2, "small"))
	small := fileSize()
	if small != 2*checkpointMembershipSlotAlign {
		t.Fatalf("two-member file is %d bytes", small)
	}
	const large = 300
	if checkpointMembershipCertificateBytes(large) <= 8192 {
		t.Fatal("test membership fits the former fixed slot")
	}
	grown := write(certificate(large, "large"))
	if grown.Sequence != 2 || fileSize() != 2*int64(checkpointMembershipSlotBytes(checkpointMembershipCertificateBytes(large))) {
		t.Fatalf("grown sequence %d, file %d bytes", grown.Sequence, fileSize())
	}
	if _, err := os.Stat(filepath.Join(dir, checkpointMembershipTempFilename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("replacement left its temporary file: %v", err)
	}
	// Both slots verify: the prior certificate moved into the larger file.
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	half := len(raw) / 2
	for slot := range 2 {
		if _, err := decodeCheckpointMembershipCertificate(raw[slot*half : (slot+1)*half]); err != nil {
			t.Fatalf("slot %d after growth: %v", slot, err)
		}
	}
	before := fileSize()
	if third := write(certificate(2, "small again")); third.Sequence != 3 || fileSize() != before {
		t.Fatalf("smaller certificate sequence %d resized the file to %d bytes", third.Sequence, fileSize())
	}
}
