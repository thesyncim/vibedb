package requestledger

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"testing"
)

func TestIssuerHighwaterCanonicalAntiResurrection(t *testing.T) {
	key1 := testKey(true)
	key1.IssuerSequence = 1
	key2 := key1
	key2.IssuerSequence = 2
	key2.Request[0]++

	ack1, sequence1 := gcCompleteAckForKey(t, key1)
	ack2, sequence2 := gcCompleteAckForKey(t, key2)
	highwater, err := NewIssuerHighwater(key1)
	if err != nil {
		t.Fatal(err)
	}
	highwater, err = AdmitIssuerSequence(highwater, key1, ack1.RequestDigest, highwater.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	gap := key2
	gap.IssuerSequence = 3
	if _, err = AdmitIssuerSequence(highwater, gap, ack2.RequestDigest, highwater.Revision+1); err == nil {
		t.Fatal("issuer admission accepted a sequence gap")
	}
	if _, err = AdmitIssuerSequence(highwater, key1, ack1.RequestDigest, highwater.Revision+1); err == nil {
		t.Fatal("issuer admission reused a sequence")
	}
	highwater, err = AdmitIssuerSequence(highwater, key2, ack2.RequestDigest, highwater.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	request1, err := NewIssuerAdvanceRequest(highwater, sequence1, ack1)
	if err != nil {
		t.Fatal(err)
	}
	request2, err := NewIssuerAdvanceRequest(highwater, sequence2, ack2)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = AdvanceIssuerHighwater(highwater, sequence2, ack2, request2, highwater.Revision+1); err == nil {
		t.Fatal("issuer highwater skipped an unretired sequence")
	}

	highwaterRaw, err := AppendIssuerHighwater(nil, highwater)
	if err != nil {
		t.Fatal(err)
	}
	sequenceRaw, err := AppendIssuerSequence(nil, sequence1)
	if err != nil {
		t.Fatal(err)
	}
	requestRaw, err := AppendIssuerAdvanceRequest(nil, request1)
	if err != nil {
		t.Fatal(err)
	}
	openedHighwater, err := OpenIssuerHighwater(highwaterRaw)
	if err != nil || openedHighwater != highwater {
		t.Fatalf("highwater roundtrip: %v", err)
	}
	openedSequence, err := OpenIssuerSequence(sequenceRaw)
	if err != nil || openedSequence != sequence1 {
		t.Fatalf("sequence roundtrip: %v", err)
	}
	openedRequest, err := OpenIssuerAdvanceRequest(requestRaw)
	if err != nil || openedRequest != request1 {
		t.Fatalf("advance request roundtrip: %v", err)
	}

	home, _ := Home(key1)
	issuer, _ := IssuerDigest(sequence1.Identity)
	highwaterKey := AppendIssuerHighwaterKey(nil, home, issuer)
	sequenceKey1 := AppendIssuerSequenceKey(nil, home, issuer, 1)
	sequenceKey2 := AppendIssuerSequenceKey(nil, home, issuer, 2)
	openedHome, openedIssuer, err := OpenIssuerHighwaterKey(highwaterKey)
	if err != nil || openedHome != home || openedIssuer != issuer {
		t.Fatalf("highwater key roundtrip: %v", err)
	}
	openedHome, openedIssuer, openedOrdinal, err := OpenIssuerSequenceKey(sequenceKey1)
	if err != nil || openedHome != home || openedIssuer != issuer || openedOrdinal != 1 {
		t.Fatalf("sequence key roundtrip: %v", err)
	}
	if bytes.Compare(sequenceKey1, sequenceKey2) >= 0 {
		t.Fatal("issuer sequence keys are not ordinal ordered")
	}

	command := Command{Operation: OperationAdvanceIssuerHighwater,
		ExpectedRevision: highwater.Revision, Revision: highwater.Revision + 1,
		KeyDigest: ack1.KeyDigest, RequestDigest: ack1.RequestDigest, PlanRoot: ack1.PlanRoot,
		SubjectDigest: request1.ExpectedHighwaterDigest, ExpectedRangeIdentity: testDigest("range"),
		Home: home, Payload: requestRaw}
	commandRaw, err := AppendCommand(nil, command)
	if err != nil {
		t.Fatal(err)
	}
	openedCommand, err := OpenCommandInto(commandRaw, nil)
	if err != nil {
		t.Fatal(err)
	}
	openedAdvance, ok := openedCommand.IssuerAdvance()
	if !ok || openedAdvance != request1 {
		t.Fatal("issuer advance command accessor")
	}
	if OperationAdvanceIssuerHighwater != 22 || OperationOpenIssuerLane != 23 ||
		OperationRetireExpiredPlanning != 26 || OperationStageSinglePayload != 27 ||
		OperationCreateAcquireExecutionPin != 29 || OperationPrepareReleaseComplete != 30 ||
		LastOperation != OperationPrepareReleaseComplete {
		t.Fatal("issuer highwater operation code changed")
	}
	// Retired operation codes stay unassigned and are refused.
	for _, retired := range []Operation{13, 14, 15, 16, 24, 25, 28} {
		reused := command
		reused.Operation = retired
		if retired.Valid() {
			t.Fatalf("retired operation %d is valid", retired)
		}
		if _, err = AppendCommand(nil, reused); err == nil {
			t.Fatalf("retired operation %d encoded", retired)
		}
	}
	wrongSubject := command
	wrongSubject.SubjectDigest[0] ^= 1
	wrongSubjectRaw, _ := AppendCommand(nil, wrongSubject)
	if _, err = OpenCommandInto(wrongSubjectRaw, nil); err == nil {
		t.Fatal("issuer advance accepted a mismatched highwater CAS digest")
	}
	for name, open := range map[string]func(){
		"highwater": func() { _, _ = OpenIssuerHighwater(highwaterRaw) },
		"sequence":  func() { _, _ = OpenIssuerSequence(sequenceRaw) },
		"request":   func() { _, _ = OpenIssuerAdvanceRequest(requestRaw) },
		"command":   func() { _, _ = OpenCommandInto(commandRaw, nil) },
	} {
		if allocations := testing.AllocsPerRun(1000, open); allocations != 0 {
			t.Fatalf("%s open allocs=%v", name, allocations)
		}
	}

	highwater, err = AdvanceIssuerHighwater(highwater, sequence1, ack1, request1, highwater.Revision+1)
	if err != nil || !SameIssuerAdvance(highwater, request1) {
		t.Fatalf("advance sequence 1: %v", err)
	}
	if !IssuerHighwaterCoversKey(highwater, key1) || !IssuerHighwaterCoversAck(highwater, ack1) {
		t.Fatal("retired sequence was not covered")
	}
	reused := key1
	reused.Request[0]++
	if !IssuerHighwaterCoversKey(highwater, reused) {
		t.Fatal("same issuer sequence with a different request ID resurrected")
	}
	if IssuerHighwaterCoversKey(highwater, key2) || IssuerHighwaterCoversKey(highwater, testKey(false)) {
		t.Fatal("highwater covered a future or arbitrary-ID request")
	}

	request2, err = NewIssuerAdvanceRequest(highwater, sequence2, ack2)
	if err != nil {
		t.Fatal(err)
	}
	highwater, err = AdvanceIssuerHighwater(highwater, sequence2, ack2, request2, highwater.Revision+1)
	if err != nil || highwater.HighwaterSequence != 2 {
		t.Fatalf("advance sequence 2: %v", err)
	}
	highwaterRaw, err = AppendIssuerHighwater(highwaterRaw[:0], highwater)
	if err != nil {
		t.Fatal(err)
	}
	highwater, err = OpenIssuerHighwater(highwaterRaw)
	if err != nil || !IssuerHighwaterCoversKey(highwater, reused) {
		t.Fatalf("anti-resurrection witness did not survive reopen: %v", err)
	}
	forged := append([]byte(nil), highwaterRaw...)
	forged[192] ^= 1
	binary.LittleEndian.PutUint32(forged[len(forged)-4:], crc32.Checksum(forged[:len(forged)-4], castagnoli))
	if _, err = OpenIssuerHighwater(forged); err == nil {
		t.Fatal("forged highwater accepted under recomputed checksum")
	}
	forged = append(forged[:0], highwaterRaw...)
	forged[320] ^= 1
	binary.LittleEndian.PutUint32(forged[len(forged)-4:], crc32.Checksum(forged[:len(forged)-4], castagnoli))
	if _, err = OpenIssuerHighwater(forged); err == nil {
		t.Fatal("forged admission frontier accepted under recomputed checksum")
	}
	if _, err = NewIssuerHighwater(testKey(false)); err == nil {
		t.Fatal("arbitrary-ID request installed an issuer highwater")
	}
}
