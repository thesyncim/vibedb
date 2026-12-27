package requestledger

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math"
	"testing"
)

func terminalFixture(t *testing.T, sequenced bool) (HeadRecord, PreparedTerminalRecord, SchemaPinReleaseRecord, TerminalRecord) {
	return terminalFixtureForKey(t, testKey(sequenced))
}

func terminalFixtureForKey(t *testing.T, key RequestKey) (HeadRecord, PreparedTerminalRecord, SchemaPinReleaseRecord, TerminalRecord) {
	t.Helper()
	head, plan, cursor := testHeadForKey(t, key)
	steps := []StepRef{{TargetSource: PayloadSourcePlan, CommandSource: PayloadSourcePlan, TargetOffset: 0, TargetLength: 8, CommandOffset: 8, CommandLength: 16, TargetDigest: testDigest("target"), CommandDigest: testDigest("command")}}
	if len(plan) < 24 {
		t.Fatal("bad plan")
	}
	pending, err := NewPendingWave(head, PayloadBuildRecord{}, 2, steps)
	if err != nil {
		t.Fatal(err)
	}
	head, err = InstallPendingWave(head, pending, PayloadBuildRecord{})
	if err != nil {
		t.Fatal(err)
	}
	continuation, err := NewContinuation(head, pending, 3, head.TerminalTransitionTag, cursor, []byte("committed-observation"))
	if err != nil {
		t.Fatal(err)
	}
	head, err = AdvancePending(head, pending, continuation)
	if err != nil {
		t.Fatal(err)
	}
	var token AckToken
	copy(token[:], []byte("random-capability-token-000000001"))
	prepared, err := NewPreparedTerminal(head, continuation, 4, OutcomeCommitted, 12, true,
		[]byte("result"), head.TerminalSummaryDigest, token)
	if err != nil {
		t.Fatal(err)
	}
	head, err = MarkTerminalPrepared(head, continuation, prepared)
	if err != nil {
		t.Fatal(err)
	}
	release, err := NewSchemaPinRelease(head, prepared, 5, []byte("exact-schema-release-command"))
	if err != nil {
		t.Fatal(err)
	}
	head, release, err = CompleteSchemaPinRelease(head, prepared, release, []byte("exact-schema-release-completion"))
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := NewTerminal(head, prepared, release, head.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	return head, prepared, release, terminal
}

func gcCompleteAckForKey(t *testing.T, key RequestKey) (AckRecord, IssuerSequenceRecord) {
	t.Helper()
	head, prepared, release, terminal := terminalFixtureForKey(t, key)
	head, err := MarkTerminal(head, prepared, release, terminal)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := NewAck(head, terminal, terminal.Revision+1, 10000)
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := NewIssuerSequence(key, head.RequestDigest)
	if err != nil {
		t.Fatal(err)
	}
	collect, err := NewCollectRequest(ack.AckDigest, 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	ack, err = AdvanceAckGC(ack, collect, ack.Revision+1, 1, ack.PriorEncodedBytes, true)
	if err != nil {
		t.Fatal(err)
	}
	sequence, err = MarkIssuerSequenceGCComplete(sequence, ack, sequence.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	return ack, sequence
}

func TestContinuationTerminalAckTokenAndGC(t *testing.T) {
	head, prepared, release, terminal := terminalFixture(t, true)
	raw, err := AppendTerminal(nil, terminal)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenTerminal(raw)
	if err != nil || opened.AckTokenDigest != terminal.AckTokenDigest {
		t.Fatal("terminal roundtrip")
	}
	forged := append([]byte(nil), raw...)
	forged[432] ^= 1
	binary.LittleEndian.PutUint32(forged[len(forged)-4:], crc32.Checksum(forged[:len(forged)-4], castagnoli))
	if _, err = OpenTerminal(forged); err == nil {
		t.Fatal("forged token accepted")
	}
	terminalHead, err := MarkTerminal(head, prepared, release, terminal)
	if err != nil {
		t.Fatal(err)
	}
	ack, err := NewAck(terminalHead, terminal, terminalHead.Revision+1, 10000)
	if err != nil {
		t.Fatal(err)
	}
	ackRaw, err := AppendAck(nil, ack)
	if err != nil {
		t.Fatal(err)
	}
	ack, err = OpenAck(ackRaw)
	if err != nil {
		t.Fatal(err)
	}
	request := AckRequest{TerminalRevision: terminal.Revision, ResultDigest: terminal.ResultDigest, AckToken: terminal.AckToken}
	encoded, _ := AppendAckRequest(nil, request)
	if _, err = OpenAckRequest(encoded); err != nil {
		t.Fatal(err)
	}
	request.AckToken[0] ^= 1
	if AckRequestDigest(request) == AckRequestDigest(AckRequest{TerminalRevision: terminal.Revision, ResultDigest: terminal.ResultDigest, AckToken: terminal.AckToken}) {
		t.Fatal("ack token not bound")
	}
	if ack.GCPhase != AckGCCollecting || ack.ReleaseCertificateDigest != terminal.SchemaPinReleaseCertificateDigest {
		t.Fatal("ACK retained a schema pin instead of its completed release witness")
	}
	collect, err := NewCollectRequest(ack.AckDigest, 1, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = AdvanceAckGC(ack, collect, ack.Revision+1, 1, math.MaxUint64-24, false); err == nil {
		t.Fatal("reclaimed byte overflow accepted")
	}
	ack, err = AdvanceAckGC(ack, collect, ack.Revision+1, 1, 10000, true)
	if err != nil || ack.GCPhase != AckGCComplete {
		t.Fatal("final GC")
	}
	if !SameAckGCTransition(ack, collect) {
		t.Fatal("ACK did not retain its exact GC retry witness")
	}
	changedBudget, _ := NewCollectRequest(collect.ExpectedAckDigest, 2, collect.MaxBytes)
	if SameAckGCTransition(ack, changedBudget) {
		t.Fatal("distinct GC budget matched the retained retry witness")
	}
	ackRaw, err = AppendAck(ackRaw[:0], ack)
	if err != nil {
		t.Fatal(err)
	}
	reopenedAck, err := OpenAck(ackRaw)
	if err != nil || !SameAckGCTransition(reopenedAck, collect) {
		t.Fatalf("GC retry witness did not survive reopen: %v", err)
	}
}

func TestPreparedTerminalSchemaReleaseAndCompleteCanonical(t *testing.T) {
	head, prepared, released, terminal := terminalFixture(t, false)
	preparedRaw, err := AppendPreparedTerminal(nil, prepared)
	if err != nil {
		t.Fatal(err)
	}
	openedPrepared, err := OpenPreparedTerminal(preparedRaw)
	if err != nil || openedPrepared.PreparedDigest != prepared.PreparedDigest ||
		openedPrepared.AckToken != prepared.AckToken || !bytes.Equal(openedPrepared.Result, prepared.Result) {
		t.Fatalf("prepared roundtrip: digest=%x err=%v", openedPrepared.PreparedDigest, err)
	}
	forgedPrepared := append([]byte(nil), preparedRaw...)
	forgedPrepared[preparedTerminalHeaderBytes] ^= 1
	binary.LittleEndian.PutUint32(forgedPrepared[len(forgedPrepared)-4:],
		crc32.Checksum(forgedPrepared[:len(forgedPrepared)-4], castagnoli))
	if _, err = OpenPreparedTerminal(forgedPrepared); err == nil {
		t.Fatal("prepared result changed under a recomputed checksum")
	}

	releasedRaw, err := AppendSchemaPinRelease(nil, released)
	if err != nil {
		t.Fatal(err)
	}
	openedRelease, err := OpenSchemaPinRelease(releasedRaw)
	if err != nil || openedRelease.CertificateDigest != released.CertificateDigest ||
		!bytes.Equal(openedRelease.Command, released.Command) ||
		!bytes.Equal(openedRelease.Completion, released.Completion) {
		t.Fatalf("schema release roundtrip: phase=%d err=%v", openedRelease.Phase, err)
	}
	forgedRelease := append([]byte(nil), releasedRaw...)
	forgedRelease[len(forgedRelease)-checksumBytes-1] ^= 1
	binary.LittleEndian.PutUint32(forgedRelease[len(forgedRelease)-4:],
		crc32.Checksum(forgedRelease[:len(forgedRelease)-4], castagnoli))
	if _, err = OpenSchemaPinRelease(forgedRelease); err == nil {
		t.Fatal("schema release evidence changed under a recomputed checksum")
	}

	preparedHead := head
	preparedHead.Revision = prepared.Revision
	preparedHead.SchemaPinReleaseCertificateDigest = Digest{}
	if err = validateHead(preparedHead); err != nil {
		t.Fatal(err)
	}
	preparedHeadRaw, err := AppendHead(nil, preparedHead)
	if err != nil {
		t.Fatal(err)
	}
	openedPreparedHead, err := OpenHead(preparedHeadRaw)
	if err != nil || openedPreparedHead.Phase != PhasePrepared ||
		openedPreparedHead.PreparedTerminalDigest != prepared.PreparedDigest {
		t.Fatalf("prepared head roundtrip: phase=%d err=%v", openedPreparedHead.Phase, err)
	}
	intent, err := NewSchemaPinRelease(preparedHead, prepared, 5, []byte("exact-schema-release-command"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err = NewTerminal(preparedHead, prepared, intent, 6); err == nil {
		t.Fatal("terminal published before authenticated schema release completion")
	}

	home, _ := Home(preparedHead.Key)
	rangeIdentity := testDigest("range")
	intentRaw, _ := AppendSchemaPinRelease(nil, intent)
	terminalRaw, _ := AppendTerminal(nil, terminal)
	tests := []struct {
		op       Operation
		expected uint64
		revision uint64
		subject  Digest
		payload  []byte
	}{
		{OperationPrepareTerminal, 3, 4, prepared.PreparedDigest, preparedRaw},
		{OperationReleaseSchemaPin, 4, 5, intent.RecordDigest, intentRaw},
		{OperationComplete, 5, 6, terminal.ResultDigest, terminalRaw},
	}
	for _, test := range tests {
		command := Command{Operation: test.op, ExpectedRevision: test.expected, Revision: test.revision,
			KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
			SubjectDigest: test.subject, ExpectedRangeIdentity: rangeIdentity, Home: home, Payload: test.payload}
		raw, appendErr := AppendCommand(nil, command)
		if appendErr != nil {
			t.Fatalf("op %d append: %v", test.op, appendErr)
		}
		opened, openErr := OpenCommandInto(raw, nil)
		if openErr != nil || !bytes.Equal(opened.Bytes(), raw) {
			t.Fatalf("op %d open: %v", test.op, openErr)
		}
		reencoded, reencodeErr := AppendCommand(nil, opened.Command)
		if reencodeErr != nil || !bytes.Equal(reencoded, raw) {
			t.Fatalf("op %d is not byte-canonical: %v", test.op, reencodeErr)
		}
		if allocations := testing.AllocsPerRun(100, func() {
			if _, openErr = OpenCommandInto(raw, nil); openErr != nil {
				panic(openErr)
			}
		}); allocations != 0 {
			t.Fatalf("op %d OpenCommandInto allocs=%v", test.op, allocations)
		}
		switch test.op {
		case OperationPrepareTerminal:
			value, ok := opened.PreparedTerminal()
			if !ok || value.PreparedDigest != prepared.PreparedDigest {
				t.Fatal("prepared accessor")
			}
		case OperationReleaseSchemaPin:
			value, ok := opened.SchemaPinRelease()
			if !ok || value.RecordDigest != test.subject {
				t.Fatal("schema release accessor")
			}
		}
	}

	wrongPhase, _ := AppendCommand(nil, Command{
		Operation: OperationReleaseSchemaPin, ExpectedRevision: 5, Revision: 6,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: released.RecordDigest, ExpectedRangeIdentity: rangeIdentity, Home: home,
		Payload: releasedRaw,
	})
	if _, err = OpenCommandInto(wrongPhase, nil); err == nil {
		t.Fatal("schema release operation accepted the wrong phase")
	}
	wrongIntent := intent
	wrongIntent.PreparedTerminalDigest[0] ^= 1
	if _, _, err = CompleteSchemaPinRelease(preparedHead, prepared, wrongIntent, []byte("proof")); err == nil {
		t.Fatal("release accepted a different prepared result")
	}
	forgedTerminal := terminal
	forgedTerminal.Result = []byte("different-result")
	forgedTerminal.ResultDigest = ResultDigest(forgedTerminal.Result)
	forgedTerminal.TerminalSummaryDigest = terminalSummaryDigest(forgedTerminal)
	if err = validateTerminal(forgedTerminal); err != nil {
		t.Fatal(err)
	}
	if _, err = MarkTerminal(head, prepared, released, forgedTerminal); err == nil {
		t.Fatal("Complete accepted a result different from the prepared candidate")
	}

	tooLarge := prepared
	tooLarge.Result = make([]byte, MaxPreparedTerminalResultBytes+1)
	tooLarge.ResultDigest = ResultDigest(tooLarge.Result)
	tooLarge.PreparedDigest = preparedTerminalDigest(tooLarge)
	if _, err = AppendPreparedTerminal(nil, tooLarge); err == nil {
		t.Fatal("prepared result larger than publishable terminal accepted")
	}
}
