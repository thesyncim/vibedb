package requestledger

import (
	"bytes"
	"crypto/sha256"
	"math"
	"testing"
)

func testDigest(label string) Digest { return Digest(sha256.Sum256([]byte(label))) }

func testKey(sequenced bool) RequestKey {
	key := RequestKey{Scope: ScopeAuthenticated, TenantDigest: testDigest("tenant")}
	copy(key.Principal[:], []byte("principal-000001"))
	copy(key.Request[:], []byte("request-00000001"))
	if sequenced {
		key.IssuerEpoch, key.IssuerSequence = 9, 42
		copy(key.IssuerLane[:], []byte("lane0001"))
	}
	return key
}

func testPlan(t testing.TB, recipeBytes int) []byte {
	t.Helper()
	recipe := bytes.Repeat([]byte{0x5a}, recipeBytes)
	plan, err := AppendPlan(make([]byte, 0, len(recipe)+64), recipe)
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

func testHead(t testing.TB, sequenced bool) (HeadRecord, []byte, []byte) {
	return testHeadForKey(t, testKey(sequenced))
}

func testHeadForKey(t testing.TB, key RequestKey) (HeadRecord, []byte, []byte) {
	t.Helper()
	plan := testPlan(t, 256)
	cursor := []byte("terminal-cursor")
	contract := ExecutionContract{
		CatalogGeneration: 7, PinID: PinID{1}, PinDigest: testDigest("pin"),
		RouteSchemaCertificateDigest: testDigest("route-cert"),
		MaxPendingWaveBytes:          MaxPendingWaveRecordBytes,
		MaxContinuationBytes:         MaxContinuationRecordBytes,
		MaxTerminalBytes:             MaxLifecyclePayloadBytes,
		TerminalTransitionTag:        9, FinalWaveCount: 1,
		TerminalStateDigest:        NextStateDigest(9, cursor),
		TerminalSummaryDigest:      testDigest("retirement"),
		AbortTerminalTransitionTag: 10, AbortFinalWaveCount: 1,
		AbortTerminalStateDigest: NextStateDigest(10, cursor),
		MaxActivePayloadBytes:    2 * MaxPlanPageBytes,
		MaxActivePayloadChunks:   2,
		PlanBuildID:              testDigest("plan-build"), PlanBuildGeneration: 1,
		PlanningLeaseSpan:       MaxPlanningLeaseSpan,
		PlanningLeaseGeneration: 1,
	}
	head, err := NewHeadWithExecutionContract(key, testDigest("request-body"),
		testDigest("terminal-contract"), contract, plan)
	if err != nil {
		t.Fatal(err)
	}
	return head, plan, cursor
}

func TestSequencedKeyHomeAndStorageKeys(t *testing.T) {
	first := testKey(true)
	second := first
	second.IssuerSequence++
	second.Request[0]++
	fd, _ := KeyDigest(first)
	sd, _ := KeyDigest(second)
	if fd == sd {
		t.Fatal("full keys collided")
	}
	fh, _ := Home(first)
	sh, _ := Home(second)
	if fh != sh {
		t.Fatal("one issuer lane scattered")
	}
	second.IssuerLane[0]++
	different, _ := Home(second)
	if different == fh {
		t.Fatal("different issuer lanes collided")
	}

	keys := [][]byte{
		AppendHeadKey(nil, fh, fd), AppendPlanPageKey(nil, fh, fd, 8),
		AppendPendingKey(nil, fh, fd), AppendContinuationKey(nil, fh, fd),
		AppendTerminalKey(nil, fh, fd), AppendAckKey(nil, fh, fd),
		AppendPayloadBuildKey(nil, fh, fd), AppendPayloadChunkKey(nil, fh, fd, testDigest("build"), 3),
		AppendPreparedTerminalKey(nil, fh, fd), AppendSchemaPinReleaseKey(nil, fh, fd),
	}
	for _, raw := range keys {
		view, err := OpenStorageKey(raw)
		if err != nil || view.Home != fh || view.Key != fd {
			t.Fatalf("storage key: %+v %v", view, err)
		}
		if raw[0] != StoragePrefix || !bytes.Equal(raw[1:33], fh[:]) || !bytes.Equal(raw[33:65], fd[:]) {
			t.Fatal("storage order is not prefix/home/key")
		}
	}
}

func TestHeadCommandCanonicalRoundTripZeroAlloc(t *testing.T) {
	head, _, _ := testHead(t, true)
	payload, err := AppendHead(make([]byte, 0, 2048), head)
	if err != nil {
		t.Fatal(err)
	}
	home, _ := Home(head.Key)
	command := Command{Operation: OperationCreate, Revision: 1, KeyDigest: head.KeyDigest,
		RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot, SubjectDigest: head.TerminalContractDigest,
		ExpectedRangeIdentity: testDigest("range"), Home: home, Payload: payload}
	raw, err := AppendCommand(make([]byte, 0, len(payload)+512), command)
	if err != nil {
		t.Fatal(err)
	}
	view, err := OpenCommandInto(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	reencoded, err := AppendCommand(make([]byte, 0, len(raw)), view.Command)
	if err != nil || !bytes.Equal(raw, reencoded) {
		t.Fatal("command is not byte-canonical")
	}
	if allocations := testing.AllocsPerRun(1000, func() {
		if _, openErr := OpenCommandInto(raw, nil); openErr != nil {
			panic(openErr)
		}
	}); allocations != 0 {
		t.Fatalf("valid OpenCommandInto allocs=%v", allocations)
	}
}

func TestPagedBatchAtomicSealAndRootMismatch(t *testing.T) {
	plan := testPlan(t, MaxPlanPageBytes+12345)
	key := testKey(false)
	kd, _ := KeyDigest(key)
	root, _ := PlanRoot(kd, plan)
	base, _, cursor := testHead(t, false)
	contract := ExecutionContract{CatalogGeneration: base.CatalogGeneration, PinID: base.PinID, PinDigest: base.PinDigest,
		RouteSchemaCertificateDigest: base.RouteSchemaCertificateDigest, MaxPendingWaveBytes: base.MaxPendingWaveBytes,
		MaxContinuationBytes: base.MaxContinuationBytes, MaxTerminalBytes: base.MaxTerminalBytes,
		TerminalTransitionTag: base.TerminalTransitionTag, FinalWaveCount: 1,
		TerminalStateDigest: NextStateDigest(base.TerminalTransitionTag, cursor), TerminalSummaryDigest: base.TerminalSummaryDigest}
	contract.AbortTerminalTransitionTag = base.AbortTerminalTransitionTag
	contract.AbortFinalWaveCount = base.AbortFinalWaveCount
	contract.AbortTerminalStateDigest = base.AbortTerminalStateDigest
	contract.PlanBuildID = testDigest("paged-plan-build")
	contract.PlanBuildGeneration = 1
	contract.PlanningLeaseSpan = MaxPlanningLeaseSpan
	contract.PlanningLeaseGeneration = 1
	head, err := NewPagedHeadWithExecutionContract(key, testDigest("request-body"), testDigest("terminal-contract"), uint64(len(plan)), root, contract)
	if err != nil {
		t.Fatal(err)
	}
	pages := make([]PlanPageRecord, 0, head.PlanPageCount)
	var previous Digest
	for ordinal, offset := uint64(0), 0; offset < len(plan); ordinal++ {
		end := min(offset+MaxPlanPageBytes, len(plan))
		page, e := NewPlanPageData(head, ordinal, previous, plan[offset:end])
		if e != nil {
			t.Fatal(e)
		}
		pages = append(pages, page)
		previous = page.Chain
		offset = end
	}
	batchRaw, err := AppendPlanPageBatch(nil, pages)
	if err != nil {
		t.Fatal(err)
	}
	batch, err := OpenPlanPageBatch(batchRaw)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := AdvanceHeadPageBatch(head, batch, 2, true)
	if err != nil {
		t.Fatal(err)
	}
	if sealed.Phase != PhaseSealed || sealed.Revision != 2 || sealed.PageChain != root {
		t.Fatal("final batch not atomically sealed")
	}
	head.PlanRoot[0] ^= 1
	if _, err = AdvanceHeadPageBatch(head, batch, 2, true); err == nil {
		t.Fatal("mismatched expected root sealed")
	}
}

func TestPlanningExpiryCleanupRestartFencesOldBuild(t *testing.T) {
	plan := testPlan(t, 2*MaxPlanPageBytes+123)
	key := testKey(false)
	keyDigest, _ := KeyDigest(key)
	root, _ := PlanRoot(keyDigest, plan)
	base, _, cursor := testHead(t, false)
	contract := ExecutionContract{
		CatalogGeneration: base.CatalogGeneration, PinID: base.PinID, PinDigest: base.PinDigest,
		RouteSchemaCertificateDigest: base.RouteSchemaCertificateDigest,
		MaxPendingWaveBytes:          base.MaxPendingWaveBytes, MaxContinuationBytes: base.MaxContinuationBytes,
		MaxTerminalBytes: base.MaxTerminalBytes, PlanBuildID: testDigest("expiring-build"),
		PlanBuildGeneration: 1, PlanningLeaseSpan: 100, PlanningLeaseGeneration: 1,
		TerminalTransitionTag: base.TerminalTransitionTag, FinalWaveCount: 1,
		TerminalStateDigest:        NextStateDigest(base.TerminalTransitionTag, cursor),
		TerminalSummaryDigest:      base.TerminalSummaryDigest,
		AbortTerminalTransitionTag: base.AbortTerminalTransitionTag,
		AbortFinalWaveCount:        1, AbortTerminalStateDigest: base.AbortTerminalStateDigest,
	}
	head, err := NewPagedHeadWithExecutionContract(key, testDigest("request-body"),
		testDigest("terminal-contract"), uint64(len(plan)), root, contract)
	if err != nil {
		t.Fatal(err)
	}
	head, err = MaterializeCreate(head, 1)
	if err != nil {
		t.Fatal(err)
	}
	pages := make([]PlanPageRecord, 0, 2)
	var previous Digest
	for ordinal := uint64(0); ordinal < 2; ordinal++ {
		offset := ordinal * MaxPlanPageBytes
		page, pageErr := NewPlanPageData(head, ordinal, previous,
			plan[offset:offset+MaxPlanPageBytes])
		if pageErr != nil {
			t.Fatal(pageErr)
		}
		pages = append(pages, page)
		previous = page.Chain
	}
	batchRaw, _ := AppendPlanPageBatch(nil, pages)
	batch, _ := OpenPlanPageBatch(batchRaw)
	head, err = AdvanceHeadPageBatch(head, batch, 2, false)
	if err != nil {
		t.Fatal(err)
	}
	indexRecord, err := NewPlanningExpiryIndexRecord(head)
	if err != nil {
		t.Fatal(err)
	}
	indexRaw, _ := AppendPlanningExpiryIndex(nil, indexRecord)
	openedIndex, err := OpenPlanningExpiryIndex(indexRaw)
	if err != nil || openedIndex != indexRecord {
		t.Fatalf("expiry index roundtrip: %+v %v", openedIndex, err)
	}
	home, _ := Home(key)
	firstIndexKey := AppendPlanningExpiryKey(nil, 101, home, head.KeyDigest)
	secondIndexKey := AppendPlanningExpiryKey(nil, 102, home, head.KeyDigest)
	if bytes.Compare(firstIndexKey, secondIndexKey) >= 0 {
		t.Fatal("expiry index keys are not applied-index ordered")
	}
	openedApplied, openedHome, openedKey, openKeyErr := OpenPlanningExpiryKey(firstIndexKey)
	if openKeyErr != nil || openedApplied != 101 || openedHome != home || openedKey != head.KeyDigest {
		t.Fatalf("expiry key roundtrip: %d %x %x %v", openedApplied, openedHome, openedKey, openKeyErr)
	}
	if _, err = NewPlanningExpiryRequest(head, 100); err == nil {
		t.Fatal("planning expired before its applied-index lease")
	}
	expiry, err := NewPlanningExpiryRequest(head, 101)
	if err != nil {
		t.Fatal(err)
	}
	expiryRaw, _ := AppendPlanningExpiryRequest(nil, expiry)
	if opened, openErr := OpenPlanningExpiryRequest(expiryRaw); openErr != nil || opened != expiry {
		t.Fatalf("expiry request roundtrip: %+v %v", opened, openErr)
	}
	expired, err := MarkPlanningExpired(head, expiry, 3)
	if err != nil || expired.Phase != PhaseExpired || expired.PlanBuildGeneration != 1 {
		t.Fatalf("expire: phase=%d generation=%d err=%v", expired.Phase, expired.PlanBuildGeneration, err)
	}
	if _, err = NewPlanPageData(expired, 2, previous, plan[2*MaxPlanPageBytes:]); err == nil {
		t.Fatal("expired build accepted a new page")
	}
	cleanupRequest, err := NewPlanningCleanupRequest(expired, MaxAckGCDeleteRows, math.MaxUint32)
	if err != nil {
		t.Fatal(err)
	}
	cleanupRaw, _ := AppendPlanningCleanupRequest(nil, cleanupRequest)
	if opened, openErr := OpenPlanningCleanupRequest(cleanupRaw); openErr != nil || opened != cleanupRequest {
		t.Fatalf("cleanup request roundtrip: %+v %v", opened, openErr)
	}
	chunk, err := PlanPlanningCleanup(expired, cleanupRequest)
	if err != nil || !chunk.Final || chunk.PageCount != 2 {
		t.Fatalf("cleanup plan: %+v %v", chunk, err)
	}
	cleaned, err := AdvancePlanningCleanup(expired, cleanupRequest, chunk, 4)
	if err != nil || cleaned.AppendedPageCount != 0 || cleaned.AppendedPlanBytes != 0 {
		t.Fatalf("cleanup advance: %+v %v", cleaned, err)
	}
	nextBuildID := testDigest("restarted-build")
	restart, err := NewPlanningRestartRequest(cleaned, 101, 201, nextBuildID)
	if err != nil {
		t.Fatal(err)
	}
	restartRaw, _ := AppendPlanningRestartRequest(nil, restart)
	if opened, openErr := OpenPlanningRestartRequest(restartRaw); openErr != nil || opened != restart {
		t.Fatalf("restart request roundtrip: %+v %v", opened, openErr)
	}
	restarted, err := RestartPlanning(cleaned, restart, 5)
	if err != nil || restarted.Phase != PhasePlanning || restarted.PlanBuildGeneration != 2 ||
		restarted.PlanBuildID != nextBuildID {
		t.Fatalf("restart: phase=%d generation=%d err=%v", restarted.Phase, restarted.PlanBuildGeneration, err)
	}
	if _, err = AdvanceHeadPage(restarted, pages[0], 6); err == nil {
		t.Fatal("restarted generation accepted an old build page")
	}
	if ValidatePlanningExpiryIndex(restarted, indexRecord) == nil {
		t.Fatal("restarted generation accepted the old expiry index row")
	}
	if ValidatePlanningExpiry(restarted, expiry) == nil {
		t.Fatal("restarted generation accepted the old expiry request")
	}
	if _, err = RestartPlanning(restarted, restart, 6); err == nil {
		t.Fatal("restart replay escaped the fenced planning state")
	}
	newIndex, err := NewPlanningExpiryIndexRecord(restarted)
	if err != nil || newIndex.BuildGeneration != 2 || newIndex.PlanBuildID != nextBuildID {
		t.Fatalf("new expiry index: %+v %v", newIndex, err)
	}

	rangeIdentity := testDigest("range")
	commands := []Command{
		{Operation: OperationExpirePlanning, ExpectedRevision: 2, Revision: 3,
			KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
			SubjectDigest: head.PlanBuildID, ExpectedRangeIdentity: rangeIdentity, Home: home, Payload: expiryRaw},
		{Operation: OperationCleanupPlanning, ExpectedRevision: 3, Revision: 4,
			KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
			SubjectDigest: head.PlanBuildID, ExpectedRangeIdentity: rangeIdentity, Home: home, Payload: cleanupRaw},
		{Operation: OperationRestartPlanning, ExpectedRevision: 4, Revision: 5,
			KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
			SubjectDigest: nextBuildID, ExpectedRangeIdentity: rangeIdentity, Home: home, Payload: restartRaw},
	}
	for _, command := range commands {
		raw, appendErr := AppendCommand(nil, command)
		opened, openErr := OpenCommandInto(raw, nil)
		if appendErr != nil || openErr != nil || !bytes.Equal(opened.Bytes(), raw) {
			t.Fatalf("planning op %d: append=%v open=%v", command.Operation, appendErr, openErr)
		}
	}
	if OperationRestartPlanning != 20 || OperationCleanupPlanning != 21 {
		t.Fatal("planning restart operation codes changed")
	}
	overflow := cleaned
	overflow.PlanBuildGeneration = math.MaxUint64
	if _, err = NewPlanningRestartRequest(overflow, 101, 201, nextBuildID); err == nil {
		t.Fatal("planning build generation wrapped")
	}
}

func TestPayloadBuildWinnerChunksAndDynamicIovecs(t *testing.T) {
	head, plan, _ := testHead(t, false)
	data := bytes.Repeat([]byte{0x33}, MaxPlanPageBytes+17)
	acc, _ := NewPayloadRootAccumulator(head.KeyDigest, uint64(len(data)))
	for offset := 0; offset < len(data); {
		end := min(offset+MaxPlanPageBytes, len(data))
		if err := acc.Append(data[offset:end]); err != nil {
			t.Fatal(err)
		}
		offset = end
	}
	root, _ := acc.Root()
	build, err := NewPayloadBuild(head, root, uint64(len(data)), 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewPayloadBuild(head, testDigest("other-root"), uint64(len(data)), 2, 1)
	if err != nil {
		t.Fatal(err)
	}
	if other.BuildDigest == build.BuildDigest {
		t.Fatal("alternative build did not conflict")
	}
	for offset := 0; offset < len(data); {
		end := min(offset+MaxPlanPageBytes, len(data))
		chunk, e := NewPayloadChunk(build, data[offset:end])
		if e != nil {
			t.Fatal(e)
		}
		encoded, e := AppendPayloadChunk(nil, chunk)
		if e != nil {
			t.Fatal(e)
		}
		opened, e := OpenPayloadChunk(encoded)
		if e != nil || opened.Chain != chunk.Chain {
			t.Fatal("chunk roundtrip")
		}
		build, e = AdvancePayloadBuild(build, chunk, build.Revision+1)
		if e != nil {
			t.Fatal(e)
		}
		offset = end
	}
	build, err = SealPayloadBuild(build, build.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	steps := []StepRef{{TargetSource: PayloadSourceDynamic, CommandSource: PayloadSourceDynamic, TargetOffset: 3, TargetLength: 7, CommandOffset: 64, CommandLength: 99, TargetDigest: testDigest("target"), CommandDigest: testDigest("command")}, {TargetSource: PayloadSourcePlan, CommandSource: PayloadSourceDynamic, TargetOffset: 0, TargetLength: 8, CommandOffset: 1024, CommandLength: 128, TargetDigest: testDigest("target2"), CommandDigest: testDigest("command2")}}
	if uint64(len(plan)) < 8 {
		t.Fatal("bad fixture")
	}
	pending, err := NewPendingWave(head, build, 2, steps)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = InstallPendingWave(head, pending, PayloadBuildRecord{}); err == nil {
		t.Fatal("dynamic pending installed without sealed build")
	}
	if _, err = InstallPendingWave(head, pending, build); err != nil {
		t.Fatal(err)
	}
}

func TestPayloadCleanupCommandCanonical(t *testing.T) {
	head, _, _ := testHead(t, false)
	home, err := Home(head.Key)
	if err != nil {
		t.Fatal(err)
	}
	cleanup := PayloadCleanupRequest{BuildDigest: testDigest("cleanup-build"), MaxRows: 31, MaxBytes: 1 << 20}
	cleanupPayload, err := AppendPayloadCleanupRequest(nil, cleanup)
	if err != nil {
		t.Fatal(err)
	}
	cleanupCommand := Command{
		Operation: OperationCleanupPayload, ExpectedRevision: 9, Revision: 10,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: cleanup.BuildDigest, ExpectedRangeIdentity: testDigest("range"),
		Home: home, Payload: cleanupPayload,
	}
	raw, err := AppendCommand(nil, cleanupCommand)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenCommandInto(raw, nil)
	decodedCleanup, ok := opened.PayloadCleanup()
	if err != nil || !ok || decodedCleanup != cleanup {
		t.Fatalf("cleanup command: %+v ok=%v err=%v", decodedCleanup, ok, err)
	}
	cleanupCommand.SubjectDigest[0] ^= 1
	wrongSubject, _ := AppendCommand(nil, cleanupCommand)
	if _, err = OpenCommandInto(wrongSubject, nil); err == nil {
		t.Fatal("payload cleanup accepted a mismatched build digest")
	}

	if OperationCleanupPayload != 17 {
		t.Fatal("payload-cleanup operation code changed")
	}
}

func TestRevisionMatrixAndSemanticsSentinels(t *testing.T) {
	head, _, _ := testHead(t, false)
	home, _ := Home(head.Key)
	base := Command{KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot, SubjectDigest: testDigest("subject"), ExpectedRangeIdentity: testDigest("range"), Home: home, Payload: []byte{1}}
	for op := OperationCreate; op <= LastOperation; op++ {
		c := base
		c.Operation = op
		if !op.Valid() {
			c.ExpectedRevision, c.Revision = 8, 9
			if err := validateCommandShape(c); err == nil {
				t.Fatalf("retired op %d accepted", op)
			}
			continue
		}
		if op == OperationCreate || op == OperationBeginPayloadBuild || op == OperationOpenIssuerLane ||
			op == OperationCreateAcquireExecutionPin {
			c.ExpectedRevision, c.Revision = 0, 1
		} else if op == OperationStageSinglePayload {
			c.ExpectedRevision, c.Revision = 0, 3
		} else if op == OperationPrepareReleaseComplete {
			c.ExpectedRevision, c.Revision = 8, 11
		} else if op == OperationRetireExpiredPlanning {
			c.ExpectedRevision, c.Revision = 8, 10
		} else {
			c.ExpectedRevision, c.Revision = 8, 9
		}
		if err := validateCommandShape(c); err != nil {
			t.Fatalf("op %d valid: %v", op, err)
		}
		invalid := [][2]uint64{{9, 9}, {9, 11}, {10, 9}, {math.MaxUint64, 0}}
		if op == OperationRetireExpiredPlanning {
			invalid = [][2]uint64{{9, 9}, {9, 10}, {10, 9}, {math.MaxUint64 - 1, 0}}
		}
		if op == OperationStageSinglePayload {
			invalid = [][2]uint64{{0, 1}, {0, 2}, {1, 3}, {0, 4}}
		}
		if op == OperationPrepareReleaseComplete {
			invalid = [][2]uint64{{9, 9}, {9, 11}, {10, 9}, {math.MaxUint64 - 2, 1}}
		}
		for _, pair := range invalid {
			c.ExpectedRevision, c.Revision = pair[0], pair[1]
			if err := validateCommandShape(c); err == nil {
				t.Fatalf("op %d accepted revisions %v", op, pair)
			}
		}
	}
	baseDigest := SemanticsDigest()
	if baseDigest == (Digest{}) {
		t.Fatal("zero semantics")
	}
	_, semanticSlots := semanticsDigestWithPerturbAndCount(-1, 0)
	for i := 0; i < semanticSlots; i++ {
		if semanticsDigestWithPerturb(i, 1) == baseDigest {
			t.Fatalf("semantic slot %d unbound", i)
		}
	}
}

func TestUsageAndReservationOverflow(t *testing.T) {
	u := Usage{HeadBytes: math.MaxUint64, ContinuationBytes: 1}
	if _, err := u.DurableBytes(); err == nil {
		t.Fatal("usage wrap")
	}
	head, _, _ := testHead(t, false)
	resident, future, err := Reservation(head)
	minimumLifecycle := uint64(SchemaPinReleaseReservationBytes +
		ReadyReservationBytes + FixedStorageKeyBytes + AckRecordBytes)
	if err != nil || resident == 0 || future < minimumLifecycle {
		t.Fatalf("reservation %d %d %v", resident, future, err)
	}
	sequenced, _, _ := testHead(t, true)
	_, sequencedFuture, err := Reservation(sequenced)
	if err != nil || sequencedFuture != future+IssuerSequenceReservationBytes {
		t.Fatalf("sequenced reservation=%d base=%d: %v", sequencedFuture, future, err)
	}
	u = Usage{IssuerBytes: math.MaxUint64, AckBytes: 1}
	if _, err = u.DurableBytes(); err == nil {
		t.Fatal("issuer usage wrap")
	}
}

func FuzzOpenCommand(f *testing.F) {
	_, _, _ = testHead(f, false)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		var scratch [MaxPendingWaveSteps]StepRef
		_, _ = OpenCommandInto(raw, scratch[:])
	})
}

func FuzzOpenIssuerHighwater(f *testing.F) {
	record, _ := NewIssuerHighwater(testKey(true))
	raw, _ := AppendIssuerHighwater(nil, record)
	f.Add(raw)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, candidate []byte) { _, _ = OpenIssuerHighwater(candidate) })
}

func FuzzOpenIssuerSequence(f *testing.F) {
	record, _ := NewIssuerSequence(testKey(true), testDigest("request-body"))
	raw, _ := AppendIssuerSequence(nil, record)
	f.Add(raw)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, candidate []byte) { _, _ = OpenIssuerSequence(candidate) })
}

func FuzzOpenIssuerAdvanceRequest(f *testing.F) {
	record := IssuerAdvanceRequest{Sequence: 1, IssuerDigest: testDigest("issuer"),
		ExpectedHighwaterDigest: testDigest("highwater"), SequenceRecordDigest: testDigest("sequence"),
		AckDigest: testDigest("ack")}
	raw, _ := AppendIssuerAdvanceRequest(nil, record)
	f.Add(raw)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, candidate []byte) { _, _ = OpenIssuerAdvanceRequest(candidate) })
}

func BenchmarkOpenHead(b *testing.B) {
	head, _, _ := testHead(b, false)
	raw, _ := AppendHead(make([]byte, 0, 2048), head)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if _, err := OpenHead(raw); err != nil {
			b.Fatal(err)
		}
	}
}
func BenchmarkOpenCommand(b *testing.B) {
	head, _, _ := testHead(b, false)
	payload, _ := AppendHead(make([]byte, 0, 2048), head)
	home, _ := Home(head.Key)
	raw, _ := AppendCommand(make([]byte, 0, 4096), Command{Operation: OperationCreate, Revision: 1, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot, SubjectDigest: head.TerminalContractDigest, ExpectedRangeIdentity: testDigest("range"), Home: home, Payload: payload})
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if _, err := OpenCommandInto(raw, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenIssuerHighwater(b *testing.B) {
	record, _ := NewIssuerHighwater(testKey(true))
	raw, _ := AppendIssuerHighwater(nil, record)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if _, err := OpenIssuerHighwater(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenIssuerSequence(b *testing.B) {
	record, _ := NewIssuerSequence(testKey(true), testDigest("request-body"))
	raw, _ := AppendIssuerSequence(nil, record)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if _, err := OpenIssuerSequence(raw); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkOpenIssuerAdvanceRequest(b *testing.B) {
	record := IssuerAdvanceRequest{Sequence: 1, IssuerDigest: testDigest("issuer"),
		ExpectedHighwaterDigest: testDigest("highwater"), SequenceRecordDigest: testDigest("sequence"),
		AckDigest: testDigest("ack")}
	raw, _ := AppendIssuerAdvanceRequest(nil, record)
	b.ReportAllocs()
	b.SetBytes(int64(len(raw)))
	for b.Loop() {
		if _, err := OpenIssuerAdvanceRequest(raw); err != nil {
			b.Fatal(err)
		}
	}
}
