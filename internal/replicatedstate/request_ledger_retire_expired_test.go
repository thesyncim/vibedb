package replicatedstate

import (
	"bytes"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

func retireLedgerKey(request byte, sequenced bool) requestledger.RequestKey {
	key := openScanKey(request)
	if sequenced {
		key.IssuerEpoch, key.IssuerSequence = 1, 1
		key.IssuerLane = requestledger.IssuerLane{request, 0x5a}
	}
	return key
}

// retirePlan is three plan pages long.
func retirePlan(t testing.TB) []byte {
	t.Helper()
	plan, err := requestledger.AppendPlan(nil, bytes.Repeat([]byte{0x7e}, 2*requestledger.MaxPlanPageBytes))
	if err != nil {
		t.Fatal(err)
	}
	return plan
}

// retirePlanningHead is a three-page Create whose planning lease expires one
// applied index after admission.
func retirePlanningHead(t testing.TB, key requestledger.RequestKey) requestledger.HeadRecord {
	t.Helper()
	plan := retirePlan(t)
	keyDigest, _ := requestledger.KeyDigest(key)
	root, _ := requestledger.PlanRoot(keyDigest, plan)
	head, err := requestledger.NewPagedHead(key, requestledger.Digest{0x33, key.Request[0]},
		requestledger.Digest{0x43}, uint64(len(plan)), root)
	if err != nil || head.Phase != requestledger.PhasePlanning || head.PlanPageCount != 3 {
		t.Fatalf("planning head=%+v err=%v", head, err)
	}
	head.PlanningLeaseSpan = 1
	return head
}

// appendPages appends the first count plan pages, one command each.
func (l *openScanLedger) appendPages(head requestledger.HeadRecord, count int) requestledger.HeadRecord {
	l.t.Helper()
	plan := retirePlan(l.t)
	home, _ := requestledger.Home(head.Key)
	for ordinal := 0; ordinal < count; ordinal++ {
		data := plan[ordinal*requestledger.MaxPlanPageBytes : (ordinal+1)*requestledger.MaxPlanPageBytes]
		page, err := requestledger.NewPlanPageData(head, uint64(ordinal), head.PageChain, data)
		if err != nil {
			l.t.Fatal(err)
		}
		raw, err := requestledger.AppendPlanPageBatch(nil, []requestledger.PlanPageRecord{page})
		if err != nil {
			l.t.Fatal(err)
		}
		if completion := l.apply(requestledger.Command{
			Operation: requestledger.OperationAppendPages, ExpectedRevision: head.Revision,
			Revision: head.Revision + 1, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
			PlanRoot: head.PlanRoot, SubjectDigest: page.PlanBuildID, Home: home, Payload: raw,
		}); completion.ResultCode != ResultApplied {
			l.t.Fatalf("append completion=%+v", completion)
		}
		head = l.head(head.Key)
	}
	return head
}

func (l *openScanLedger) expire(head requestledger.HeadRecord) requestledger.HeadRecord {
	l.t.Helper()
	expiry, err := requestledger.NewPlanningExpiryRequest(head, l.applied+1)
	if err != nil {
		l.t.Fatal(err)
	}
	raw, _ := requestledger.AppendPlanningExpiryRequest(nil, expiry)
	home, _ := requestledger.Home(head.Key)
	if completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationExpirePlanning, ExpectedRevision: head.Revision,
		Revision: head.Revision + 1, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, SubjectDigest: expiry.PlanBuildID, Home: home, Payload: raw,
	}); completion.ResultCode != ResultApplied || completion.Phase != requestledger.PhaseExpired {
		l.t.Fatalf("expire completion=%+v", completion)
	}
	return l.head(head.Key)
}

// cleanup applies one CleanupPlanning chunk of at most one page.
func (l *openScanLedger) cleanup(head requestledger.HeadRecord) requestledger.HeadRecord {
	l.t.Helper()
	request, err := requestledger.NewPlanningCleanupRequest(head, 1, math.MaxUint32)
	if err != nil {
		l.t.Fatal(err)
	}
	raw, _ := requestledger.AppendPlanningCleanupRequest(nil, request)
	home, _ := requestledger.Home(head.Key)
	if completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationCleanupPlanning, ExpectedRevision: head.Revision,
		Revision: head.Revision + 1, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, SubjectDigest: request.PlanBuildID, Home: home, Payload: raw,
	}); completion.ResultCode != ResultApplied {
		l.t.Fatalf("cleanup completion=%+v", completion)
	}
	return l.head(head.Key)
}

func (l *openScanLedger) retire(head requestledger.HeadRecord) RequestLedgerCompletionResult {
	l.t.Helper()
	home, _ := requestledger.Home(head.Key)
	return l.apply(requestledger.Command{
		Operation: requestledger.OperationRetireExpiredPlanning, ExpectedRevision: head.Revision,
		Revision: head.Revision + 2, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, SubjectDigest: head.PlanBuildID, Home: home,
	})
}

func (l *openScanLedger) readKind(key requestledger.RequestKey) (RequestLedgerReadResult, error) {
	request := RequestLedgerReadRequest{
		Key: key, ExpectedRangeIdentity: l.machine.options.RequestLedgerRange.Identity,
		Kind: RequestLedgerReadHead, MinimumApplied: 1,
		MaxBytes: uint32(RequestLedgerReadMaxBytes(RequestLedgerReadHead)),
	}
	return l.machine.RequestLedgerReadInto(request, make([]byte, 0, request.MaxBytes))
}

func (l *openScanLedger) ack(key requestledger.RequestKey) requestledger.AckRecord {
	l.t.Helper()
	result, err := l.readKind(key)
	if err != nil || !result.Found || result.AuthoritativeKind != RequestLedgerReadAck {
		l.t.Fatalf("ack read=%+v err=%v", result, err)
	}
	ack, err := requestledger.OpenAck(result.Value)
	if err != nil {
		l.t.Fatal(err)
	}
	return ack
}

func stageRetireSnapshot(t *testing.T, f machineFixture, machine *Machine) (*Machine, error) {
	t.Helper()
	readSnapshot, err := machine.Snapshot("docs")
	if err != nil {
		return nil, err
	}
	var artifact bytes.Buffer
	manifest, err := WriteSnapshotArtifact(&artifact, readSnapshot, SnapshotArtifactOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = readSnapshot.Close(); err != nil {
		t.Fatal(err)
	}
	stageRoot := t.TempDir()
	systemFile, err := os.OpenFile(filepath.Join(stageRoot, "system.vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = systemFile.Close() })
	systemCollection, err := durable.Create(systemFile, durable.Options{
		OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes,
		MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
		MaxBatchBytes:     128 << 20, ResidentBytes: 192 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = systemCollection.Close() })
	stage, err := NewSnapshotArtifactStage(manifest, systemTargetOf(systemCollection),
		createTargetAt(t, stageRoot, "user", durable.Options{}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stage.Receive(bytes.NewReader(artifact.Bytes()), func([]byte) error { return nil }); err != nil {
		return nil, err
	}
	stageLog, err := durable.NewTxnLog(stageRoot, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stageLog.Close() })
	return stage.OpenCandidate(f.bootstrap, stageLog, machine.options)
}

func openScanListed(t *testing.T, l *openScanLedger, key requestledger.RequestKey) bool {
	t.Helper()
	for _, entry := range drainOpenRequestScan(t, l.machine, MaxOpenRequestScanRows) {
		if entry.Key == key {
			return true
		}
	}
	return false
}

// TestRetireExpiredPlanningLeavesNothingToReclaim drives an abandoned paged
// request with two appended pages through ExpirePlanning, one CleanupPlanning
// chunk per page and RetireExpiredPlanning. Every intermediate image is a
// valid reopen and snapshot image that still lists the request in the
// open-request index, so a recovery driver that stops after any step finds it
// again. The retire deletes the head, installs the collected not-executed
// tombstone, and returns reserved bytes to the pre-Create baseline and
// resident bytes to baseline plus the tombstone (and, for a sequenced key,
// the issuer rows Create installed), in one batch. Every later command for
// the identity is a conflict.
func TestRetireExpiredPlanningLeavesNothingToReclaim(t *testing.T) {
	for _, sequenced := range []bool{false, true} {
		name := "unsequenced"
		if sequenced {
			name = "sequenced"
		}
		t.Run(name, func(t *testing.T) {
			f := newRequestLedgerMachineFixture(t, openScanCapacity)
			if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
				t.Fatal(err)
			}
			l := newOpenScanLedger(t, f)
			key := retireLedgerKey(0x81, sequenced)
			bystander := openScanKey(0x82)
			l.create(openScanSealedHead(t, bystander))
			baseline := openScanUsage(t, f.machine)

			created := l.create(retirePlanningHead(t, key))
			afterCreate := openScanUsage(t, f.machine)
			appended := l.appendPages(created, 2)
			if completion := l.retire(appended); completion.ResultCode != ResultRequestLedgerConflict {
				t.Fatalf("planning retire completion=%+v", completion)
			}
			expired := l.expire(appended)
			if expired.AppendedPageCount != 2 {
				t.Fatalf("expired head=%+v", expired)
			}
			// Retire refuses an Expired head whose pages remain.
			if completion := l.retire(expired); completion.ResultCode != ResultRequestLedgerConflict ||
				completion.Phase != requestledger.PhaseExpired {
				t.Fatalf("uncleaned retire completion=%+v", completion)
			}
			// A recovery driver may stop after expiry or after either cleanup
			// chunk: each image keeps the request indexed and is admissible.
			head := expired
			for chunk := 0; ; chunk++ {
				if !openScanListed(t, l, key) {
					t.Fatalf("after %d cleanup chunks the request left the open-request index", chunk)
				}
				usage := openScanUsage(t, f.machine)
				if reopened := openScanUsage(t, reopenOpenScanMachine(t, f, f.machine.options)); reopened != usage {
					t.Fatalf("chunk %d reopened usage=%+v, want %+v", chunk, reopened, usage)
				}
				if head.AppendedPageCount == 0 {
					break
				}
				head = l.cleanup(head)
			}
			if head.ExpiredCleanupNextPage != 0 || head.AppendedPlanBytes != 0 {
				t.Fatalf("cleaned head=%+v", head)
			}
			beforeRetire := openScanUsage(t, f.machine)
			completion := l.retire(head)
			if completion.ResultCode != ResultApplied || completion.Phase != requestledger.PhaseAcked ||
				completion.Revision != head.Revision+2 {
				t.Fatalf("retire completion=%+v", completion)
			}
			ack := l.ack(key)
			if !requestledger.ValidNotExecutedTombstone(ack) || ack.TerminalRevision != head.Revision {
				t.Fatalf("tombstone=%+v", ack)
			}
			ackBytes := uint64(requestledger.FixedStorageKeyBytes + requestledger.AckRecordBytes)
			retired := openScanUsage(t, f.machine)
			issuerRows := afterCreate.Rows - baseline.Rows - 3 // head, expiry, open row
			issuerBytes := afterCreate.ResidentBytes - baseline.ResidentBytes
			{
				createHeadRaw, _ := requestledger.AppendHead(nil, created)
				issuerBytes -= uint64(requestledger.FixedStorageKeyBytes+len(createHeadRaw)) +
					requestledger.PlanningExpiryReservationBytes + requestledger.OpenRequestResidentBytes
			}
			if (issuerRows != 0) != sequenced {
				t.Fatalf("issuer rows=%d sequenced=%v", issuerRows, sequenced)
			}
			if retired.ReservedBytes != baseline.ReservedBytes || retired.Rows != baseline.Rows+1+issuerRows ||
				retired.ResidentBytes != baseline.ResidentBytes+ackBytes+issuerBytes ||
				retired.AckRows != baseline.AckRows+1 || retired.AckBytes != baseline.AckBytes+ackBytes ||
				retired.Rows != beforeRetire.Rows-1 {
				t.Fatalf("retired usage=%+v before=%+v baseline=%+v", retired, beforeRetire, baseline)
			}
			assertOpenRequestScan(t, f.machine, expectedOpenRequests(t, l, []requestledger.RequestKey{bystander}))

			// The same retire is an exact duplicate; every other command for
			// the identity, a client ACK and collection included, conflicts.
			if again := l.retire(head); again.ResultCode != ResultApplied || !again.ExactDuplicate {
				t.Fatalf("duplicate retire=%+v", again)
			}
			home, _ := requestledger.Home(key)
			createRaw, _ := requestledger.AppendHead(nil, created)
			expiry, _ := requestledger.NewPlanningExpiryRequest(appended, l.applied+1)
			expiryRaw, _ := requestledger.AppendPlanningExpiryRequest(nil, expiry)
			restartRaw, _ := requestledger.AppendPlanningRestartRequest(nil, requestledger.PlanningRestartRequest{
				ObservedAppliedIndex: l.applied + 1, NextLeaseExpiryIndex: l.applied + 2,
				PriorGeneration: head.PlanBuildGeneration, NextGeneration: head.PlanBuildGeneration + 1,
				PriorPlanBuildID: head.PlanBuildID, NextPlanBuildID: requestledger.Digest{0x98}, KeyDigest: head.KeyDigest,
			})
			ackRequest := requestledger.AckRequest{
				TerminalRevision: ack.TerminalRevision, ResultDigest: ack.ResultDigest, AckToken: requestledger.AckToken{1},
			}
			ackRaw, _ := requestledger.AppendAckRequest(nil, ackRequest)
			collect, _ := requestledger.NewCollectRequest(ack.AckDigest, requestledger.MaxAckGCDeleteRows, math.MaxUint32)
			collectRaw, _ := requestledger.AppendGCRequest(nil, collect)
			for name, command := range map[string]requestledger.Command{
				"create": {Operation: requestledger.OperationCreate, Revision: 1,
					SubjectDigest: created.TerminalContractDigest, Payload: createRaw},
				"expire": {Operation: requestledger.OperationExpirePlanning, ExpectedRevision: appended.Revision,
					Revision: appended.Revision + 1, SubjectDigest: expiry.PlanBuildID, Payload: expiryRaw},
				"restart": {Operation: requestledger.OperationRestartPlanning, ExpectedRevision: head.Revision,
					Revision: head.Revision + 1, SubjectDigest: requestledger.Digest{0x98}, Payload: restartRaw},
				"client_ack": {Operation: requestledger.OperationAck, ExpectedRevision: ack.TerminalRevision,
					Revision: ack.TerminalRevision + 1, SubjectDigest: requestledger.AckRequestDigest(ackRequest), Payload: ackRaw},
				"collect": {Operation: requestledger.OperationGC, ExpectedRevision: ack.Revision,
					Revision: ack.Revision + 1, SubjectDigest: ack.AckDigest, Payload: collectRaw},
				// A retire built against another head revision (before the
				// last cleanup chunk, or after a restart that never applied)
				// is not the exact repeat of the one that wrote the tombstone.
				"stale_retire": {Operation: requestledger.OperationRetireExpiredPlanning,
					ExpectedRevision: head.Revision - 1, Revision: head.Revision + 1, SubjectDigest: head.PlanBuildID},
				"later_retire": {Operation: requestledger.OperationRetireExpiredPlanning,
					ExpectedRevision: head.Revision + 1, Revision: head.Revision + 3, SubjectDigest: head.PlanBuildID},
			} {
				command.KeyDigest, command.RequestDigest, command.PlanRoot, command.Home =
					created.KeyDigest, created.RequestDigest, created.PlanRoot, home
				if again := l.apply(command); again.ResultCode != ResultRequestLedgerConflict ||
					again.Phase != requestledger.PhaseAcked {
					t.Fatalf("%s after retire=%+v", name, again)
				}
			}
			if after := openScanUsage(t, f.machine); after != retired {
				t.Fatalf("refused commands changed usage %+v -> %+v", retired, after)
			}

			// Reopen and snapshot admission accept the retired image.
			if reopened := openScanUsage(t, reopenOpenScanMachine(t, f, f.machine.options)); reopened != retired {
				t.Fatalf("reopened usage=%+v, want %+v", reopened, retired)
			}
			staged, err := stageRetireSnapshot(t, f, f.machine)
			if err != nil {
				t.Fatal(err)
			}
			if got := openScanUsage(t, staged); got != retired {
				t.Fatalf("staged usage=%+v, want %+v", got, retired)
			}

			if !sequenced {
				return
			}
			// The issuer sequence is GC-complete, so the lane's high-water
			// advances over the tombstone and deletes it, and the next
			// sequence of the lane is admitted.
			identity, _ := requestledger.IssuerIdentityFor(key)
			issuer, _ := requestledger.IssuerDigest(identity)
			sequenceRaw, found, err := f.system.Collection.AppendRaw(nil,
				requestledger.AppendIssuerSequenceKey(nil, home, issuer, key.IssuerSequence))
			if err != nil || !found {
				t.Fatalf("issuer sequence found=%v err=%v", found, err)
			}
			sequence, err := requestledger.OpenIssuerSequence(sequenceRaw)
			if err != nil || sequence.Phase != requestledger.IssuerSequenceGCComplete || sequence.AckDigest != ack.AckDigest {
				t.Fatalf("issuer sequence=%+v err=%v", sequence, err)
			}
			highwaterRaw, found, err := f.system.Collection.AppendRaw(nil, requestledger.AppendIssuerHighwaterKey(nil, home, issuer))
			if err != nil || !found {
				t.Fatalf("issuer high-water found=%v err=%v", found, err)
			}
			highwater, err := requestledger.OpenIssuerHighwater(highwaterRaw)
			if err != nil {
				t.Fatal(err)
			}
			advance, err := requestledger.NewIssuerAdvanceRequest(highwater, sequence, ack)
			if err != nil {
				t.Fatal(err)
			}
			advanceRaw, _ := requestledger.AppendIssuerAdvanceRequest(nil, advance)
			if completion := l.apply(requestledger.Command{
				Operation: requestledger.OperationAdvanceIssuerHighwater, ExpectedRevision: highwater.Revision,
				Revision: highwater.Revision + 1, KeyDigest: ack.KeyDigest, RequestDigest: ack.RequestDigest,
				PlanRoot: ack.PlanRoot, SubjectDigest: advance.ExpectedHighwaterDigest, Home: highwater.Home,
				Payload: advanceRaw,
			}); completion.ResultCode != ResultApplied {
				t.Fatalf("issuer advance over the tombstone=%+v", completion)
			}
			next := key
			next.IssuerSequence, next.Request = 2, requestledger.RequestID{0x83}
			l.create(openScanSealedHead(t, next))
			if reopened := openScanUsage(t, reopenOpenScanMachine(t, f, f.machine.options)); reopened != openScanUsage(t, f.machine) {
				t.Fatal("reopen after lane advance changed usage")
			}
		})
	}
}

// TestRetireExpiredPlanningRefusesEveryOtherPhase keeps the transition to
// cleaned Expired heads: a sealed head that may have dispatched is never
// retired.
func TestRetireExpiredPlanningRefusesEveryOtherPhase(t *testing.T) {
	f := newRequestLedgerMachineFixture(t, openScanCapacity)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	l := newOpenScanLedger(t, f)
	sealed := l.create(openScanSealedHead(t, openScanKey(0x91)))
	before := openScanUsage(t, f.machine)
	if completion := l.retire(sealed); completion.ResultCode != ResultRequestLedgerConflict ||
		completion.Phase != requestledger.PhaseSealed {
		t.Fatalf("sealed retire=%+v", completion)
	}
	planning := l.create(retirePlanningHead(t, openScanKey(0x92)))
	if completion := l.retire(planning); completion.ResultCode != ResultRequestLedgerConflict ||
		completion.Phase != requestledger.PhasePlanning {
		t.Fatalf("planning retire=%+v", completion)
	}
	expired := l.expire(planning)
	stale := expired
	stale.PlanBuildID = requestledger.Digest{0xee}
	if completion := l.retire(stale); completion.ResultCode != ResultRequestLedgerConflict {
		t.Fatalf("wrong build retire=%+v", completion)
	}
	if after := openScanUsage(t, f.machine); after.AckRows != before.AckRows {
		t.Fatalf("refused retire wrote a tombstone: %+v", after)
	}
}

// TestNotExecutedTombstoneInvariantFailsReopenAndSnapshot plants a
// not-executed tombstone beside its head, or beside a leftover plan page, and
// proves reopen and snapshot admission refuse the image on that invariant.
func TestNotExecutedTombstoneInvariantFailsReopenAndSnapshot(t *testing.T) {
	for _, corrupt := range []string{"beside_head", "beside_page"} {
		t.Run(corrupt, func(t *testing.T) {
			f := newRequestLedgerMachineFixture(t, openScanCapacity)
			if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
				t.Fatal(err)
			}
			l := newOpenScanLedger(t, f)
			key := openScanKey(0xa1)
			appended := l.appendPages(l.create(retirePlanningHead(t, key)), 1)
			pageKey := requestledger.AppendPlanPageKey(nil, mustHome(t, key), appended.KeyDigest, 0)
			pageRaw, found, err := f.system.Collection.AppendRaw(nil, pageKey)
			if err != nil || !found {
				t.Fatalf("page found=%v err=%v", found, err)
			}
			head := l.cleanup(l.expire(appended))
			home := mustHome(t, key)
			var row transactionRowMutation
			switch corrupt {
			case "beside_head":
				headRaw, _ := requestledger.AppendHead(nil, head)
				tombstone, err := requestledger.NewNotExecutedTombstone(head, head.Revision+2,
					uint64(requestledger.FixedStorageKeyBytes+len(headRaw)))
				if err != nil {
					t.Fatal(err)
				}
				raw, _ := requestledger.AppendAck(nil, tombstone)
				row = newTransactionPut(requestledger.AppendAckKey(nil, home, head.KeyDigest), raw)
			case "beside_page":
				if completion := l.retire(head); completion.ResultCode != ResultApplied {
					t.Fatalf("retire=%+v", completion)
				}
				row = newTransactionPut(pageKey, pageRaw)
			}
			l.applied++
			next := l.machine.nextState(normalMeta(l.applied), RecordNormal,
				normalEntryDigest(normalMeta(l.applied), []byte("not-executed corruption")))
			if err := l.machine.persistTransitionRows(next, nil,
				commandPlan{dataChainDigest: next.DataChainDigest}, []transactionRowMutation{row}); err != nil {
				t.Fatal(err)
			}
			_, err = Open(f.binding, f.bootstrap, f.system, UserCollection{Name: "docs", Target: f.user},
				f.log, f.machine.options)
			if !errors.Is(err, ErrStateCorrupt) || !strings.Contains(err.Error(), "not-executed tombstone") {
				t.Fatalf("reopen err=%v, want not-executed tombstone corruption", err)
			}
			if _, err := stageRetireSnapshot(t, f, f.machine); !errors.Is(err, ErrStateCorrupt) ||
				!strings.Contains(err.Error(), "not-executed tombstone") {
				t.Fatalf("snapshot admission err=%v, want not-executed tombstone corruption", err)
			}
		})
	}
}

func mustHome(t *testing.T, key requestledger.RequestKey) requestledger.LedgerHome {
	t.Helper()
	home, err := requestledger.Home(key)
	if err != nil {
		t.Fatal(err)
	}
	return home
}
