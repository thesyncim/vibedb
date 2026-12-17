package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// openScanCapacity admits several default heads; each prepays roughly 34 MB
// of wave, terminal and payload reservation.
const openScanCapacity = 1 << 30

// openScanLedger drives real request-ledger commands through ApplyNormal.
type openScanLedger struct {
	t        testing.TB
	f        machineFixture
	machine  *Machine
	applied  uint64
	sequence uint64
}

func newOpenScanLedger(t testing.TB, f machineFixture) *openScanLedger {
	return &openScanLedger{t: t, f: f, machine: f.machine, applied: f.machine.state.Applied, sequence: 100}
}

func (l *openScanLedger) apply(command requestledger.Command) RequestLedgerCompletionResult {
	l.t.Helper()
	command.ExpectedRangeIdentity = l.machine.options.RequestLedgerRange.Identity
	inner, err := requestledger.AppendCommand(nil, command)
	if err != nil {
		l.t.Fatal(err)
	}
	l.applied++
	l.sequence++
	outer := requestLedgerOuterCommand(l.t, l.f, l.sequence, inner)
	if _, err = l.machine.ApplyNormal(normalMeta(l.applied), outer); err != nil {
		l.t.Fatal(err)
	}
	return requestLedgerCompletionForCommand(l.t, l.machine, outer)
}

func (l *openScanLedger) create(head requestledger.HeadRecord) requestledger.HeadRecord {
	l.t.Helper()
	home, err := requestledger.Home(head.Key)
	if err != nil {
		l.t.Fatal(err)
	}
	raw, err := requestledger.AppendHead(nil, head)
	if err != nil {
		l.t.Fatal(err)
	}
	completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationCreate, Revision: head.Revision,
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		SubjectDigest: head.TerminalContractDigest, Home: home, Payload: raw,
	})
	if completion.ResultCode != ResultApplied {
		l.t.Fatalf("create completion=%+v", completion)
	}
	return l.head(head.Key)
}

func (l *openScanLedger) head(key requestledger.RequestKey) requestledger.HeadRecord {
	l.t.Helper()
	request := RequestLedgerReadRequest{
		Key: key, ExpectedRangeIdentity: l.machine.options.RequestLedgerRange.Identity,
		Kind: RequestLedgerReadHead, MinimumApplied: 1,
		MaxBytes: uint32(RequestLedgerReadMaxBytes(RequestLedgerReadHead)),
	}
	result, err := l.machine.RequestLedgerReadInto(request, make([]byte, 0, request.MaxBytes))
	if err != nil || !result.Found || result.AuthoritativeKind != RequestLedgerReadHead {
		l.t.Fatalf("head read=%+v err=%v", result, err)
	}
	head, err := requestledger.OpenHead(result.Value)
	if err != nil {
		l.t.Fatal(err)
	}
	return head
}

func openScanKey(request byte) requestledger.RequestKey {
	return requestledger.RequestKey{
		Scope: requestledger.ScopeAuthenticated, TenantDigest: requestledger.Digest{0x17},
		Principal: requestledger.PrincipalID{0x27}, Request: requestledger.RequestID{request},
	}
}

func openScanSealedHead(t testing.TB, key requestledger.RequestKey) requestledger.HeadRecord {
	t.Helper()
	plan, err := requestledger.AppendPlan(nil, []byte("open-request scan recipe"))
	if err != nil {
		t.Fatal(err)
	}
	head, err := requestledger.NewHeadWithContract(key, requestledger.Digest{0x31, key.Request[0]},
		requestledger.Digest{0x41}, plan)
	if err != nil || head.Phase != requestledger.PhaseSealed {
		t.Fatalf("sealed head=%+v err=%v", head, err)
	}
	return head
}

// openScanPlanningHead is a paged Create whose planning lease expires one
// applied index after it is admitted, so ExpirePlanning is immediately legal.
func openScanPlanningHead(t *testing.T, key requestledger.RequestKey) requestledger.HeadRecord {
	t.Helper()
	head, err := requestledger.NewPagedHead(key, requestledger.Digest{0x32, key.Request[0]},
		requestledger.Digest{0x42}, requestledger.MaxInlinePlanBytes+1, requestledger.Digest{0x52})
	if err != nil || head.Phase != requestledger.PhasePlanning {
		t.Fatalf("planning head=%+v err=%v", head, err)
	}
	head.PlanningLeaseSpan = 1
	return head
}

func expectedOpenRequests(t *testing.T, l *openScanLedger, keys []requestledger.RequestKey) []requestledger.OpenRequest {
	t.Helper()
	want := make([]requestledger.OpenRequest, 0, len(keys))
	for _, key := range keys {
		entry, err := requestledger.NewOpenRequest(l.head(key))
		if err != nil {
			t.Fatal(err)
		}
		want = append(want, entry)
	}
	slices.SortFunc(want, func(left, right requestledger.OpenRequest) int {
		order, err := requestledger.CompareOpenRequestKeys(left.Key, right.Key)
		if err != nil {
			t.Fatal(err)
		}
		return order
	})
	return want
}

// drainOpenRequestScan pages one range to completion with limit and checks
// that every page is bounded, resumable from its cursor, and in order.
func drainOpenRequestScan(t *testing.T, machine *Machine, limit int) []requestledger.OpenRequest {
	t.Helper()
	identity := machine.options.RequestLedgerRange.Identity
	var all []requestledger.OpenRequest
	var after requestledger.RequestKey
	for pages := 0; ; pages++ {
		if pages > 64 {
			t.Fatal("open-request scan did not terminate")
		}
		page, err := machine.ScanOpenRequestHeads(identity, after, limit, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Requests) > limit || page.Fence.Applied == 0 ||
			!ValidOpenRequestScanPage(after, limit, page.Requests, page.Next) {
			t.Fatalf("invalid page after %+v: %d entries next=%+v fence=%+v",
				after, len(page.Requests), page.Next, page.Fence)
		}
		all = append(all, page.Requests...)
		if page.Next == (requestledger.RequestKey{}) {
			return all
		}
		after = page.Next
	}
}

func assertOpenRequestScan(t *testing.T, machine *Machine, want []requestledger.OpenRequest) {
	t.Helper()
	for _, limit := range []int{1, 2, 3, len(want), len(want) + 1, MaxOpenRequestScanRows} {
		if limit <= 0 {
			continue
		}
		if got := drainOpenRequestScan(t, machine, limit); !slices.Equal(got, want) {
			t.Fatalf("limit %d scanned %+v, want %+v", limit, got, want)
		}
	}
}

func openScanUsage(t *testing.T, machine *Machine) RequestLedgerUsage {
	t.Helper()
	usage, err := machine.RequestLedgerUsage()
	if err != nil {
		t.Fatal(err)
	}
	return usage
}

func reopenOpenScanMachine(t *testing.T, f machineFixture, options Options) *Machine {
	t.Helper()
	reopened, err := Open(f.binding, f.bootstrap, f.system,
		UserTable{Name: "docs", Target: f.user}, f.log, options)
	if err != nil {
		t.Fatal(err)
	}
	return reopened
}

func TestOpenRequestIndexRowWidths(t *testing.T) {
	// prefix + LedgerHome + canonical RequestKey, one marker byte.
	if requestledger.OpenRequestKeyBytes != 122 || requestledger.OpenRequestValueBytes != 1 ||
		requestledger.OpenRequestResidentBytes != 123 || requestledger.OpenRequestBytes != 178 {
		t.Fatalf("open-request widths key=%d value=%d resident=%d entry=%d",
			requestledger.OpenRequestKeyBytes, requestledger.OpenRequestValueBytes,
			requestledger.OpenRequestResidentBytes, requestledger.OpenRequestBytes)
	}
}

func TestOpenRequestIndexTracksCreateExpiryAndRestart(t *testing.T) {
	f := newRequestLedgerMachineFixture(t, openScanCapacity)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	l := newOpenScanLedger(t, f)
	assertOpenRequestScan(t, f.machine, nil)

	// Each Create adds exactly its head, any planning-expiry row, and one
	// 123-byte open-request index row, and Reservation's residentNow is that
	// exact amount, inline plan included once.
	var keys []requestledger.RequestKey
	var resident uint64
	for index := 0; index < 5; index++ {
		key := openScanKey(byte(0x60 + index))
		before := openScanUsage(t, f.machine)
		head := l.create(openScanSealedHead(t, key))
		after := openScanUsage(t, f.machine)
		headRaw, _ := requestledger.AppendHead(nil, head)
		want := uint64(requestledger.FixedStorageKeyBytes+len(headRaw)) + requestledger.OpenRequestResidentBytes
		residentNow, _, err := requestledger.Reservation(head)
		if err != nil {
			t.Fatal(err)
		}
		if after.Rows != before.Rows+2 || after.ResidentBytes-before.ResidentBytes != want || residentNow != want {
			t.Fatalf("sealed create rows %d->%d resident +%d residentNow=%d, want +2 rows +%d",
				before.Rows, after.Rows, after.ResidentBytes-before.ResidentBytes, residentNow, want)
		}
		keys = append(keys, key)
		resident += want
	}
	planningKey := openScanKey(0x70)
	before := openScanUsage(t, f.machine)
	planning := l.create(openScanPlanningHead(t, planningKey))
	after := openScanUsage(t, f.machine)
	residentNow, _, err := requestledger.Reservation(planning)
	if err != nil {
		t.Fatal(err)
	}
	headRaw, _ := requestledger.AppendHead(nil, planning)
	if want := uint64(requestledger.FixedStorageKeyBytes+len(headRaw)) +
		requestledger.PlanningExpiryReservationBytes + requestledger.OpenRequestResidentBytes; residentNow != want ||
		after.Rows != before.Rows+3 || after.ResidentBytes-before.ResidentBytes != want {
		t.Fatalf("planning create rows %d->%d resident +%d, residentNow=%d want %d",
			before.Rows, after.Rows, after.ResidentBytes-before.ResidentBytes, residentNow, want)
	}
	keys = append(keys, planningKey)
	resident += residentNow
	if after.ResidentBytes != resident {
		t.Fatalf("ledger resident=%d, want sum of residentNow %d", after.ResidentBytes, resident)
	}
	assertOpenRequestScan(t, f.machine, expectedOpenRequests(t, l, keys))

	// ExpirePlanning stays in the open set: an Expired head keeps its wave,
	// terminal and payload reservation, so it keeps its index row. Only the
	// planning-expiry row goes.
	expiry, err := requestledger.NewPlanningExpiryRequest(planning, l.applied+1)
	if err != nil {
		t.Fatal(err)
	}
	expiryRaw, _ := requestledger.AppendPlanningExpiryRequest(nil, expiry)
	home, _ := requestledger.Home(planningKey)
	before = openScanUsage(t, f.machine)
	if completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationExpirePlanning, ExpectedRevision: planning.Revision,
		Revision: planning.Revision + 1, KeyDigest: planning.KeyDigest,
		RequestDigest: planning.RequestDigest, PlanRoot: planning.PlanRoot,
		SubjectDigest: expiry.PlanBuildID, Home: home, Payload: expiryRaw,
	}); completion.ResultCode != ResultApplied || completion.Phase != requestledger.PhaseExpired {
		t.Fatalf("expire completion=%+v", completion)
	}
	after = openScanUsage(t, f.machine)
	if after.Rows != before.Rows-1 || before.ResidentBytes-after.ResidentBytes !=
		requestledger.PlanningExpiryReservationBytes {
		t.Fatalf("expiry rows %d->%d resident -%d", before.Rows, after.Rows, before.ResidentBytes-after.ResidentBytes)
	}
	expired := l.head(planningKey)
	expiredResidentNow, _, err := requestledger.Reservation(expired)
	if err != nil {
		t.Fatal(err)
	}
	expiredRaw, _ := requestledger.AppendHead(nil, expired)
	if want := uint64(requestledger.FixedStorageKeyBytes+len(expiredRaw)) + requestledger.OpenRequestResidentBytes; expiredResidentNow != want {
		t.Fatalf("expired residentNow=%d, want %d", expiredResidentNow, want)
	}
	expiredWant := expectedOpenRequests(t, l, keys)
	assertOpenRequestScan(t, f.machine, expiredWant)
	for _, entry := range expiredWant {
		if entry.Key == planningKey && (entry.Phase != requestledger.PhaseExpired || entry.Revision != expired.Revision) {
			t.Fatalf("expired entry=%+v head=%+v", entry, expired)
		}
	}

	// RestartPlanning stays in the open set; it re-inserts only the
	// planning-expiry row.
	restart, err := requestledger.NewPlanningRestartRequest(expired, l.applied+1,
		l.applied+1+expired.PlanningLeaseSpan, requestledger.Digest{0x99})
	if err != nil {
		t.Fatal(err)
	}
	restartRaw, _ := requestledger.AppendPlanningRestartRequest(nil, restart)
	before = openScanUsage(t, f.machine)
	if completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationRestartPlanning, ExpectedRevision: expired.Revision,
		Revision: expired.Revision + 1, KeyDigest: expired.KeyDigest,
		RequestDigest: expired.RequestDigest, PlanRoot: expired.PlanRoot,
		SubjectDigest: restart.NextPlanBuildID, Home: home, Payload: restartRaw,
	}); completion.ResultCode != ResultApplied || completion.Phase != requestledger.PhasePlanning {
		t.Fatalf("restart completion=%+v", completion)
	}
	after = openScanUsage(t, f.machine)
	if after.Rows != before.Rows+1 || after.ResidentBytes-before.ResidentBytes !=
		requestledger.PlanningExpiryReservationBytes {
		t.Fatalf("restart rows %d->%d resident +%d", before.Rows, after.Rows, after.ResidentBytes-before.ResidentBytes)
	}
	want := expectedOpenRequests(t, l, keys)
	assertOpenRequestScan(t, f.machine, want)
	restarted := l.head(planningKey)
	for _, entry := range want {
		if entry.Key == planningKey && (entry.Phase != requestledger.PhasePlanning ||
			entry.Revision != restarted.Revision ||
			entry.PlanningLeaseExpiryIndex != restarted.PlanningLeaseExpiryIndex) {
			t.Fatalf("restarted entry=%+v head=%+v", entry, restarted)
		}
	}

	// The index is rebuilt from nothing on reopen: validation proves it
	// against the heads, and the scan serves the same pages.
	usage := openScanUsage(t, f.machine)
	reopened := reopenOpenScanMachine(t, f, f.machine.options)
	if reopenedUsage := openScanUsage(t, reopened); reopenedUsage != usage {
		t.Fatalf("reopened usage=%+v, want %+v", reopenedUsage, usage)
	}
	assertOpenRequestScan(t, reopened, want)
}

// TestOpenRequestIndexDropsTheHeadThatCompletes drives a prepared request
// through the schema-pin release and Complete: Complete is the sole
// transition into PhaseTerminal (committed and aborted outcomes alike).
func TestOpenRequestIndexDropsTheHeadThatCompletes(t *testing.T) {
	l, _, _ := seedTerminalLedger(t)
	reopened := reopenOpenScanMachine(t, l.f, l.machine.options)
	assertOpenRequestScan(t, reopened, nil)
}

func seedTerminalLedger(t *testing.T) (*openScanLedger, requestledger.HeadRecord, requestledger.TerminalRecord) {
	t.Helper()
	f := newRequestLedgerMachineFixture(t, openScanCapacity)
	head, prepared, pin := seedPreparedPinLedger(t, f)
	l := newOpenScanLedger(t, f)
	assertOpenRequestScan(t, f.machine, expectedOpenRequests(t, l, []requestledger.RequestKey{head.Key}))

	acquire, _ := pin.AcquireCertificate()
	acquireDigest, _ := executionpin.AcquireCertificateDigest(acquire)
	release := executionpin.Command{Operation: executionpin.OperationRelease, Binding: pin.Binding, PinID: pin.PinID,
		AuthorityNode: executionpin.ID(id128(0xd0)), AuthorityGeneration: 7,
		ExpectedController: pin.Controller, ExpectedControllerEpoch: pin.ControllerEpoch,
		ExpectedLeaseExpiry: pin.LeaseExpiry, ExpectedLeaseRevision: pin.LeaseRevision,
		PrepareTerminalDigest: executionpin.Digest(prepared.PreparedDigest), AcquireCertificateDigest: acquireDigest}
	releaseBytes, err := executionpin.AppendCommand(nil, release)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := requestledger.NewSchemaPinRelease(head, prepared, head.Revision+1, releaseBytes)
	if err != nil {
		t.Fatal(err)
	}
	payload, _ := requestledger.AppendSchemaPinRelease(nil, intent)
	home, _ := requestledger.Home(head.Key)
	inner, err := requestledger.AppendCommand(nil, requestledger.Command{Operation: requestledger.OperationReleaseSchemaPin,
		ExpectedRevision: head.Revision, Revision: intent.Revision, KeyDigest: head.KeyDigest,
		RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot, SubjectDigest: intent.RecordDigest,
		ExpectedRangeIdentity: f.machine.options.RequestLedgerRange.Identity, Home: home, Payload: payload})
	if err != nil {
		t.Fatal(err)
	}
	outer := commandValue(f.binding, 1)
	outer.ClientID = id128(0xd0)
	outer.Kind, outer.AuthorityClass, outer.Batches, outer.RequestLedger = replication.CommandRequestLedger,
		replication.CommandAuthorityRequestLedger, nil, inner
	outer.Fingerprint = sha256.Sum256(inner)
	l.applied++
	if _, err = f.machine.ApplyNormal(normalMeta(l.applied), encodeCommand(t, outer)); err != nil {
		t.Fatal(err)
	}
	released := l.head(head.Key)
	if released.Phase != requestledger.PhasePrepared || released.Revision != intent.Revision {
		t.Fatalf("released head=%+v", released)
	}
	// Still open: the release does not leave the open set.
	assertOpenRequestScan(t, f.machine, expectedOpenRequests(t, l, []requestledger.RequestKey{head.Key}))

	receiptRaw, found, err := f.system.Table.AppendRaw(nil,
		requestledger.AppendSchemaPinReleaseKey(nil, home, head.KeyDigest))
	if err != nil || !found {
		t.Fatal("schema-pin receipt", err)
	}
	receipt, err := requestledger.OpenSchemaPinRelease(receiptRaw)
	if err != nil {
		t.Fatal(err)
	}
	terminal, err := requestledger.NewTerminal(released, prepared, receipt, released.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	terminalRaw, _ := requestledger.AppendTerminal(nil, terminal)
	preparedRaw, _ := requestledger.AppendPreparedTerminal(nil, prepared)
	before := openScanUsage(t, f.machine)
	if completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationComplete, ExpectedRevision: released.Revision,
		Revision: terminal.Revision, KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest,
		PlanRoot: head.PlanRoot, SubjectDigest: terminal.ResultDigest, Home: home, Payload: terminalRaw,
	}); completion.ResultCode != ResultApplied || completion.Phase != requestledger.PhaseTerminal {
		t.Fatalf("complete completion=%+v", completion)
	}
	after := openScanUsage(t, f.machine)
	// Complete puts Terminal, deletes Prepared and the schema-pin receipt, and
	// deletes the open-request index row: net two rows fewer.
	wantResident := int64(len(terminalRaw)) - int64(len(preparedRaw)+requestledger.FixedStorageKeyBytes+len(receiptRaw)) -
		requestledger.OpenRequestResidentBytes
	if after.Rows != before.Rows-2 || int64(after.ResidentBytes)-int64(before.ResidentBytes) != wantResident {
		t.Fatalf("complete rows %d->%d resident %+d, want -2 rows %+d", before.Rows, after.Rows,
			int64(after.ResidentBytes)-int64(before.ResidentBytes), wantResident)
	}
	assertOpenRequestScan(t, f.machine, nil)
	return l, l.head(head.Key), terminal
}

func TestOpenRequestScanRejectsOutOfBoundRequests(t *testing.T) {
	f := newRequestLedgerMachineFixture(t, openScanCapacity)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	identity := f.machine.options.RequestLedgerRange.Identity
	wrong := identity
	wrong[0] ^= 0xff
	invalid := openScanKey(1)
	invalid.Scope = 0
	for name, call := range map[string]func() error{
		"zero identity": func() error {
			_, err := f.machine.ScanOpenRequestHeads(requestledger.Digest{}, requestledger.RequestKey{}, 1, 1)
			return err
		},
		"foreign identity": func() error {
			_, err := f.machine.ScanOpenRequestHeads(wrong, requestledger.RequestKey{}, 1, 1)
			return err
		},
		"invalid cursor": func() error {
			_, err := f.machine.ScanOpenRequestHeads(identity, invalid, 1, 1)
			return err
		},
		"zero limit": func() error {
			_, err := f.machine.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 0, 1)
			return err
		},
		"limit above cap": func() error {
			_, err := f.machine.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, MaxOpenRequestScanRows+1, 1)
			return err
		},
		"zero applied floor": func() error {
			_, err := f.machine.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 0)
			return err
		},
	} {
		if err := call(); !errors.Is(err, ErrRequestLedgerRead) {
			t.Fatalf("%s: err=%v, want ErrRequestLedgerRead", name, err)
		}
	}
	behind := f.machine.Published().Applied + 1
	if _, err := f.machine.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, behind); !errors.Is(err, ErrReadBehind) {
		t.Fatalf("scan above applied: err=%v, want ErrReadBehind", err)
	}
	if f.machine.poison.Load() != nil {
		t.Fatal("caller-side refusal poisoned the machine")
	}
	plain := newMachineFixture(t)
	if _, err := plain.machine.InstallSnapshot(plain.bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err := plain.machine.ScanOpenRequestHeads(identity, requestledger.RequestKey{}, 1, 1); !errors.Is(err, ErrWrongBinding) {
		t.Fatalf("scan on a group without a ledger range: err=%v, want ErrWrongBinding", err)
	}
}

// TestOpenRequestIndexIsExactPerLedgerRange splits the home space between two
// ledger groups. Each group indexes exactly the open heads it owns, refuses
// the other's range identity, and refuses an index row outside its range.
func TestOpenRequestIndexIsExactPerLedgerRange(t *testing.T) {
	boundary := requestledger.LedgerHome{0x80}
	low := newRequestLedgerMachineFixtureForRange(t, openScanCapacity,
		RequestLedgerRange{End: boundary, Identity: requestledger.Digest{0xa1}})
	high := newRequestLedgerMachineFixtureForRange(t, openScanCapacity,
		RequestLedgerRange{Start: boundary, Identity: requestledger.Digest{0xa2}})
	ledgers := [2]*openScanLedger{}
	keys := [2][]requestledger.RequestKey{}
	for index, f := range []machineFixture{low, high} {
		if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
			t.Fatal(err)
		}
		ledgers[index] = newOpenScanLedger(t, f)
	}
	for request := 1; len(keys[0]) < 3 || len(keys[1]) < 3; request++ {
		key := openScanKey(byte(request))
		home, err := requestledger.Home(key)
		if err != nil {
			t.Fatal(err)
		}
		side := 0
		if bytes.Compare(home[:], boundary[:]) >= 0 {
			side = 1
		}
		if len(keys[side]) == 3 {
			continue
		}
		ledgers[side].create(openScanSealedHead(t, key))
		keys[side] = append(keys[side], key)
	}
	for side, l := range ledgers {
		assertOpenRequestScan(t, l.machine, expectedOpenRequests(t, l, keys[side]))
		other := ledgers[1-side].machine.options.RequestLedgerRange.Identity
		if _, err := l.machine.ScanOpenRequestHeads(other, requestledger.RequestKey{}, 1, 1); !errors.Is(err, ErrRequestLedgerRead) {
			t.Fatalf("range %d served the other range's identity: %v", side, err)
		}
	}

	// A row for a home outside the range is refused at reopen even when the
	// state accounting is made to agree with it.
	foreign, _ := requestledger.AppendOpenRequestKey(nil, keys[1][0])
	persistOpenScanRow(t, ledgers[0], newTransactionPut(foreign, requestLedgerOpenRequestValue[:]), 1)
	if _, err := Open(low.binding, low.bootstrap, low.system, UserTable{Name: "docs", Target: low.user},
		low.log, low.machine.options); err == nil {
		t.Fatal("reopen accepted an open-request row outside the ledger range")
	}
}

// persistOpenScanRow writes one raw system row with ledger accounting moved
// by rows*OpenRequestResidentBytes, so only the index cross-check can fail.
func persistOpenScanRow(t *testing.T, l *openScanLedger, row transactionRowMutation, rows int64) {
	t.Helper()
	l.applied++
	next := l.machine.nextState(normalMeta(l.applied), RecordNormal,
		normalEntryDigest(normalMeta(l.applied), []byte("open-request corruption")))
	next.RequestLedgerRows = uint64(int64(next.RequestLedgerRows) + rows)
	next.RequestLedgerResidentBytes = uint64(int64(next.RequestLedgerResidentBytes) +
		rows*requestledger.OpenRequestResidentBytes)
	if err := l.machine.persistTransitionRows(next, nil,
		commandPlan{dataChainDigest: next.DataChainDigest}, []transactionRowMutation{row}); err != nil {
		t.Fatal(err)
	}
}

func TestOpenRequestIndexCorruptionFailsReopenAndScan(t *testing.T) {
	for _, test := range []struct {
		name string
		row  func(key requestledger.RequestKey) (transactionRowMutation, int64)
	}{
		{"missing row", func(key requestledger.RequestKey) (transactionRowMutation, int64) {
			raw, _ := requestledger.AppendOpenRequestKey(nil, key)
			return newTransactionDelete(raw), -1
		}},
		{"row without head", func(requestledger.RequestKey) (transactionRowMutation, int64) {
			raw, _ := requestledger.AppendOpenRequestKey(nil, openScanKey(0xee))
			return newTransactionPut(raw, requestLedgerOpenRequestValue[:]), 1
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newRequestLedgerMachineFixture(t, openScanCapacity)
			if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
				t.Fatal(err)
			}
			l := newOpenScanLedger(t, f)
			key := openScanKey(0x11)
			l.create(openScanSealedHead(t, key))
			row, rows := test.row(key)
			persistOpenScanRow(t, l, row, rows)
			_, err := Open(f.binding, f.bootstrap, f.system, UserTable{Name: "docs", Target: f.user},
				f.log, f.machine.options)
			if !errors.Is(err, ErrStateCorrupt) || !strings.Contains(err.Error(), "open-request index image") {
				t.Fatalf("reopen err=%v, want open-request index image corruption", err)
			}
			if rows > 0 {
				// The live machine reaches the orphan row through the scan
				// and fails closed rather than serving it.
				if _, err := f.machine.ScanOpenRequestHeads(f.machine.options.RequestLedgerRange.Identity,
					requestledger.RequestKey{}, MaxOpenRequestScanRows, 1); !errors.Is(err, ErrStateCorrupt) {
					t.Fatalf("scan over an orphan row err=%v", err)
				}
			}
		})
	}
	// A malformed value is refused by the snapshot artifact grammar too.
	raw, _ := requestledger.AppendOpenRequestKey(nil, openScanKey(0x12))
	for _, value := range [][]byte{{0}, {2}, {1, 1}} {
		if requestledger.ValidOpenRequestValue(value) {
			t.Fatalf("value %x accepted", value)
		}
	}
	if _, _, err := requestledger.OpenOpenRequestKey(raw[:len(raw)-1]); err == nil {
		t.Fatal("truncated key accepted")
	}
}

func TestOpenRequestScanSurvivesSnapshotTransfer(t *testing.T) {
	f := newRequestLedgerMachineFixture(t, openScanCapacity)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	l := newOpenScanLedger(t, f)
	var keys []requestledger.RequestKey
	for index := 0; index < 3; index++ {
		key := openScanKey(byte(0x30 + index))
		l.create(openScanSealedHead(t, key))
		keys = append(keys, key)
	}
	planningKey := openScanKey(0x3f)
	l.create(openScanPlanningHead(t, planningKey))
	keys = append(keys, planningKey)
	want := expectedOpenRequests(t, l, keys)

	readSnapshot, err := f.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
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
	// The staged system table uses the ledger fixture's own limits.
	systemFile, err := os.OpenFile(filepath.Join(stageRoot, "system.vdb"), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = systemFile.Close() })
	systemTable, err := durable.Create(systemFile, durable.Options{
		OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes,
		MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
		MaxBatchBytes:     128 << 20, ResidentBytes: 192 << 20,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = systemTable.Close() })
	system := systemTargetOf(systemTable)
	user := createTargetAt(t, stageRoot, "user", durable.Options{})
	stage, err := NewSnapshotArtifactStage(manifest, system, user, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stage.Receive(bytes.NewReader(artifact.Bytes()), func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	stageLog, err := durable.NewTxnLog(stageRoot, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stageLog.Close() })
	options := f.machine.options
	staged, err := stage.OpenCandidate(f.bootstrap, stageLog, options)
	if err != nil {
		t.Fatal(err)
	}
	assertOpenRequestScan(t, staged, want)
	if got, wantUsage := openScanUsage(t, staged), openScanUsage(t, f.machine); got != wantUsage {
		t.Fatalf("staged usage=%+v, want %+v", got, wantUsage)
	}
}

// restartCapacityRun creates a planning head A, expires it, fills the freed
// capacity with a sealed head B, then restarts A. It returns the usage just
// before the restart, the restart completion, the exact ordinary capacity the
// restart needs, and the fixture.
func restartCapacityRun(t *testing.T, capacity uint64) (RequestLedgerUsage, RequestLedgerCompletionResult, uint64, machineFixture) {
	t.Helper()
	f := newRequestLedgerMachineFixture(t, capacity)
	if _, err := f.machine.InstallSnapshot(f.bootstrap); err != nil {
		t.Fatal(err)
	}
	l := newOpenScanLedger(t, f)
	key := openScanKey(0x71)
	planning := l.create(openScanPlanningHead(t, key))
	home, _ := requestledger.Home(key)
	expiry, err := requestledger.NewPlanningExpiryRequest(planning, l.applied+1)
	if err != nil {
		t.Fatal(err)
	}
	expiryRaw, _ := requestledger.AppendPlanningExpiryRequest(nil, expiry)
	if completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationExpirePlanning, ExpectedRevision: planning.Revision,
		Revision: planning.Revision + 1, KeyDigest: planning.KeyDigest,
		RequestDigest: planning.RequestDigest, PlanRoot: planning.PlanRoot,
		SubjectDigest: expiry.PlanBuildID, Home: home, Payload: expiryRaw,
	}); completion.ResultCode != ResultApplied {
		t.Fatalf("expire completion=%+v", completion)
	}
	l.create(openScanSealedHead(t, openScanKey(0x72)))
	expired := l.head(key)
	restart, err := requestledger.NewPlanningRestartRequest(expired, l.applied+1,
		l.applied+1+expired.PlanningLeaseSpan, requestledger.Digest{0x98})
	if err != nil {
		t.Fatal(err)
	}
	next, err := requestledger.RestartPlanning(expired, restart, expired.Revision+1)
	if err != nil {
		t.Fatal(err)
	}
	beforeReserved, ok := requestLedgerReservedBytes(expired, requestLedgerMaterialized{})
	afterReserved, ok2 := requestLedgerReservedBytes(next, requestLedgerMaterialized{})
	if !ok || !ok2 || afterReserved < beforeReserved {
		t.Fatal("restart reservation")
	}
	usage := openScanUsage(t, f.machine)
	needed := usage.ResidentBytes + usage.ReservedBytes + (afterReserved - beforeReserved) +
		requestledger.PlanningExpiryReservationBytes
	restartRaw, _ := requestledger.AppendPlanningRestartRequest(nil, restart)
	completion := l.apply(requestledger.Command{
		Operation: requestledger.OperationRestartPlanning, ExpectedRevision: expired.Revision,
		Revision: expired.Revision + 1, KeyDigest: expired.KeyDigest,
		RequestDigest: expired.RequestDigest, PlanRoot: expired.PlanRoot,
		SubjectDigest: restart.NextPlanBuildID, Home: home, Payload: restartRaw,
	})
	return usage, completion, needed, f
}

// TestRestartPlanningAdmitsItsExpiryRowUnderCapacity proves the restart
// capacity check counts the planning-expiry row it re-inserts: with ordinary
// capacity one byte short of the restored page reservation plus that row,
// Restart is a durable conflict that changes nothing; with exactly enough it
// applies and the image reopens against the same capacity.
func TestRestartPlanningAdmitsItsExpiryRowUnderCapacity(t *testing.T) {
	const cleanup = 1 << 20 // newRequestLedgerMachineFixture's cleanup reserve
	_, measured, needed, _ := restartCapacityRun(t, openScanCapacity)
	if measured.ResultCode != ResultApplied {
		t.Fatalf("unconstrained restart completion=%+v", measured)
	}
	short, completion, shortNeeded, f := restartCapacityRun(t, needed-1+cleanup)
	after := openScanUsage(t, f.machine)
	if shortNeeded != needed || completion.ResultCode != ResultRequestLedgerConflict || after != short {
		t.Fatalf("restart one byte short completion=%+v usage %+v -> %+v", completion, short, after)
	}
	_, completion, exactNeeded, f := restartCapacityRun(t, needed+cleanup)
	after = openScanUsage(t, f.machine)
	if exactNeeded != needed || completion.ResultCode != ResultApplied ||
		after.ResidentBytes+after.ReservedBytes != needed {
		t.Fatalf("restart at capacity completion=%+v usage=%+v needed=%d", completion, after, needed)
	}
	reopenOpenScanMachine(t, f, f.machine.options)
}
