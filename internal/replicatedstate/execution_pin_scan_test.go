package replicatedstate

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/store/durable"
)

// scanPin is one Create-acquired pin and the head its request was created
// with.
type scanPin struct {
	record executionpin.Record
	head   requestledger.HeadRecord
}

// acquireScanPins creates count Sealed requests on m's ledger-home group, each
// acquiring its pin in its Create entry, and returns them in PinID order.
func acquireScanPins(t *testing.T, m *homeLedgerMachine, count int) []scanPin {
	t.Helper()
	var pins []scanPin
	for index := 0; index < count; index++ {
		head, binding := lifetimeLedgerHead(t, m.fixture, uint16(0x40+index))
		code, pinID := m.createAcquire(head, binding, 1_000_000_000)
		record, found, err := m.fixture.machine.LookupExecutionPin(pinID)
		if code != ResultApplied || err != nil || !found {
			t.Fatalf("pin %d: create-acquire %d found=%t err=%v", index, code, found, err)
		}
		pins = append(pins, scanPin{record: record, head: head})
	}
	slices.SortFunc(pins, func(left, right scanPin) int {
		return bytes.Compare(left.record.PinID[:], right.record.PinID[:])
	})
	return pins
}

func scanPinRecords(pins []scanPin) []executionpin.Record {
	records := make([]executionpin.Record, len(pins))
	for index, pin := range pins {
		records[index] = pin.record
	}
	return records
}

// otherScanGroup is a ledger-home group no pin of the fixture is homed on.
func (m *homeLedgerMachine) otherScanGroup() executionpin.ID {
	group := executionpin.ID(m.fixture.binding.GroupID)
	group[1] ^= 0xff
	return group
}

// drainActivePinScan pages one group to completion with limit and checks
// that every page is bounded, resumable from its cursor, and in order.
func drainActivePinScan(
	t *testing.T,
	machine *Machine,
	group executionpin.ID,
	limit int,
) []executionpin.Record {
	t.Helper()
	var all []executionpin.Record
	var after executionpin.PinID
	for pages := 0; ; pages++ {
		if pages > 64 {
			t.Fatal("active-pin scan did not terminate")
		}
		page, err := machine.ScanActiveExecutionPins(group, after, limit, 1)
		if err != nil {
			t.Fatal(err)
		}
		if len(page.Records) > limit ||
			!ValidExecutionPinScanPage(group, after, limit, page.Records, page.Next) ||
			page.Fence.Applied == 0 {
			t.Fatalf("invalid page after %x: %d records next=%x fence=%+v",
				after, len(page.Records), page.Next, page.Fence)
		}
		all = append(all, page.Records...)
		if page.Next == (executionpin.PinID{}) {
			return all
		}
		after = page.Next
	}
}

func assertActivePinScan(
	t *testing.T,
	machine *Machine,
	group executionpin.ID,
	want []executionpin.Record,
) {
	t.Helper()
	for _, limit := range []int{1, 2, 3, len(want), len(want) + 1, MaxExecutionPinActiveScanRows} {
		if limit <= 0 {
			continue
		}
		got := drainActivePinScan(t, machine, group, limit)
		if !slices.Equal(got, want) {
			t.Fatalf("limit %d scanned %d pins, want %d", limit, len(got), len(want))
		}
		for _, record := range got {
			key, keyDigest, err := replication.ExecutionPinRequestKey(record.Binding)
			if err != nil || !key.Valid() || keyDigest == ([32]byte{}) {
				t.Fatalf("scanned pin %x has no usable request key: %v", record.PinID, err)
			}
		}
	}
}

func TestActiveExecutionPinScanIsBoundedResumableExactAndDurable(t *testing.T) {
	m := newHomeLedgerMachineWithCapacity(t, 1<<40)
	pins := acquireScanPins(t, m, 5)
	group := pins[0].record.Binding.LedgerHomeGroup
	records := scanPinRecords(pins)
	assertActivePinScan(t, m.fixture.machine, group, records)
	assertActivePinScan(t, m.fixture.machine, m.otherScanGroup(), nil)

	// The middle request ends: its terminal entry releases and deletes its
	// pin. The scan must skip it and still resume across its former
	// position.
	released := pins[2]
	head, continuation := m.advanceToTerminalStage(released.head)
	script := newTerminalScript(t, m, head, continuation, released.record, m.next)
	terminal := homeLedgerOuter(t, m.fixture, m.next, homeLedgerPinNode, script.fused)
	m.applyAt(m.next, raftmodel.EntryStamp{}, terminal)
	if result := m.completion(terminal); result.ResultCode != ResultApplied {
		t.Fatalf("terminal %+v", result)
	}
	if _, found, err := m.fixture.machine.LookupExecutionPin(released.record.PinID); err != nil || found {
		t.Fatalf("released pin found=%t err=%v", found, err)
	}
	active := slices.Delete(slices.Clone(records), 2, 3)
	assertActivePinScan(t, m.fixture.machine, group, active)
	if page, err := m.fixture.machine.ScanActiveExecutionPins(group, released.record.PinID, 1, 1); err != nil ||
		len(page.Records) != 1 || page.Records[0] != active[2] {
		t.Fatalf("resume from a released cursor = %+v, %v", page, err)
	}

	for restart := 0; restart < 2; restart++ {
		reopened := m.reopened()
		assertActivePinScan(t, reopened, group, active)
		assertActivePinScan(t, reopened, m.otherScanGroup(), nil)
	}
}

func TestActiveExecutionPinScanRejectsOutOfBoundRequests(t *testing.T) {
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	group := executionPinTestBinding().LedgerHomeGroup
	for name, call := range map[string]func() error{
		"zero group": func() error {
			_, err := fixture.machine.ScanActiveExecutionPins(executionpin.ID{}, executionpin.PinID{}, 1, 1)
			return err
		},
		"zero limit": func() error {
			_, err := fixture.machine.ScanActiveExecutionPins(group, executionpin.PinID{}, 0, 1)
			return err
		},
		"limit above cap": func() error {
			_, err := fixture.machine.ScanActiveExecutionPins(group, executionpin.PinID{}, MaxExecutionPinActiveScanRows+1, 1)
			return err
		},
		"zero applied floor": func() error {
			_, err := fixture.machine.ScanActiveExecutionPins(group, executionpin.PinID{}, 1, 0)
			return err
		},
	} {
		if err := call(); !errors.Is(err, ErrExecutionPinStateCorrupt) {
			t.Fatalf("%s: err=%v, want ErrExecutionPinStateCorrupt", name, err)
		}
	}
	behind := fixture.machine.Published().Applied + 1
	if _, err := fixture.machine.ScanActiveExecutionPins(group, executionpin.PinID{}, 1, behind); !errors.Is(err, ErrReadBehind) {
		t.Fatalf("scan above applied: err=%v, want ErrReadBehind", err)
	}
	if fixture.machine.poison.Load() != nil {
		t.Fatal("caller-side refusal poisoned the machine")
	}
}

func TestActiveExecutionPinScanSurvivesSnapshotTransfer(t *testing.T) {
	m := newHomeLedgerMachineWithCapacity(t, 1<<40)
	fixture := m.fixture
	pins := acquireScanPins(t, m, 3)
	group := pins[0].record.Binding.LedgerHomeGroup
	records := scanPinRecords(pins)

	readSnapshot, err := fixture.machine.Snapshot("docs")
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
	system := systemTargetOf(createTargetAt(t, stageRoot, "ledger-system", durable.Options{
		OpaqueValues: true, MaxDocumentBytes: requestledger.MaxCommandBytes,
		MaxBatchDocuments: requestledger.MaxAckGCDeleteRows + 8,
		MaxBatchBytes:     128 << 20, ResidentBytes: 192 << 20,
	}).Table)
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
	staged, err := stage.OpenCandidate(fixture.bootstrap, stageLog, fixture.machine.options)
	if err != nil {
		t.Fatal(err)
	}
	assertActivePinScan(t, staged, group, records)
	assertActivePinScan(t, staged, m.otherScanGroup(), nil)
}
