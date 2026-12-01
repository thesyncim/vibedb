package replicatedstate

import (
	"bytes"
	"errors"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// acquireScanPins acquires count active pins homed on group plus one pin on
// a second group, and returns the first group's records in PinID order.
func acquireScanPins(
	t *testing.T,
	machine *Machine,
	binding Binding,
	group executionpin.ID,
	count int,
) (records []executionpin.Record, other executionpin.Record, next uint64) {
	t.Helper()
	sequence := uint64(2)
	for index := 0; index < count; index++ {
		pinBinding := executionPinTestBinding()
		pinBinding.LedgerHomeGroup = group
		pinBinding.RequestKey = testExecutionPinRequestKey(byte(0x40 + index))
		_, record := acquireActivePinForReopen(t, machine, binding, sequence, pinBinding)
		records = append(records, record)
		sequence++
	}
	otherBinding := executionPinTestBinding()
	otherBinding.LedgerHomeGroup = group
	otherBinding.LedgerHomeGroup[1] ^= 0xff
	_, other = acquireActivePinForReopen(t, machine, binding, sequence, otherBinding)
	slices.SortFunc(records, func(left, right executionpin.Record) int {
		return bytes.Compare(left.PinID[:], right.PinID[:])
	})
	return records, other, sequence + 1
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
	store := newPersistentSessionLifecycleStore(t, 16)
	defer store.close(t)
	if _, err := store.machine.InstallSnapshot(store.bootstrap); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, store.machine, 2, executionPinSessionPrototype(store.binding, id128(0xd0)))
	group := executionPinTestBinding().LedgerHomeGroup
	records, other, sequence := acquireScanPins(t, store.machine, store.binding, group, 5)
	assertActivePinScan(t, store.machine, group, records)
	assertActivePinScan(t, store.machine, other.Binding.LedgerHomeGroup, []executionpin.Record{other})

	// Release the middle pin. The scan must skip it and still resume across
	// its former position.
	released := records[2]
	acquire, ok := released.AcquireCertificate()
	if !ok {
		t.Fatal("released pin has no acquire certificate")
	}
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquire)
	if err != nil {
		t.Fatal(err)
	}
	release := executionPinCommand(store.binding, id128(0xd0), 2, sequence, executionpin.Command{
		Operation: executionpin.OperationRelease, Binding: released.Binding, PinID: released.PinID,
		AuthorityNode: executionpin.ID(id128(0xd0)), AuthorityGeneration: 7,
		ExpectedController: released.Controller, ExpectedControllerEpoch: released.ControllerEpoch,
		ExpectedLeaseAppliedThrough: released.LeaseAppliedThrough,
		ExpectedLeaseRevision:       released.LeaseRevision,
		PrepareTerminalDigest:       executionpin.Digest{0x77},
		AcquireCertificateDigest:    acquireDigest,
	})
	if _, err = store.machine.ApplyNormal(normalMeta(sequence+1), release); err != nil {
		t.Fatal(err)
	}
	if outer, proof := openExecutionPinProof(t, store.machine, release); outer.ResultCode != ResultApplied ||
		proof.Status != executionpin.StatusReleased {
		t.Fatalf("release outcome=%+v proof=%+v", outer, proof)
	}
	active := slices.Delete(slices.Clone(records), 2, 3)
	assertActivePinScan(t, store.machine, group, active)
	if page, err := store.machine.ScanActiveExecutionPins(group, released.PinID, 1, 1); err != nil ||
		len(page.Records) != 1 || page.Records[0] != active[2] {
		t.Fatalf("resume from a released cursor = %+v, %v", page, err)
	}

	for restart := 0; restart < 2; restart++ {
		store.reopen(t)
		assertActivePinScan(t, store.machine, group, active)
		assertActivePinScan(t, store.machine, other.Binding.LedgerHomeGroup, []executionpin.Record{other})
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
	fixture := newMachineFixture(t)
	if _, err := fixture.machine.InstallSnapshot(fixture.bootstrap); err != nil {
		t.Fatal(err)
	}
	applySessionOpen(t, fixture.machine, 2, executionPinSessionPrototype(fixture.binding, id128(0xd0)))
	group := executionPinTestBinding().LedgerHomeGroup
	records, other, _ := acquireScanPins(t, fixture.machine, fixture.binding, group, 3)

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
	system := systemTargetOf(createTargetAt(t, stageRoot, "system", durable.Options{}).Collection)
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
	staged, err := stage.OpenCandidate(fixture.bootstrap, stageLog, machineOptionsFor(user))
	if err != nil {
		t.Fatal(err)
	}
	assertActivePinScan(t, staged, group, records)
	assertActivePinScan(t, staged, other.Binding.LedgerHomeGroup, []executionpin.Record{other})
}
