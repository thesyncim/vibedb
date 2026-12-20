package distributedtxn

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"math"
	"testing"
)

func interactiveTestRecord() InteractiveCoordinatorRecord {
	return InteractiveCoordinatorRecord{
		ID: testID(), LeaseNanos: 5_000_000_000, Participants: []uint64{3, 9, 1 << 40},
	}
}

func interactiveTestBegin(t testing.TB, record InteractiveCoordinatorRecord) ReplicatedCommand {
	t.Helper()
	payload, err := AppendInteractiveCoordinator(nil, record)
	if err != nil {
		t.Fatal(err)
	}
	return fencedReplicatedTestCommand(ReplicatedCommand{
		Role: ReplicatedRoleCoordinator, Operation: ReplicatedBeginInteractiveCoordinator,
		ID: record.ID, PayloadKind: ReplicatedPayloadInteractiveCoordinator, Payload: payload,
	})
}

func resealInteractive(raw []byte) {
	binary.LittleEndian.PutUint32(raw[len(raw)-4:], crc32.Checksum(raw[:len(raw)-4], castagnoli))
}

func TestInteractiveCoordinatorCodesAreFrozen(t *testing.T) {
	if ReplicatedBeginInteractiveCoordinator != 23 ||
		ReplicatedHeartbeatInteractiveCoordinator != 24 ||
		ReplicatedPushAbortCoordinator != 25 ||
		ReplicatedPayloadInteractiveCoordinator != 7 {
		t.Fatalf("operation codes %d/%d/%d payload kind %d",
			ReplicatedBeginInteractiveCoordinator, ReplicatedHeartbeatInteractiveCoordinator,
			ReplicatedPushAbortCoordinator, ReplicatedPayloadInteractiveCoordinator)
	}
	if MaxInteractiveCoordinatorRecordBytes != MaxReplicatedCommandBytes-180 {
		t.Fatalf("interactive record bound %d", MaxInteractiveCoordinatorRecordBytes)
	}
}

func TestInteractiveCoordinatorRoundTripAndExpiry(t *testing.T) {
	record := interactiveTestRecord()
	raw, err := AppendInteractiveCoordinator(nil, record)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != InteractiveCoordinatorRecordBytes(3) || !bytes.Equal(raw[:4], []byte("VTCI")) {
		t.Fatalf("record bytes %d %q", len(raw), raw[:4])
	}
	view, err := OpenInteractiveCoordinator(raw)
	if err != nil {
		t.Fatal(err)
	}
	if view.ID() != record.ID || view.LeaseNanos() != record.LeaseNanos || view.ExpiryWall() != 0 ||
		view.ParticipantCount() != 3 || view.Participant(0) != 3 || view.Participant(2) != 1<<40 ||
		!bytes.Equal(view.Bytes(), raw) || cap(view.Bytes()) != len(raw) {
		t.Fatalf("view mismatch")
	}
	before := view.Digest()
	if err := SetInteractiveCoordinatorExpiry(raw, 77); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenInteractiveCoordinator(raw)
	if err != nil || reopened.ExpiryWall() != 77 || reopened.Digest() != before {
		t.Fatalf("expiry rewrite err=%v expiry=%d stable=%v", err, reopened.ExpiryWall(), reopened.Digest() == before)
	}
	record.ExpiryWall = 77
	direct, err := AppendInteractiveCoordinator(nil, record)
	if err != nil || !bytes.Equal(direct, raw) {
		t.Fatalf("in-place expiry differs from a direct encoding: %v", err)
	}
	if InteractiveCoordinatorExpiry(10, 5) != 15 ||
		InteractiveCoordinatorExpiry(math.MaxInt64-1, 5) != math.MaxInt64 ||
		InteractiveCoordinatorExpiry(1, math.MaxUint64) != math.MaxInt64 {
		t.Fatal("expiry does not saturate")
	}
	if allocations := testing.AllocsPerRun(100, func() {
		opened, openErr := OpenInteractiveCoordinator(raw)
		if openErr != nil || opened.Participant(1) != 9 {
			panic(openErr)
		}
	}); allocations != 0 {
		t.Fatalf("open allocations = %v", allocations)
	}
	buffer := make([]byte, 0, len(raw))
	if allocations := testing.AllocsPerRun(100, func() {
		var appendErr error
		buffer, appendErr = AppendInteractiveCoordinator(buffer[:0], record)
		if appendErr != nil {
			panic(appendErr)
		}
	}); allocations != 0 {
		t.Fatalf("append allocations = %v", allocations)
	}
}

func TestInteractiveCoordinatorRejectsNonCanonical(t *testing.T) {
	for name, record := range map[string]InteractiveCoordinatorRecord{
		"zero lease":   {ID: testID(), LeaseNanos: 0, Participants: []uint64{1}},
		"no members":   {ID: testID(), LeaseNanos: 1},
		"zero id":      {LeaseNanos: 1, Participants: []uint64{1}},
		"unsorted":     {ID: testID(), LeaseNanos: 1, Participants: []uint64{4, 2}},
		"duplicate":    {ID: testID(), LeaseNanos: 1, Participants: []uint64{4, 4}},
		"negative exp": {ID: testID(), LeaseNanos: 1, ExpiryWall: -1, Participants: []uint64{1}},
	} {
		if _, err := AppendInteractiveCoordinator(nil, record); err == nil {
			t.Fatalf("%s: append accepted", name)
		}
	}
	valid, err := AppendInteractiveCoordinator(nil, interactiveTestRecord())
	if err != nil {
		t.Fatal(err)
	}
	mutate := map[string]func([]byte) []byte{
		"bad crc":      func(raw []byte) []byte { raw[len(raw)-1] ^= 1; return raw },
		"bad magic":    func(raw []byte) []byte { raw[3] = 'X'; resealInteractive(raw); return raw },
		"reserved":     func(raw []byte) []byte { raw[6] = 1; resealInteractive(raw); return raw },
		"zero lease":   func(raw []byte) []byte { clear(raw[24:32]); resealInteractive(raw); return raw },
		"negative exp": func(raw []byte) []byte { raw[39] = 0x80; resealInteractive(raw); return raw },
		"count high": func(raw []byte) []byte {
			binary.LittleEndian.PutUint32(raw[40:44], 4)
			resealInteractive(raw)
			return raw
		},
		"unsorted": func(raw []byte) []byte {
			binary.LittleEndian.PutUint64(raw[52:60], 1)
			resealInteractive(raw)
			return raw
		},
		"duplicate": func(raw []byte) []byte {
			binary.LittleEndian.PutUint64(raw[52:60], 3)
			resealInteractive(raw)
			return raw
		},
		"trailing": func(raw []byte) []byte {
			raw = append(raw, 0, 0, 0, 0)
			resealInteractive(raw)
			return raw
		},
	}
	for name, change := range mutate {
		raw := change(bytes.Clone(valid))
		if _, err := OpenInteractiveCoordinator(raw); err == nil {
			t.Fatalf("%s: open accepted", name)
		}
	}
	if _, err := OpenInteractiveCoordinator(make([]byte, MaxInteractiveCoordinatorRecordBytes+1)); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("oversized record error = %v", err)
	}
}

func TestInteractiveCoordinatorCommands(t *testing.T) {
	record := interactiveTestRecord()
	begin := interactiveTestBegin(t, record)
	raw, err := AppendReplicatedCommand(nil, begin)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateReplicatedCommand(raw); err != nil {
		t.Fatal(err)
	}
	view, err := OpenReplicatedCommand(raw)
	if err != nil || view.Operation != ReplicatedBeginInteractiveCoordinator ||
		!bytes.Equal(view.Payload, begin.Payload) {
		t.Fatalf("begin view err=%v", err)
	}
	for _, operation := range []ReplicatedOperation{
		ReplicatedHeartbeatInteractiveCoordinator, ReplicatedPushAbortCoordinator,
	} {
		command := fencedReplicatedTestCommand(ReplicatedCommand{
			Role: ReplicatedRoleCoordinator, Operation: operation, ID: record.ID,
			ExpectedRevision: 3, PayloadKind: ReplicatedPayloadNone,
		})
		encoded, err := AppendReplicatedCommand(nil, command)
		if err != nil {
			t.Fatalf("operation %d: %v", operation, err)
		}
		if err := ValidateReplicatedCommand(encoded); err != nil {
			t.Fatalf("operation %d validate: %v", operation, err)
		}
		command.ExpectedRevision = 0
		if _, err := AppendReplicatedCommand(nil, command); err == nil {
			t.Fatalf("operation %d accepted a creation revision", operation)
		}
	}

	refused := map[string]func(*ReplicatedCommand){
		"revision":   func(c *ReplicatedCommand) { c.ExpectedRevision = 1 },
		"other id":   func(c *ReplicatedCommand) { c.ID[0] ^= 1 },
		"kind":       func(c *ReplicatedCommand) { c.PayloadKind = ReplicatedPayloadCoordinator },
		"no payload": func(c *ReplicatedCommand) { c.Payload = nil },
		"target": func(c *ReplicatedCommand) {
			c.Target.CoordinatorAllocation = 1
		},
		"commit timestamp": func(c *ReplicatedCommand) { c.CommitTimestamp.WallTime = 1 },
		"expiry": func(c *ReplicatedCommand) {
			c.Payload = bytes.Clone(c.Payload)
			if err := SetInteractiveCoordinatorExpiry(c.Payload, 9); err != nil {
				t.Fatal(err)
			}
		},
	}
	for name, change := range refused {
		command := interactiveTestBegin(t, record)
		change(&command)
		if _, err := AppendReplicatedCommand(nil, command); err == nil {
			t.Fatalf("%s: begin accepted", name)
		}
	}
}

func TestInteractiveCoordinatorParticipantsBoundedByCommandBytes(t *testing.T) {
	most := (MaxInteractiveCoordinatorRecordBytes - InteractiveCoordinatorRecordBytes(0)) / 8
	participants := make([]uint64, most)
	for i := range participants {
		participants[i] = uint64(i + 1)
	}
	record := InteractiveCoordinatorRecord{ID: testID(), LeaseNanos: 1, Participants: participants}
	raw, err := AppendReplicatedCommand(nil, interactiveTestBegin(t, record))
	if err != nil {
		t.Fatalf("largest begin (%d participants): %v", most, err)
	}
	if len(raw) > MaxReplicatedCommandBytes {
		t.Fatalf("largest begin is %d bytes", len(raw))
	}
	if err := ValidateReplicatedCommand(raw); err != nil {
		t.Fatal(err)
	}
	record.Participants = append(participants, uint64(most+1))
	if _, err := AppendInteractiveCoordinator(nil, record); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("one participant past the command bound: %v", err)
	}
}

func FuzzOpenInteractiveCoordinator(f *testing.F) {
	seed, err := AppendInteractiveCoordinator(nil, interactiveTestRecord())
	if err != nil {
		f.Fatal(err)
	}
	f.Add(seed)
	f.Fuzz(func(t *testing.T, raw []byte) {
		view, err := OpenInteractiveCoordinator(raw)
		if err != nil {
			return
		}
		participants := make([]uint64, view.ParticipantCount())
		for i := range participants {
			participants[i] = view.Participant(i)
		}
		again, err := AppendInteractiveCoordinator(nil, InteractiveCoordinatorRecord{
			ID: view.ID(), LeaseNanos: view.LeaseNanos(), ExpiryWall: view.ExpiryWall(),
			Participants: participants,
		})
		if err != nil || !bytes.Equal(again, raw) {
			t.Fatalf("accepted input has a second encoding: %v", err)
		}
	})
}
