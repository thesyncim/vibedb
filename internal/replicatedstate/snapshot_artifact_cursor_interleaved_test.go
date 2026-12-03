package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
)

// TestSnapshotCursorResumesAtEveryChunkWithUncountedRowsInterleaved builds a
// system image whose uncounted route-gate rows sit between counted session
// and lapse rows (before) and counted ledger and pin rows (after), spanning
// many minimum-size chunks. The artifact verifies in one pass, and resumes
// from an in-memory and from a persisted cursor at every chunk boundary to
// the same digest. A persisted cursor whose uncounted-row tally is altered
// (its digest recomputed) never resumes to success; after the system
// collection, a cursor that drops a counted row is refused at decode and one
// that adds an uncounted row (tally raised to match) cannot reach the footer.
func TestSnapshotCursorResumesAtEveryChunkWithUncountedRowsInterleaved(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	prototype := commandValue(r.fixture.binding, 1)
	dataEpoch := r.index
	r.apply(1_000, encodeCommand(t, sessionOpenFor(prototype)))
	topologyEpoch := r.index
	r.apply(1_001, encodeCommand(t, sessionOpenFor(gateTopologyCommand(r.fixture.binding, 1))))
	// Two exclusive drains, each begun and released: route-gate head and
	// result rows, all uncounted.
	for i, step := range []struct {
		op   routegate.Operation
		seed byte
	}{{routegate.OperationBeginExclusive, 1}, {routegate.OperationReleaseExclusive, 1},
		{routegate.OperationBeginExclusive, 2}, {routegate.OperationReleaseExclusive, 2}} {
		gate, err := routegate.AppendCommand(nil, routegate.Command{
			Operation: step.op, Epoch: 1,
			Identity: routegate.Identity(sha256.Sum256([]byte{'r', step.seed})),
			Binding:  routegate.Binding(sha256.Sum256([]byte{'b', step.seed})),
		})
		if err != nil {
			t.Fatal(err)
		}
		request := gateTopologyCommand(r.fixture.binding, uint64(i+1))
		request.Kind, request.ClientEpoch, request.Batches, request.RouteGate = replication.CommandRouteGate, topologyEpoch, nil, gate
		request.Fingerprint = sha256.Sum256(append([]byte{'f', byte(i)}, gate...))
		request.AckThrough = uint64(i + 1)
		encoded := encodeCommand(t, request)
		r.apply(1_002+int64(i), encoded)
		if completion := r.completion(encoded); completion.ResultCode != ResultRouteGate {
			t.Fatalf("route-gate step %d = %+v", i, completion)
		}
	}
	// Lapsing sessions: their counted lapse rows sort before everything else.
	for client := range 6 {
		r.open(2_000, id128(byte(0x10+client)))
	}
	for i := 0; i < 10; i++ {
		binding, pin := r.lifecyclePin(byte(i + 1)) // Sealed requests: counted ledger rows
		client := id128(byte(0x30 + i))
		epoch := r.open(3_000+int64(i), client)
		if i%2 == 0 { // half acquire (counted pin rows), half stay lapsing
			r.apply(4_000+int64(i), executionSessionPinCommand(r.fixture.binding, client, epoch, 2, executionpin.Command{
				Operation: executionpin.OperationAcquire, Binding: binding, PinID: pin,
				AuthorityNode: executionpin.ID(client), AuthorityGeneration: 7,
				NextController: executionpin.ID(client), NextControllerEpoch: 1, NextLeaseExpiry: 90_000,
			}))
		}
	}
	user := commandValue(r.fixture.binding, 1)
	user.ClientEpoch, user.AckThrough = dataEpoch, 1
	r.apply(4_500, encodeCommand(t, user))

	snapshot, err := r.fixture.machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	var buffer bytes.Buffer
	manifest, err := WriteSnapshotArtifact(&buffer, snapshot, SnapshotArtifactOptions{TargetChunkBytes: MinSnapshotArtifactChunkBytes})
	if closeErr := snapshot.Close(); err != nil || closeErr != nil {
		t.Fatalf("write: %v %v", err, closeErr)
	}
	artifact := buffer.Bytes()

	var checkpoints []SnapshotArtifactCheckpoint
	systemChunks, gateRows := 0, 0
	seenLedgerOrPin, gateAfterCounted := false, false
	if _, err := VerifySnapshotArtifact(bytes.NewReader(artifact), SnapshotArtifactCallbacks{
		BeginChunk: func(checkpoint SnapshotArtifactCheckpoint) error {
			if checkpoint.Collection == SnapshotArtifactSystem {
				systemChunks++
			}
			return nil
		},
		Row: func(collection SnapshotArtifactCollection, key, _ []byte) error {
			if collection != SnapshotArtifactSystem {
				return nil
			}
			if key[0] >= 0x40 && key[0] < 0x60 {
				seenLedgerOrPin = true
			}
			if key[0] >= 0x20 && key[0] < 0x30 {
				gateRows++
				gateAfterCounted = gateAfterCounted || seenLedgerOrPin
			}
			return nil
		},
		Chunk: func(checkpoint SnapshotArtifactCheckpoint, _ *SnapshotArtifactCursor) error {
			checkpoints = append(checkpoints, checkpoint)
			return nil
		},
	}); err != nil {
		t.Fatalf("verify: %v", err)
	}
	if systemChunks < 5 || gateAfterCounted || gateRows < 3 {
		t.Fatalf("fixture shape: system chunks %d, route-gate rows %d, gate rows after ledger rows %t",
			systemChunks, gateRows, gateAfterCounted)
	}
	reseal := func(raw []byte) []byte {
		digest := snapshotArtifactDigest(snapshotArtifactCursorDomain, raw[:len(raw)-sha256.Size])
		copy(raw[len(raw)-sha256.Size:], digest[:])
		return raw
	}
	add := func(raw []byte, offset int, delta int64) {
		binary.LittleEndian.PutUint64(raw[offset:offset+8],
			uint64(int64(binary.LittleEndian.Uint64(raw[offset:offset+8]))+delta))
	}
	const systemRowsOffset, uncountedTallyOffset = 56, 440
	afterSystem := 0
	for _, split := range checkpoints {
		_, cursor, err := ContinueSnapshotArtifact(bytes.NewReader(artifact[:split.EndOffset]), nil, SnapshotArtifactCallbacks{})
		if !errors.Is(err, ErrSnapshotArtifact) || cursor == nil || cursor.Offset() != split.EndOffset {
			t.Fatalf("prefix through chunk %d: cursor=%v err=%v", split.Sequence, cursor, err)
		}
		persisted, err := AppendSnapshotArtifactCursor(nil, cursor)
		if err != nil || len(persisted) < snapshotArtifactCursorFixedBytes {
			t.Fatalf("persist cursor after chunk %d: %d bytes, %v", split.Sequence, len(persisted), err)
		}
		restored, err := OpenSnapshotArtifactCursor(persisted)
		if err != nil {
			t.Fatalf("decode cursor after chunk %d: %v", split.Sequence, err)
		}
		if again, err := AppendSnapshotArtifactCursor(nil, restored); err != nil || !bytes.Equal(again, persisted) {
			t.Fatalf("cursor after chunk %d does not re-encode canonically: %v", split.Sequence, err)
		}
		for _, from := range []*SnapshotArtifactCursor{cursor, restored} {
			resumed, _, err := ContinueSnapshotArtifact(bytes.NewReader(artifact[split.EndOffset:]), from, SnapshotArtifactCallbacks{})
			if err != nil || resumed.Digest != manifest.Digest {
				t.Fatalf("resume after chunk %d (collection %d): %v", split.Sequence, split.Collection, err)
			}
		}
		forged := append([]byte(nil), persisted...)
		forged[uncountedTallyOffset]++
		if bad, err := OpenSnapshotArtifactCursor(reseal(forged)); err == nil {
			if _, _, err := ContinueSnapshotArtifact(bytes.NewReader(artifact[split.EndOffset:]), bad, SnapshotArtifactCallbacks{}); err == nil {
				t.Fatalf("a cursor with a forged tally after chunk %d resumed to success", split.Sequence)
			}
		}
		if split.Collection == SnapshotArtifactSystem {
			continue
		}
		afterSystem++
		dropped := append([]byte(nil), persisted...)
		add(dropped, systemRowsOffset, -1)
		if _, err := OpenSnapshotArtifactCursor(reseal(dropped)); err == nil {
			t.Fatalf("a cursor after chunk %d with a dropped counted row decoded", split.Sequence)
		}
		extra := append([]byte(nil), persisted...)
		add(extra, systemRowsOffset, +1)
		add(extra, uncountedTallyOffset, +1)
		if bad, err := OpenSnapshotArtifactCursor(reseal(extra)); err == nil {
			if _, _, err := ContinueSnapshotArtifact(bytes.NewReader(artifact[split.EndOffset:]), bad, SnapshotArtifactCallbacks{}); err == nil {
				t.Fatalf("a cursor after chunk %d with a forged uncounted row resumed to success", split.Sequence)
			}
		}
	}
	if afterSystem == 0 {
		t.Fatal("the fixture has no checkpoint after the system collection")
	}
}
