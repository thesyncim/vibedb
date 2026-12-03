package replicatedstate

// A system image whose route-gate rows (prefix 0x20, not counted by the state
// document) sort before counted ledger and execution-pin rows (0x40, 0x50)
// and that spans several chunks verifies: the per-chunk check assumes no key
// order between counted and uncounted rows.

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/routegate"
)

func TestSnapshotArtifactVerifiesRouteGateRowsBeforeCountedRowsAcrossChunks(t *testing.T) {
	r := newExecutionSessionReclaim(t)
	machine := r.fixture.machine
	topologyEpoch := r.index
	r.apply(1_000, encodeCommand(t, sessionOpenFor(gateTopologyCommand(r.fixture.binding, 1))))
	identity := routegate.Identity(sha256.Sum256([]byte("schema-drain-1")))
	bind := routegate.Binding(sha256.Sum256([]byte("physical-route-and-command-fence")))
	for i, op := range []routegate.Operation{routegate.OperationBeginExclusive, routegate.OperationReleaseExclusive} {
		gateBytes, err := routegate.AppendCommand(nil, routegate.Command{
			Operation: op, Epoch: 1, Identity: identity, Binding: bind,
		})
		if err != nil {
			t.Fatal(err)
		}
		request := gateTopologyCommand(r.fixture.binding, uint64(i+1))
		request.Kind, request.ClientEpoch, request.Batches, request.RouteGate = replication.CommandRouteGate, topologyEpoch, nil, gateBytes
		request.Fingerprint = sha256.Sum256(gateBytes)
		request.AckThrough = uint64(i + 1)
		encoded := encodeCommand(t, request)
		r.apply(1_001+int64(i), encoded)
		if completion := r.completion(encoded); completion.ResultCode != ResultRouteGate {
			t.Fatalf("route-gate step %d = %+v", i, completion)
		}
	}
	const pins = 24
	for i := 0; i < pins; i++ {
		b, p := r.lifecyclePin(byte(i + 1))
		c := id128(byte(0x30 + i))
		epoch := r.open(2_000+int64(i), c)
		cmd := executionSessionPinCommand(r.fixture.binding, c, epoch, 2, executionpin.Command{
			Operation: executionpin.OperationAcquire, Binding: b, PinID: p,
			AuthorityNode: executionpin.ID(c), AuthorityGeneration: 7,
			NextController: executionpin.ID(c), NextControllerEpoch: 1, NextLeaseExpiry: 40_000,
		})
		r.apply(3_000+int64(i), cmd)
	}
	if machine.state.ExecutionPinRecordCount != pins {
		t.Fatalf("pins %d", machine.state.ExecutionPinRecordCount)
	}
	readSnapshot, err := machine.Snapshot("docs")
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	manifest, err := WriteSnapshotArtifact(&artifact, readSnapshot, SnapshotArtifactOptions{TargetChunkBytes: MinSnapshotArtifactChunkBytes})
	if closeErr := readSnapshot.Close(); err != nil || closeErr != nil {
		t.Fatalf("write: %v %v", err, closeErr)
	}
	systemChunks := 0
	_, verr := VerifySnapshotArtifact(bytes.NewReader(artifact.Bytes()), SnapshotArtifactCallbacks{
		BeginChunk: func(cp SnapshotArtifactCheckpoint) error {
			if cp.Collection == SnapshotArtifactSystem {
				systemChunks++
			}
			return nil
		},
	})
	if verr != nil || systemChunks < 2 || manifest.Chunks < 2 {
		t.Fatalf("verify of %d system chunks (%d in all): %v", systemChunks, manifest.Chunks, verr)
	}
}

// gateTopologyCommand is a topology-class command under its own client
// identity, apart from the data and execution sessions these fixtures open.
func gateTopologyCommand(binding Binding, sequence uint64) replication.Command {
	command := topologyCommandValue(binding, sequence)
	command.ClientID = id128(0xee)
	return command
}
