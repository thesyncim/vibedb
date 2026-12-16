package shardservice

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/graphwalk"
)

func packedGraphRequest() ShardRequest {
	return ShardRequest{Distribution: "services", Shard: "left", AllocationGeneration: 1, RoutingVersion: 2, OwnershipEpoch: 3, ExecutionMode: ExecutionReadOnly, ReadPolicy: ReadStrong, MaxRows: 1, MaxResultBytes: 256 << 10, GraphRead: graphwalk.Probe{Relation: 1, Source: 2, Target: 3, SchemaHash: 4, IDs: []byte{0, 0, 0, 0, 255, 255, 255, 255}}}
}

func TestGraphProbeWire(t *testing.T) {
	r := packedGraphRequest()
	frame := encodeRequest(t, &r)
	size, err := RequestFrameBytes(&r)
	if err != nil || len(frame) != size {
		t.Fatal(len(frame), size, err)
	}
	got, err := DecodeRequest(bytes.NewReader(frame))
	if err != nil || !bytes.Equal(encodeRequest(t, got), frame) {
		t.Fatal(err)
	}
	clone := cloneShardRequest(got)
	got.GraphRead.IDs[0]++
	if !bytes.Equal(clone.GraphRead.IDs, r.GraphRead.IDs) {
		t.Fatal("clone aliases request")
	}
	for _, edit := range []func(*ShardRequest){
		func(r *ShardRequest) { r.SQL = "SELECT 1" },
		func(r *ShardRequest) { r.ExecutionMode = ExecutionReadWrite },
		func(r *ShardRequest) { r.ReadPolicy = ReadStale },
		func(r *ShardRequest) { r.GraphRead.SchemaHash = 0 },
		func(r *ShardRequest) { r.GraphRead.Target = 0 },
		func(r *ShardRequest) { r.GraphRead.IDs = r.GraphRead.IDs[:7] },
		func(r *ShardRequest) { r.GraphRead.IDs = make([]byte, 4*(graphwalk.Batch+1)) },
		func(r *ShardRequest) { r.MaxRows = 0 },
	} {
		bad := r
		edit(&bad)
		if ValidateRequest(&bad) == nil {
			t.Fatalf("invalid graph request accepted %+v", bad.GraphRead)
		}
	}
	// Disallow a relation outside the uint16 domain before narrowing.
	bad := bytes.Clone(frame)
	binary.BigEndian.PutUint32(bad[len(bad)-len(r.GraphRead.IDs)-20:], 1<<16|1)
	if _, err := DecodeRequest(bytes.NewReader(bad)); err == nil {
		t.Fatal("wide relation")
	}
	var result GraphReadResult
	for _, ids := range [][]byte{nil, r.GraphRead.IDs, make([]byte, 4096)} {
		packed := encodeGraphRow(nil, ids)
		if !bytes.Equal(packed, encodeResponse(t, result.set(ids))) {
			t.Fatal("graph row differs from ordinary SQL framing")
		}
		decoded, err := DecodeResponse(bytes.NewReader(packed))
		if err != nil {
			t.Fatal(err)
		}
		data, err := decoded.GraphIDs()
		if err != nil || !bytes.Equal(data, ids) {
			t.Fatal(err)
		}
		decoded.Rows[0][0].Null = true
		if _, err = decoded.GraphIDs(); err == nil {
			t.Fatal("null graph result")
		}
	}
}

func BenchmarkGraphProbeWire(b *testing.B) {
	r := packedGraphRequest()
	r.GraphRead.IDs = make([]byte, 4*graphwalk.Batch)
	buf := make([]byte, 0, 512)
	out := make([]byte, 0, 2048)
	data := make([]byte, 1024)
	b.ReportAllocs()
	for b.Loop() {
		frame, err := AppendRequestBytes(buf[:0], &r)
		if err != nil {
			b.Fatal(err)
		}
		var req ShardRequest
		if err := decodeRequestBody(frame[5:], &req); err != nil {
			b.Fatal(err)
		}
		out = encodeGraphRow(out[:0], data)
	}
}
