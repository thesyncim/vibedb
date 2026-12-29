package shardservice

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/graphprobe"
	"github.com/thesyncim/vibedb/internal/graphwalk"
)

func packedGraphRequest() ShardRequest {
	return ShardRequest{Distribution: "services", Shard: "left", AllocationGeneration: 1, RoutingVersion: 2, OwnershipEpoch: 3, ExecutionMode: ExecutionReadOnly, ReadPolicy: ReadStrong, MaxRows: 1, MaxResultBytes: 256 << 10, GraphRead: graphprobe.Probe{Relation: 1, Source: 2, Target: 3, SchemaHash: 4, IDs: []byte{0, 0, 0, 0, 255, 255, 255, 255}}}
}

func TestGraphProbeWire(t *testing.T) {
	r := packedGraphRequest()
	r.GraphRead.Start = []byte{2, 0, 3}
	frame := encodeRequest(t, &r)
	size, err := RequestFrameBytes(&r)
	if err != nil || len(frame) != size {
		t.Fatal(len(frame), size, err)
	}
	got, err := DecodeRequest(bytes.NewReader(frame))
	if err != nil || !bytes.Equal(encodeRequest(t, got), frame) {
		t.Fatal(err)
	}
	clone := got.clone()
	got.GraphRead.IDs[0]++
	got.GraphRead.Start[0]++
	if !bytes.Equal(clone.GraphRead.IDs, r.GraphRead.IDs) || !bytes.Equal(clone.GraphRead.Start, r.GraphRead.Start) {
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
		func(r *ShardRequest) { r.GraphRead.Start = make([]byte, 257) },
		func(r *ShardRequest) { r.MaxRows = 0 },
	} {
		bad := r
		edit(&bad)
		if bad.Validate() == nil {
			t.Fatalf("invalid graph request accepted %+v", bad.GraphRead)
		}
	}
	// Disallow a relation outside the uint16 domain before narrowing.
	bad := bytes.Clone(frame)
	binary.BigEndian.PutUint32(bad[len(bad)-len(r.GraphRead.IDs)-len(r.GraphRead.Start)-24:], 1<<16|1)
	if _, err := DecodeRequest(bytes.NewReader(bad)); err == nil {
		t.Fatal("wide relation")
	}
	var result GraphReadResult
	for _, ids := range [][]byte{nil, r.GraphRead.IDs, make([]byte, 4096)} {
		data := (graphprobe.Page{IDs: bytes.Clone(ids)}).Finish()
		packed := encodeGraphRow(nil, data)
		if !bytes.Equal(packed, encodeResponse(t, result.set(data))) {
			t.Fatal("graph row differs from ordinary SQL framing")
		}
		decoded, err := DecodeResponse(bytes.NewReader(packed))
		if err != nil {
			t.Fatal(err)
		}
		page, err := decoded.GraphPage()
		if err != nil || !bytes.Equal(page.IDs, ids) {
			t.Fatal(err)
		}
		decoded.Records[0][0].Null = true
		if _, err = decoded.GraphPage(); err == nil {
			t.Fatal("null graph result")
		}
	}
}

func BenchmarkGraphProbeWire(b *testing.B) {
	r := packedGraphRequest()
	r.GraphRead.Projection = graphwalk.Projection{Weight: 4, Filter: 5, Value: []byte("metro"), Blocks: true, Edge: 1, Predicate: []byte("legs\x00minutes>0")}
	r.GraphRead.IDs = make([]byte, 4*graphwalk.Batch)
	buf := make([]byte, 0, 512)
	out := make([]byte, 0, 2048)
	data := (graphprobe.Page{IDs: make([]byte, 1024, 1028)}).Finish()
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

func TestGraphProjectionWire(t *testing.T) {
	r := packedGraphRequest()
	r.GraphRead.Projection = graphwalk.Projection{Weight: 4, Filter: 5, Value: []byte("metro"), Blocks: true, Edge: 1, Predicate: []byte("legs\x00minutes>0")}
	r.ReadPolicy, r.ReadAppliedFloor = ReadFollower, 17
	frame := encodeRequest(t, &r)
	size, err := RequestFrameBytes(&r)
	if err != nil || len(frame) != size {
		t.Fatal(size, len(frame), err)
	}
	got, err := DecodeRequest(bytes.NewReader(frame))
	if err != nil || !bytes.Equal(encodeRequest(t, got), frame) {
		t.Fatal(err)
	}
	clone := got.clone()
	got.GraphRead.Predicate[0]++
	if !bytes.Equal(clone.GraphRead.Predicate, r.GraphRead.Predicate) {
		t.Fatal("borrowed predicate")
	}
	got.GraphRead.Value[0]++
	if string(clone.GraphRead.Value) != "metro" {
		t.Fatal("borrowed filter")
	}
	r.GraphRead.Filter = 0
	if r.Validate() == nil {
		t.Fatal("filter value without a field")
	}
	r.GraphRead.Value = nil
	r.ReadAppliedFloor = 0
	if r.Validate() == nil {
		t.Fatal("unfenced continuation")
	}
}

// The graph reply is written by hand, so hold it to the codec's bytes.
func TestGraphRowMatchesCodec(t *testing.T) {
	for _, data := range [][]byte{{}, {1, 2, 3}, bytes.Repeat([]byte{7}, 300)} {
		var want bytes.Buffer
		if err := EncodeResponse(&want, &ShardResponse{
			Kind: ResponseRecords, Columns: []Column{{Name: graphColumn, TypeOID: graphOID}}, Records: [][]Cell{{{Bytes: data}}},
		}); err != nil {
			t.Fatal(err)
		}
		if got := encodeGraphRow(nil, data); !bytes.Equal(got, want.Bytes()) {
			t.Fatalf("%x, want %x", got, want.Bytes())
		}
	}
}
