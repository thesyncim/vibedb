package nodecontrol

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

type noopIntentReader struct{}

func (noopIntentReader) ReadEnrollmentIntent(context.Context, [32]byte) (gateway.GroupEnrollmentIntent, error) {
	return gateway.GroupEnrollmentIntent{}, nil
}

func BenchmarkIntentReaderSlotParallel(b *testing.B) {
	var slot IntentReaderSlot
	if err := slot.Set(noopIntentReader{}); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()
	var id [32]byte
	id[0] = 1
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := slot.ReadEnrollmentIntent(ctx, id); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkAppendBootstrapReadRequest(b *testing.B) {
	var req BootstrapReadRequest
	req.Operation = OpReadOwnEnrollment
	req.Nonce[0] = 1
	req.PhysicalNode[0] = 2
	req.Incarnation = 3
	req.IntentID[0] = 4
	buf := make([]byte, 0, bootstrapReadRequestHeader)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		buf, err = AppendBootstrapReadRequest(buf[:0], req)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendNodeInfoRequest(b *testing.B) {
	var req NodeInfoRequest
	req.Operation = OpNodeInfo
	req.Nonce[0] = 1
	req.NodeID = rafttransport.NodeID{2}
	req.Incarnation = 3
	buf := make([]byte, 0, nodeInfoRequestHeaderBytes)
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		var err error
		buf, err = AppendNodeInfoRequest(buf[:0], req)
		if err != nil {
			b.Fatal(err)
		}
	}
}

func TestNodeControlHotPathsZeroAllocs(t *testing.T) {
	var slot IntentReaderSlot
	if err := slot.Set(noopIntentReader{}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	var id [32]byte
	id[0] = 1
	if allocs := testing.AllocsPerRun(500, func() {
		if _, err := slot.ReadEnrollmentIntent(ctx, id); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("IntentReaderSlot.ReadEnrollmentIntent allocs = %.1f, want 0", allocs)
	}

	var bReq BootstrapReadRequest
	bReq.Operation = OpReadOwnEnrollment
	bReq.Nonce[0], bReq.PhysicalNode[0], bReq.Incarnation, bReq.IntentID[0] = 1, 2, 3, 4
	bBuf := make([]byte, 0, bootstrapReadRequestHeader)
	if allocs := testing.AllocsPerRun(500, func() {
		var err error
		bBuf, err = AppendBootstrapReadRequest(bBuf[:0], bReq)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("AppendBootstrapReadRequest allocs = %.1f, want 0", allocs)
	}

	var nReq NodeInfoRequest
	nReq.Operation = OpNodeInfo
	nReq.Nonce[0], nReq.NodeID, nReq.Incarnation = 1, rafttransport.NodeID{2}, 3
	nBuf := make([]byte, 0, nodeInfoRequestHeaderBytes)
	if allocs := testing.AllocsPerRun(500, func() {
		var err error
		nBuf, err = AppendNodeInfoRequest(nBuf[:0], nReq)
		if err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("AppendNodeInfoRequest allocs = %.1f, want 0", allocs)
	}
}
