package scaling

import (
	"testing"

	"github.com/thesyncim/vibedb/gateway"
)

func BenchmarkPlanScaleOut(b *testing.B) {
	fixture := newPlacementFixture(&testing.T{}, 8)
	request := placementRequest(gateway.ScalingScaleOut, len(fixture.nodes))
	input := PlacementInput{
		Snapshot: fixture.snapshot,
		Nodes:    fixture.nodes,
		Request:  request,
		Demands:  fixture.demands,
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		plan, err := Plan(input)
		if err != nil {
			b.Fatal(err)
		}
		if !plan.State.Valid() {
			b.Fatal("invalid plan")
		}
	}
}
