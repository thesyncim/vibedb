package gateway

import (
	"encoding/binary"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

var durableRequestLookupSink DurableRequestLedgerHome

func TestDurableRequestTopologyLookupAllocationsIgnoreRangeCount(t *testing.T) {
	base := durableFaultTargets(t)[0].Route
	for _, count := range []int{1, 1_000, 100_000} {
		ranges := make([]DurableRequestLedgerRange, count)
		for index := range ranges {
			if index != 0 {
				binary.BigEndian.PutUint32(
					ranges[index].Start[:4],
					uint32(uint64(index)*(uint64(1)<<32)/uint64(count)),
				)
			}
			if index+1 != count {
				binary.BigEndian.PutUint32(
					ranges[index].End[:4],
					uint32(uint64(index+1)*(uint64(1)<<32)/uint64(count)),
				)
			}
			binary.BigEndian.PutUint64(ranges[index].Identity[:8], uint64(index)+1)
			ranges[index].Route = base
		}
		holder, err := NewDurableRequestLedgerTopologyHolder(
			DurableRequestLedgerTopology{Generation: 1, Ranges: ranges},
		)
		if err != nil {
			t.Fatalf("ranges=%d publish: %v", count, err)
		}
		point := requestledger.LedgerHome(replication.Digest{0x91})
		allocations := testing.AllocsPerRun(1_000, func() {
			home, _, ok := holder.Lookup(point)
			if !ok {
				panic("lookup failed")
			}
			durableRequestLookupSink = home
		})
		if allocations != 0 {
			t.Fatalf("ranges=%d allocations=%v, want 0", count, allocations)
		}
	}
}
