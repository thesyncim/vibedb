package gatewayruntime

import (
	"testing"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibedb/sql/driver"
)

func TestOwnPostgresWriteQueryIntoZeroAllocs(t *testing.T) {
	query := gateway.Query{
		SQL: `UPDATE docs SET n = ? WHERE id = ?`,
		Params: []shardservice.Param{
			shardservice.NumberParam("17"), shardservice.StringParam("row-a"),
		},
		ParamTypes: []driver.ParamType{driver.ParamTypeOther, driver.ParamTypeText},
		Class:      gateway.ClassInteractive,
	}
	var slot postgresDirectSlot
	// Warm scratch once.
	owned, err := ownPostgresWriteQueryInto(query, &slot)
	if err != nil {
		t.Fatal(err)
	}
	if len(owned.Params) != 2 || string(owned.Params[1].Bytes) != "row-a" {
		t.Fatalf("unexpected owned params: %+v", owned.Params)
	}
	allocs := testing.AllocsPerRun(100, func() {
		out, err := ownPostgresWriteQueryInto(query, &slot)
		if err != nil || len(out.Params) != 2 {
			t.Fatalf("ownPostgresWriteQueryInto failed: %v", err)
		}
		slot.clearPending()
	})
	if allocs != 0 {
		t.Fatalf("ownPostgresWriteQueryInto warm allocs = %.2f, want 0", allocs)
	}
}

func BenchmarkOwnPostgresWriteQueryIntoWarm(b *testing.B) {
	query := gateway.Query{
		SQL: `UPDATE docs SET n = ? WHERE id = ?`,
		Params: []shardservice.Param{
			shardservice.NumberParam("17"), shardservice.StringParam("row-a"),
		},
		ParamTypes: []driver.ParamType{driver.ParamTypeOther, driver.ParamTypeText},
		Class:      gateway.ClassInteractive,
	}
	var slot postgresDirectSlot
	if _, err := ownPostgresWriteQueryInto(query, &slot); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := ownPostgresWriteQueryInto(query, &slot); err != nil {
			b.Fatal(err)
		}
		slot.clearPending()
	}
}
