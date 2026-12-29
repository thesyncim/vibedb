package clusterdriver

import (
	"testing"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func setCatalogReplicatedShardStoreForTest(c sqldriver.CatalogHost, v *ReplicatedShardStoreIdentity) {
	if c == nil {
		return
	}
	if v == nil {
		c.SetExtensionRaw(replCatalogKeyReplicatedShardStore, nil)
		return
	}
	encoded := replicatedStoreIdentityVibe{identity: *v}
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		panic(err)
	}
	c.SetExtensionRaw(replCatalogKeyReplicatedShardStore, raw)
}

func setCatalogReplicatedChildApplyForTest(c sqldriver.CatalogHost, m *replicatedApplyMeta) {
	catalogSetReplicatedChildApply(c, m)
}

func mustStoreOps(tb testing.TB, db *Database) sqldriver.DriverStoreOps {
	tb.Helper()
	ops, ok := db.StoreOps()
	if !ok || ops == nil {
		tb.Fatal("database does not expose DriverStoreOps")
	}
	return ops
}

func testTableDurable(ops sqldriver.DriverStoreOps, name string) *durable.Table {
	t, ok := ops.LookupTableHost(name)
	if !ok || t == nil {
		return nil
	}
	return t.Durable()
}

func testReplicatedOpenRelations(ops sqldriver.DriverStoreOps) []replicatedOpenRelation {
	rels, _ := ops.GetClusterSlot(sqldriver.ClusterSlotReplicatedRelations).([]replicatedOpenRelation)
	return rels
}
