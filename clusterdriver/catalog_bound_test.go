package clusterdriver

import (
	"encoding/json"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"strings"
	"testing"
)

func TestCatalogSizePreflightAccountsForPlacementShardKey(t *testing.T) {
	_, database, base := bindReplicatedApplyTestRoot(t, "catalog-placement-bound")
	claim, _, err := database.OpenReplicatedApply(
		base, testReplicatedApplyBootstrap(), testReplicatedApplyOptions(),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = claim.Close()
		_ = database.Close()
	}()

	core, ok := database.StoreOps()
	if !ok {
		t.Fatal("database store ops unavailable")
	}
	core.RLock()
	raw, err := sqldriver.AppendCatalogHostJSON(nil, core.Catalog())
	core.RUnlock()
	if err != nil {
		t.Fatal(err)
	}
	var catalog catalogFile
	if err := json.Unmarshal(raw, &catalog); err != nil {
		t.Fatal(err)
	}
	baseBound, err := catalogSizeUpperBound(catalog)
	if err != nil {
		t.Fatalf("base catalog bound: %v", err)
	}
	rs := getReplicatedShardStore(&catalog)
	apply := getReplicatedApply(&catalog)
	primary := "/" + strings.Repeat("x", 4096)
	rs.UserPrimaryKeys = []string{primary}
	catalog.Tables.Get(rs.UserTable).PrimaryKey = primary
	apply.Placement.ShardKeys = []string{primary}
	apply.ValidationDigest = replicatedApplyProfileDigest(
		*rs, apply.Placement,
	)
	catalogSetReplicatedShardStore(catalog.CatalogHost(), rs)
	setReplicatedApply(&catalog, apply)
	bound, err := catalogSizeUpperBound(catalog)
	if err != nil {
		t.Fatalf("catalog bound: %v", err)
	}
	encoded, err := json.Marshal(catalog)
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) > bound {
		t.Fatalf("catalog encoding = %d bytes, bound %d", len(encoded), bound)
	}
	encStr := func(s string) int {
		b, _ := json.Marshal(s)
		return len(b)
	}
	if delta, want := bound-baseBound, 3*(encStr(primary)-encStr("/id")); delta != want {
		t.Fatalf("placement catalog bound delta = %d, want %d", delta, want)
	}
}
