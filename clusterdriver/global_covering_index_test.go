package clusterdriver

import (
	"errors"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// A non-unique index with INCLUDE becomes a global relation whose locator is
// the primary key and the INCLUDE columns. DROP INDEX removes it again.
func TestReplicatedSchemaDDLCoveringIndexCreateAndDrop(t *testing.T) {
	path, db, base, claim, _ := openSeededReplicatedShardForDDL(t,
		`CREATE TABLE docs (id INTEGER PRIMARY KEY, origin INTEGER NOT NULL, destination INTEGER NOT NULL, minutes INTEGER)`,
		[]string{`{"id":1,"origin":2,"destination":3,"minutes":4}`})
	create := FormatReplicatedGlobalIndexDDLSQL(`CREATE INDEX adjacency ON docs (origin) INCLUDE (destination, id, minutes)`,
		ReplicatedGlobalIndexDDLDirective{IndexID: 40, Relation: "docs__adjacency", BucketBits: distribution.DefaultVirtualBucketBits})
	target, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), create)
	if err != nil {
		t.Fatal(err)
	}
	described, err := DescribeReplicatedSchemaCatalogImage(target.Catalog)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(described.Store.Relations); n != 2 {
		t.Fatalf("relations = %d", n)
	}
	// The primary key leads and INCLUDE repeats of it are dropped.
	got := described.Store.Relations[1]
	if got.Kind != ReplicatedShardRelationGlobalIndex || got.Table != "docs__adjacency" || got.IndexID != 40 || got.Incarnation != 1 ||
		got.Unique || got.LocatorCount != 3 || got.KeyArity != 1 || got.KeyEncoding != ReplicatedRelationKeyCanonicalTuple ||
		got.BucketBits != distribution.DefaultVirtualBucketBits || len(described.Table.Indexes) != 0 {
		t.Fatalf("relation %+v, local indexes %+v", got, described.Table.Indexes)
	}
	db, base, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x41)
	if again, err := claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), create); err != nil || !again.NoOp {
		// The same identity is already present.
		if !errors.Is(err, sqldriver.ErrIndexExists) {
			t.Fatalf("repeat create: noOp=%t err=%v", again.NoOp, err)
		}
	}
	drop := FormatReplicatedGlobalIndexDDLSQL(`DROP INDEX adjacency`,
		ReplicatedGlobalIndexDDLDirective{IndexID: 40, Relation: "docs__adjacency", BucketBits: distribution.DefaultVirtualBucketBits})
	target, err = claim.BuildReplicatedSchemaDDLTarget(t.Context(), claim.Applied(), drop)
	if err != nil {
		t.Fatal(err)
	}
	if described, err = DescribeReplicatedSchemaCatalogImage(target.Catalog); err != nil || len(described.Store.Relations) != 1 {
		t.Fatalf("after drop relations=%+v err=%v", described.Store.Relations, err)
	}
	_, _, claim = activateAndReopenReplicatedSchemaTarget(t, path, db, base, claim, target, 0x43)
	_ = claim
}

func TestClusterCoveringIndexValidation(t *testing.T) {
	for _, c := range []struct {
		sql, refusal string
	}{
		{`CREATE INDEX a ON t (x) INCLUDE (y, z)`, ""},
		{`CREATE INDEX a ON t (x) INCLUDE (y) WHERE z > 0`, "no access method or WHERE"},
		{`CREATE INDEX a ON t USING gin (x) INCLUDE (y)`, "no access method or WHERE"},
		{`CREATE INDEX a ON t (x) INCLUDE (y, y)`, "cannot repeat column"},
		{`CREATE INDEX a ON t (x) INCLUDE (a, b, c, d, e, f, g, h)`, "at most 8 columns"},
		{`CREATE INDEX a ON t (x)`, ""},
	} {
		statement, err := sqlast.ParseStatement(c.sql)
		if err != nil {
			t.Fatalf("%s: %v", c.sql, err)
		}
		err = ValidateClusterSchemaStatement(c.sql, statement, ClusterSchemaOnline)
		if c.refusal == "" && err != nil || c.refusal != "" && (err == nil || !strings.Contains(err.Error(), c.refusal)) {
			t.Fatalf("%s: %v, want %q", c.sql, err, c.refusal)
		}
		if ClusterCoveringIndex(statement.CreateIndex) {
			if err := ValidateClusterSchemaStatement(c.sql, statement, ClusterSchemaProvisioning); err == nil {
				t.Fatalf("%s: provisioning accepted INCLUDE", c.sql)
			}
		}
	}
	if locator, ok := CoveringIndexLocator([]string{"/id"}, []string{"/b", "/id", "/a"}); !ok || len(locator) != 3 || locator[0] != "/id" || locator[1] != "/b" || locator[2] != "/a" {
		t.Fatalf("locator %v %t", locator, ok)
	}
}
