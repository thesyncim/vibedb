package gateway

import (
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

func TestClusterViewDependenciesAndReplaceColumns(t *testing.T) {
	store := &memoryViews{}
	reg := (&PostgreSQLBackend{ViewStore: store}).viewRegistry()

	if err := reg.createView(&sqlast.CreateViewStmt{Name: "v1", QuerySQL: "SELECT id, val FROM base"}, nil); err != nil {
		t.Fatal(err)
	}
	if err := reg.createView(&sqlast.CreateViewStmt{Name: "v2", QuerySQL: "SELECT id FROM v1"}, nil); err != nil {
		t.Fatal(err)
	}

	// A21: DROP VIEW v1 blocked by v2 (2BP01).
	if err := reg.dropView(&sqlast.DropViewStmt{Name: "v1"}, nil); !errors.Is(err, driver.ErrDependentObjects) {
		t.Fatalf("dropView(v1) = %v, want ErrDependentObjects", err)
	}
	// A21: table dependency check blocks DROP TABLE base (2BP01).
	if dep, isMat := reg.firstDependentView("base"); dep != "v1" || isMat {
		t.Fatalf("firstDependentView(base) = (%q, %v), want (v1, false)", dep, isMat)
	}

	// A22: CREATE OR REPLACE VIEW cannot drop or rename existing columns (42P16).
	if err := reg.createView(&sqlast.CreateViewStmt{Name: "v2", OrReplace: true, QuerySQL: "SELECT val FROM v1"}, nil); !errors.Is(err, driver.ErrInvalidTableDefinition) {
		t.Fatalf("replace rename = %v, want ErrInvalidTableDefinition", err)
	}
	if err := reg.createView(&sqlast.CreateViewStmt{Name: "v1", OrReplace: true, QuerySQL: "SELECT id FROM base"}, nil); !errors.Is(err, driver.ErrInvalidTableDefinition) {
		t.Fatalf("replace drop = %v, want ErrInvalidTableDefinition", err)
	}
	// Appending a column at the end is allowed.
	if err := reg.createView(&sqlast.CreateViewStmt{Name: "v2", OrReplace: true, QuerySQL: "SELECT id, id AS extra FROM v1"}, nil); err != nil {
		t.Fatalf("replace append: %v", err)
	}

	// DROP TABLE base CASCADE drops transitive ordinary views v1 and v2.
	dropped, err := reg.dropDependentOrdinaryViews(t.Context(), "base")
	if err != nil || !dropped {
		t.Fatalf("dropDependentOrdinaryViews = (%v, %v), want (true, nil)", dropped, err)
	}
	if reg.hasRelation("v1") || reg.hasRelation("v2") {
		t.Fatal("dependent views survived dropDependentOrdinaryViews")
	}
}
