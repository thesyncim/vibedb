package gateway

import (
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// The catalog head names the role catalog generation it publishes: the
// reference survives a document round trip, a snapshot assembled from parts
// (a table step) inherits it, and the role catalog payload is canonical.
func TestCatalogRBACReferencePersistsAndInherits(t *testing.T) {
	_, _, base := newCatalogAuthorityFixture(t)
	next, changed, err := driver.ApplyCreateRole(driver.RBACCatalogSnapshot{}, &sqlast.CreateRoleStmt{
		Name: "reader", Inherit: true, ConnLimit: -1,
	})
	if err != nil || !changed {
		t.Fatalf("ApplyCreateRole: %v %v", changed, err)
	}
	payload, err := EncodeRBACCatalog(next)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeRBACCatalog(payload)
	if err != nil || decoded.Generation != 1 {
		t.Fatalf("DecodeRBACCatalog: %+v %v", decoded, err)
	}
	if _, err := DecodeRBACCatalog(append([]byte(" "), payload...)); !errors.Is(err, driver.ErrCorruptRBACState) {
		t.Fatalf("noncanonical payload: %v", err)
	}

	published := base.withCatalogRBAC(rbacRefForPayload(decoded.Generation, payload), base.Generation()+1)
	raw, err := AppendSnapshotDocument(nil, published)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenSnapshotDocument(raw)
	if err != nil {
		t.Fatal(err)
	}
	if opened.RBACGeneration() != 1 || *opened.rbac != *published.rbac {
		t.Fatalf("reopened head lost the role catalog reference: %+v", opened.rbac)
	}

	// A table step assembles its snapshot from parts and inherits the
	// reference rather than dropping every role.
	assembled := base.withCatalogState(base.extensions, nil, opened.Generation()+1)
	if inherited := inheritCatalogDocuments(opened, assembled); inherited.RBACGeneration() != 1 {
		t.Fatal("assembled snapshot did not inherit the role catalog reference")
	}

	// No role catalog: the head is byte-identical to one without roles.
	plain, err := AppendSnapshotDocument(nil, base)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSnapshotDocument(plain)
	if err != nil {
		t.Fatal(err)
	}
	if reopened.RBACGeneration() != 0 {
		t.Fatal("catalog without roles names a role catalog")
	}
}
