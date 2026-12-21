package gateway

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// The catalog head names the role catalog generation it publishes: the
// reference survives a document round trip, a snapshot assembled from parts
// (a table step) inherits it, and the role catalog payload is canonical.
func TestCatalogRBACReferencePersistsAndInherits(t *testing.T) {
	_, _, base := newCatalogAuthorityFixture(t)
	next, changed, err := driver.ApplyCreateRole(driver.RBACCatalogSnapshot{}, &sqlast.CreateRoleStmt{
		Name: `reader&<"\>`, Inherit: true, ConnLimit: -1,
	})
	if err != nil || !changed {
		t.Fatalf("ApplyCreateRole: %v %v", changed, err)
	}
	payload, err := EncodeRBACCatalog(next)
	if err != nil {
		t.Fatal(err)
	}
	// Existing replicated catalogs must keep exactly the same bytes.
	legacy, err := json.Marshal(next)
	if err != nil {
		t.Fatal(err)
	}
	want, err := vibejson.AppendCanonicalize(nil, legacy)
	if err != nil || !bytes.Equal(payload, want) {
		t.Fatalf("catalog changed: %s, want %s (%v)", payload, want, err)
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
	assembled := base.withCatalogState(base.extensions, nil, base.objects, opened.Generation()+1)
	if inherited := inheritCatalogDocuments(opened, assembled); inherited.RBACGeneration() != 1 {
		t.Fatal("assembled snapshot did not inherit the role catalog reference")
	}

	// No role catalog: the head keeps its exact bytes.
	plain, err := AppendSnapshotDocument(nil, base)
	if err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenSnapshotDocument(plain)
	if err != nil {
		t.Fatal(err)
	}
	again, err := AppendSnapshotDocument(nil, reopened)
	if err != nil || string(again) != string(plain) || reopened.RBACGeneration() != 0 {
		t.Fatalf("catalog without roles changed: generation %d, %v", reopened.RBACGeneration(), err)
	}
}

// ApplyRBACCatalogChange is a compare-and-swap of the role catalog that
// commits with the catalog head referencing it: a stale expected generation
// loses with ErrRBACCatalogConflict, and a later table step that assembles
// its head from parts keeps the roles.
func TestApplyRBACCatalogChangeCompareAndSwap(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	ctx := t.Context()
	encode := func(t *testing.T, cur driver.RBACCatalogSnapshot, name string) []byte {
		t.Helper()
		next, changed, err := driver.ApplyCreateRole(cur, &sqlast.CreateRoleStmt{Name: name, Inherit: true, ConnLimit: -1})
		if err != nil || !changed {
			t.Fatalf("ApplyCreateRole %s: %v %v", name, changed, err)
		}
		payload, err := EncodeRBACCatalog(next)
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}
	first := encode(t, driver.RBACCatalogSnapshot{}, "reader")
	if err := ApplyRBACCatalogChange(ctx, authority, 0, first); err != nil {
		t.Fatalf("first role catalog: %v", err)
	}
	if err := ApplyRBACCatalogChange(ctx, authority, 0, first); !errors.Is(err, ErrRBACCatalogConflict) {
		t.Fatalf("stale expected generation: %v, want ErrRBACCatalogConflict", err)
	}
	head, err := authority.Read(ctx)
	if err != nil || head.RBACGeneration() != 1 {
		t.Fatalf("head after first change: generation %d, %v", head.RBACGeneration(), err)
	}
	cur, err := authority.LoadRBACCatalogFor(ctx, head)
	if _, ok := cur.RoleByName("reader"); err != nil || !ok {
		t.Fatalf("LoadRBACCatalogFor: %+v %v", cur, err)
	}
	if err := ApplyRBACCatalogChange(ctx, authority, 1, encode(t, cur, "writer")); err != nil {
		t.Fatalf("second role catalog: %v", err)
	}

	head, err = authority.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.Publish(ctx, head.Generation(), testCatalogAuthoritySnapshot(t, head.Generation()+1)); err != nil {
		t.Fatalf("table step: %v", err)
	}
	head, err = authority.Read(ctx)
	if err != nil || head.RBACGeneration() != 2 {
		t.Fatalf("head after a table step names role catalog generation %d (%v), want 2", head.RBACGeneration(), err)
	}
	cur, err = authority.LoadRBACCatalogFor(ctx, head)
	if _, ok := cur.RoleByName("writer"); err != nil || !ok {
		t.Fatalf("roles after a table step: %+v %v", cur, err)
	}
}
