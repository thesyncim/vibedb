package gateway

import (
	"testing"

	"github.com/thesyncim/vibedb/ext"
)

// The enabled-extension set is part of the catalog document: it survives a
// document round trip, a snapshot assembled from parts inherits it from the
// generation it replaces, and an unchanged catalog keeps its digest.
func TestCatalogExtensionsPersistAndInherit(t *testing.T) {
	_, _, base := newCatalogAuthorityFixture(t)
	plain, err := AppendSnapshotDocument(nil, base)
	if err != nil {
		t.Fatal(err)
	}
	mgr := ext.NewManager()
	if err := mgr.CreateExtension("vector", ext.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	set, err := catalogExtensionsFromManager(mgr)
	if err != nil {
		t.Fatal(err)
	}
	enabled := base.withCatalogExtensions(set, base.Generation())
	raw, err := AppendSnapshotDocument(nil, enabled)
	if err != nil {
		t.Fatal(err)
	}
	opened, err := OpenSnapshotDocument(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !opened.ExtensionManager().IsEnabled("vector") || opened.extensionImage() != enabled.extensionImage() {
		t.Fatalf("reopened catalog lost the extension: %q", opened.extensionImage())
	}
	if shard, err := ext.ManagerForImage(opened.extensionImage()); err != nil || !shard.IsEnabled("vector") {
		t.Fatalf("shard manager for image: %v", err)
	}

	// A snapshot built from parts (nil set) inherits the predecessor's set.
	assembled := base.withCatalogExtensions(nil, base.Generation())
	if inherited := inheritCatalogExtensions(opened, assembled); !inherited.ExtensionManager().IsEnabled("vector") {
		t.Fatal("assembled snapshot did not inherit the extension set")
	}
	// An explicit empty set (DROP EXTENSION) is not overridden.
	dropped := base.withCatalogExtensions(noCatalogExtensions, base.Generation())
	if inherited := inheritCatalogExtensions(opened, dropped); inherited.ExtensionManager().IsEnabled("vector") {
		t.Fatal("explicit empty set was overridden")
	}

	// No extensions: the document is byte-identical to before.
	reopenedPlain, err := OpenSnapshotDocument(plain)
	if err != nil {
		t.Fatal(err)
	}
	again, err := AppendSnapshotDocument(nil, reopenedPlain)
	if err != nil || string(again) != string(plain) {
		t.Fatalf("catalog without extensions changed bytes: %v", err)
	}
	if reopenedPlain.ExtensionManager().IsEnabled("vector") {
		t.Fatal("empty catalog enabled vector")
	}
}
