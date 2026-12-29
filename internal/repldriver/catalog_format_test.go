package repldriver

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/clusterversion"
)

type fakeCatalogHost struct {
	formatVersion  string
	shardStore     bool
	replicated     bool
	ensuredObjects bool
	tables         map[string]TableMetaHost
}

func (f *fakeCatalogHost) ExtensionRaw(string) json.RawMessage { return nil }
func (f *fakeCatalogHost) SetExtensionRaw(string, json.RawMessage) {
}
func (f *fakeCatalogHost) HasClusterBinding() bool       { return f.shardStore || f.replicated }
func (f *fakeCatalogHost) HasShardStore() bool           { return f.shardStore }
func (f *fakeCatalogHost) HasShardStoreFence() bool      { return false }
func (f *fakeCatalogHost) HasReplicatedShardStore() bool { return f.replicated }
func (f *fakeCatalogHost) HasReplicatedApply() bool      { return false }
func (f *fakeCatalogHost) HasReplicatedChildApply() bool { return false }
func (f *fakeCatalogHost) FormatVersion() string         { return f.formatVersion }
func (f *fakeCatalogHost) SetFormatVersion(v string)     { f.formatVersion = v }
func (f *fakeCatalogHost) TableCount() int               { return len(f.tables) }
func (f *fakeCatalogHost) ViewCount() int                { return 0 }
func (f *fakeCatalogHost) TableMeta(name string) (TableMetaHost, bool) {
	m, ok := f.tables[name]
	return m, ok
}
func (f *fakeCatalogHost) EnsureObjectMaps() { f.ensuredObjects = true }

func TestMigrateCatalogFormatOnOpen(t *testing.T) {
	standalone := &fakeCatalogHost{}
	steps, err := MigrateCatalogFormatOnOpen(standalone)
	if err != nil {
		t.Fatalf("standalone migration: %v", err)
	}
	if steps != 1 || !standalone.ensuredObjects || standalone.formatVersion != clusterversion.FormatV1_1.String() {
		t.Fatalf("standalone = steps:%d ensured:%t version:%q", steps, standalone.ensuredObjects, standalone.formatVersion)
	}

	replicated := &fakeCatalogHost{replicated: true}
	if _, err := MigrateCatalogFormatOnOpen(replicated); err != nil {
		t.Fatalf("replicated migration: %v", err)
	}
	if replicated.formatVersion != "" {
		t.Fatalf("replicated formatVersion mutated to %q, want empty", replicated.formatVersion)
	}

	future := &fakeCatalogHost{formatVersion: "9.0"}
	if _, err := MigrateCatalogFormatOnOpen(future); !errors.Is(err, clusterversion.ErrFormatTooNew) {
		t.Fatalf("future format err = %v, want ErrFormatTooNew", err)
	}
}
