package repldriver

import (
	"errors"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/store/durable"
)

type fakeTableMetaHost struct {
	primaryKeys []string
	indexes     []IndexMetaView
}

func (f fakeTableMetaHost) PrimaryKeyPaths() []string  { return f.primaryKeys }
func (f fakeTableMetaHost) Indexes() []IndexMetaView   { return f.indexes }
func (f fakeTableMetaHost) HasChecks() bool            { return false }
func (f fakeTableMetaHost) HasTriggers() bool          { return false }
func (f fakeTableMetaHost) IsColumnar() bool           { return false }
func (f fakeTableMetaHost) ReplicatedDigest() [32]byte { return [32]byte{} }

type fakeDriverHost struct {
	mu      sync.RWMutex
	catalog *fakeCatalogHost
}

func (h *fakeDriverHost) Lock()                                     { h.mu.Lock() }
func (h *fakeDriverHost) RLock()                                    { h.mu.RLock() }
func (h *fakeDriverHost) Unlock()                                   { h.mu.Unlock() }
func (h *fakeDriverHost) RUnlock()                                  { h.mu.RUnlock() }
func (h *fakeDriverHost) ClusterState() any                         { return nil }
func (h *fakeDriverHost) SetClusterState(any)                       {}
func (h *fakeDriverHost) Catalog() CatalogHost                      { return h.catalog }
func (h *fakeDriverHost) Path() string                              { return "" }
func (h *fakeDriverHost) DataDir() string                           { return "" }
func (h *fakeDriverHost) Closed() bool                              { return false }
func (h *fakeDriverHost) CheckpointGroup() *durable.CheckpointGroup { return nil }
func (h *fakeDriverHost) TxnLog() *durable.TxnLog                   { return nil }
func (h *fakeDriverHost) TxnLimits() durable.TxnLimits              { return durable.TxnLimits{} }
func (h *fakeDriverHost) TableCount() int                           { return len(h.catalog.tables) }
func (h *fakeDriverHost) TableDurable(string) *durable.Table        { return nil }
func (h *fakeDriverHost) ValidateReplicatedCatalog() error          { return nil }
func (h *fakeDriverHost) PersistCatalogLocked() (bool, error)       { return false, nil }
func (h *fakeDriverHost) NextTableSchemaRevLocked() uint64          { return 0 }
func (h *fakeDriverHost) AdvanceLayoutEpochLocked()                 {}

func TestClusterRoutingValidateOpenedSchema(t *testing.T) {
	cfg := distribution.ClusterConfig{
		Distributions: []distribution.DistributionSpec{
			{Name: "d", Arity: 1, MapperVersion: distribution.NativeMapperVersion},
		},
		Placements: []distribution.TablePlacement{
			{Table: "docs", Distribution: "d", Columns: []string{"/tenant"}},
		},
		Manifests: []*distribution.Manifest{fullManifest(t)},
	}
	routing, err := NewClusterRouting(cfg)
	if err != nil {
		t.Fatalf("NewClusterRouting: %v", err)
	}

	okHost := &fakeDriverHost{catalog: &fakeCatalogHost{tables: map[string]TableMetaHost{
		"docs": fakeTableMetaHost{
			primaryKeys: []string{"/tenant", "/id"},
			indexes:     []IndexMetaView{{Name: "uq", Paths: []string{"/tenant", "/email"}, Unique: true}},
		},
	}}}
	if err := routing.ValidateOpenedSchema(okHost); err != nil {
		t.Fatalf("valid schema rejected: %v", err)
	}

	badPK := &fakeDriverHost{catalog: &fakeCatalogHost{tables: map[string]TableMetaHost{
		"docs": fakeTableMetaHost{primaryKeys: []string{"/id"}},
	}}}
	if err := routing.ValidateOpenedSchema(badPK); !errors.Is(err, ErrShardKeyNotLocal) {
		t.Fatalf("bad PK err = %v, want ErrShardKeyNotLocal", err)
	}

	badIdx := &fakeDriverHost{catalog: &fakeCatalogHost{tables: map[string]TableMetaHost{
		"docs": fakeTableMetaHost{
			primaryKeys: []string{"/tenant", "/id"},
			indexes:     []IndexMetaView{{Name: "uq", Paths: []string{"/email"}, Unique: true}},
		},
	}}}
	if err := routing.ValidateOpenedSchema(badIdx); !errors.Is(err, ErrShardKeyNotLocal) {
		t.Fatalf("bad unique index err = %v, want ErrShardKeyNotLocal", err)
	}
}
