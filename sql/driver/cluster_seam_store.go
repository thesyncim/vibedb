package driver

import (
	"context"
	"os"

	"github.com/thesyncim/vibedb/store/durable"
)

// ShardStoreOpenPolicy exports shardStoreOpenPolicy so clusterdriver store and
// stage workflows can open databases with explicit shard-store open policies.
type ShardStoreOpenPolicy = shardStoreOpenPolicy

// DriverStoreOps exposes the narrow database storage lifecycle methods needed
// by clusterdriver replicated store, child stage, snapshot, and restore paths.
type DriverStoreOps interface {
	DriverHost
	NewStorageIdentityLocked() (string, error)
	CheckRetirementCapacityLocked(add int) error
	BuildReplacementStorageLocked(ctx context.Context, name string, old, candidate *table, copyDocuments bool) error
	DiscardTableStorageLocked(name string, t *table) error
	DiscardUnpublishedStorageLocked(collection *durable.Table, file *os.File, paths ...string) error
	PublishTableStorageLocked(tmpPath, path string, file *os.File, collection *durable.Table, options durable.Options) (*os.File, *durable.Table, error)
	LookupTableHost(name string) (TableHost, bool)
}

// AsDriverStoreOps returns the DriverStoreOps view of host when backed by *database.
func AsDriverStoreOps(host DriverHost) (DriverStoreOps, bool) {
	dh, ok := host.(databaseHost)
	if !ok || dh.d == nil {
		return nil, false
	}
	return driverStoreOps{databaseHost: dh}, true
}

type driverStoreOps struct {
	databaseHost
}

func (h driverStoreOps) NewStorageIdentityLocked() (string, error) {
	return h.d.newStorageIdentityLocked()
}
func (h driverStoreOps) CheckRetirementCapacityLocked(add int) error {
	return h.d.checkRetirementCapacityLocked(add)
}
func (h driverStoreOps) BuildReplacementStorageLocked(ctx context.Context, name string, old, candidate *table, copyDocuments bool) error {
	return h.d.buildReplacementStorageLocked(ctx, name, old, candidate, copyDocuments)
}
func (h driverStoreOps) DiscardTableStorageLocked(name string, t *table) error {
	return h.d.discardTableStorageLocked(name, t)
}
func (h driverStoreOps) DiscardUnpublishedStorageLocked(collection *durable.Table, file *os.File, paths ...string) error {
	return h.d.discardUnpublishedStorageLocked(collection, file, paths...)
}
func (h driverStoreOps) PublishTableStorageLocked(tmpPath, path string, file *os.File, collection *durable.Table, options durable.Options) (*os.File, *durable.Table, error) {
	return h.d.publishTableStorageLocked(tmpPath, path, file, collection, options)
}
func (h driverStoreOps) LookupTableHost(name string) (TableHost, bool) {
	t := h.d.tables.get(name)
	if t == nil {
		return nil, false
	}
	return AsTableHost(t), true
}

// OpenWithPolicy opens a database with an explicit ShardStoreOpenPolicy and
// returns its DriverStoreOps view.
func OpenWithPolicy(path string, syncDir func(string) error, policy ShardStoreOpenPolicy) (DriverStoreOps, error) {
	db, err := openDatabaseWithShardStorePolicy(path, syncDir, policy)
	if err != nil {
		return nil, err
	}
	return driverStoreOps{databaseHost: databaseHost{d: db}}, nil
}

// NewNameTable exposes newNameTable for clusterdriver catalog/table staging.
func NewNameTable[V any](hint int) *nameTable[V] {
	return newNameTable[V](hint)
}

// NewUint64Map exposes newUint64Map for clusterdriver flat lookup maps.
func NewUint64Map[V any](hint int) uint64Map[V] {
	return newUint64Map[V](hint)
}

var _ DriverStoreOps = driverStoreOps{}
