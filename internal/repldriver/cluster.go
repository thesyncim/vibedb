package repldriver

import (
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibekit/bytemap"
)

// ClusterRouting is the immutable routing state a local cluster facade attaches
// to one embedded database: the validated static configuration and one compiled
// placement binding per placed table. It is shared read-only across every
// connection the database serves; each connection owns its own Router.
type ClusterRouting struct {
	config     distribution.ClusterConfig
	bindingIdx bytemap.Table[uint32]
	bindings   []PlacementBinding
}

// NewClusterRouting compiles one placement binding per placed table from an
// already-validated configuration, selecting the frozen native mapper and one
// manifest per distribution.
func NewClusterRouting(cfg distribution.ClusterConfig) (*ClusterRouting, error) {
	routing := &ClusterRouting{
		config:   cfg,
		bindings: make([]PlacementBinding, 0, len(cfg.Placements)),
	}
	routing.bindingIdx.Reserve(len(cfg.Placements))
	for i := range cfg.Placements {
		table := cfg.Placements[i].Table
		binding, ok, err := NewPlacementBinding(cfg, table)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}
		routing.bindingIdx.PutString(table, uint32(len(routing.bindings)))
		routing.bindings = append(routing.bindings, binding)
	}
	return routing, nil
}

// Binding returns the compiled placement binding for table, or nil when the
// table is unplaced.
func (cr *ClusterRouting) Binding(table string) *PlacementBinding {
	if cr == nil {
		return nil
	}
	idx, ok := cr.bindingIdx.GetString(table)
	if !ok {
		return nil
	}
	return &cr.bindings[idx]
}

// ValidateOpenedSchema enforces the uniqueness-locality invariant for every
// placed table already present in the opened catalog: the primary key and
// every local unique index must contain every shard-key column. Tables and
// indexes created later are validated by their DDL paths. It reports
// violations in configuration order.
func (cr *ClusterRouting) ValidateOpenedSchema(host DriverHost) error {
	host.RLock()
	defer host.RUnlock()
	catalog := host.Catalog()
	for i := range cr.config.Placements {
		table := cr.config.Placements[i].Table
		binding := cr.Binding(table)
		if binding == nil {
			continue
		}
		meta, ok := catalog.TableMeta(table)
		if !ok {
			continue
		}
		if err := ValidateShardKeyLocality(
			table, binding.Placement.Columns, meta.PrimaryKeyPaths(),
		); err != nil {
			return err
		}
		for _, index := range meta.Indexes() {
			if !index.Unique {
				continue
			}
			if !KeyContainsShardColumns(index.Paths, binding.Placement.Columns) {
				return fmt.Errorf(
					"%w: table %q unique index %q over %v does not contain shard-key columns %v",
					ErrShardKeyNotLocal, table, index.Name, index.Paths,
					binding.Placement.Columns,
				)
			}
		}
	}
	return nil
}

// ValidatePlacementLocality enforces the uniqueness-locality invariant for a
// single table at CREATE TABLE time, before the table is persisted. It is a
// no-op for an unplaced table and for a database opened without a cluster
// configuration, so the default non-distributed CREATE TABLE path is unchanged.
func (cr *ClusterRouting) ValidatePlacementLocality(table string, primaryKeys []string) error {
	if cr == nil {
		return nil
	}
	binding := cr.Binding(table)
	if binding == nil {
		return nil
	}
	return ValidateShardKeyLocality(table, binding.Placement.Columns, primaryKeys)
}

// ValidateUniqueIndexLocality rejects a local unique index that could admit the
// same tuple on two physical shards. It is a no-op outside a placed local
// cluster; RF3 schema DDL has its own fail-closed gate.
func (cr *ClusterRouting) ValidateUniqueIndexLocality(
	table, index string,
	paths []string,
) error {
	if cr == nil {
		return nil
	}
	binding := cr.Binding(table)
	if binding == nil ||
		KeyContainsShardColumns(paths, binding.Placement.Columns) {
		return nil
	}
	return fmt.Errorf(
		"%w: table %q unique index %q over %v does not contain shard-key columns %v",
		ErrShardKeyNotLocal, table, index, paths, binding.Placement.Columns,
	)
}

// MutationWhere returns the WHERE predicate of an UPDATE or DELETE, or nil when
// the statement has none, mirroring how matchingKeysLocked reads it. A nil
// predicate never narrows routing, so a placed write without a shard-key
// predicate fails closed as a scatter.
func MutationWhere(statement *query.DMLStatement) *sqlast.Expr {
	switch statement.Tree().Kind {
	case sqlast.KindUpdate:
		if filter := statement.Tree().Update.Filter; filter != nil {
			return filter.Where
		}
	case sqlast.KindDelete:
		if filter := statement.Tree().Delete.Filter; filter != nil {
			return filter.Where
		}
	}
	return nil
}
