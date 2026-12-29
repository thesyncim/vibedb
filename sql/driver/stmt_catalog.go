package driver

import (
	"context"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// requiresCatalogSource honors the prepared runtime's source contract. A
// catalog can be required either for multiple physical relations or because a
// source-free intermediate must rebind a deeper physical read; distinct-name
// counts alone cannot distinguish those cases.
func (s *stmt) requiresCatalogSource() bool {
	return s != nil && s.query != nil && s.query.RequiresCatalog()
}

// sourceIndependentStatement is the single adapter boundary for a prepared
// query whose root reads no relation. The query runtime is authoritative here:
// an unreferenced SELECT CTE is parsed and prepared for semantic validation but
// contributes neither execution nor dependency/catalog classification. The
// RequiresCatalog guard remains necessary because a root without FROM can
// still execute a physical predicate subquery.
func sourceIndependentStatement(statement *query.Statement) bool {
	return statement != nil && statement.Table() == "" &&
		!statement.RequiresCatalog()
}

// usesDirectDurableCatalog is the cross-layer source contract for SQL JOINs.
// The generalized relation pipeline owns operand materialization and can
// consume every physical source from one FromFileDatabase cut. The legacy
// physical equi-join pipeline retains the driver's existing bounded heap path
// until the durable executor can publish projected fan-out rows itself.
// Keeping the decision on the prepared statement makes the ordinary no-JOIN
// path one nil-cheap pointer test with no feature state or allocation.
func (s *stmt) usesDirectDurableCatalog() bool {
	return s != nil && s.query != nil && s.query.UsesDirectCatalogExecution()
}

func (s *stmt) transactionRequiresCatalogSource() bool {
	return s.requiresCatalogSource()
}

func (s *stmt) missingDependency(name string, transaction bool) error {
	for i := range s.dependencies {
		if s.dependencies[i].name == name {
			return missingTableDependency(
				name, s.dependencies[i].pos, transaction,
			)
		}
	}
	if s.tree != nil && s.tree.Select != nil && len(s.tree.Select.From) != 0 {
		return missingTableDependency(
			name, s.tree.Select.From[0].Pos, transaction,
		)
	}
	return missingTableDependency(name, 0, transaction)
}

// snapshotCatalogDependenciesLocked captures every physical relation the
// prepared statement may read at one durable instant. The caller holds db.mu
// for reading; retaining that lock through SnapshotTables keeps DROP and
// replacement publication from changing the catalog between name resolution
// and the generation cut. The connection-owned destination retains only its
// high-water scratch after Close, so a stable catalog capture is allocation
// free once warm and cannot leak leases across executions.
func (s *stmt) snapshotCatalogDependenciesLocked(
	ctx context.Context,
) (*durable.DatabaseSnapshot, error) {
	clear(s.conn.joinCatalog)
	collections := s.conn.joinCatalog[:0]
	for _, dependency := range s.dependencies {
		t, ok := s.conn.db.tables.find(dependency.name)
		if !ok {
			s.conn.releaseJoinCatalog(collections)
			return nil,
				missingTableDependency(
					dependency.name, dependency.pos, false,
				)
		}
		if t.meta.isUnpopulatedMatView() {
			s.conn.releaseJoinCatalog(collections)
			return nil, errUnpopulatedMatView(dependency.name)
		}
		collections = append(collections, durable.NamedTable{
			Name: dependency.name, Table: t.collection,
		})
	}
	if err := contextCheckpoint(ctx); err != nil {
		s.conn.releaseJoinCatalog(collections)
		return nil, err
	}
	err := durable.SnapshotTablesIntoContext(
		ctx, &s.conn.joinSnapshot, collections,
	)
	s.conn.releaseJoinCatalog(collections)
	if err != nil {
		return nil, err
	}
	return &s.conn.joinSnapshot, nil
}

// validateCatalogDependenciesForExplain performs the source-acquisition part
// of ordinary execution without materializing or scanning rows. A logical
// EXPLAIN may omit physical access details for catalog plans, but it must not
// claim an executable plan after one of its recursively discovered physical
// dependencies has disappeared or can no longer be snapshotted.
func (s *stmt) validateCatalogDependenciesForExplain(ctx context.Context) error {
	if s.conn.tx != nil {
		if s.conn.tx.done {
			return errors.New("vibedb: transaction is finished")
		}
		for _, dependency := range s.dependencies {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			if _, ok := s.conn.tx.tables.find(dependency.name); !ok {
				return missingTableDependency(
					dependency.name, dependency.pos, true,
				)
			}
		}
		return contextCheckpoint(ctx)
	}
	if err := rlockContext(ctx, &s.conn.db.mu); err != nil {
		return err
	}
	catalog, err := s.snapshotCatalogDependenciesLocked(ctx)
	s.conn.db.mu.RUnlock()
	if err != nil {
		return err
	}
	if err := catalog.Close(); err != nil {
		return err
	}
	return contextCheckpoint(ctx)
}

func errUnpopulatedMatView(name string) error {
	return fmt.Errorf(
		"%w: %q; run REFRESH MATERIALIZED VIEW to populate it",
		ErrMaterializedViewNotPopulated, name,
	)
}

func (c *conn) releaseJoinCatalog(collections []durable.NamedTable) {
	c.joinCatalog = collections
	clear(c.joinCatalog)
	c.joinCatalog = c.joinCatalog[:0]
}
