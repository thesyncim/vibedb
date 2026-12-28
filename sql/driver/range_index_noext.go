//go:build noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
)

type rangeIndexMeta struct {
	Kind        string
	Table       string
	Name        string
	ColumnPath  string
	RangeColumn string
}

type rangeIndexEntry struct{}
type rangeRegistry struct{}
type rangeQueryPlan struct{}

func (r *rangeRegistry) hasIndexName(_ string) bool    { return false }
func (r *rangeRegistry) hasTableEntries(_ string) bool { return false }
func (r *rangeRegistry) hasExcludes(_ string) bool     { return false }
func (r *rangeRegistry) tableEntries(_ string) sidecarEntrySlice[rangeIndexEntry] {
	return sidecarEntrySlice[rangeIndexEntry]{}
}
func (r *rangeRegistry) tableHasDirtyColumn(_, _ string) bool { return false }
func (r *rangeRegistry) tableExcludes(_ string) sidecarEntrySlice[rangeIndexEntry] {
	return sidecarEntrySlice[rangeIndexEntry]{}
}
func (r *rangeRegistry) lookupGiST(_, _ string) *rangeIndexEntry { return nil }
func (r *rangeRegistry) snapshotMetas() []rangeIndexMeta         { return nil }

func (d *database) rangeRegistryLocked() (*rangeRegistry, error) { return nil, nil }
func (d *database) flushRangeIndexesLocked() error               { return nil }
func (d *database) tryDropRangeIndexLocked(_ *sqlast.DropIndexStmt) (bool, error) {
	return false, nil
}
func (d *database) registerTableExcludeConstraintsLocked(_ string, _ *table, _ []sqlast.ExcludeConstraintDef) error {
	return nil
}
func (d *database) dropExcludeConstraintLocked(_, _ string) (bool, error) { return false, nil }
func (d *database) validateExcludeConstraintsLocked(_ string, _ []seedDocument, _ []string, _ bool) error {
	return nil
}
func (d *database) validateTxExcludeLocked(_ string, _ *txTable, _ []stagedTxMutation) error {
	return nil
}

func (c *conn) execRangeGiSTIndexDDL(_ context.Context, _ *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	return nil, errors.New("vibedb: GiST range indexes are disabled in noext builds")
}

func compileRangeQueryPlan(_ *sqlast.SelectStmt) *rangeQueryPlan { return nil }

func (c *conn) rangeQuerySource(
	_ context.Context, _ *rangeQueryPlan, _ *table, _ *durable.Snapshot, _ []any,
) (query.Source, bool, error) {
	return query.Source{}, false, nil
}

func (d *database) rangeOnPutSeedsLocked(_ string, _ *table, _ []seedDocument) {}
func (d *database) rangeOnDeleteKeysLocked(_ string, _ *table, _ []string)     {}
func (d *database) rangeOnTxTableCommitLocked(_ string, _ *table, _ *txTable)  {}
func (d *database) rangeOnFKEditsLocked(_ string, _ *table, _ *fkTablePlan) {
}
func (d *database) rangeOnTruncateTableLocked(_ string, _ *table) {}
func (d *database) rangeOnDropTableLocked(_ string)               {}
