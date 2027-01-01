//go:build noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

type trgmSearchScratchPtr struct{}

type trgmIndexMeta struct {
	Table      string
	Name       string
	ColumnPath string
}

type trgmRegistry struct{}
type trgmQueryPlan struct{}

func (p *trgmQueryPlan) release() {}

func (r *trgmRegistry) hasIndexName(_ string) bool     { return false }
func (r *trgmRegistry) hasTableIndexes(_ string) bool  { return false }
func (r *trgmRegistry) snapshotMetas() []trgmIndexMeta { return nil }

func (d *database) trgmRegistryLocked() (*trgmRegistry, error) { return nil, nil }
func (d *database) flushTrgmIndexesLocked() error              { return nil }
func (d *database) tryDropTrgmIndexLocked(_ *sqlast.DropIndexStmt) (bool, error) {
	return false, nil
}

func (c *conn) execTrgmIndexDDL(_ context.Context, _ *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	return nil, errors.New("vibedb: trgm indexes are disabled in noext builds")
}

func compileTrgmQueryPlan(_ string, _ *sqlast.SelectStmt) *trgmQueryPlan { return nil }

func (c *conn) trgmQuerySource(
	_ context.Context, _ *trgmQueryPlan, _ *table, _ *durable.Snapshot, _ []any,
) (query.Source, bool, error) {
	return query.Source{}, false, nil
}

func (d *database) trgmOnPutSeedsLocked(_ string, _ *table, _ []seedDocument) {}
func (d *database) trgmOnDeleteKeysLocked(_ string, _ *table, _ []string)     {}
func (d *database) trgmOnTxTableCommitLocked(_ string, _ *table, _ *txTable)  {}
func (d *database) trgmOnFKEditsLocked(_ string, _ *table, _ *fkTablePlan) {
}
func (d *database) trgmOnTruncateTableLocked(_ string, _ *table)         {}
func (d *database) trgmOnDropTableLocked(_ string)                       {}
func (d *database) trgmOnRenameTableLocked(_, _ string)                  {}
func (d *database) trgmOnDropColumnLocked(_, _ string)                   {}
func (d *database) trgmRebuildColumnLocked(_ string, _ *table, _ string) {}
