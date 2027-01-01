//go:build noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	"github.com/thesyncim/vibedb-ext/indexcodec"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

type (
	sparseSearchScratchPtr struct{}
	sparseQueryVec         struct{}
	sparseFilterEval       struct{}
)

type sparseIndexMeta = indexcodec.SparseIndexMeta

type sparseRegistry struct{}
type sparseQueryPlan struct{}

func (p *sparseQueryPlan) release() {}

func (r *sparseRegistry) hasIndexName(_ string) bool       { return false }
func (r *sparseRegistry) hasTableIndexes(_ string) bool    { return false }
func (r *sparseRegistry) snapshotMetas() []sparseIndexMeta { return nil }

func (d *database) sparseRegistryLocked() (*sparseRegistry, error) { return nil, nil }
func (d *database) flushSparseIndexesLocked() error                { return nil }
func (d *database) tryDropSparseIndexLocked(_ *sqlast.DropIndexStmt) (bool, error) {
	return false, nil
}

func (c *conn) execSparseIndexDDL(_ context.Context, _ *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	return nil, errors.New("vibedb: sparsevec indexes are disabled in noext builds")
}

func compileSparseQueryPlan(_ string, _ *sqlast.SelectStmt) *sparseQueryPlan { return nil }

func (c *conn) sparseQuerySource(
	_ context.Context, _ *sparseQueryPlan, _ *table, _ *durable.Snapshot, _ []any,
) (query.Source, bool, error) {
	return query.Source{}, false, nil
}

func (d *database) sparseOnPutSeedsLocked(_ string, _ *table, _ []seedDocument) {}
func (d *database) sparseOnDeleteKeysLocked(_ string, _ *table, _ []string)     {}
func (d *database) sparseOnTxTableCommitLocked(_ string, _ *table, _ *txTable)  {}
func (d *database) sparseOnFKEditsLocked(_ string, _ *table, _ *fkTablePlan) {
}
func (d *database) sparseOnTruncateTableLocked(_ string, _ *table)         {}
func (d *database) sparseOnDropTableLocked(_ string)                       {}
func (d *database) sparseOnRenameTableLocked(_, _ string)                  {}
func (d *database) sparseOnDropColumnLocked(_, _ string)                   {}
func (d *database) sparseRebuildColumnLocked(_ string, _ *table, _ string) {}
