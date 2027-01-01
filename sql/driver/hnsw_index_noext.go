//go:build noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/indexcodec"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

type hnswSearchResults struct{}
type hnswFilterEval struct{}
type hnswIndexEntry struct{}

type hnswIndexMeta = indexcodec.HNSWIndexMeta

type hnswRegistry struct{}

func (r *hnswRegistry) snapshotMetas() []hnswIndexMeta                   { return nil }
func (r *hnswRegistry) hasIndexName(_ string) bool                       { return false }
func (r *hnswRegistry) hasTableIndexes(_ string) bool                    { return false }
func (r *hnswRegistry) vectorFallbackExt(base *ext.Manager) *ext.Manager { return base }

func (d *database) hnswRegistryLocked() (*hnswRegistry, error) {
	return nil, nil
}
func (d *database) flushHNSWIndexesLocked() error { return nil }
func (d *database) validateDropHNSWIndexLocked(_ *sqlast.DropIndexStmt) (bool, error) {
	return false, nil
}
func (d *database) tryDropHNSWIndexLocked(_ *sqlast.DropIndexStmt) (bool, error) {
	return false, nil
}

type preparedHNSWIndexDDL struct{}
type hnswQueryPlan struct{}

func (p *hnswQueryPlan) release() {}

func (c *conn) prepareHNSWIndexDDL(_ *sqlast.Statement) (*preparedHNSWIndexDDL, error) {
	return nil, errors.New("vibedb: HNSW indexes are disabled in noext builds")
}

func (c *conn) execHNSWIndexDDL(_ context.Context, _ *preparedHNSWIndexDDL) (sqldriver.Result, error) {
	return nil, errors.New("vibedb: HNSW indexes are disabled in noext builds")
}

func compileHNSWQueryPlan(_ string, _ *sqlast.SelectStmt) *hnswQueryPlan { return nil }

func (c *conn) hnswQuerySource(
	_ context.Context, _ *hnswQueryPlan, _ *table, _ *durable.Snapshot, _ []any,
) (query.Source, bool, bool, error) {
	return query.Source{}, false, false, nil
}

func (d *database) hnswOnPutSeedsLocked(_ string, _ *table, _ []seedDocument) {}
func (d *database) hnswOnDeleteKeysLocked(_ string, _ *table, _ []string)     {}
func (d *database) hnswOnTxTableCommitLocked(_ string, _ *table, _ *txTable)  {}
func (d *database) hnswOnFKEditsLocked(_ string, _ *table, _ *fkTablePlan) {
}
func (d *database) hnswOnTruncateTableLocked(_ string, _ *table)         {}
func (d *database) hnswOnDropTableLocked(_ string)                       {}
func (d *database) hnswOnRenameTableLocked(_, _ string)                  {}
func (d *database) hnswOnDropColumnLocked(_, _ string)                   {}
func (d *database) hnswRebuildColumnLocked(_ string, _ *table, _ string) {}

func populatePGHNSWIndexes(_ *store.Table, _ *pgCatalogSnapshot, seq int, buf []byte) (int, []byte, error) {
	return seq, buf, nil
}

func (c *conn) execSetConfig(stmt *sqlast.SetConfigStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing SET configuration descriptor")
	}
	var fold foldBuffer
	return execCommonSetConfig(stmt, fold.lower(stmt.Name))
}
