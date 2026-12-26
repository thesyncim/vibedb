//go:build noext

package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

type hnswSearchResults struct{}
type hnswFilterEval struct{}
type hnswIndexEntry struct{}

type hnswIndexMeta struct {
	Table      string
	Name       string
	ColumnPath string
}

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
func (d *database) hnswOnTruncateTableLocked(_ string, _ *table) {}
func (d *database) hnswOnDropTableLocked(_ string)               {}

func populatePGHNSWIndexes(_ *store.Table, _ *pgCatalogSnapshot, seq int, buf []byte) (int, []byte, error) {
	return seq, buf, nil
}

func (c *conn) execSetConfig(stmt *sqlast.SetConfigStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing SET configuration descriptor")
	}
	switch sota5ToLowerASCIIFast(stmt.Name) {
	case "client_encoding":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !sota5EqFoldASCII(v, "UTF8") && !sota5EqFoldASCII(v, "UTF-8") && !sota5EqFoldASCII(v, "UNICODE") && !sota5EqFoldASCII(v, "DEFAULT") {
				return nil, fmt.Errorf("vibedb: unsupported client_encoding %q (expected UTF8)", stmt.Value)
			}
		}
		return result{}, nil
	case "standard_conforming_strings":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !sota5EqFoldASCII(v, "on") && !sota5EqFoldASCII(v, "true") && v != "1" && !sota5EqFoldASCII(v, "yes") && !sota5EqFoldASCII(v, "default") {
				return nil, fmt.Errorf("vibedb: standard_conforming_strings must be on (got %q)", stmt.Value)
			}
		}
		return result{}, nil
	case "search_path":
		if !stmt.Reset {
			for _, part := range strings.Split(stmt.Value, ",") {
				p := strings.Trim(strings.TrimSpace(part), `"`)
				if p == "" || sota5EqFoldASCII(p, "public") || sota5EqFoldASCII(p, "pg_catalog") || sota5EqFoldASCII(p, "$user") || sota5EqFoldASCII(p, "default") {
					continue
				}
				return nil, fmt.Errorf("vibedb: unsupported search_path schema %q", p)
			}
		}
		return result{}, nil
	case "pg_trgm.word_similarity_threshold",
		"ivfflat.probes",
		"statement_timeout",
		"lock_timeout",
		"idle_in_transaction_session_timeout",
		"idle_session_timeout",
		"check_function_bodies",
		"xmloption",
		"client_min_messages",
		"row_security",
		"default_tablespace",
		"default_table_access_method",
		"default_transaction_isolation",
		"default_transaction_read_only",
		"application_name",
		"bytea_output",
		"datestyle",
		"extra_float_digits",
		"intervalstyle",
		"synchronous_commit",
		"timezone",
		"transaction_timeout",
		"all":
		return result{}, nil
	default:
		return nil, fmt.Errorf("vibedb: unrecognized configuration parameter %q", stmt.Name)
	}
}
