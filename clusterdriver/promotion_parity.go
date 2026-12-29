package clusterdriver

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// VerifyDeclaration refuses a cluster declaration whose row rules differ
// from the embedded table.
func (t ImageTable) VerifyDeclaration(createTable string, tables map[string]ImageTable) error {
	m := t.meta
	if m == nil {
		return fmt.Errorf("%w: missing source table", ErrReplicatedShardStoreProfile)
	}
	compiled, err := driver.CompileClusterTableConstraints(createTable)
	if err != nil {
		return err
	}
	// TODO(seam): export TableMeta / ClusterTableConstraints.Meta() & FKs() accessors in sql/driver/cluster_seam_schema.go
	var declared *tableMeta
	var fks []driver.ClusterForeignKey
	if compiled != nil {
		declared, fks = compiled.meta, compiled.fks
	}
	tableViews := make(map[string]replread.TableDeclView, len(tables))
	for name, entry := range tables {
		if entry.meta != nil {
			tableViews[name] = tableMetaToDeclView(entry.meta)
		}
	}
	return replread.VerifyDeclarationViews(
		tableMetaToDeclView(m),
		clusterFKsToDeclViews(declared, fks),
		driver.ReplicatedTriggerPrefix,
		tableViews,
	)
}

// TODO(seam): export CheckDeclaredColumns helper or use SchemaMetaFields in sql/driver/cluster_seam_schema.go
func checkDeclaredColumns(source *schemaMeta, declared *schemaMeta) error {
	return replread.CheckDeclaredColumns(schemaMetaToFieldViews(source), schemaMetaToFieldViews(declared))
}
