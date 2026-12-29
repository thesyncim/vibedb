package clusterdriver

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// ImageTableVerifyDeclaration refuses a cluster declaration whose row rules differ
// from the embedded table.
func ImageTableVerifyDeclaration(t driver.ImageTable, createTable string, tables map[string]driver.ImageTable) error {
	m := t.Meta()
	if m == nil {
		return fmt.Errorf("%w: missing source table", ErrReplicatedShardStoreProfile)
	}
	compiled, err := driver.CompileClusterTableConstraints(createTable)
	if err != nil {
		return err
	}
	var declared *tableMeta
	var fks []driver.ClusterForeignKey
	if compiled != nil {
		declared, fks = compiled.Meta(), compiled.FKs()
	}
	tableViews := make(map[string]replread.TableDeclView, len(tables))
	for name, entry := range tables {
		if entry.Meta() != nil {
			tableViews[name] = tableMetaToDeclView(entry.Meta())
		}
	}
	return replread.VerifyDeclarationViews(
		tableMetaToDeclView(m),
		clusterFKsToDeclViews(declared, fks),
		driver.ReplicatedTriggerPrefix,
		tableViews,
	)
}

func checkDeclaredColumns(source *schemaMeta, declared *schemaMeta) error {
	return replread.CheckDeclaredColumns(schemaMetaToFieldViews(source), schemaMetaToFieldViews(declared))
}
