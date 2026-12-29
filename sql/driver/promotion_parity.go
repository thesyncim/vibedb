//go:build !norepl

package driver

import (
	"fmt"

	"github.com/thesyncim/vibedb/internal/repldriver/replread"
)

// VerifyDeclaration refuses a cluster declaration whose row rules differ
// from the embedded table.
func (t ImageTable) VerifyDeclaration(createTable string, tables map[string]ImageTable) error {
	m := t.meta
	if m == nil {
		return fmt.Errorf("%w: missing source table", ErrReplicatedShardStoreProfile)
	}
	compiled, err := CompileClusterTableConstraints(createTable)
	if err != nil {
		return err
	}
	var declared *tableMeta
	var fks []ClusterForeignKey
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
		ReplicatedTriggerPrefix,
		tableViews,
	)
}

func (source *schemaMeta) checkDeclaredColumns(declared *schemaMeta) error {
	return replread.CheckDeclaredColumns(schemaMetaToFieldViews(source), schemaMetaToFieldViews(declared))
}
