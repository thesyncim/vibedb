package gateway

import (
	"context"
	"fmt"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
)

func (b *PostgreSQLBackend) propertyGraphCatalogSnapshot() (*Snapshot, bool) {
	if b == nil || b.Executor == nil || b.Executor.catalog == nil {
		return nil, false
	}
	return b.Executor.catalog.Current(), b.propertyGraphCatalog != nil
}

func (b *PostgreSQLBackend) refreshPropertyGraphCatalog(ctx context.Context, generation uint64) bool {
	if b == nil || b.Executor == nil || generation == 0 {
		return false
	}
	if err := b.Executor.refreshAfterCatalogMiss(ctx, generation); err != nil {
		return false
	}
	if b.Executor.catalog == nil {
		return false
	}
	current := b.Executor.catalog.Current()
	return current != nil && current.Generation() > generation
}

func (s *postgresSession) PropertyGraphs(_ context.Context) []driver.PropertyGraphInfo {
	if s == nil || s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	return s.backend.Executor.catalog.Current().PropertyGraphs()
}

func (s *postgresSession) ensureLiveGraphs() *liveGraphCatalog {
	if s.liveGraphs != nil {
		return s.liveGraphs
	}
	if s.backend == nil || s.backend.Executor == nil {
		return nil
	}
	transport, ok := s.backend.Executor.client.(*ReplicatedSQLTransport)
	if !ok || transport == nil || transport.Executor == nil {
		return nil
	}
	s.liveGraphs = &liveGraphCatalog{s: s, data: transport.Executor}
	return s.liveGraphs
}

func (s *postgresSession) executePropertyGraphDDL(ctx context.Context, text string, parsed *sqlast.Statement) error {
	b := s.backend
	if create := parsed.CreatePropertyGraph; create != nil {
		if b.viewRegistry().hasRelation(create.Name) || b.sequenceManager().Exists(create.Name) {
			return fmt.Errorf("%w: relation %q already exists", driver.ErrPropertyGraphExists, create.Name)
		}
	} else if drop := parsed.DropPropertyGraph; drop != nil {
		if info, ok := b.viewRegistry().lookupRelation(drop.Name); ok {
			actual := "view"
			if info.Materialized {
				actual = "materialized view"
			}
			return fmt.Errorf("%w: DROP PROPERTY GRAPH requires a property graph; relation %q is a %s", driver.ErrWrongObjectType, drop.Name, actual)
		}
		if b.sequenceManager().Exists(drop.Name) {
			return fmt.Errorf("%w: DROP PROPERTY GRAPH requires a property graph; relation %q is a sequence", driver.ErrWrongObjectType, drop.Name)
		}
	}
	var beforeGen uint64
	if b.Executor != nil && b.Executor.catalog != nil {
		if snap := b.Executor.catalog.Current(); snap != nil {
			beforeGen = snap.Generation()
		}
	}
	var err error
	if b.DDL != nil {
		err = b.DDL(ctx, s.authority, text)
	} else if b.propertyGraphCatalog != nil {
		err = ApplyPropertyGraphDDL(ctx, b.propertyGraphCatalog, parsed)
	} else {
		return sqlast.NewFeatureNotSupportedError(text, 0, "coordinated SQL DDL is not configured for this endpoint")
	}
	if err != nil {
		return err
	}
	if beforeGen > 0 {
		b.refreshPropertyGraphCatalog(ctx, beforeGen)
	}
	return nil
}

func (s *postgresSession) validateDDLPropertyGraphObjectType(parsed *sqlast.Statement) error {
	if parsed == nil || s == nil || s.backend == nil || s.backend.Executor == nil || s.backend.Executor.catalog == nil {
		return nil
	}
	snap := s.backend.Executor.catalog.Current()
	if snap == nil || !snap.HasPropertyGraphs() {
		return nil
	}
	isGraph := func(name string) bool {
		_, ok := snap.PropertyGraph(name)
		return ok
	}
	switch parsed.Kind {
	case sqlast.KindDropTable:
		if parsed.DropTable != nil && isGraph(parsed.DropTable.Table) {
			return fmt.Errorf("%w: %q is a property graph, not a table", driver.ErrWrongObjectType, parsed.DropTable.Table)
		}
	case sqlast.KindTruncate:
		if parsed.Truncate != nil {
			tables := parsed.Truncate.Tables
			if len(tables) == 0 && parsed.Truncate.Table != "" {
				tables = []string{parsed.Truncate.Table}
			}
			for _, tbl := range tables {
				if isGraph(tbl) {
					return fmt.Errorf("%w: cannot TRUNCATE property graph %q", driver.ErrWrongObjectType, tbl)
				}
			}
		}
	case sqlast.KindAlterTable:
		if parsed.AlterTable != nil {
			if isGraph(parsed.AlterTable.Table) {
				return fmt.Errorf("%w: %q is a property graph, not a table", driver.ErrWrongObjectType, parsed.AlterTable.Table)
			}
			if parsed.AlterTable.Action == sqlast.AlterRenameTable && isGraph(parsed.AlterTable.NewName) {
				return fmt.Errorf("%w: relation %q is a property graph", driver.ErrTableExists, parsed.AlterTable.NewName)
			}
		}
	case sqlast.KindCreateIndex:
		if parsed.CreateIndex != nil && isGraph(parsed.CreateIndex.Table) {
			return fmt.Errorf("%w: cannot create index on property graph %q", driver.ErrWrongObjectType, parsed.CreateIndex.Table)
		}
	case sqlast.KindDropIndex:
		if parsed.DropIndex != nil && parsed.DropIndex.HasTable && isGraph(parsed.DropIndex.Table) {
			return fmt.Errorf("%w: %q is a property graph, not a table", driver.ErrWrongObjectType, parsed.DropIndex.Table)
		}
	case sqlast.KindDropView:
		if parsed.DropView != nil && isGraph(parsed.DropView.Name) {
			return fmt.Errorf("%w: %q is a property graph, not a view", driver.ErrWrongObjectType, parsed.DropView.Name)
		}
	case sqlast.KindDropSequence:
		if parsed.DropSequence != nil && isGraph(parsed.DropSequence.Name) {
			return fmt.Errorf("%w: %q is a property graph, not a sequence", driver.ErrWrongObjectType, parsed.DropSequence.Name)
		}
	case sqlast.KindAlterSequence:
		if parsed.AlterSequence != nil && isGraph(parsed.AlterSequence.Name) {
			return fmt.Errorf("%w: %q is a property graph, not a sequence", driver.ErrWrongObjectType, parsed.AlterSequence.Name)
		}
	case sqlast.KindCreateTable:
		if parsed.CreateTable != nil && isGraph(parsed.CreateTable.Table) {
			return fmt.Errorf("%w: relation %q is a property graph", driver.ErrTableExists, parsed.CreateTable.Table)
		}
	case sqlast.KindCreateView:
		if parsed.CreateView != nil && isGraph(parsed.CreateView.Name) {
			if parsed.CreateView.Materialized {
				return fmt.Errorf("%w: relation %q is a property graph", driver.ErrMaterializedViewExists, parsed.CreateView.Name)
			}
			return fmt.Errorf("%w: relation %q is a property graph", driver.ErrViewExists, parsed.CreateView.Name)
		}
	case sqlast.KindCreateSequence:
		if parsed.CreateSequence != nil && isGraph(parsed.CreateSequence.Name) {
			return fmt.Errorf("%w: relation %q is a property graph", driver.ErrSequenceExists, parsed.CreateSequence.Name)
		}
	}
	return nil
}

func extractStatementGraphRef(compiled *query.Statement) (referencesGraph bool, singleName string) {
	if compiled == nil {
		return false, ""
	}
	multiple := false
	compiled.ReferencesGraph(func(name string) bool {
		if !referencesGraph {
			referencesGraph = true
			singleName = name
		} else if !multiple && name != singleName {
			multiple = true
			singleName = ""
		}
		return false
	})
	return referencesGraph, singleName
}
