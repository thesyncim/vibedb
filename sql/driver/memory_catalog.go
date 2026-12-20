package driver

import (
	"database/sql/driver"

	"github.com/thesyncim/vibedb/ext"
)

// Extension catalogs are immutable after publication. Only DDL forks the
// manager so savepoints can keep a single pointer and rollback is constant time.
func (tc *tempCatalog) execMemoryExtension(ddl *preparedExtensionDDL) (driver.Result, error) {
	next := tc.extensions.Clone()
	if err := ddl.apply(next); err != nil {
		return nil, err
	}
	tc.extensions = next
	tc.epoch++
	return result{}, nil
}

func sequenceOwnerName(owner string) string {
	if owner == "" {
		return "vibedb"
	}
	return owner
}

func (tc *tempCatalog) snapshotMemoryCatalog(deps []string) *pgCatalogSnapshot {
	var installed, available, relations bool
	for _, name := range deps {
		switch canonicalVirtualCatalogTable(name) {
		case "pg_extension":
			installed = true
		case "pg_available_extensions":
			available = true
		default:
			relations = true
		}
	}
	var snap *pgCatalogSnapshot
	if relations {
		snap = tc.snapshotMemoryRelations()
	} else {
		snap = &pgCatalogSnapshot{}
	}
	if installed {
		snap.extensions = ext.PGExtensionRows(tc.extensions)
	}
	if available {
		snap.availableExtensions = ext.PGAvailableExtensionRows(tc.extensions)
	}
	return snap
}

func (tc *tempCatalog) snapshotMemoryRelations() *pgCatalogSnapshot {
	sequences := make([]SequenceInfo, 0, len(tc.sequences))
	for name, seq := range tc.sequences {
		m := seq.meta
		sequences = append(sequences, SequenceInfo{Name: name, DataType: m.DataType, Start: m.Start, MinValue: m.MinValue, MaxValue: m.MaxValue, Increment: m.Increment, Cycle: m.Cycle, Cache: m.Cache, HasLast: seq.curCalled, LastValue: seq.curValue})
	}
	snap := snapshotPGCatalogFromInfoWithSequences(tc.tableInfos(), catalogViewInfos(tc.views), sequences)
	if len(tc.propertyGraphs) != 0 {
		pgs := propertyGraphInfosFromMap(tc.propertyGraphs)
		snap.propertyGraphs = make([]pgPropertyGraphRow, len(pgs))
		for i, pg := range pgs {
			snap.propertyGraphs[i] = pgPropertyGraphRow{
				name: pg.Name,
				oid:  snap.oids.oidFor("propgraph:" + pg.Name),
			}
		}
	}
	for i := range snap.sequences {
		seq := &snap.sequences[i]
		seq.owner = tc.sequences[seq.name].owner
	}
	return snap
}
