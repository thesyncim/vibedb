package gateway

import (
	"context"

	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// keptInsertRows holds the completed rows of an autocommit INSERT between
// attempts. The statement may be planned again, or run again in a transaction
// for its exact error. A source SELECT, sequences, random UUIDs and
// clock_timestamp() would give other rows the second time, so every attempt
// after the first stores the rows of the first.
type keptInsertRows struct {
	active     bool // an autocommit INSERT is running
	selected   bool // the documents it inserts were read by its SELECT
	table      string
	generation uint64 // of the catalog whose rules completed the rows
	documents  [][]byte
}

type keptInsertRowsKey struct{}

// keptInsertRowsFrom returns the holder of the INSERT ctx serves, or nil.
func keptInsertRowsFrom(ctx context.Context) *keptInsertRows {
	if ctx == nil {
		return nil
	}
	if kept, _ := ctx.Value(keptInsertRowsKey{}).(*keptInsertRows); kept != nil && kept.active {
		return kept
	}
	return nil
}

// rows returns the kept rows, or nil if there are none that fit snapshot.
func (k *keptInsertRows) rows(snapshot *Snapshot, table string) [][]byte {
	if k == nil || k.table != table || k.generation != snapshot.Generation() {
		return nil
	}
	return k.documents
}

// keep holds documents, which nothing may change while the statement runs.
func (k *keptInsertRows) keep(snapshot *Snapshot, table string, documents [][]byte) {
	if k != nil {
		k.table, k.generation, k.documents = table, snapshot.Generation(), documents
	}
}

// insertRowsDiffer reports an INSERT ... VALUES whose rows may differ each
// time they are evaluated.
func insertRowsDiffer(insert *sqlast.InsertStmt, constraints *driver.ClusterTableConstraints) bool {
	if constraints.DefaultsPerRow() {
		return true
	}
	for i := range insert.Rows {
		if len(insert.Rows[i].Exprs) != 0 {
			return true
		}
	}
	return false
}
