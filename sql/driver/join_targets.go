package driver

import (
	"cmp"
	"context"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// joinTargets are the rows a join-selected UPDATE or DELETE changes, in key
// order. The join runs to its end before the first write. A row it matches
// more than once changes once, with the values of its first match.
type joinTargets struct {
	keys   []string
	rows   []joinTarget // aligned with keys
	values [][]byte     // the SET values, width of them for each match
	width  int
	arena  []byte
	source joinedReturning
	seen   map[string]struct{}
}

type joinTarget struct {
	key string
	at  int // its place among the matches kept
}

// end drops the statement's rows.
func (j *joinTargets) end() { *j = joinTargets{} }

// read keeps what the statement needs of cursor, which the first write may
// overwrite. update is nil for DELETE.
func (j *joinTargets) read(ctx context.Context, cursor *query.Cursor, table *table, update *sqlast.UpdateStmt, maxKeyBytes, maxDocumentBytes int) error {
	return j.readWithKey(ctx, cursor, update, maxDocumentBytes, func(cur *query.Cursor) (string, error) {
		return joinedTargetKey(table, cur, maxKeyBytes)
	})
}

func (j *joinTargets) readTemp(ctx context.Context, cursor *query.Cursor, tbl *tempTable, update *sqlast.UpdateStmt, maxKeyBytes, maxDocumentBytes int) error {
	return j.readWithKey(ctx, cursor, update, maxDocumentBytes, func(cur *query.Cursor) (string, error) {
		if tbl.syntheticPK {
			key, ok := extractTempRowID(cur.Cell(0).Payload())
			if !ok {
				if update != nil {
					return "", errors.New("vibedb: internal temp rowid missing in UPDATE join filter")
				}
				return "", errors.New("vibedb: internal temp rowid missing in DELETE join filter")
			}
			return key, nil
		}
		return tbl.documentKey(cur.Cell(0).Payload(), maxKeyBytes)
	})
}

func (j *joinTargets) readWithKey(ctx context.Context, cursor *query.Cursor, update *sqlast.UpdateStmt, maxDocumentBytes int, keyOf func(*query.Cursor) (string, error)) error {
	j.seen = make(map[string]struct{})
	if update != nil {
		j.width = len(update.Assignments)
	}
	for cursor.Next() {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		key, err := keyOf(cursor)
		if err != nil {
			return err
		}
		if _, again := j.seen[key]; again {
			continue
		}
		j.seen[key] = struct{}{}
		j.rows = append(j.rows, joinTarget{key: key, at: len(j.rows)})
		if update == nil {
			continue
		}
		for i := range j.width {
			cell := cursor.Cell(1 + i)
			value := cell.JSON()
			if cell.IsNull() || len(value) == 0 {
				value = jsonNullBytes
			} else if cell.Kind() == query.TypeNumber {
				if integer, ok := canonicalComputedInteger(value, maxDocumentBytes); ok {
					value = integer
				}
			}
			start := len(j.arena)
			j.arena = append(j.arena, value...)
			j.values = append(j.values, j.arena[start:len(j.arena):len(j.arena)])
		}
		j.source.capture(cursor, update)
	}
	slices.SortFunc(j.rows, func(a, b joinTarget) int { return cmp.Compare(a.key, b.key) })
	j.keys = make([]string, len(j.rows))
	for i := range j.rows {
		j.keys[i] = j.rows[i].key
	}
	return nil
}

// row returns the SET values of the i-th row in key order.
func (j *joinTargets) row(i int) [][]byte {
	at := j.rows[i].at * j.width
	return j.values[at : at+j.width]
}

// returned is the row RETURNING reads for the i-th row in key order: document
// with the join's source columns beside it.
func (j *joinTargets) returned(i int, document []byte) []byte {
	return j.source.document(j.rows[i].at, document)
}
