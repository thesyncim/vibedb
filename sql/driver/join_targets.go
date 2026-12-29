package driver

import (
	"cmp"
	"context"
	"errors"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// joinTargets are the rows a join-selected UPDATE or DELETE changes, in key
// order. The join runs to its end before the first write. A row it matches
// more than once changes once, with the values of its first match.
type joinTargets struct {
	keys   []string
	order  []int32 // the match behind each key, or nil when they came in key order
	arena  []byte  // the SET values, width of them for each match
	ends   []int
	width  int
	source joinedReturning
	seen   *bytemap.Set
	set    [][]byte // what row returned last
	block  []byte   // holds keys
	cell   []byte   // a key column's JSON
}

// end drops the statement's rows.
func (j *joinTargets) end() {
	seen := j.seen
	if seen != nil {
		if len(j.keys)*32 > maxRetainedAccessBytes {
			_ = seen.Close()
			seen = nil
		} else {
			seen.Reset()
		}
	}
	*j = joinTargets{seen: seen}
}

// read keeps what the statement needs of cursor, which the first write may
// overwrite. width is the statement's JoinKey, and once says that no row
// matches twice. update is nil for DELETE.
func (j *joinTargets) read(ctx context.Context, cursor *query.Cursor, table *table, width int, once bool, update *sqlast.UpdateStmt, returningSources []sqlast.PathExpr, maxKeyBytes, maxDocumentBytes int) error {
	return j.readWithKey(ctx, cursor, once, update, returningSources, maxDocumentBytes, func(cur *query.Cursor) (string, error) {
		if width == 0 {
			return table.joinedTargetKey(cur, 0, maxKeyBytes)
		}
		start := len(j.block)
		block, err := appendJoinedKey(j.block, &j.cell, table, cur, width, maxKeyBytes)
		if err != nil {
			return "", err
		}
		key := byteview.String(block[start:])
		if j.block = block; cap(block)-len(block) < len(key) {
			j.block = make([]byte, 0, max(1<<10, min(2*cap(block), 1<<20), 2*len(key)))
		}
		return key, nil
	})
}

func (j *joinTargets) readTemp(ctx context.Context, cursor *query.Cursor, tbl *tempTable, update *sqlast.UpdateStmt, returningSources []sqlast.PathExpr, maxKeyBytes, maxDocumentBytes int) error {
	return j.readWithKey(ctx, cursor, false, update, returningSources, maxDocumentBytes, func(cur *query.Cursor) (string, error) {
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

func (j *joinTargets) readWithKey(ctx context.Context, cursor *query.Cursor, once bool, update *sqlast.UpdateStmt, returningSources []sqlast.PathExpr, maxDocumentBytes int, keyOf func(*query.Cursor) (string, error)) error {
	if !once {
		if j.seen == nil {
			j.seen = bytemap.NewSet(0)
		} else {
			j.seen.Reset()
		}
	}
	if update != nil {
		j.width = len(update.Assignments)
		j.set = make([][]byte, j.width)
	}
	sorted := true
	for cursor.Next() {
		if len(j.keys)&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, err := keyOf(cursor)
		if err != nil {
			return err
		}
		if !once {
			if !j.seen.Add(byteview.Bytes(key)) {
				continue
			}
		}
		if n := len(j.keys); n != 0 && key <= j.keys[n-1] {
			sorted = false
		}
		j.keys = append(j.keys, key)
		if update == nil {
			j.source.capture(cursor, 1, returningSources)
			continue
		}
		for i := range j.width {
			start := len(j.arena)
			cell := cursor.Cell(1 + i)
			if cell.IsNull() {
				j.arena = append(j.arena, jsonNullBytes...)
			} else if j.arena = cell.AppendJSON(j.arena); len(j.arena) == start {
				j.arena = append(j.arena, jsonNullBytes...)
			} else if cell.Kind() == query.TypeNumber && !plainInteger(j.arena[start:]) {
				if integer, ok := canonicalComputedInteger(j.arena[start:], maxDocumentBytes); ok {
					j.arena = append(j.arena[:start], integer...)
				}
			}
			j.ends = append(j.ends, len(j.arena))
		}
		j.source.capture(cursor, 1+j.width, returningSources)
	}
	if sorted {
		return nil
	}
	j.order = make([]int32, len(j.keys))
	for i := range j.order {
		j.order[i] = int32(i)
	}
	slices.SortFunc(j.order, func(a, b int32) int { return cmp.Compare(j.keys[a], j.keys[b]) })
	keys := make([]string, len(j.keys))
	for i, at := range j.order {
		keys[i] = j.keys[at]
	}
	j.keys = keys
	return nil
}

// plainInteger reports whether text is an integer in its only spelling.
func plainInteger(text []byte) bool {
	if len(text) > 1 && text[0] == '-' && text[1] != '0' {
		text = text[1:]
	}
	for _, c := range text {
		if c < '0' || c > '9' {
			return false
		}
	}
	return len(text) != 0 && (len(text) == 1 || text[0] != '0')
}

// match returns the place of the i-th row in key order among the matches.
func (j *joinTargets) match(i int) int {
	if j.order == nil {
		return i
	}
	return int(j.order[i])
}

// share returns j for another goroutine to call row on.
func (j *joinTargets) share() *joinTargets {
	return &joinTargets{order: j.order, arena: j.arena, ends: j.ends, width: j.width, set: make([][]byte, j.width)}
}

// row returns the SET values of the i-th row in key order, until its next
// call.
func (j *joinTargets) row(i int) [][]byte {
	at := j.match(i) * j.width
	start := 0
	if at != 0 {
		start = j.ends[at-1]
	}
	for k := range j.set {
		end := j.ends[at+k]
		j.set[k] = j.arena[start:end:end]
		start = end
	}
	return j.set
}

// returned is the row RETURNING reads for the i-th row in key order: document
// with the join's source columns beside it.
func (j *joinTargets) returned(i int, document []byte) []byte {
	return j.source.document(j.match(i), document)
}
