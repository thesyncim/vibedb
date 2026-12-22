package gateway

import (
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	"github.com/thesyncim/vibejson"
)

// resultDocuments returns the documents of a result that must have one column
// and no NULL in it. They borrow rows.
func resultDocuments(rows *colwire.Rows) ([][]byte, error) {
	if rows.Len() == 0 {
		return nil, nil
	}
	if rows.Columns() != 1 {
		return nil, ErrMalformedRequest
	}
	cells := rows.Column(0)
	docs := make([][]byte, len(cells))
	for i := range cells {
		if cells[i].IsNull() {
			return nil, ErrMalformedRequest
		}
		docs[i] = cells[i].JSON()
	}
	return docs, nil
}

// documentAt returns the document in one cell of a page and whether it is there.
func documentAt(rows *colwire.Rows, row, column int) ([]byte, bool) {
	if column >= rows.Columns() || rows.Column(column)[row].IsNull() {
		return nil, false
	}
	doc := rows.Column(column)[row].JSON()
	return doc, len(doc) != 0
}

// lastRowKey returns the first n cells of the last row as the parameters that
// resume a scan after it. ok is false if one of them is missing or NULL.
func lastRowKey(rows *colwire.Rows, n int) (params []shardservice.Param, ok bool, err error) {
	params = make([]shardservice.Param, n)
	for c := range params {
		cell, ok := documentAt(rows, rows.Len()-1, c)
		if !ok {
			return nil, false, nil
		}
		if params[c], err = backfillCursorParam(cell); err != nil {
			return nil, true, err
		}
	}
	return params, true, nil
}

// jsonKeys spells names as JSON strings.
func jsonKeys(names []string) ([][]byte, error) {
	keys := make([][]byte, len(names))
	for i := range names {
		key, err := vibejson.Marshal(&names[i])
		if err != nil {
			return nil, err
		}
		keys[i] = key
	}
	return keys, nil
}

// appendRowObject appends one row as a JSON object with the given keys, which
// jsonKeys spelled. A key without a column gets null.
func appendRowObject(dst []byte, keys [][]byte, rows *colwire.Rows, row int) []byte {
	dst = append(dst, '{')
	for c, key := range keys {
		if c > 0 {
			dst = append(dst, ',')
		}
		dst = append(append(dst, key...), ':')
		if c < rows.Columns() {
			dst = rows.Column(c)[row].AppendJSON(dst)
		} else {
			dst = append(dst, "null"...)
		}
	}
	return append(dst, '}')
}

// rowObjects returns every row as appendRowObject spells it, in shared memory.
func rowObjects(keys [][]byte, rows *colwire.Rows) [][]byte {
	docs := make([][]byte, rows.Len())
	var arena []byte
	for i := range docs {
		start := len(arena)
		arena = appendRowObject(arena, keys, rows, i)
		docs[i] = arena[start:len(arena):len(arena)]
	}
	return docs
}

// cellToDistributionScalar returns a string or number cell as a routing value
// of its own memory.
func cellToDistributionScalar(cell *query.Cell) (distribution.Scalar, bool) {
	if text, ok := cell.Text(); ok {
		return distribution.NewString(strings.Clone(text)), true
	}
	if cell.Kind() != query.TypeNumber {
		return distribution.Scalar{}, false
	}
	number, err := distribution.NewNumber(string(cell.JSON()))
	return number, err == nil
}

// rowToScalarTuple returns the first arity cells of a row and their canonical
// key. ok is false if one of them is NULL or cannot be a key.
func rowToScalarTuple(rows *colwire.Rows, row, arity int) (tuple []distribution.Scalar, key string, ok bool) {
	if rows.Columns() < arity || arity == 0 {
		return nil, "", false
	}
	tuple = make([]distribution.Scalar, arity)
	for c := range tuple {
		if tuple[c], ok = cellToDistributionScalar(&rows.Column(c)[row]); !ok {
			return nil, "", false
		}
	}
	key, err := canonicalScalarTupleKey(tuple)
	if err != nil {
		return nil, "", false
	}
	return tuple, key, true
}
