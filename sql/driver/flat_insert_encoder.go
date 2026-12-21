package driver

import (
	"errors"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// FlatInsertEncoder shares the local SQL runtime's canonical document encoder
// with distributed mutation lowering. It borrows the validated INSERT AST.
type FlatInsertEncoder struct {
	meta     *tableMeta
	insert   *sqlast.InsertStmt
	ordinals []uint32
	keyBytes uint64
	// src and env evaluate VALUES items that are expressions (nextval(...),
	// 'a' || $1, now()) through the same evaluator the local runtime uses.
	src string
	env ExprEnv
}

// BindExpressions supplies the statement text and the environment (session
// sequences and statement clock) for rows whose VALUES items are
// expressions. Without it such a row is refused.
func (e *FlatInsertEncoder) BindExpressions(src string, env ExprEnv) {
	if e != nil {
		e.src, e.env = src, env
	}
}

// PrepareFlatInsertEncoder uses the target schema to interpret SQL literals
// for declared JSON and JSONB columns.
func (c *ClusterTableConstraints) PrepareFlatInsertEncoder(insert *sqlast.InsertStmt) (*FlatInsertEncoder, error) {
	encoder, err := PrepareFlatInsertEncoder(insert)
	if err == nil && c.HasJSONColumns() {
		encoder.meta = c.meta
	}
	return encoder, err
}

// PrepareFlatInsertEncoder prepares an encoder without target column types.
func PrepareFlatInsertEncoder(insert *sqlast.InsertStmt) (*FlatInsertEncoder, error) {
	if insert == nil || len(insert.Columns) == 0 || insert.Source != nil {
		return nil, errors.New("vibedb: expected flat INSERT VALUES")
	}
	var layout query.InsertFlatLayout
	encoder := NewFlatInsertEncoder(&layout, insert, nil)
	return &encoder, nil
}

// NewFlatInsertEncoder borrows the parsed fields and the layout until the
// caller resets either. Call only for a parsed INSERT with explicit columns.
func NewFlatInsertEncoder(layout *query.InsertFlatLayout, insert *sqlast.InsertStmt, c *ClusterTableConstraints) FlatInsertEncoder {
	ordinals, keyBytes := layout.Compile(insert)
	e := FlatInsertEncoder{insert: insert, ordinals: ordinals, keyBytes: keyBytes}
	if c.HasJSONColumns() {
		e.meta = c.meta
	}
	return e
}

func (e *FlatInsertEncoder) Encode(row *sqlast.InsertRow, args []any, maxBytes int) ([]byte, error) {
	return e.EncodeInto(nil, row, args, maxBytes)
}

// EncodeInto appends the canonical flat INSERT JSON document for row onto dst
// and returns the extended slice, allowing multi-row callers to pack a batch
// into one reusable arena.
func (e *FlatInsertEncoder) EncodeInto(dst []byte, row *sqlast.InsertRow, args []any, maxBytes int) ([]byte, error) {
	if e == nil || row == nil {
		return dst, errors.New("vibedb: invalid flat INSERT encoder")
	}
	if len(row.Exprs) > 0 {
		if e.src == "" {
			return dst, errors.New("vibedb: INSERT VALUES expressions need the statement's evaluation environment")
		}
		document, err := encodeFlatInsertDocumentWithExprs(e.src, e.insert, row, args, maxBytes, e.env, e.meta)
		if err != nil {
			return dst, err
		}
		return append(dst, document...), nil
	}
	return encodeFlatInsertDocumentInto(dst, e.ordinals, e.keyBytes, e.insert, row, args, maxBytes, false, e.meta)
}
