package driver

import (
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibetin/pgfts"
)

// valuesInsert turns the VALUES rows of one INSERT into documents, and a file
// table's documents into keys. Memory tables, file autocommit, explicit
// transactions, secondary-unique upserts and captured mutations all encode
// their rows here.
type valuesInsert struct {
	rows         InsertRows
	statement    *query.DMLStatement
	insert       *sqlast.InsertStmt
	args         []any
	primary      vibejson.CompiledPointer
	primaries    []vibejson.CompiledPointer
	maxKeyBytes  int
	rawValidated bool
	// storeChecksTypes says the store validates each document as it writes
	// it, so a row that breaks no other rule is not validated twice.
	storeChecksTypes bool
	// documents and keys are statement arenas that hold every resolved row.
	// Nil gives each row its own allocation, for rows that outlive them.
	documents, keys *[]byte
	// memory is the memory table the rows go to. It numbers its rows when it
	// has no primary key.
	memory *tempTable
	// flatPlan caches the single-pass direct encoding/validation plan for fixed-schema VALUES inserts.
	flatPlan        FlatInsertPlan
	allDirectFlat   bool
	canonicalActive *bool
	exprPlan        insertExprPlan
	tsvScratch      pgfts.TSVector
	tsvBuf          []byte
}

func (f *valuesInsert) row(row *sqlast.InsertRow) ([]byte, string, error) {
	if doc, ok, err := f.tryDirectFlatRow(row); ok {
		if err != nil {
			return nil, "", err
		}
		if err := f.rows.checkConstraints(doc); err != nil {
			return nil, "", f.refuse(doc, err)
		}
		key, err := f.key(doc)
		if err != nil {
			return nil, "", f.refuse(doc, err)
		}
		return doc, key, nil
	}
	f.allDirectFlat = false
	if f.canonicalActive != nil {
		*f.canonicalActive = false
	}
	doc, err := f.encode(row)
	if err != nil {
		return nil, "", err
	}
	return f.complete(doc)
}

func (f *valuesInsert) tryDirectFlatRow(row *sqlast.InsertRow) ([]byte, bool, error) {
	if f.documents == nil || f.insert == nil || len(f.insert.Columns) == 0 ||
		row == nil || len(row.Exprs) != 0 || f.rows.triggers || f.rows.meta == nil {
		return nil, false, nil
	}
	enc := FlatInsertEncoder{insert: f.insert}
	if !f.flatPlan.compiled {
		enc.compileDirectPlan(&f.flatPlan, f.rows.meta, f.rows.schema)
	}
	if !f.flatPlan.ok {
		return nil, false, nil
	}
	arena, doc, ok := enc.encodePreparedFlat(*f.documents, &f.flatPlan, row, f.args, f.rows.meta, f.rows.schema, f.rows.maxBytes)
	if !ok {
		return nil, false, nil
	}
	*f.documents = arena
	return doc, true, nil
}

// complete applies the table's rules to an encoded row and derives its key.
func (f *valuesInsert) complete(doc []byte) ([]byte, string, error) {
	f.allDirectFlat = false
	if f.canonicalActive != nil {
		*f.canonicalActive = false
	}
	doc, err := f.rows.rewrite(doc)
	if err != nil {
		return nil, "", err
	}
	if len(doc) > f.rows.maxBytes {
		return nil, "", durable.ErrDocumentTooLarge
	}
	if f.storeChecksTypes {
		err = f.rows.checkConstraints(doc)
	} else {
		err = f.rows.check(doc)
	}
	if err != nil {
		return nil, "", f.refuse(doc, err)
	}
	key, err := f.key(doc)
	if err != nil {
		return nil, "", f.refuse(doc, err)
	}
	return doc, key, nil
}

// refuse returns the error for a row that failed a later rule than its
// column types. A type or NOT NULL failure the store has yet to find comes
// first.
func (f *valuesInsert) refuse(doc []byte, err error) error {
	if f.storeChecksTypes {
		if typeErr := validateDocument(f.rows.schema, doc, f.rows.maxBytes, f.rows.tape); typeErr != nil {
			return typeErr
		}
	}
	return err
}

func (f *valuesInsert) encode(row *sqlast.InsertRow) ([]byte, error) {
	meta, limit := f.rows.meta, f.rows.maxBytes
	if len(f.insert.Columns) == 0 {
		return operandDocument(f.statement, row.Values[0], f.args)
	}
	if len(row.Exprs) > 0 {
		var arena []byte
		if f.documents != nil {
			arena = *f.documents
		}
		start := len(arena)
		f.exprPlan.statement = f.statement
		arena, err := encodeFlatInsertDocumentWithExprsPlanInto(
			arena, f.statement.InsertFlatFieldOrdinals(),
			f.statement.SQL(), f.insert, row, f.args, limit, f.rows.env, meta,
			&f.tsvScratch, &f.tsvBuf, &f.exprPlan,
		)
		if f.documents != nil {
			if err != nil {
				*f.documents = arena[:start]
				return nil, err
			}
			*f.documents = arena
		}
		if err != nil {
			return nil, err
		}
		return arena[start:len(arena):len(arena)], nil
	}
	var arena []byte
	if f.documents != nil {
		arena = *f.documents
	}
	start := len(arena)
	arena, err := encodeFlatInsertDocumentInto(
		arena, f.statement.InsertFlatFieldOrdinals(), f.statement.InsertFlatKeyJSONBytes(),
		f.insert, row, f.args, limit, f.rawValidated, meta,
	)
	if f.documents != nil {
		if err != nil {
			*f.documents = arena[:start]
			return nil, err
		}
		*f.documents = arena
	}
	if err != nil {
		return nil, err
	}
	return arena[start:len(arena):len(arena)], nil
}

func (f *valuesInsert) key(doc []byte) (string, error) {
	if f.memory != nil && f.memory.syntheticPK {
		return f.memory.nextSyntheticKey(), nil
	}
	if f.keys == nil {
		var scratch [128]byte
		buf, err := f.appendKey(scratch[:0], doc)
		return string(buf), err
	}
	start := len(*f.keys)
	buf, err := f.appendKey(*f.keys, doc)
	if err != nil {
		*f.keys = buf[:start]
		return "", err
	}
	*f.keys = buf
	return byteview.String(buf[start:]), nil
}

func (f *valuesInsert) appendKey(dst, doc []byte) ([]byte, error) {
	return appendPrimaryKey(dst, doc, f.rows.meta.PrimaryKey, f.primary, f.rows.meta.PrimaryKeys, f.primaries, f.maxKeyBytes)
}

func appendPrimaryKey(
	dst, doc []byte,
	primaryKey string,
	primary vibejson.CompiledPointer,
	primaryKeys []string,
	primaries []vibejson.CompiledPointer,
	maxKeyBytes int,
) ([]byte, error) {
	if len(primaries) <= 1 {
		dst, _, err := appendDocumentKey(dst, doc, primaryKey, primary, maxKeyBytes)
		return dst, err
	}
	start := len(dst)
	for i, p := range primaries {
		var err error
		dst, _, err = appendDocumentKey(dst, doc, primaryKeys[i], p, maxKeyBytes-(len(dst)-start))
		if err != nil {
			return dst, err
		}
	}
	return dst, nil
}
