package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// addedColumn is the column one ALTER TABLE ... ADD COLUMN declares: the
// metadata it contributes and the value it gives each existing row. The value
// is the one INSERT would compute, evaluated once per row, so nextval() and
// gen_random_uuid() differ between rows and now() does not.
type addedColumn struct {
	column *sqlast.ColumnDef
	path   string
	key    string
	fills  bool

	// sequence is the one a SERIAL or IDENTITY column owns. It is private to
	// the statement until the rewritten table is published with it.
	sequence *runtimeSequence

	env     ExprEnv
	field   *compiledDefaultField
	meta    *tableMeta
	scratch []byte
	tape    []vibejson.IndexEntry
}

func newAddedColumn(column *sqlast.ColumnDef, env ExprEnv) (*addedColumn, error) {
	a := &addedColumn{column: column, env: env}
	if column.Path == nil {
		return a, nil
	}
	a.path = string(column.Path.AppendPointer(nil))
	a.key = strings.TrimPrefix(a.path, "/")
	a.fills = column.HasDefault && strings.TrimSpace(column.DefaultSQL) != "" || a.ownsSequence()
	if a.fills {
		key, ok := unescapeTopLevelPointerKey(a.path)
		if !ok {
			return nil, errors.New("vibedb: ADD COLUMN DEFAULT requires a top-level field")
		}
		a.key = key
	}
	return a, nil
}

func (a *addedColumn) ownsSequence() bool {
	return a.path != "" &&
		(a.column.Serial != sqlast.SerialNone || a.column.Identity != sqlast.IdentityNone)
}

// newSequence builds the state of the owned sequence under name.
func (a *addedColumn) newSequence(name, table string, generation uint64) error {
	var options sqlast.SequenceOptions
	dataType := "BIGINT"
	if a.column.Serial != sqlast.SerialNone {
		dataType = serialDefaultDataType(a.column.Serial)
	} else if a.column.IdentityOptions != nil {
		options = *a.column.IdentityOptions
	}
	meta, err := buildSequenceMetaFromOptions(name, options, dataType, table, a.key, generation)
	if err != nil {
		return err
	}
	a.sequence = &runtimeSequence{name: name, meta: *meta, curValue: meta.Start}
	a.env.Sequences = &ownedSequenceProvider{SequenceProvider: a.env.Sequences, sequence: a.sequence}
	return nil
}

// declare adds everything the column definition says to meta, whose schema
// already has the field. Foreign keys are the caller's: they name other tables.
func (a *addedColumn) declare(meta *tableMeta) {
	if a.path == "" || meta.Schema == nil {
		return
	}
	column := a.column
	for i := range meta.Schema.Fields {
		field := &meta.Schema.Fields[i]
		if field.Path != a.path {
			continue
		}
		if column.HasDefault && column.DefaultSQL != "" {
			field.DefaultSQL = column.DefaultSQL
		}
		if column.HasGenerated && column.GeneratedSQL != "" {
			field.GeneratedExpr = column.GeneratedSQL
		}
		field.ExactNumeric = column.ExactNumeric
		field.SQLType = column.SQLType
		if a.sequence != nil {
			field.IdentitySequence = a.sequence.name
			switch {
			case column.Serial != sqlast.SerialNone:
				field.DefaultSQL = "nextval('" + escapeSQLSingleQuote(a.sequence.name) + "')"
			case column.Identity == sqlast.IdentityAlways:
				field.Identity = "always"
			case column.Identity == sqlast.IdentityByDefault:
				field.Identity = "by_default"
			}
		}
		break
	}
	if column.CheckSQL != "" {
		meta.addCheckConstraint(column.CheckName, column.CheckSQL)
	}
	meta.invalidateCompiledConstraints()
}

// prepare binds the column to the metadata the rows are rewritten for.
func (a *addedColumn) prepare(meta *tableMeta) error {
	a.meta, a.field = meta, nil
	if err := meta.validateRules(); err != nil {
		return err
	}
	if !a.fills {
		return nil
	}
	if constraints := meta.compiledConstraintsFor(); constraints != nil {
		for i := range constraints.defaults {
			if constraints.defaults[i].key == a.key {
				a.field = &constraints.defaults[i]
				return nil
			}
		}
	}
	return fmt.Errorf("vibedb: column %q has no compiled DEFAULT", a.key)
}

// rewrite returns the row document becomes under the new metadata, once it
// satisfies the new schema and every CHECK. The result is owned. A member the
// document already has under the column's name is kept.
func (a *addedColumn) rewrite(document []byte, schema *store.Schema, maxBytes int) ([]byte, error) {
	var row []byte
	if a.field == nil {
		row = append([]byte(nil), document...)
	} else {
		scratch, value, err := a.field.evalInto(a.scratch[:0], maxBytes, a.env)
		a.scratch = scratch
		if err != nil {
			return nil, err
		}
		if row, err = RewriteJSONDocumentAddDefaultColumn(document, a.key, value, maxBytes); err != nil {
			return nil, err
		}
	}
	row, err := applyGeneratedColumns(row, a.meta, maxBytes, false)
	if err != nil {
		return nil, err
	}
	if err := validateDocument(schema, row, maxBytes, &a.tape); err != nil {
		return nil, err
	}
	if err := validateCheckConstraints(a.meta, row, a.env.Clock); err != nil {
		return nil, err
	}
	return row, nil
}

// addColumnLocked rewrites table name with added. The column, the values it
// gives existing rows, and its constraints and sequence become visible in one
// catalog publication, so a crash leaves the table with all of them or none.
func (d *database) addColumnLocked(
	ctx context.Context, name string, t *table, schema *store.Schema, added *addedColumn,
) error {
	if added.ownsSequence() {
		if err := checkCatalogSequenceCount(len(d.catalog.Sequences) + 1); err != nil {
			return err
		}
		sequence := d.allocateOwnedSequenceNameLocked(name, added.key, nil)
		d.seqGen++
		if err := added.newSequence(sequence, name, d.seqGen); err != nil {
			return err
		}
	}
	var foreignKey *foreignKeyMeta
	if added.column.ForeignKey != nil {
		prospective := cloneTableMeta(t.meta)
		prospective.Schema = schemaMetaFrom(schema)
		fk, err := d.buildForeignKeyMetaLocked(name, prospective, *added.column.ForeignKey, t.meta.ForeignKeys)
		if err != nil {
			return err
		}
		foreignKey = &fk
	}
	declare := func(meta *tableMeta) {
		added.declare(meta)
		if foreignKey != nil {
			meta.ForeignKeys = append(meta.ForeignKeys, *foreignKey)
		}
	}
	sequence, staged := added.sequence, false
	beforePublish := func(candidate *table) error {
		if foreignKey != nil {
			if err := d.validateExistingRowsForForeignKeyLocked(ctx, name, candidate, *foreignKey); err != nil {
				return err
			}
		}
		if sequence == nil {
			return nil
		}
		// The position is durable before the catalog names the sequence, so
		// no crash can hand out a value an existing row already has.
		if err := d.persistSequenceEntry(
			sequence.name, sequence.curValue, sequence.curCalled, sequence.meta.Generation,
		); err != nil {
			return err
		}
		if d.catalog.Sequences == nil {
			d.catalog.Sequences = make(map[string]*sequenceMeta)
		}
		meta := sequence.meta
		d.catalog.Sequences[sequence.name] = &meta
		staged = true
		return nil
	}
	err := d.replaceTableStorageWithGeneratedLockedContext(
		ctx, name, t.meta.Indexes, schema, true, declare, &schemaDDLTransform{added: added}, beforePublish,
	)
	if !staged {
		return err
	}
	if d.tables[name] == t {
		delete(d.catalog.Sequences, sequence.name)
		return errors.Join(err, d.deletePersistedSequenceEntries([]string{sequence.name}))
	}
	d.seqMu.Lock()
	if d.sequences == nil {
		d.sequences = make(map[string]*runtimeSequence)
	}
	d.sequences[sequence.name] = sequence
	d.seqMu.Unlock()
	return err
}

// ownedSequenceProvider serves a sequence that no catalog holds yet beside the
// session's own.
type ownedSequenceProvider struct {
	query.SequenceProvider
	sequence *runtimeSequence
}

func (p *ownedSequenceProvider) NextVal(name string) (int64, error) {
	s := p.sequence
	if normalizeSequenceName(name) != normalizeSequenceName(s.name) {
		if p.SequenceProvider == nil {
			return 0, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
		return p.SequenceProvider.NextVal(name)
	}
	if s.curCalled {
		next, _, err := stepSequenceValue(
			s.name, s.curValue, s.meta.Increment, s.meta.MinValue, s.meta.MaxValue, s.meta.Cycle,
		)
		if err != nil {
			return 0, err
		}
		s.curValue = next
	}
	s.curCalled = true
	return s.curValue, nil
}
