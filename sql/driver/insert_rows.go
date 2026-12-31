package driver

import (
	"slices"

	ext "github.com/thesyncim/vibedb-ext"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/sequence"
)

// InsertRows takes one statement's candidate rows through the table's
// per-row INSERT rules, in PostgreSQL's order: defaults and identity, type
// input, BEFORE ROW triggers, generated columns, NOT NULL and column types,
// then CHECK. The caller derives the key from the row it returns, after
// every rewrite. now() reads the statement clock in Env throughout.
//
// One InsertRows serves one statement on one goroutine.
type InsertRows struct {
	meta       *tableMeta
	schema     *store.Schema
	maxBytes   int
	overriding sqlast.InsertOverriding
	env        ExprEnv
	extensions *ext.Manager
	functions  *wasmFuncRegistry
	completes  bool // defaults, type input or generated columns apply
	triggers   bool
	refused    bool // see Refused
	// tape and image are reused across rows. An engine that copies each row
	// into storage lends its own; image nil gives every row its own trigger
	// output, for callers that keep the rows.
	tape        *[]vibejson.IndexEntry
	image       *[]byte
	triggerPlan *localTriggerPlan
	// canonical holds the statement's rows that Prepare brought into canonical
	// form, one after another.
	canonical []byte
}

// InsertRows prepares rows of one INSERT into c's table. A nil c has no
// rules; rows are only canonicalized and bounded. tape is validation scratch
// the caller may keep across statements; nil allocates one. rows is how many
// there will be, or 0 if that is not known.
func (c *ClusterTableConstraints) InsertRows(rows int, overriding sqlast.InsertOverriding, env ExprEnv, maxDocumentBytes int, tape *[]vibejson.IndexEntry) InsertRows {
	if c == nil {
		return InsertRows{maxBytes: maxDocumentBytes, tape: tape}
	}
	return newInsertRows(rows, c.meta, c.schema, overriding, c.resolveSequenceProvider(env), maxDocumentBytes, tape)
}

func newInsertRows(rows int, meta *tableMeta, schema *store.Schema, overriding sqlast.InsertOverriding, env ExprEnv, maxDocumentBytes int, tape *[]vibejson.IndexEntry) (r InsertRows) {
	r.begin(rows, meta, schema, overriding, env, maxDocumentBytes, tape)
	return r
}

// begin sets up r, which is zero, for one INSERT.
func (r *InsertRows) begin(rows int, meta *tableMeta, schema *store.Schema, overriding sqlast.InsertOverriding, env ExprEnv, maxDocumentBytes int, tape *[]vibejson.IndexEntry) {
	r.meta, r.schema, r.maxBytes, r.overriding, r.env, r.tape = meta, schema, maxDocumentBytes, overriding, env, tape
	if rules := meta.compiledConstraintsFor(); rules != nil {
		r.completes, r.triggers = rules.completes, rules.triggers
	}
	if r.completes {
		r.extensions, r.functions = env.runtime()
		if rows > 1 && meta.drawsSequence() {
			if session, ok := env.Sequences.(rowExpecter); ok {
				session.ExpectRows(rows)
			}
		}
	}
}

// runtime returns the extensions and SQL functions expressions may call.
func (env ExprEnv) runtime() (*ext.Manager, *wasmFuncRegistry) {
	if session, ok := env.Sequences.(*sequence.Session); ok {
		if source, ok := session.Source.(connSequences); ok && source.db != nil {
			return source.db.extensions, source.db.wasmFuncs
		}
	}
	return nil, nil
}

// Refused reports whether the last failed row broke a rule PostgreSQL applies
// as it stores the row: a trigger, NOT NULL or CHECK. An
// earlier row's duplicate key is then the statement's error. A value that is
// not of its column's type fails before any row is stored.
func (r *InsertRows) Refused() bool { return r.refused }

// Complete applies the rules that change a row and leaves the rest to the
// replicas, which canonicalize every row they store and refuse one that
// breaks a type, NOT NULL or CHECK rule. changed is false when the result is
// doc itself.
func (r *InsertRows) Complete(doc []byte) (row []byte, changed bool, err error) {
	if row, err = r.rewrite(doc); err != nil {
		return nil, false, err
	}
	if len(row) > r.maxBytes {
		return nil, false, durable.ErrDocumentTooLarge
	}
	return row, !sameBytes(row, doc), nil
}

// Prepare returns the row to store for doc in canonical form. canonical says
// doc already is. The result may alias doc.
func (r *InsertRows) Prepare(doc []byte, canonical bool) ([]byte, error) {
	rewritten, err := r.rewrite(doc)
	if err != nil {
		return nil, err
	}
	return r.finish(rewritten, canonical && sameBytes(rewritten, doc))
}

// Restore is Prepare for a row whose defaults, triggers and generated columns
// an earlier attempt of the statement already applied.
func (r *InsertRows) Restore(doc []byte) ([]byte, error) { return r.finish(doc, false) }

func (r *InsertRows) finish(rewritten []byte, canonical bool) (_ []byte, err error) {
	if !canonical {
		start := len(r.canonical)
		r.canonical = slices.Grow(r.canonical, len(rewritten))
		if r.canonical, err = vibejson.AppendCanonicalize(r.canonical, rewritten); err != nil {
			return nil, err
		}
		rewritten = r.canonical[start:len(r.canonical):len(r.canonical)]
	}
	if r.schema == nil {
		// Canonical form is valid JSON, and there are no types to check.
		if len(rewritten) > r.maxBytes {
			return nil, durable.ErrDocumentTooLarge
		}
		return rewritten, r.checkConstraints(rewritten)
	}
	return rewritten, r.check(rewritten)
}

// rewrite applies every rule that changes the row.
func (r *InsertRows) rewrite(doc []byte) ([]byte, error) {
	if !r.completes && !r.triggers {
		return doc, nil
	}
	var err error
	if r.completes {
		if doc, err = applyColumnDefaultsAndIdentityOnly(doc, r.meta, r.maxBytes, r.overriding, r.env); err != nil {
			return nil, err
		}
	}
	if r.triggers {
		// Trigger programs read the row as trusted JSON. NEW holds typed
		// values, and an explicit value for a generated column is refused
		// before any trigger sees the row.
		if err = validateDocument(nil, doc, r.maxBytes, r.entries()); err != nil {
			return nil, err
		}
		if doc, err = coerceDeclaredColumnsAt(doc, r.meta, r.maxBytes, r.env.transactionNow()); err != nil {
			return nil, err
		}
		if err = rejectGeneratedColumnValues(doc, r.meta); err != nil {
			return nil, err
		}
		var txBuf [1]TriggerTransaction
		var tx []TriggerTransaction
		if r.triggerPlan != nil {
			txBuf[0] = r.triggerPlan
			tx = txBuf[:]
		}
		if r.image == nil {
			doc, err = rewriteTriggerImagesInto(nil, r.meta, doc, nil, sqlast.TriggerInsert, r.maxBytes, tx...)
		} else {
			doc, err = rewriteTriggerImageReusing(r.image, r.meta, doc, nil, sqlast.TriggerInsert, r.maxBytes, tx...)
		}
		if err != nil {
			r.refused = true
			return nil, err
		}
	}
	if !r.completes {
		return doc, nil
	}
	return applyGeneratedColumnsWithRuntimeAt(doc, r.meta, r.maxBytes, !r.triggers, r.extensions, r.functions, r.env.transactionNow())
}

// check applies every rule that only refuses the row. It also refuses doc
// when it is not valid JSON, which a raw argument may not be.
func (r *InsertRows) check(doc []byte) error {
	if err := validateDocument(r.schema, doc, r.maxBytes, r.entries()); err != nil {
		r.refused = store.IsNotNullViolation(err)
		return err
	}
	return r.checkConstraints(doc)
}

func (r *InsertRows) checkConstraints(doc []byte) error {
	err := r.meta.validateRowChecks(doc, !r.triggers, r.env)
	r.refused = err != nil
	return err
}

// entries returns the validation scratch. Rows without rules never need it.
func (r *InsertRows) entries() *[]vibejson.IndexEntry {
	if r.tape == nil {
		r.tape = new([]vibejson.IndexEntry)
	}
	return r.tape
}

func sameBytes(a, b []byte) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0])
}
