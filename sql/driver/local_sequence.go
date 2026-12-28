package driver

import (
	sqldriver "database/sql/driver"

	"github.com/thesyncim/vibedb/internal/sequence"
)

// localSequence is a sequence of a session's temporary tables, of a memory
// catalog, or of a transaction that created or altered it. DDL replaces it, so
// a rollback restores the position from before the DDL while nextval and
// setval stay in effect.
type localSequence struct {
	*sequence.Sequence
	table, column string // OWNED BY
	role          string // ALTER SEQUENCE ... OWNER TO, reported by pg_sequences
	restarted     bool   // the transaction that altered it set its position
}

func newLocalSequence(name string, state sequence.State) *localSequence {
	return &localSequence{Sequence: sequence.New(name, state, nil), table: state.OwnerTable, column: state.OwnerColumn}
}

// with returns the sequence altered to state.
func (s *localSequence) with(state sequence.State) *localSequence {
	altered := newLocalSequence(s.Name(), state)
	altered.role, altered.restarted = s.role, s.restarted
	return altered
}

func (c *conn) execMemorySequence(ddl *preparedSequenceDDL) (sqldriver.Result, error) {
	tc := c.temps
	names := sequenceNamespace{
		sequence: func(name string) bool { return tc.sequences.get(name) != nil },
		relation: func(name string) string {
			return relationKind(tc.tables.get(name) != nil, tc.views.get(name) != nil, tc.propertyGraphs.get(name) != nil)
		},
		table: func(name string) (*tableMeta, bool) {
			if t := tc.tables.get(name); t != nil {
				return t.meta, true
			}
			return nil, false
		},
		count: tc.sequences.len(),
	}
	name, found, err := names.resolve(ddl)
	if err != nil {
		return nil, err
	}
	if !found {
		return result{}, nil
	}
	seq := tc.sequences.get(name)
	switch {
	case ddl.create != nil:
		if err := names.checkOwner(ddl.create.Options); err != nil {
			return nil, err
		}
		state, err := sequence.Create(ddl.create.Options, "BIGINT")
		if err != nil {
			return nil, err
		}
		tc.sequences.set(name, newLocalSequence(name, state))
	case ddl.alter != nil && ddl.alter.HasOwnerTo:
		if err := c.checkOwnerChangeAllowed(ddl.alter.OwnerTo, "ALTER SEQUENCE OWNER TO"); err != nil {
			return nil, err
		}
		// A single-owner catalog accepts dump role names as metadata.
		// This controls pg_sequences.sequenceowner only, not privileges.
		altered := *seq
		altered.role = ddl.alter.OwnerTo
		tc.sequences.set(name, &altered)
	case ddl.alter != nil:
		if err := names.checkOwnerChange(name, seq.table, ddl.alter.Options); err != nil {
			return nil, err
		}
		state := seq.Position()
		state.OwnerTable, state.OwnerColumn = seq.table, seq.column
		if state, err = state.Alter(ddl.alter.Options); err != nil {
			return nil, err
		}
		tc.sequences.set(name, seq.with(state))
	default:
		for table, t := range tc.tables.all {
			if err := checkSequenceUnused(name, table, t.meta); err != nil {
				return nil, err
			}
		}
		tc.sequences.remove(name)
	}
	tc.epoch++
	return result{}, nil
}

// A column rename preserves its owned sequences. Dropping the column drops
// those sequences with it. Replace metadata only after the row rewrite succeeds.
func (tc *tempCatalog) alterOwnedSequenceColumn(table, column, replacement string) {
	for name, seq := range tc.sequences.all {
		if seq.table != table || seq.column != column {
			continue
		}
		if replacement == "" {
			tc.sequences.remove(name)
			continue
		}
		renamed := *seq
		renamed.column = replacement
		tc.sequences.set(name, &renamed)
	}
}
