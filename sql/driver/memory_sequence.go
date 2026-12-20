package driver

import (
	sqldriver "database/sql/driver"
	"fmt"

	sqlast "github.com/thesyncim/vibedb/sql"
)

// Session state is independent of the transactional counter. A restart
// changes the next value without changing currval. Recreating the same name
// replaces this object so neither currval nor lastval leaks across a DROP.
type memorySequenceSession struct {
	name    string
	value   int64
	session *byte
}

// Keep a session token instead of a connection pointer. The catalog outlives
// idle connection eviction and must not retain an old connection's buffers.
func (p *tempSeqProvider) recordMemoryValue(s *memorySequenceSession, value int64) {
	if p.memorySession == nil {
		p.memorySession = new(byte)
	}
	s.session, s.value = p.memorySession, value
}

func (s *memorySequenceSession) currval(session *byte) (int64, error) {
	if session == nil || session != s.session {
		return 0, fmt.Errorf("%w: currval of sequence %q is not yet defined in this session", ErrSequenceStateNotInitialized, s.name)
	}
	return s.value, nil
}

func (c *conn) execMemorySequence(ddl *preparedSequenceDDL) (sqldriver.Result, error) {
	tc := c.temps
	switch {
	case ddl.create != nil:
		st := ddl.create
		name := normalizeSequenceName(st.Name)
		if err := validateCatalogTableName(name); err != nil {
			return nil, err
		}
		if tc.sequences[name] != nil || tc.tables[name] != nil || tc.views[name] != nil || tc.propertyGraphs[name] != nil {
			if st.IfNotExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrSequenceExists, name)
		}
		if err := checkCatalogSequenceCount(len(tc.sequences) + 1); err != nil {
			return nil, err
		}
		if err := tc.checkSequenceOwner(st.Options); err != nil {
			return nil, err
		}
		meta, err := buildSequenceMetaFromOptions(name, st.Options, "BIGINT", st.Options.OwnedByTable, st.Options.OwnedByColumn, tc.seqGen+1)
		if err != nil {
			return nil, err
		}
		tc.seqGen++
		tc.sequences[name] = &tempSeqState{meta: *meta, curValue: meta.Start, memory: &memorySequenceSession{name: name}}
	case ddl.alter != nil:
		st := ddl.alter
		name := normalizeSequenceName(st.Name)
		seq := tc.sequences[name]
		if seq == nil {
			if tc.propertyGraphs[name] != nil {
				return nil, wrongPropertyGraphObjectType("ALTER SEQUENCE", name, st.Pos)
			}
			if st.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
		if st.HasOwnerTo {
			if err := c.checkOwnerChangeAllowed(st.OwnerTo, "ALTER SEQUENCE OWNER TO"); err != nil {
				return nil, err
			}
			// A single-owner catalog accepts dump role names as metadata.
			// This controls pg_sequences.sequenceowner only, not privileges.
			updated := *seq
			updated.owner = st.OwnerTo
			tc.sequences[name] = &updated
			tc.epoch++
			return result{}, nil
		}
		if err := tc.checkSequenceOwner(st.Options); err != nil {
			return nil, err
		}
		meta, value, called, err := applyAlterSequenceOptions(name, seq.meta, seq.curValue, seq.curCalled, st.Options)
		if err != nil {
			return nil, err
		}
		minVal, maxVal := sequenceTypeBounds(meta.DataType)
		if meta.MinValue < minVal || meta.MaxValue > maxVal {
			return nil, fmt.Errorf("%w: bounds exceed %s", ErrInvalidSequenceDefinition, meta.DataType)
		}
		tc.sequences[name] = &tempSeqState{owner: seq.owner, meta: meta, curValue: value, curCalled: called, memory: seq.memory}
	case ddl.drop != nil:
		st := ddl.drop
		name := normalizeSequenceName(st.Name)
		seq := tc.sequences[name]
		if seq == nil {
			if tc.propertyGraphs[name] != nil {
				return nil, wrongPropertyGraphObjectType("DROP SEQUENCE", name, st.Pos)
			}
			if st.IfExists {
				return result{}, nil
			}
			return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
		}
		// OWNED BY makes the sequence depend on a column. A column's
		// identity or nextval default creates the reverse dependency.
		for table, tbl := range tc.tables {
			if tbl.meta == nil || tbl.meta.Schema == nil {
				continue
			}
			for _, field := range tbl.meta.Schema.Fields {
				def, ok := extractNextvalSequenceName(field.DefaultSQL)
				if field.IdentitySequence == name || ok && def == name {
					return nil, fmt.Errorf("%w: cannot drop sequence %q because column %s%s requires it", ErrDependentObjects, name, table, field.Path)
				}
			}
		}
		delete(tc.sequences, name)
	default:
		return nil, fmt.Errorf("vibedb: invalid sequence DDL")
	}
	tc.epoch++
	return result{}, nil
}

func (tc *tempCatalog) checkSequenceOwner(opts sqlast.SequenceOptions) error {
	if !opts.HasOwnedBy || opts.OwnedByNone {
		return nil
	}
	tbl := tc.tables[opts.OwnedByTable]
	if tbl == nil {
		return fmt.Errorf("%w: %q", ErrTableNotFound, opts.OwnedByTable)
	}
	if tbl.meta != nil && tbl.meta.Schema != nil {
		for _, field := range tbl.meta.Schema.Fields {
			if field.Path == "/"+opts.OwnedByColumn {
				return nil
			}
		}
	}
	return fmt.Errorf("%w: column %q of relation %q does not exist", ErrInvalidSequenceDefinition, opts.OwnedByColumn, opts.OwnedByTable)
}

// A column rename preserves its owned sequences. Dropping the column drops
// those sequences with it. Replace metadata only after the row rewrite succeeds.
func (tc *tempCatalog) alterOwnedSequenceColumn(table, column, replacement string) {
	for name, seq := range tc.sequences {
		if seq.meta.OwnerTable != table || seq.meta.OwnerColumn != column {
			continue
		}
		if replacement == "" {
			delete(tc.sequences, name)
			continue
		}
		updated := *seq
		updated.meta.OwnerColumn = replacement
		tc.sequences[name] = &updated
	}
}
