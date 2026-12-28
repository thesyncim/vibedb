package driver

import (
	"context"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/sequence"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// connSequences finds the sequences a connection sees: its temporary ones,
// then those its transaction created or altered, then the catalog's. In
// memory mode the temporary catalog is the only one.
type connSequences struct{ *conn }

func (c connSequences) Sequence(name string, write bool) (*sequence.Sequence, error) {
	name = normalizeSequenceName(name)
	if c.temps != nil {
		if seq := c.temps.sequences.get(name); seq != nil {
			if write && c.memory != nil && c.isReadOnlyTx() {
				return nil, ErrReadOnlyTransaction
			}
			return seq.Sequence, nil
		}
	}
	if c.db == nil {
		return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
	}
	if c.tx != nil {
		if write && c.tx.refusesWrites() {
			return nil, ErrReadOnlyTransaction
		}
		if ddl := c.tx.ddl; ddl != nil {
			if seq := ddl.shadowSequence(name); seq != nil {
				return seq.Sequence, nil
			}
			if ddl.isSequenceDropped(name) {
				return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
			}
		}
	}
	if seq := c.db.sequence(name); seq != nil {
		return seq, nil
	}
	return nil, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

type sequenceSnapshot struct {
	idx  bytemap.Table[uint32]
	seqs []*sequence.Sequence
}

func (s *sequenceSnapshot) lookup(name string) *sequence.Sequence {
	if s == nil || len(s.seqs) == 0 {
		return nil
	}
	idx, ok := s.idx.GetString(name)
	if !ok || int(idx) >= len(s.seqs) {
		return nil
	}
	return s.seqs[idx]
}

func (d *database) publishSequencesLocked() {
	n := d.sequences.Len()
	if n == 0 {
		d.seqSnap.Store(nil)
		return
	}
	snap := &sequenceSnapshot{
		seqs: make([]*sequence.Sequence, 0, n),
	}
	snap.idx.Reserve(n)
	d.sequences.Iterate(func(key []byte, v *sequence.Sequence) bool {
		snap.idx.Put(key, uint32(len(snap.seqs)))
		snap.seqs = append(snap.seqs, v)
		return true
	})
	d.seqSnap.Store(snap)
}

func (d *database) sequence(name string) *sequence.Sequence {
	return d.seqSnap.Load().lookup(name)
}

// installSequence publishes a sequence the catalog now has. The catalog
// itself holds its position until the first value is drawn.
func (d *database) installSequence(name string, state sequence.State) {
	d.seqMu.Lock()
	d.sequences.PutString(name, sequence.New(name, state, sequenceFile{d}))
	d.publishSequencesLocked()
	d.seqMu.Unlock()
}

// retireSequences forgets sequences the catalog no longer has. Their stored
// positions may stay after an error, which is harmless: a new sequence of
// the same name has another Version.
func (d *database) retireSequences(names []string) error {
	for _, name := range names {
		seq := d.sequence(name)
		if seq == nil {
			continue
		}
		seq.Lock()
		seq.Drop()
		seq.Unlock()
		d.seqMu.Lock()
		d.sequences.DeleteString(name)
		d.publishSequencesLocked()
		d.seqMu.Unlock()
	}
	return d.deletePersistedSequenceEntries(names)
}

type preparedSequenceDDL struct {
	create *sqlast.CreateSequenceStmt
	alter  *sqlast.AlterSequenceStmt
	drop   *sqlast.DropSequenceStmt
}

func prepareSequenceDDL(tree *sqlast.Statement) (*preparedSequenceDDL, error) {
	ddl := &preparedSequenceDDL{create: tree.CreateSequence, alter: tree.AlterSequence, drop: tree.DropSequence}
	if ddl.create == nil && ddl.alter == nil && ddl.drop == nil {
		return nil, fmt.Errorf("vibedb: invalid sequence DDL descriptor")
	}
	return ddl, nil
}

func (c *conn) execSequenceDDL(ctx context.Context, ddl *preparedSequenceDDL) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	ctx = withCooperativeCancellation(ctx, c.exec.Options.Cancel)
	if ddl.alter != nil && ddl.alter.HasOwnerTo {
		if err := c.checkOwnerChangeAllowed(ddl.alter.OwnerTo, "ALTER SEQUENCE OWNER TO"); err != nil {
			return nil, err
		}
	}
	if c.tx != nil {
		return c.tx.execSequenceDDL(ctx, ddl)
	}
	d := c.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, err
	}
	defer d.mu.Unlock()
	if d.closed {
		return nil, sqldriver.ErrBadConn
	}
	if err := d.settleCatalogLocked(); err != nil {
		return nil, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		return nil, err
	}
	names := sequenceNamespace{
		sequence: func(name string) bool { return d.catalog.Sequences.get(name) != nil },
		relation: func(name string) string {
			return relationKind(d.tables.get(name) != nil, d.catalog.Views.get(name) != nil, d.catalog.PropertyGraphs.get(name) != nil)
		},
		table: func(name string) (*tableMeta, bool) {
			if t := d.tables.get(name); t != nil {
				return t.meta, true
			}
			return nil, false
		},
		count: d.catalog.Sequences.len(),
	}
	name, found, err := names.resolve(ddl)
	if err != nil {
		return nil, err
	}
	if !found {
		return result{}, nil
	}
	switch {
	case ddl.create != nil:
		if err := names.checkOwner(ddl.create.Options); err != nil {
			return nil, err
		}
		state, err := sequence.Create(ddl.create.Options, "BIGINT")
		if err != nil {
			return nil, err
		}
		state.Version = sequence.NewID()
		if err := d.putSequenceMetaLocked(name, &state); err != nil {
			return nil, err
		}
	case ddl.alter != nil:
		if ddl.alter.HasOwnerTo {
			// The catalog has one owner, so pg_dump's OWNER TO changes nothing.
			return result{}, nil
		}
		opts := ddl.alter.Options
		if err := names.checkOwnerChange(name, d.catalog.Sequences.get(name).OwnerTable, opts); err != nil {
			return nil, err
		}
		if err := d.changeSequenceLocked(name, func(s sequence.State) (sequence.State, error) { return s.Alter(opts) }); err != nil {
			return nil, err
		}
	default:
		for table, t := range d.tables.all {
			if err := checkSequenceUnused(name, table, t.meta); err != nil {
				return nil, err
			}
		}
		if err := d.putSequenceMetaLocked(name, nil); err != nil {
			return nil, err
		}
	}
	return result{}, nil
}

// putSequenceMetaLocked writes a catalog in which name has definition meta,
// or none if meta is nil, and creates or drops the live sequence with it.
func (d *database) putSequenceMetaLocked(name string, meta *sequenceMeta) error {
	prior := d.catalog.Sequences.get(name)
	pending := d.catalogWritePending
	if meta != nil {
		d.catalog.Sequences.set(name, meta)
	} else {
		d.catalog.Sequences.remove(name)
	}
	published, err := d.persistCatalogLocked()
	if err != nil && !published {
		if prior != nil {
			d.catalog.Sequences.set(name, prior)
		} else {
			d.catalog.Sequences.remove(name)
		}
		d.catalogWritePending = pending
		return err
	}
	// The catalog may have been written even if err is set, and the next
	// catalog write completes it. The live sequence follows it.
	if meta == nil {
		err = errors.Join(err, d.retireSequences([]string{name}))
	} else if prior == nil {
		d.installSequence(name, *meta)
	}
	return err
}

// changeSequenceLocked replaces a sequence's definition and position. No
// value is drawn meanwhile.
func (d *database) changeSequenceLocked(name string, change func(sequence.State) (sequence.State, error)) error {
	seq, meta := d.sequence(name), d.catalog.Sequences.get(name)
	if seq == nil || meta == nil {
		return fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
	}
	seq.Lock()
	defer seq.Unlock()
	state := seq.Position()
	state.OwnerTable, state.OwnerColumn = meta.OwnerTable, meta.OwnerColumn
	state, err := change(state)
	if err != nil {
		return err
	}
	state.Version = sequence.NewID()
	err = d.putSequenceMetaLocked(name, &state)
	if d.catalog.Sequences.get(name) == &state {
		seq.Reset(state)
	}
	return err
}

// restartOwnedSequencesLockedContext is TRUNCATE ... RESTART IDENTITY for the
// sequences the tables in targetSet own.
func (d *database) restartOwnedSequencesLockedContext(ctx context.Context, targetSet *bytemap.Set) error {
	var names []string
	for name, meta := range d.catalog.Sequences.all {
		if meta.OwnerTable != "" && targetSet.HasString(meta.OwnerTable) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	for _, name := range names {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if err := d.changeSequenceLocked(name, restartSequence); err != nil {
			return err
		}
	}
	return nil
}

func restartSequence(s sequence.State) (sequence.State, error) {
	return s.Alter(sqlast.SequenceOptions{HasRestart: true})
}

// sequenceNamespace is what sequence DDL reads of the catalog a statement
// sees.
type sequenceNamespace struct {
	sequence func(name string) bool
	relation func(name string) string // what else has the name, or ""
	table    func(name string) (*tableMeta, bool)
	count    int
}

func relationKind(table, view, graph bool) string {
	switch {
	case table:
		return "table"
	case view:
		return "view"
	case graph:
		return "property graph"
	}
	return ""
}

// resolve returns the sequence ddl names. found is false when IF EXISTS or
// IF NOT EXISTS leaves nothing to do.
func (n *sequenceNamespace) resolve(ddl *preparedSequenceDDL) (name string, found bool, err error) {
	if st := ddl.create; st != nil {
		name = normalizeSequenceName(st.Name)
		if err := validateCatalogTableName(name); err != nil {
			return "", false, fmt.Errorf("vibedb: CREATE SEQUENCE: %w", err)
		}
		if kind := n.relation(name); kind != "" || n.sequence(name) {
			switch {
			case st.IfNotExists:
				return name, false, nil
			case kind != "":
				return "", false, fmt.Errorf("%w: relation %q is a %s", ErrSequenceExists, name, kind)
			}
			return "", false, fmt.Errorf("%w: %q", ErrSequenceExists, name)
		}
		if err := checkCatalogSequenceCount(n.count + 1); err != nil {
			return "", false, fmt.Errorf("vibedb: CREATE SEQUENCE %q: %w", name, err)
		}
		return name, true, nil
	}
	var verb string
	var ifExists bool
	var pos int
	if st := ddl.alter; st != nil {
		verb, name, ifExists, pos = "ALTER SEQUENCE", st.Name, st.IfExists, st.Pos
	} else {
		st := ddl.drop
		verb, name, ifExists, pos = "DROP SEQUENCE", st.Name, st.IfExists, st.Pos
	}
	name = normalizeSequenceName(name)
	switch {
	case n.sequence(name):
		return name, true, nil
	case n.relation(name) == "property graph":
		return "", false, wrongPropertyGraphObjectType(verb, name, pos)
	case ifExists:
		return name, false, nil
	}
	return "", false, fmt.Errorf("%w: %q", ErrSequenceNotFound, name)
}

// checkOwner reports whether the column OWNED BY names exists.
func (n *sequenceNamespace) checkOwner(opts sqlast.SequenceOptions) error {
	if !opts.HasOwnedBy || opts.OwnedByNone {
		return nil
	}
	meta, ok := n.table(opts.OwnedByTable)
	if !ok {
		return fmt.Errorf("%w: %q", ErrTableNotFound, opts.OwnedByTable)
	}
	if meta == nil || meta.Schema == nil {
		return nil
	}
	for i := range meta.Schema.Fields {
		if meta.Schema.Fields[i].Path == "/"+opts.OwnedByColumn {
			return nil
		}
	}
	return fmt.Errorf("%w: column %q of relation %q does not exist", ErrInvalidSequenceDefinition, opts.OwnedByColumn, opts.OwnedByTable)
}

// checkOwnerChange also keeps an identity column's sequence with its column.
func (n *sequenceNamespace) checkOwnerChange(name, owner string, opts sqlast.SequenceOptions) error {
	if !opts.HasOwnedBy {
		return nil
	}
	if meta, ok := n.table(owner); ok && meta != nil && meta.Schema != nil {
		for i := range meta.Schema.Fields {
			if f := &meta.Schema.Fields[i]; f.IdentitySequence == name && f.Identity != "" {
				return sqlast.NewFeatureNotSupportedError("", 0, "cannot change ownership of identity sequence")
			}
		}
	}
	return n.checkOwner(opts)
}

// checkSequenceUnused refuses to drop a sequence that a column of table
// draws from. OWNED BY alone does not keep a sequence.
func checkSequenceUnused(name, table string, meta *tableMeta) error {
	if meta == nil || meta.Schema == nil {
		return nil
	}
	for i := range meta.Schema.Fields {
		f := &meta.Schema.Fields[i]
		def, ok := extractNextvalSequenceName(f.DefaultSQL)
		if f.IdentitySequence == name || ok && normalizeSequenceName(def) == name {
			return fmt.Errorf("%w: cannot drop sequence %q because column %s.%s requires it", ErrDependentObjects, name, table, strings.TrimPrefix(f.Path, "/"))
		}
	}
	return nil
}

// columnSequence returns the sequence of a SERIAL or IDENTITY column.
func columnSequence(serial sqlast.SerialKind, identity *sqlast.SequenceOptions, table, column string) (sequence.State, error) {
	var opts sqlast.SequenceOptions
	dataType := "BIGINT"
	if serial != sqlast.SerialNone {
		dataType = serialDefaultDataType(serial)
	} else if identity != nil {
		opts = *identity
	}
	opts.HasOwnedBy, opts.OwnedByNone, opts.OwnedByTable, opts.OwnedByColumn = true, false, table, column
	state, err := sequence.Create(opts, dataType)
	state.Version = sequence.NewID()
	return state, err
}

// columnSequenceName returns the first of table_col_seq, table_col_seq1, ...
// that nothing has.
func columnSequenceName(table, column string, taken func(string) bool) string {
	base := table + "_" + column + "_seq"
	name := base
	for i := 1; taken(name); i++ {
		name = base + strconv.Itoa(i)
	}
	return name
}

func (d *database) allocateOwnedSequenceNameLocked(table, column string, pending *nameTable[*sequenceMeta]) string {
	return columnSequenceName(table, column, func(name string) bool {
		return pending.get(name) != nil || d.catalog.Sequences.get(name) != nil || d.tables.get(name) != nil || d.catalog.Views.get(name) != nil
	})
}

func serialDefaultDataType(serial sqlast.SerialKind) string {
	switch serial {
	case sqlast.SerialSmall:
		return "SMALLINT"
	case sqlast.SerialInt:
		return "INTEGER"
	default:
		return "BIGINT"
	}
}

func escapeSQLSingleQuote(s string) string {
	return strings.ReplaceAll(s, "'", "''")
}

// CheckSequenceOwner reports whether opts' OWNED BY names a column of c's
// table.
func (c *ClusterTableConstraints) CheckSequenceOwner(opts sqlast.SequenceOptions) error {
	names := sequenceNamespace{table: func(string) (*tableMeta, bool) {
		if c == nil {
			return nil, true
		}
		return c.meta, true
	}}
	return names.checkOwner(opts)
}

// CheckSequenceUnused reports whether a column of c's table draws from the
// sequence name.
func (c *ClusterTableConstraints) CheckSequenceUnused(name, table string) error {
	if c == nil {
		return nil
	}
	return checkSequenceUnused(name, table, c.meta)
}

// rowExpecter is a [sequence.Session], or a provider that wraps one.
type rowExpecter interface{ ExpectRows(n int) }

// drawsSequence reports a table with a column that DEFAULTs to nextval.
func (m *tableMeta) drawsSequence() bool {
	return m != nil && m.Schema != nil && slices.ContainsFunc(m.Schema.Fields, func(f schemaFieldMeta) bool {
		return f.IdentitySequence != "" || strings.Contains(f.DefaultSQL, "nextval")
	})
}
