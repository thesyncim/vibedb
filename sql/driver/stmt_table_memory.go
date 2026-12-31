package driver

import (
	"context"

	"github.com/thesyncim/vibedb/pkg/tableaccess"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// memoryAccess is a memory table to a statement. Rows change in place, and an
// undo log of what the statement changed takes them back.
type memoryAccess struct {
	c     *conn
	table *tempTable
	undo  []memoryUndo
	// updated holds the old and new images of the rows changed in a table
	// that foreign keys refer to.
	updated []fkRowUpdate
	before  *memoryRows // the rows before the statement, when they had columns
	marked  bool
	// touched holds the keys of the first n undo entries. Only Touched
	// builds it.
	touched   *bytemap.Set
	n         int
	doc       []byte // scratch for Holders when reading columnar rows
	raw       []byte // scratch for Get when reading columnar rows
	scanDepth int
	scanSnap  *memoryRows
	scanCur   memoryScanCursor
	// changeMode skips FK undo work (handled by memoryChangedForeignKeys) and
	// ignores missing rows on DELETE.
	changeMode    bool
	privateDelete bool
}

var _ tableaccess.CursorReader = (*memoryAccess)(nil)

// memoryUndo is one changed key: its row before the change, or nil when there
// was none. A row that moves to another key makes two. The table never
// overwrites the bytes these refer to.
type memoryUndo struct {
	key string
	old []byte
}

func (a *memoryAccess) Reader(string) (tableaccess.Reader, error) { return a, nil }
func (a *memoryAccess) Writer(string) (tableaccess.Writer, error) { return a, nil }

// Mark starts the statement. Its changes are the whole undo log, so there is
// one mark at a time; triggers and exceptions use the catalog's savepoints.
func (a *memoryAccess) Mark(context.Context) (tableaccess.Mark, error) {
	if a.marked {
		return tableaccess.Mark{}, tableaccess.ErrUnsupported
	}
	a.marked = true
	if a.table.rows.columns != nil {
		// The first row written builds a directory of its own and leaves
		// the columns as they were.
		before := a.table.rows
		before.unique = nil // it follows the rows that change
		a.before = &before
	}
	return tableaccess.Mark{At: 1}, nil
}

func (a *memoryAccess) Release(context.Context, tableaccess.Mark) error {
	a.marked, a.before = false, nil
	return nil
}

func (a *memoryAccess) RollbackTo(context.Context, tableaccess.Mark) error {
	a.snapshotForWrite()
	t := a.table
	// A later step that failed may have put a copy of the table back.
	if a.c != nil && a.c.temps != nil {
		if live := a.c.temps.tables.get(t.name); live != nil && live != t {
			t = live
			a.table = live
		}
	}
	if a.before == nil || !a.changeMode {
		for i := len(a.undo) - 1; i >= 0; i-- {
			u := &a.undo[i]
			if !a.changeMode {
				for j := range t.fks {
					t.fks[j].unlink(u.key)
				}
			}
			if u.old == nil {
				if a.before == nil {
					t.rows.remove(u.key)
				}
				continue
			}
			key := u.key
			if a.before == nil {
				key, _ = t.rows.put(u.key, u.old)
			}
			if !a.changeMode {
				for j := range t.fks {
					f := &t.fks[j]
					if err := f.encode(u.old); err != nil {
						return err
					}
					f.link(key, f.scratch)
				}
			}
		}
	}
	if a.before != nil {
		t.rows = *a.before
	}
	a.forget()
	return nil
}

// forget drops what the statement kept.
func (a *memoryAccess) forget() {
	clear(a.undo)
	if a.undo = a.undo[:0]; 40*cap(a.undo) > maxRetainedAccessBytes {
		a.undo = nil
	}
	clear(a.updated)
	if a.updated = a.updated[:0]; 48*cap(a.updated) > maxRetainedAccessBytes {
		a.updated = nil
	}
	if a.touched != nil {
		if a.n*32 > maxRetainedAccessBytes {
			_ = a.touched.Close()
			a.touched = nil
		} else {
			a.touched.Reset()
		}
	}
	a.n = 0
	if cap(a.doc) > maxRetainedAccessBytes {
		a.doc = nil
	}
	if cap(a.raw) > maxRetainedAccessBytes {
		a.raw = nil
	}
}

// The caller commits: a memory table has no writes to publish.
func (a *memoryAccess) Commit(context.Context) error { return nil }
func (a *memoryAccess) Rollback() error              { return a.RollbackTo(nil, tableaccess.Mark{}) }

func (a *memoryAccess) Get(ctx context.Context, keys [][]byte, dst *tableaccess.RowBatch, found []bool) error {
	for i, key := range keys {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		_, document := a.table.rows.readKey(byteview.String(key), &a.raw)
		if found[i] = document != nil; found[i] {
			dst.Append(key, document)
		}
	}
	return nil
}

func (a *memoryAccess) Ordered() bool { return false }

func (a *memoryAccess) snapshotForWrite() {
	if a.scanDepth > 0 && a.scanSnap == nil && a.table != nil {
		snap := a.table.rows.clone()
		a.scanSnap = &snap
	}
}

func (a *memoryAccess) endScan() {
	if a.scanDepth == 0 {
		return
	}
	a.scanDepth--
	if a.scanDepth == 0 {
		a.scanSnap = nil
	}
}

// memoryScanCursor pauses, resumes, and cheaply rewinds a scan over a memory
// table at a single read cut.
type memoryScanCursor struct {
	a          *memoryAccess
	snap       *memoryRows // own snapshot when opened after another cursor saw a write
	span       tableaccess.Span
	bounded    bool
	push       *tableaccess.Pushdown
	pos        int
	columnar   bool
	done       bool
	batch      tableaccess.RowBatch
	eval       tableaccess.PushEval
	keyScratch []byte
	docScratch []byte
}

func (c *memoryScanCursor) rows() *memoryRows {
	if c.snap != nil {
		return c.snap
	}
	if c.a.scanSnap != nil {
		return c.a.scanSnap
	}
	return &c.a.table.rows
}

func (c *memoryScanCursor) reset(a *memoryAccess, span tableaccess.Span, push *tableaccess.Pushdown) {
	var snap *memoryRows
	if a.scanSnap != nil && a.table != nil {
		cp := a.table.rows.clone()
		snap = &cp
	}
	c.a = a
	c.snap = snap
	c.span = span
	c.bounded = span.Lower != nil || span.Upper != nil
	c.push = push
	c.pos = 0
	c.columnar = a.table != nil && c.rows().columns != nil
	c.done = a.table == nil || c.rows().count == 0
	c.batch.Reset()
	a.scanDepth++
}

func (c *memoryScanCursor) nextBatch(ctx context.Context, batchRows int, sink tableaccess.Sink) (more, paused bool, err error) {
	if err = contextCheckpoint(ctx); err != nil {
		return false, false, err
	}
	if c.done || c.a == nil {
		return false, false, nil
	}
	if batchRows <= 0 {
		batchRows = tableaccess.DefaultBatchRows
	}
	b := &c.batch
	b.Reset()
	seen := 0
	for {
		rows := c.rows()
		if c.columnar {
			cols, first, count := rows.columns, rows.first, rows.count
			for ; c.pos < count; c.pos++ {
				if seen++; seen&63 == 0 {
					if err = contextCheckpoint(ctx); err != nil {
						b.Reset()
						return false, false, err
					}
				}
				c.keyScratch = cols.orderedKey(c.keyScratch[:0], c.pos, first)
				if c.bounded && !c.span.Contains(c.keyScratch) {
					continue
				}
				c.docScratch = cols.appendDocument(c.docScratch[:0], c.pos, first)
				b.Append(c.keyScratch, c.docScratch)
				if b.Len() >= batchRows {
					c.pos++
					break
				}
			}
			if c.pos >= count {
				c.done = true
			}
		} else {
			order := rows.order
			for ; c.pos < len(order); c.pos++ {
				if seen++; seen&63 == 0 {
					if err = contextCheckpoint(ctx); err != nil {
						b.Reset()
						return false, false, err
					}
				}
				r := order[c.pos]
				if r.page == 0 {
					continue
				}
				key := byteview.Bytes(rows.key(r))
				if c.bounded && !c.span.Contains(key) {
					continue
				}
				tableaccess.AppendBorrowed(b, key, rows.value(r))
				if b.Len() >= batchRows {
					c.pos++
					break
				}
			}
			if c.pos >= len(order) {
				c.done = true
			}
		}
		if b.Len() == 0 {
			if c.done {
				return false, false, nil
			}
			continue
		}
		if err = contextCheckpoint(ctx); err != nil {
			b.Reset()
			return false, false, err
		}
		if err = c.eval.Apply(c.push, b, 0); err != nil {
			b.Reset()
			return false, false, err
		}
		if b.Len() == 0 {
			if c.done {
				return false, false, nil
			}
			continue
		}
		err = sink(b)
		b.Reset()
		if err == tableaccess.ErrStop {
			return true, true, nil
		}
		if err != nil {
			return false, false, err
		}
		return !c.done, false, nil
	}
}

func (c *memoryScanCursor) Next(ctx context.Context, batchRows int, sink tableaccess.Sink) (bool, error) {
	more, _, err := c.nextBatch(ctx, batchRows, sink)
	return more, err
}

func (c *memoryScanCursor) Rewind() bool {
	if c.a == nil {
		return false
	}
	c.pos = 0
	c.done = c.a.table == nil || c.rows().count == 0
	c.batch.Reset()
	return true
}

func (c *memoryScanCursor) Close() {
	if c.a == nil {
		return
	}
	c.batch.Reset()
	if c.batch.Cap() > maxRetainedAccessBytes {
		c.batch.Scrub()
	}
	if cap(c.keyScratch) > maxRetainedAccessBytes {
		c.keyScratch = nil
	}
	if cap(c.docScratch) > maxRetainedAccessBytes {
		c.docScratch = nil
	}
	c.a.endScan()
	c.a, c.snap, c.push, c.done = nil, nil, nil, true
}

// OpenScan returns a pausable, cheaply rewindable cursor over span and push.
func (a *memoryAccess) OpenScan(span tableaccess.Span, push *tableaccess.Pushdown) (tableaccess.ScanCursor, error) {
	c := new(memoryScanCursor)
	c.reset(a, span, push)
	return c, nil
}

// Scan reads every row inside span matching push as of when Scan started.
func (a *memoryAccess) Scan(ctx context.Context, span tableaccess.Span, push *tableaccess.Pushdown, batchRows int, sink tableaccess.Sink) error {
	c := &a.scanCur
	c.reset(a, span, push)
	defer c.Close()
	for {
		more, paused, err := c.nextBatch(ctx, batchRows, sink)
		if err != nil {
			return err
		}
		if paused || !more {
			return nil
		}
	}
}

func (a *memoryAccess) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	t := a.table
	unique := hasUniqueIndex(t.meta.Indexes)
	for i := range c.Len() {
		if i&255 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return i, err
			}
		}
		if err := a.apply(ctx, c, i, unique); err != nil {
			return i, err
		}
	}
	return c.Len(), nil
}

func (a *memoryAccess) apply(ctx context.Context, c *tableaccess.Changes, i int, unique bool) error {
	t, kind := a.table, c.Kind(i)
	if a.changeMode && kind != tableaccess.Delete && kind != tableaccess.Update {
		return tableaccess.ErrUnsupported
	}
	raw, document := c.New(i)
	key := byteview.String(raw)
	var old []byte
	row := -1
	if kind != tableaccess.Insert {
		oldRaw, _ := c.Old(i)
		oldKeyRaw := byteview.String(oldRaw)
		if row, old = t.rows.readKey(oldKeyRaw, nil); old == nil {
			if a.changeMode && kind == tableaccess.Delete {
				return nil
			}
			return ErrTransactionConflict
		}
		if kind == tableaccess.Delete || c.Moves(i) {
			privDel := kind == tableaccess.Delete && a.privateDelete
			recordUndo := !privDel
			var ownedOldKey string
			if recordUndo {
				if t.rows.columns == nil {
					// Page bytes are immutable (remove passes private=false).
					ownedOldKey = t.rows.key(t.rows.order[row])
				} else {
					ownedOldKey = string(oldRaw)
				}
			}
			a.snapshotForWrite()
			t.rows.removeRow(oldKeyRaw, privDel)
			if recordUndo {
				a.undo = append(a.undo, memoryUndo{key: ownedOldKey, old: old})
			}
			if kind == tableaccess.Delete {
				return nil
			}
			row = -1
		}
	}
	fresh := kind == tableaccess.Insert || c.Moves(i)
	if fresh && !unique {
		a.snapshotForWrite()
		var ok bool
		if key, document, ok = t.rows.insertIfAbsent(key, document); !ok {
			return a.c.duplicateKey(byteview.String(raw))
		}
		a.undo = append(a.undo, memoryUndo{key: key})
		if !a.changeMode && old != nil && t.incoming != 0 {
			a.updated = append(a.updated, fkRowUpdate{oldDoc: old, newDoc: document})
		}
		return nil
	}
	if fresh && t.rows.contains(key) {
		return a.c.duplicateKey(key)
	}
	var directory *uniqueDirectory
	if unique {
		var err error
		if directory, err = t.rows.openUnique(ctx, t.meta.Indexes); err != nil {
			return err
		}
		if err := directory.check(&t.rows, key, document, row); err != nil {
			return err
		}
		if !c.Moves(i) {
			directory.keep = true // the write below stores this document
		}
	}
	a.snapshotForWrite()
	if fresh {
		key, document = t.rows.insert(key, document)
		a.undo = append(a.undo, memoryUndo{key: key})
	} else {
		if t.rows.columns == nil {
			t.rows.replace(row, document, false)
			r := t.rows.order[row]
			key, document = t.rows.key(r), t.rows.value(r)
		} else {
			key, document = t.rows.put(key, document)
		}
		a.undo = append(a.undo, memoryUndo{key: key, old: old})
	}
	if directory != nil {
		directory.keep = false
	}
	if !a.changeMode && old != nil && t.incoming != 0 {
		a.updated = append(a.updated, fkRowUpdate{oldDoc: old, newDoc: document})
	}
	return nil
}

func (a *memoryAccess) Touched(_ context.Context, _ tableaccess.Mark, keys [][]byte, touched []bool) error {
	if len(a.undo) == 0 {
		clear(touched)
		return nil
	}
	if a.touched == nil {
		a.touched = bytemap.NewSet(len(a.undo))
	}
	for ; a.n < len(a.undo); a.n++ {
		a.touched.Add(byteview.Bytes(a.undo[a.n].key))
	}
	for i, key := range keys {
		touched[i] = a.touched.Has(key)
	}
	return nil
}
