package driver

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// JournalCursor observes existing local commits without registering a
// subscriber on the database. Its state is private to one snapshot producer.
type JournalCursor struct {
	db       *database
	epoch    *catalogLayoutEpoch
	revision uint64

	members []journalMember
	pending int
	next    storeio.RecoveryPosition
	reader  storeio.RecoveryReader
}

type journalMember struct {
	table      *durable.Table
	file       string
	pos        storeio.RecoveryPosition
	generation uint64
}

func (c *JournalCursor) Stage(ctx context.Context, s *Session, dst string) error {
	if s == nil || s.conn == nil || s.conn.db == nil {
		return errors.New("journal streaming requires a local database")
	}
	return s.stageImage(ctx, dst, c)
}

func (c *JournalCursor) reset(d *database, jobs *dbjob.FileStore) error {
	rev, e := jobs.ImageRevision()
	if e != nil {
		return e
	}
	*c = JournalCursor{db: d, epoch: d.layoutEpoch.Load(), revision: rev, pending: -1}
	for name, t := range d.tables {
		if t.collection == nil {
			continue
		}
		file := filepath.Base(durable.RecoveryJournalPath(d.tablePath(name)))
		c.members = append(c.members, journalMember{t.collection, file, t.collection.ImagePosition(), t.collection.Generation()})
	}
	return nil
}

// Read returns one borrowed physical record. A gap requires staging a new
// base. Multiple changed journals have no common sequence, so never guess
// their serialization order. A fresh cut includes all decisions together.
func (c *JournalCursor) Read(ctx context.Context) (file string, offset uint64, data []byte, err error) {
	d := c.db
	if d == nil {
		return "", 0, nil, ErrDatabaseClosed
	}
	if err = rlockContext(ctx, &d.mu); err != nil {
		return
	}
	defer d.mu.RUnlock()
	if d.closed {
		return "", 0, nil, ErrDatabaseClosed
	}
	if c.pending >= 0 {
		return "", 0, nil, errors.New("unacknowledged journal commit")
	}
	if err = c.checkLocked(); err != nil {
		return
	}
	changed := -1
	for i := range c.members {
		m := &c.members[i]
		if m.table.Generation() != m.generation {
			if changed >= 0 {
				return "", 0, nil, storeio.ErrJournalGap
			}
			changed = i
		}
	}
	if changed < 0 {
		return
	}
	m := &c.members[changed]
	if m.pos.Generation != m.generation {
		return "", 0, nil, storeio.ErrJournalGap
	}
	next, raw, e := d.txnLog.ReadImageCommit(m.table, m.pos, &c.reader)
	if e != nil {
		return "", 0, nil, e
	}
	// Check the other tables after the selected commit was observed.
	for i := range c.members {
		if i != changed && c.members[i].table.Generation() != c.members[i].generation {
			return "", 0, nil, storeio.ErrJournalGap
		}
	}
	c.pending, c.next = changed, next
	return m.file, m.pos.FileOffset(), raw, nil
}

func (c *JournalCursor) checkLocked() error {
	d := c.db
	if d.layoutEpoch.Load() != c.epoch || d.bulkLoad || d.catalogWritePending {
		return storeio.ErrJournalGap
	}
	rev, err := d.jobs.Store.(*dbjob.FileStore).ImageRevision()
	if err != nil {
		return err
	}
	if rev != c.revision {
		return storeio.ErrJournalGap
	}
	n := 0
	for _, t := range d.tables {
		if t.collection != nil {
			n++
		}
	}
	if n != len(c.members) {
		return storeio.ErrJournalGap
	}
	return nil
}

// Advance is called only after the copied record has been synced.
func (c *JournalCursor) Advance() {
	m := &c.members[c.pending]
	m.pos, m.generation = c.next, c.next.Generation
	c.pending = -1
}

// Fence retires the standalone writer only if the journal still matches the
// staged position. The caller must drain other sessions before this last step.
// Once publication starts even ambiguous I/O errors retire the connector.
func (c *JournalCursor) Fence(ctx context.Context, s *Session, ticket string) error {
	if len(ticket) != 64 || strings.Trim(ticket, "0123456789abcdef") != "" {
		return errors.New("invalid handoff ticket")
	}
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.state != SessionIdle || s.conn.tx != nil || c.db == nil || s.conn.db != c.db || s.conn.owner == nil {
		return errors.New("expected idle journal source")
	}
	owner := s.conn.owner
	if err := mutexLockContext(ctx, &owner.mu); err != nil {
		return err
	}
	retire := false
	defer func() {
		owner.mu.Unlock()
		if retire {
			_ = s.Close()
		}
	}()
	if owner.refs != 1 || owner.db != c.db || owner.exclusive {
		return errors.New("drain other sessions before handoff")
	}
	d := c.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	if d.closed || c.pending >= 0 {
		return storeio.ErrJournalGap
	}
	if err := c.checkLocked(); err != nil {
		return err
	}
	for _, m := range c.members {
		if m.table.Generation() != m.generation {
			return storeio.ErrJournalGap
		}
	}
	raw, err := os.ReadFile(d.path)
	if err != nil {
		return err
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	owner.closed, retire = true, true
	return atomicWriteFile(d.path, append([]byte(handoffPrefix+ticket+"\n"), raw...), syncDirectory)
}

const handoffPrefix = "VIBEDB-HANDOFF-1 "

// HandoffTicket recovers the publication decision after a lost response.
func HandoffTicket(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	var b [len(handoffPrefix) + 65]byte
	if _, err = io.ReadFull(f, b[:]); err != nil {
		return "", err
	}
	ticket := string(b[len(handoffPrefix) : len(b)-1])
	if string(b[:len(handoffPrefix)]) != handoffPrefix || b[len(b)-1] != '\n' || strings.Trim(ticket, "0123456789abcdef") != "" {
		return "", errors.New("source has no handoff fence")
	}
	return ticket, syncDirectory(filepath.Dir(path))
}
