package driver

import (
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// ErrColumnarImageChanged signals a physical columnar rewrite that has
// no row journal suffix. No fence or publication has been attempted.
var ErrColumnarImageChanged = errors.Join(storeio.ErrJournalGap, errors.New("columnar image changed"))

// JournalCursor tracks one snapshot producer. Close it to release the
// columnar redo path. Do not copy a live cursor.
type JournalCursor struct {
	db       *database
	epoch    *catalogLayoutEpoch
	revision uint64

	members            []journalMember
	pending            int
	next               storeio.RecoveryPosition
	order              []*durable.Table
	marker, nextMarker storeio.MarkerPosition
	delta              storeio.ImageDelta
	spool              *storeio.ImageSpool
	overflow           JournalOverflowWriter
	emptyCut           bool
}

type journalImage struct {
	split                *storeio.ImageSplit
	replica, nextReplica storeio.RecoveryPosition
}

type journalMember struct {
	tracked              *table
	table                *durable.Table
	file                 string
	image                *journalImage
	pos                  storeio.RecoveryPosition
	after                storeio.RecoveryPosition
	generation           uint64
	tableGenerationAtCut uint64
}

// An explicit publisher checkpoint keeps the journal path selected
// between cursor instances on this open database. A new cursor takes
// over without a gap. Ordinary best-effort close never requests this.
const keepColumnarRedo int64 = 1 << 62

// KeepColumnarRedo requests replayable writes until a successor attaches.
func (c *JournalCursor) KeepColumnarRedo() {
	for i := range c.members {
		if t := c.members[i].tracked; t != nil {
			t.columnarCursors.Or(keepColumnarRedo)
		}
	}
}

func (c *JournalCursor) Close() { c.Detach([32]byte{}) }

// Detach keeps bounded split history for a verified publisher checkpoint.
// A zero key releases all history.
func (c *JournalCursor) Detach(key [32]byte) {
	c.releaseSpool()
	for i := range c.members {
		m := &c.members[i]
		if m.image != nil && (key == ([32]byte{}) || !m.image.split.Park(key)) {
			m.table.StopImageSplits(m.image.split)
		}
		if t := m.tracked; t != nil {
			t.columnarCursors.Add(-1)
		}
	}
	*c = JournalCursor{}
}

func (c *JournalCursor) Stage(ctx context.Context, s *Session, dst string) error {
	if s == nil || s.conn == nil || s.conn.db == nil {
		return errors.New("journal streaming requires a local database")
	}
	c.Close()
	err := s.stageImage(ctx, dst, c)
	if err != nil {
		c.Close()
	}
	return err
}

func (c *JournalCursor) reset(d *database, jobs *dbjob.FileStore, resume *JournalResume) error {
	rev, e := jobs.ImageRevision()
	if e != nil {
		return e
	}
	*c = JournalCursor{db: d, epoch: d.layoutEpoch.Load(), revision: rev, pending: -1, marker: d.txnLog.ImageMarkerPosition()}
	c.members = make([]journalMember, 0, len(d.tables))
	c.order = make([]*durable.Table, 0, len(d.tables))
	images := make([]journalImage, len(d.tables))
	for name, t := range d.tables {
		if t.collection == nil {
			continue
		}
		var tracked *table
		pos := t.collection.ImagePosition()
		image := &images[len(c.members)]
		image.replica = pos
		if resume == nil {
			image.split = t.collection.TrackImageSplits()
			image.split.Acknowledge(pos)
		} else {
			image.split = t.collection.ResumeImageSplits(resume.CheckpointKey, resume.RetentionKey)
		}
		if t.isColumnar() {
			tracked = t
			t.columnarCursors.Add(1)
			t.columnarCursors.And(^keepColumnarRedo)
		}
		c.order = append(c.order, t.collection)
		file := filepath.Base(durable.RecoveryJournalPath(d.tablePath(name)))
		c.members = append(c.members, journalMember{tracked: tracked, image: image, table: t.collection, file: file, pos: pos, generation: t.collection.Generation()})
	}
	// A restarted publisher must reproduce exactly the same group frame.
	// The transaction marker always precedes journals in filename order.
	slices.SortFunc(c.members, func(a, b journalMember) int { return strings.Compare(a.file, b.file) })
	return nil
}

// Read returns one borrowed physical record. A gap requires staging a new
// base. Multiple journals share one atomic frame with the decision tail.
func (c *JournalCursor) Read(ctx context.Context) (string, uint64, []byte, error) {
	return c.read(ctx, false)
}

// ReadCut coalesces the current backlog when preparing a cutover. The
// caller need not chase a writer faster than the mirror's sync rate.
func (c *JournalCursor) ReadCut(ctx context.Context) (string, uint64, []byte, error) {
	return c.read(ctx, true)
}

func (c *JournalCursor) read(ctx context.Context, cut bool) (file string, offset uint64, data []byte, err error) {
	var pin journalPin
	file, offset, data, err = c.readLocked(ctx, cut, &pin)
	if pin.member == nil {
		return
	}
	defer pin.cut.Release()
	if err == nil {
		err = pin.write(c.overflow)
		if err == nil {
			c.pending = len(c.members)
		}
	}
	return
}

func (c *JournalCursor) readLocked(ctx context.Context, cut bool, pin *journalPin) (file string, offset uint64, data []byte, err error) {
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
	if err = d.stagedFailureError(); err != nil {
		return "", 0, nil, err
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
			if cut || changed >= 0 || m.tracked != nil && m.generation < m.tracked.columnarStagedThrough {
				return c.readGroup(ctx, pin)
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
	next, raw, e := d.txnLog.ReadImageCommit(m.table, m.file, m.pos, &c.delta)
	if e == storeio.ErrJournalGap {
		return c.readGroup(ctx, pin)
	}
	if e != nil {
		return "", 0, nil, e
	}
	// Check the other tables after the selected commit was observed.
	for i := range c.members {
		if i != changed && c.members[i].table.Generation() != c.members[i].generation {
			return c.readGroup(ctx, pin)
		}
	}
	replica := m.pos
	replicaNext := next
	if image := m.image; image != nil {
		replica = image.replica
		if replica != m.pos {
			replicaNext, raw, e = replica.TranslateCommit(&c.delta, m.file, m.pos, next, raw)
			if errors.Is(e, storeio.ErrJournalGap) || errors.Is(e, storeio.ErrImageOverflow) {
				return c.readGroup(ctx, pin)
			}
			if e != nil {
				return "", 0, nil, e
			}
		}
		image.nextReplica = replicaNext
	}
	c.pending, c.next = changed, next
	if replicaNext.Header != replica.Header {
		return "", 0, raw, nil
	}
	return m.file, replica.FileOffset(), raw, nil
}

func (c *JournalCursor) checkLocked() error {
	d := c.db
	if d.bulkLoad || d.catalogWritePending {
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
	if d.layoutEpoch.Load() != c.epoch || n != len(c.members) {
		return storeio.ErrJournalGap
	}
	return nil
}

// Advance is called only after the copied record has been synced.
func (c *JournalCursor) Advance() {
	c.releaseSpool()
	if c.pending == len(c.members) {
		for i := range c.members {
			m := &c.members[i]
			m.pos = m.after
			if image := m.image; image != nil {
				image.replica = image.nextReplica
				image.split.Acknowledge(m.pos)
			}
			m.generation = m.tableGenerationAtCut
		}
		c.marker = c.nextMarker
		c.pending = -1
		return
	}
	m := &c.members[c.pending]
	m.pos, m.generation = c.next, c.next.Generation
	if m.image != nil {
		m.image.replica = m.image.nextReplica
		m.image.split.Acknowledge(c.next)
	}
	c.pending = -1
}

// Fence retires the standalone writer only if the journal still matches the
// staged position. Existing sessions retain their resource leases until Close.
// Once publication starts even ambiguous I/O errors retire the connector.
func (c *JournalCursor) Fence(ctx context.Context, s *Session, ticket string) error {
	if len(ticket) != 64 || strings.Trim(ticket, "0123456789abcdef") != "" {
		return errors.New("invalid handoff ticket")
	}
	return c.seal(ctx, s, ticket, nil)
}

// Seal captures the last journal suffix while holding the same writer
// gates that retire the catalog. persist must do local durable I/O only.
func (c *JournalCursor) Seal(ctx context.Context, s *Session, persist func([]byte) (string, error)) error {
	if persist == nil {
		return errors.New("missing cutover publication")
	}
	return c.seal(ctx, s, "", persist)
}
func (c *JournalCursor) seal(ctx context.Context, s *Session, ticket string, persist func([]byte) (string, error)) error {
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
	if owner.db != c.db || owner.exclusive {
		return errors.New("source owner unavailable")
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
	raw, err := os.ReadFile(d.path)
	if err != nil {
		return err
	}
	return d.txnLog.WithJournalCut(ctx, c.order, func(marker *storeio.TxnMarker) error {
		if persist != nil {
			if err := c.captureGroup(marker); err != nil {
				return err
			}
			ticket, err = persist(c.delta)
			c.releaseSpool()
			if err != nil {
				return err
			}
			if len(ticket) != 64 || strings.Trim(ticket, "0123456789abcdef") != "" {
				return errors.New("invalid handoff ticket")
			}
		} else {
			for _, m := range c.members {
				if m.table.Generation() != m.generation {
					return storeio.ErrJournalGap
				}
			}
		}
		// Job admission and cancellation can run outside the catalog lock.
		// An update during persistence invalidates this ticket. After this
		// point even an already admitted job must not change the old copy.
		if ok, err := d.jobs.Store.(*dbjob.FileStore).RetireImage(c.revision); err != nil {
			return err
		} else if !ok {
			return storeio.ErrJournalGap
		}
		// Block queued prepared writers under their table locks before the
		// durable fence. Never release the ledger after an ambiguous error.
		owner.closed, retire = true, true
		d.closed = true
		d.closedAtomic.Store(true)
		for _, m := range c.members {
			m.table.RetireImageWriter()
		}
		return atomicWriteFile(d.path, append([]byte(handoffPrefix+ticket+"\n"), raw...), syncDirectory)
	})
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

func (c *JournalCursor) readGroup(ctx context.Context, pin *journalPin) (string, uint64, []byte, error) {
	err := c.db.txnLog.WithJournalCut(ctx, c.order, func(marker *storeio.TxnMarker) error {
		return c.captureGroupOrPin(marker, pin)
	})
	if err != nil || pin != nil && pin.member != nil {
		return "", 0, nil, err
	}
	c.pending = len(c.members)
	// A structural cut has no frame to sync. Direct overflow also
	// returns no bytes, but must wait for the caller's acknowledgement.
	if c.emptyCut {
		c.Advance()
	}
	return "", 0, c.delta, nil
}

func (c *JournalCursor) releaseSpool() {
	if c.spool != nil {
		c.spool.Close()
		c.spool = nil
		c.delta = nil
	}
}

// JournalOverflowWriter stages a single oversized frame. It must not call SQL.
// The owner must discard partial writes on error and sync before Advance.
// All slices are borrowed only for the duration of a call.
type JournalOverflowWriter interface {
	BeginGroup(payload int, decisions []byte) error
	WriteGroup(entry []byte) error
}

// SetOverflowWriter enables direct capture after Stage. A direct capture
// returns an empty delta. The writer records whether BeginGroup ran.
func (c *JournalCursor) SetOverflowWriter(w JournalOverflowWriter) { c.overflow = w }

func (m *journalMember) translates(after storeio.RecoveryPosition) bool {
	image := m.image
	return image != nil && (image.replica != m.pos || m.pos.Header.BaseGeneration != after.Header.BaseGeneration)
}

// Count ordinary entries from positions. Only translated and individually
// oversized entries need a trial encoding. Each split updates its own
// references in the decision prefix, which must precede all journal bytes.
func (c *JournalCursor) directSize() (int, bool, error) {
	prefix := len(c.delta)
	total := uint64(prefix)
	translated := false
	for i := range c.members {
		m := &c.members[i]
		after := m.table.ImagePosition()
		if after == m.pos && m.table.Generation() == m.generation {
			continue
		}
		var n uint64
		if m.translates(after) {
			translated = true
			image := m.image
			var out storeio.SplitOutput
			if _, err := m.table.StreamSplitImage(&c.delta, m.file, m.pos, image.replica, image.split, c.nextMarker.Header, &out); err != nil {
				if m.table.IsColumnar() && errors.Is(err, storeio.ErrJournalGap) {
					err = ErrColumnarImageChanged
				}
				return 0, false, err
			}
			n = out.Size
		} else {
			if after.Offset <= m.pos.Offset {
				return 0, false, storeio.ErrJournalGap
			}
			n = after.Offset - m.pos.Offset + uint64(21+len(m.file))
			if after.Header != m.pos.Header {
				n += uint64(21 + len(m.file) + 2*storeio.RecoveryJournalHeaderSize)
			}
			if n > uint64(storeio.MaxImageDelta) {
				entry := c.delta[prefix:prefix]
				if err := m.table.AppendImage(&entry, m.file, m.pos); err != nil {
					return 0, false, err
				}
				n = uint64(len(entry))
			}
		}
		total += n
		if total > uint64(^uint32(0))-82 || total > uint64(^uint(0)>>1)-82 {
			return 0, false, storeio.ErrJournalGap
		}
	}
	return int(total), translated, nil
}

// The first pass resolves decisions under the same writer gates as the
// second. Reload the original marker for replay so every conditional
// prepare must match its original generation again.
func (c *JournalCursor) captureDirect(marker *storeio.TxnMarker) error {
	size, translated, err := c.directSize()
	if err != nil {
		return err
	}
	var digest [32]byte
	if translated {
		digest = sha256.Sum256(c.delta)
	}
	if err = c.overflow.BeginGroup(size, c.delta); err != nil {
		return err
	}
	if translated {
		if err = c.capturePrefix(marker); err != nil {
			return err
		}
	} else {
		c.delta = c.delta[:0]
	}
	if err = c.captureEntries(nil, true); err != nil {
		return err
	}
	if translated && sha256.Sum256(c.delta) != digest {
		return storeio.ErrJournalGap
	}
	return nil
}

func (c *JournalCursor) capturePrefix(marker *storeio.TxnMarker) error {
	c.delta = c.delta[:0]
	c.nextMarker = marker.ImagePosition()
	return marker.AppendImage(&c.delta, c.marker)
}

func (c *JournalCursor) captureGroup(marker *storeio.TxnMarker) error {
	return c.captureGroupOrPin(marker, nil)
}

func (c *JournalCursor) captureGroupOrPin(marker *storeio.TxnMarker, pin *journalPin) error {
	if err := c.capturePrefix(marker); err != nil {
		return err
	}
	c.emptyCut = false
	if err := c.captureEntries(nil, false); err != storeio.ErrImageOverflow {
		c.emptyCut = err == nil && len(c.delta) == 0
		return err
	}
	// A split may have rewritten decisions. Start from the original marker
	// under the same writer gates before retrying one table at a time.
	if err := c.capturePrefix(marker); err != nil {
		return err
	}
	if c.overflow != nil {
		if pin != nil && len(c.delta) == 0 && c.pinSingleSplit(pin) {
			c.delta = nil
			return nil
		}
		err := c.captureDirect(marker)
		c.delta = nil
		if err == storeio.ErrImageOverflow {
			return storeio.ErrJournalGap
		}
		return err
	}
	spool, err := storeio.NewImageSpool()
	if err != nil {
		return storeio.ErrJournalGap
	}
	if err = c.captureEntries(spool, false); err != nil {
		spool.Close()
		if err == storeio.ErrImageOverflow {
			return storeio.ErrJournalGap
		}
		return err
	}
	c.spool = spool
	return nil
}

// streamTranslated writes complete records under the same gates as directSize.
// A mapped spool reserves its decision prefix until every translation succeeds.
func (c *JournalCursor) streamTranslated(m *journalMember, spool *storeio.ImageSpool, start int) (int, error) {
	at := start
	var out storeio.SplitOutput
	if spool == nil {
		out.Write = c.overflow.WriteGroup
	} else {
		out.Write = func(raw []byte) error {
			if uint64(at)+uint64(len(raw)) > uint64(^uint32(0))-82 || len(raw) > int(^uint(0)>>1)-at {
				return storeio.ErrJournalGap
			}
			if err := spool.WriteAt(raw, int64(at)); err != nil {
				return err
			}
			at += len(raw)
			return nil
		}
	}
	image := m.image
	next, err := m.table.StreamSplitImage(&c.delta, m.file, m.pos, image.replica, image.split, c.nextMarker.Header, &out)
	if err == nil {
		image.nextReplica = next
	}
	return at, err
}

func (c *JournalCursor) captureEntries(spool *storeio.ImageSpool, direct bool) error {
	prefix := len(c.delta)
	total := prefix
	for i := range c.members {
		m := &c.members[i]
		m.after = m.table.ImagePosition()
		image := m.image
		if image != nil {
			image.nextReplica = image.replica
		}
		m.tableGenerationAtCut = m.table.Generation()
		if m.after == m.pos && m.tableGenerationAtCut == m.generation {
			continue
		}
		if m.pos.Generation != m.generation || m.after.Generation != m.tableGenerationAtCut {
			if m.table.IsColumnar() {
				return ErrColumnarImageChanged
			}
			return storeio.ErrJournalGap
		}
		if m.translates(m.after) {
			var err error
			if direct || spool != nil {
				total, err = c.streamTranslated(m, spool, total)
				if err == nil {
					continue
				}
			} else {
				image.nextReplica, err = m.table.AppendSplitImage(&c.delta, m.file, m.pos, image.replica, image.split, c.nextMarker.Header)
			}
			if err != nil {
				if m.table.IsColumnar() && errors.Is(err, storeio.ErrJournalGap) {
					return ErrColumnarImageChanged
				}
				return err
			}
		} else {
			if image != nil {
				image.nextReplica = m.after
			}
			// Ordinary appends are independent of split decisions. Give them
			// the full entry budget even when a large marker precedes them.
			dst := &c.delta
			var entry storeio.ImageDelta
			if direct && prefix != 0 {
				entry = c.delta[prefix:prefix]
				dst = &entry
			}
			if e := m.table.AppendImage(dst, m.file, m.pos); e != nil {
				if m.table.IsColumnar() && e == storeio.ErrJournalGap {
					return ErrColumnarImageChanged
				}
				return e
			}
			if direct && prefix != 0 {
				if err := c.overflow.WriteGroup(entry); err != nil {
					return err
				}
				continue
			}
		}
		if direct {
			if err := c.overflow.WriteGroup(c.delta[prefix:]); err != nil {
				return err
			}
			c.delta = c.delta[:prefix]
		} else if spool != nil {
			entry := c.delta[prefix:]
			if uint64(total)+uint64(len(entry)) > uint64(^uint32(0))-82 || len(entry) > int(^uint(0)>>1)-total {
				return storeio.ErrJournalGap
			}
			if err := spool.WriteAt(entry, int64(total)); err != nil {
				return err
			}
			total += len(entry)
			c.delta = c.delta[:prefix]
		}
	}
	if direct {
		return nil
	}
	if spool == nil {
		return c.delta.Finish()
	}
	// Write the decision prefix last, after all generation translations.
	if prefix != 0 {
		if err := spool.WriteAt(c.delta, 0); err != nil {
			return err
		}
	}
	raw, err := spool.Map(total)
	if err != nil {
		return err
	}
	c.delta = raw
	return nil
}

type journalPin struct {
	member *journalMember
	cut    storeio.SplitPin
}

// The first attempt may have stopped before visiting the last table.
// Freeze every member's position before allowing any writer to advance.
func (c *JournalCursor) pinSingleSplit(pin *journalPin) bool {
	var changed *journalMember
	for i := range c.members {
		m := &c.members[i]
		m.after = m.table.ImagePosition()
		m.tableGenerationAtCut = m.table.Generation()
		if m.image != nil {
			m.image.nextReplica = m.image.replica
		}
		if m.after == m.pos && m.tableGenerationAtCut == m.generation {
			continue
		}
		if changed != nil || !m.translates(m.after) || m.pos.Generation != m.generation || m.after.Generation != m.tableGenerationAtCut {
			return false
		}
		changed = m
	}
	if changed == nil || !changed.table.PinSplitImage(changed.image.split, changed.pos, &pin.cut) {
		return false
	}
	pin.member = changed
	return true
}

func (p *journalPin) write(w JournalOverflowWriter) error {
	m := p.member
	var size storeio.SplitOutput
	end, err := p.cut.Stream(m.file, m.pos, m.image.replica, &size)
	if err != nil {
		return err
	}
	if size.Size == 0 || size.Size > uint64(^uint32(0))-82 || size.Size > uint64(^uint(0)>>1)-82 {
		return storeio.ErrJournalGap
	}
	if err = w.BeginGroup(int(size.Size), nil); err != nil {
		return err
	}
	out := storeio.SplitOutput{Write: w.WriteGroup}
	next, err := p.cut.Stream(m.file, m.pos, m.image.replica, &out)
	if err != nil {
		return err
	}
	if next != end || out.Size != size.Size {
		return storeio.ErrJournalGap
	}
	m.image.nextReplica = next
	return nil
}
