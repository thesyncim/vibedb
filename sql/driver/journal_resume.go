package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"hash"
	"io"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store/durable"
)

// JournalResume binds the publisher's physical cut and replica offsets to
// the exact journal prefixes that were already acknowledged.
type JournalResume struct {
	CheckpointKey [32]byte `json:"-"`
	RetentionKey  [32]byte `json:"-"`
	Revision      uint64
	Metadata      [3][32]byte
	Marker        storeio.MarkerPosition
	MarkerDigest  [32]byte
	Tables        map[string]*resumeMember
	markerTail    resumeSuffix
	pending       []resumeAppend
}

type resumeMember struct {
	Source, Replica storeio.RecoveryPosition
	Digest          [32]byte
	PrefixProof     [32]byte `json:",omitzero"`
	rotation        *storeio.ImageRotation
	origin          storeio.ImageOrigin
	resumeSuffix
}

type resumeSuffix struct {
	prefix uint64
	suffix hash.Hash
}

// ExtendCommit records a candidate continuation only. Resume checks the
// accumulated bytes against the original source under its writer gates.
// data is private WAL scratch. Translation restores the source checksum.
func (p *JournalResume) ExtendCommit(name []byte, off uint64, data []byte) error {
	m := p.Tables[string(name)]
	if m == nil || off != m.Replica.FileOffset() {
		return storeio.ErrJournalGap
	}
	var next storeio.RecoveryPosition
	var err error
	if m.rotation == nil && m.Source.Generation == m.Replica.Generation {
		next, err = m.Replica.NextCommit(data, m.Replica.Header)
	} else {
		var g storeio.ImageGroup
		next, err = g.Journal(m.Replica, m.Source.Generation, data, m.rotation)
	}
	if err != nil || next.Sequence != m.Replica.Sequence+1 {
		return storeio.ErrJournalGap
	}
	m.advance(next, data)
	return nil
}

type resumeAppend struct {
	member *resumeMember
	next   storeio.RecoveryPosition
	data   []byte
}

// ExtendGroup consumes private WAL scratch, including marker bytes. A rejected
// frame leaves all digests intact for the exact-cut fallback.
func (p *JournalResume) ExtendGroup(d storeio.ImageDelta) error {
	// Single-table growth and two-table transactions need no heap staging.
	var inline [2]resumeAppend
	n := 0
	var g storeio.ImageGroup
	var markerData, previous []byte
	marker := p.Marker
	defer func() {
		clear(p.pending)
		p.pending = p.pending[:0]
	}()
	for len(d) > 0 {
		key, off, size, data, err := d.Take()
		if err != nil {
			return err
		}
		if string(key) == "txn.vtm" && previous == nil && markerData == nil {
			marker, err = g.Marker(marker, off, size, data)
			if err != nil {
				return err
			}
			markerData = data
			continue
		}
		m := p.Tables[string(key)]
		if m == nil || bytes.Compare(previous, key) >= 0 {
			return storeio.ErrJournalGap
		}
		previous = key
		pos := m.Replica
		if off == 0 {
			pos.Header, err = pos.GrowthHeader(data, size)
			if err != nil {
				return err
			}
			target, start, length, raw, e := d.Take()
			if e != nil || !bytes.Equal(key, target) {
				return storeio.ErrJournalGap
			}
			off, size, data = start, length, raw
		}
		if size != 0 || off != pos.FileOffset() {
			return storeio.ErrJournalGap
		}
		next, e := g.Journal(pos, m.Source.Generation, data, m.rotation)
		if e != nil {
			return e
		}
		entry := resumeAppend{m, next, data}
		if n < len(inline) {
			inline[n] = entry
			n++
		} else {
			p.pending = append(p.pending, entry)
		}
	}
	if n == 0 || !g.Complete() {
		return storeio.ErrJournalGap
	}
	if markerData != nil {
		p.markerTail.add(p.Marker.Offset, markerData)
		p.Marker = marker
	}
	for _, entry := range inline[:n] {
		entry.member.advance(entry.next, entry.data)
	}
	for _, entry := range p.pending {
		entry.member.advance(entry.next, entry.data)
	}
	return nil
}

func (m *resumeMember) advance(next storeio.RecoveryPosition, data []byte) {
	if m.rotation != nil {
		m.PrefixProof = [32]byte{}
		base, tail, ok := m.rotation.Advance(data)
		if !ok {
			m.Source.Generation += next.Generation - m.Replica.Generation
			m.Source.Sequence = next.Sequence
			m.Replica = next
			return
		}
		m.rotation = nil
		m.origin = base.RecycledOrigin()
		m.Digest = [32]byte{}
		m.Source = base
		m.Source.Generation += next.Sequence - base.Sequence
		m.Source.Sequence = next.Sequence
		m.Source.Offset = uint64(len(tail))
		if len(tail) > 0 {
			m.add(0, tail)
		}
		m.Replica = next
		return
	}
	if m.PrefixProof != [32]byte{} {
		m.PrefixProof = m.Source.ExtendImagePrefix(m.PrefixProof, data)
	}
	m.add(m.Source.Offset, data)
	if m.Source == m.Replica {
		m.Source = next
	} else {
		// The source and replica can grow independently after a split.
		// Resume verifies the live source header before using this offset.
		m.Source.Generation += next.Generation - m.Replica.Generation
		m.Source.Sequence = next.Sequence
		m.Source.Offset += uint64(len(data))
	}
	m.Replica = next
}

func (s *resumeSuffix) add(off uint64, data []byte) {
	if s.suffix == nil {
		s.prefix = off
		s.suffix = sha256.New()
	}
	s.suffix.Write(data)
}

func (s *resumeSuffix) verify(path string, start, end uint64, buf []byte) ([32]byte, error) {
	if s.suffix != nil {
		if s.prefix > end {
			return [32]byte{}, storeio.ErrJournalGap
		}
		sum, err := journalPrefix(path, start+s.prefix, end-s.prefix, buf)
		if err != nil {
			return [32]byte{}, err
		}
		if sum != [32]byte(s.suffix.Sum(buf[:0])) {
			return [32]byte{}, storeio.ErrJournalGap
		}
		end = s.prefix
	}
	return journalPrefix(path, start, end, buf)
}

func journalPrefix(path string, start, n uint64, buf []byte) ([32]byte, error) {
	if n == 0 {
		return [32]byte{}, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return [32]byte{}, err
	}
	defer f.Close()
	h := sha256.New()
	got, err := io.CopyBuffer(h, io.NewSectionReader(f, int64(start), int64(n)), buf)
	if err != nil || uint64(got) != n {
		return [32]byte{}, errors.Join(err, storeio.ErrJournalGap)
	}
	return [32]byte(h.Sum(buf[:0])), nil
}

// ResumePoint authenticates the acknowledged journal prefixes under the writer gates.
func (c *JournalCursor) ResumePoint(ctx context.Context) (JournalResume, error) {
	var p JournalResume
	d := c.db
	if d == nil || c.pending >= 0 {
		return p, storeio.ErrJournalGap
	}
	if err := lockContext(ctx, &d.mu); err != nil {
		return p, err
	}
	defer d.mu.Unlock()
	if d.closed {
		return p, ErrDatabaseClosed
	}
	if err := c.checkLocked(); err != nil {
		return p, err
	}
	p.Revision, p.Marker = c.revision, c.marker
	p.Tables = make(map[string]*resumeMember, len(c.members))
	err := d.txnLog.WithJournalCut(ctx, c.order, func(_ *storeio.TxnMarker) error {
		return c.verifyResume(ctx, &p, false)
	})
	return p, err
}

// FollowRotations selects the source proof to verify while decoding the WAL.
// Only Resume can publish the tentative positions.
func (p *JournalResume) FollowRotations(ctx context.Context, s *Session) error {
	return p.withSource(ctx, s, func(d *database, _ *dbjob.FileStore) error {
		for _, m := range p.Tables {
			if m == nil {
				return storeio.ErrJournalGap
			}
			m.origin = m.Source.Origin(m.Digest)
		}
		for name, t := range d.tables.all {
			h, replayed := t.collection.ImageHeader()
			m := p.Tables[filepath.Base(durable.RecoveryJournalPath(d.tablePath(name)))]
			if m == nil {
				return storeio.ErrJournalGap
			}
			// Only a startup rotation can have overwritten checkpoint bytes.
			// Skip a second decode of every WAL frame on ordinary reconnects.
			if h == m.Source.Header || h.GrewFrom(m.Source.Header) {
				m.PrefixProof = [32]byte{}
				continue
			}
			if replayed || h.ImageProof == [32]byte{} {
				continue
			}
			if pos, ok := m.Source.AfterRecycle(h, m.Digest); ok {
				m.Source = pos
				m.PrefixProof = [32]byte{}
				m.origin = pos.RecycledOrigin()
				m.Digest = [32]byte{}
			} else {
				m.rotation = m.Source.PendingRotation(h, m.Digest)
			}
		}
		return nil
	})
}

// Validate on both sides of WAL I/O. No source lock spans the chain scan.
func (p *JournalResume) withSource(ctx context.Context, s *Session, visit func(*database, *dbjob.FileStore) error) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	d := s.conn.db
	if d == nil || s.state != SessionIdle || s.conn.tx != nil {
		return storeio.ErrJournalGap
	}
	if err := lockContext(ctx, &d.mu); err != nil {
		return err
	}
	defer d.mu.Unlock()
	jobs, ok := d.jobs.Store.(*dbjob.FileStore)
	if !ok || d.closed || d.bulkLoad || d.catalogWritePending || d.clusterRoutingState() != nil || len(p.Tables) != d.tables.len() {
		return storeio.ErrJournalGap
	}
	if err := d.stagedFailureError(); err != nil {
		return err
	}
	if err := jobs.CheckImageIdle(ctx); err != nil {
		return err
	}
	for name, t := range d.tables.all {
		if t.collection == nil {
			if _, err := d.materializeLocked(name, nil); err != nil {
				return err
			}
		}
	}
	return visit(d, jobs)
}

// Resume verifies all source positions together before attaching the cursor.
func (c *JournalCursor) Resume(ctx context.Context, s *Session, p JournalResume) error {
	return p.withSource(ctx, s, func(d *database, jobs *dbjob.FileStore) error {
		order := make([]*durable.Table, 0, d.tables.len())
		for _, t := range d.tables.all {
			order = append(order, t.collection)
		}
		c.Close()
		err := d.txnLog.WithJournalCut(ctx, order, func(_ *storeio.TxnMarker) error {
			if err := c.reset(d, jobs, &p); err != nil {
				return err
			}
			return c.verifyResume(ctx, &p, true)
		})
		if err != nil {
			c.Close()
		}
		return err
	})
}

func (c *JournalCursor) verifyResume(ctx context.Context, p *JournalResume, restore bool) error {
	d := c.db
	block := imageblock.Borrow()
	defer block.Release()
	for i, path := range [...]string{d.path, filepath.Join(d.dataDir, "procedures.json"), filepath.Join(d.dataDir, "trigger_functions.json")} {
		sum, err := dbimage.Digest(path, block[:])
		if err != nil && (i == 0 || !errors.Is(err, os.ErrNotExist)) {
			return err
		}
		if restore && p.Metadata[i] != sum {
			return storeio.ErrJournalGap
		}
		p.Metadata[i] = sum
	}
	if p.Revision != c.revision {
		return storeio.ErrJournalGap
	}
	live := d.txnLog.ImageMarkerPosition()
	if p.Marker.Offset > live.Offset || p.Marker.Sequence > live.Sequence || (p.Marker.Offset != 0 && p.Marker.Header != live.Header) {
		return storeio.ErrJournalGap
	}
	digest, err := p.markerTail.verify(filepath.Join(d.dataDir, "txn.vtm"), 0, p.Marker.Offset, block[:])
	if err != nil {
		return err
	}
	if restore && p.MarkerDigest != digest {
		return storeio.ErrJournalGap
	}
	p.MarkerDigest = digest
	c.marker = p.Marker
	var saved []resumeMember
	if !restore {
		saved = make([]resumeMember, len(c.members))
	}
	for i := range c.members {
		if err := ctx.Err(); err != nil {
			return err
		}
		m := &c.members[i]
		pos := m.table.ImagePosition()
		old := resumeMember{Source: m.pos, Replica: m.image.replica}
		if restore {
			saved := p.Tables[m.file]
			if saved == nil {
				return storeio.ErrJournalGap
			}
			old = *saved
		}
		src := old.Source
		if src.Header.StoreID == ([16]byte{}) || src.Sequence > pos.Sequence ||
			src.Generation > pos.Generation || pos.Generation != m.table.Generation() ||
			src.Sequence != old.Replica.Sequence || src.Header.StoreID != old.Replica.Header.StoreID ||
			src.Header.JournalID != old.Replica.Header.JournalID || src.Header.SectorSize != old.Replica.Header.SectorSize {
			return storeio.ErrJournalGap
		}
		if old.rotation != nil {
			if p.CheckpointKey == ([32]byte{}) || !m.table.RecoverImageRotation(m.image.split, src, old.rotation, block[:]) {
				return storeio.ErrJournalGap
			}
			m.pos, m.generation, m.image.replica = src, src.Generation, old.Replica
			m.image.split.Acknowledge(src)
			continue
		}
		// Recovery folds the acknowledged prefix then rotates one header.
		// The unused record area still proves the exact bytes that were
		// folded. Reject a truncated prefix or an intervening append.
		folded := restore && foldedPrefix(src, pos)
		if restore && !folded && pos.Header.GrewFrom(src.Header) {
			src.Header = pos.Header
		}
		recovered := false
		if !folded && (src.Header != pos.Header || src.Offset > pos.Offset) {
			if !restore || !m.table.RecoverImageFold(m.image.split, src, old.PrefixProof, block[:]) {
				return storeio.ErrJournalGap
			}
			if pos.Offset != 0 {
				// The opening proof authenticates the overwritten prefix. Resume
				// at the new window start if all old commits were published.
				if src.Sequence == pos.Header.BaseSequence+1 {
					src.Header, src.Offset = pos.Header, 0
				}
				m.pos, m.generation, m.image.replica = src, src.Generation, old.Replica
				m.image.split.Acknowledge(src)
				continue
			}
			recovered = true
		}
		var sum [32]byte
		var ok bool
		if !restore {
			sum, old.PrefixProof, ok = m.table.ImagePrefix(src)
		}
		if !ok {
			path := filepath.Join(d.dataDir, m.file)
			sum, err = old.verify(path, src.FileOffset()-src.Offset, src.Offset, block[:])
			if err != nil {
				return err
			}
		}
		if restore {
			if sum != old.Digest {
				return storeio.ErrJournalGap
			}
			if folded {
				src = pos
			}
			m.pos, m.generation, m.image.replica = src, src.Generation, old.Replica
			m.image.split.Acknowledge(src)
			if !folded && !recovered {
				m.image.split.ResumeAnchor(src.Header, old.origin)
			}
		} else {
			old.Digest = sum
			m.image.split.Anchor(src, sum)
			saved[i] = old
			p.Tables[m.file] = &saved[i]
		}
	}
	return nil
}

// foldedPrefix checks the only header transition for which a retained
// digest can certify recovery without carrying split history across restart.
func foldedPrefix(src, pos storeio.RecoveryPosition) bool {
	before, after := src.Header, pos.Header
	return src.Offset > 0 && pos.Offset == 0 &&
		pos.Sequence == src.Sequence && pos.Generation == src.Generation &&
		after.BaseGeneration == src.Generation && after.BaseSequence+1 == src.Sequence &&
		after.StoreID == before.StoreID && after.JournalID == before.JournalID &&
		after.SectorSize == before.SectorSize && after.RecycleCount == before.RecycleCount+1
}
