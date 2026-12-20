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
	Revision     uint64
	Metadata     [3][32]byte
	Marker       storeio.MarkerPosition
	MarkerDigest [32]byte
	Tables       map[string]*resumeMember
}

type resumeMember struct {
	Source, Replica storeio.RecoveryPosition
	Digest          [32]byte
	prefix          uint64
	suffix          hash.Hash
}

// ExtendCommit records a candidate continuation only. Resume checks the
// accumulated bytes against the original source under its writer gates.
// A translated replica may have different bytes, so it needs a fresh cut.
func (p *JournalResume) ExtendCommit(name []byte, off uint64, data []byte) error {
	m := p.Tables[string(name)]
	if m == nil || m.Source != m.Replica || off != m.Source.FileOffset() {
		return storeio.ErrJournalGap
	}
	return m.extend(data, m.Source.Header)
}

// ExtendGrowth accepts exactly the header pair and the single append
// emitted by ReadCommit. General transaction groups require a full cut.
func (p *JournalResume) ExtendGrowth(d storeio.ImageDelta) error {
	key, off, size, slots, err := d.Take()
	if err != nil || off != 0 || size == 0 {
		return storeio.ErrJournalGap
	}
	name := key
	m := p.Tables[string(name)]
	if m == nil || m.Source != m.Replica {
		return storeio.ErrJournalGap
	}
	header, err := m.Source.GrowthHeader(slots, size)
	if err != nil {
		return err
	}
	target, off, size, data, err := d.Take()
	if err != nil || len(d) != 0 || size != 0 || !bytes.Equal(target, key) || off != m.Source.FileOffset() {
		return storeio.ErrJournalGap
	}
	return m.extend(data, header)
}

func (m *resumeMember) extend(data []byte, header storeio.RecoveryJournalHeader) error {
	next, err := m.Source.NextCommit(data, header)
	if err != nil {
		return storeio.ErrJournalGap
	}
	if m.suffix == nil {
		m.prefix = m.Source.Offset
		m.suffix = sha256.New()
	}
	m.suffix.Write(data)
	m.Source, m.Replica = next, next
	return nil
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

// Resume reattaches to an append-only continuation. Never restore split
// retention from disk. A recycled journal needs its complete preceding prefix.
func (c *JournalCursor) Resume(ctx context.Context, s *Session, p JournalResume) error {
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
	if !ok || d.closed || d.bulkLoad || d.catalogWritePending || d.cluster != nil || len(p.Tables) != len(d.tables) {
		return storeio.ErrJournalGap
	}
	if err := d.stagedFailureError(); err != nil {
		return err
	}
	if err := jobs.CheckImageIdle(ctx); err != nil {
		return err
	}
	order := make([]*durable.Table, 0, len(d.tables))
	for name, t := range d.tables {
		if t.collection == nil {
			if _, err := d.materializeLocked(name, nil); err != nil {
				return err
			}
		}
		order = append(order, t.collection)
	}
	c.Close()
	err := d.txnLog.WithJournalCut(ctx, order, func(_ *storeio.TxnMarker) error {
		if err := c.reset(d, jobs); err != nil {
			return err
		}
		return c.verifyResume(ctx, &p, true)
	})
	if err != nil {
		c.Close()
	}
	return err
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
	digest, err := journalPrefix(filepath.Join(d.dataDir, "txn.vtm"), 0, p.Marker.Offset, block[:])
	if err != nil {
		return err
	}
	if restore && p.MarkerDigest != digest {
		return storeio.ErrJournalGap
	}
	p.MarkerDigest = digest
	c.marker = p.Marker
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
		// Recovery folds the acknowledged prefix then rotates one header.
		// The unused record area still proves the exact bytes that were
		// folded. Reject a truncated prefix or an intervening append.
		folded := restore && foldedPrefix(src, pos)
		if !folded && (src.Header != pos.Header || src.Offset > pos.Offset) {
			return storeio.ErrJournalGap
		}
		if src.Header.StoreID == ([16]byte{}) || src.Sequence > pos.Sequence ||
			src.Generation > pos.Generation || pos.Generation != m.table.Generation() ||
			src.Sequence != old.Replica.Sequence {
			return storeio.ErrJournalGap
		}
		path := filepath.Join(d.dataDir, m.file)
		prefix := src.Offset
		if old.suffix != nil {
			prefix = old.prefix
			tailSum, err := journalPrefix(path, src.FileOffset()-(src.Offset-prefix), src.Offset-prefix, block[:])
			if err != nil {
				return err
			}
			if tailSum != [32]byte(old.suffix.Sum(block[:0])) {
				return storeio.ErrJournalGap
			}
		}
		sum, err := journalPrefix(path, src.FileOffset()-src.Offset, prefix, block[:])
		if err != nil {
			return err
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
		} else {
			old.Digest = sum
			saved := old
			p.Tables[m.file] = &saved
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
