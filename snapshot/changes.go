package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/imageblock"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

// JournalChanges retains decoder scratch for one immutable base. Visit
// borrows batches in WAL order. Each batch contains the last write per key
// in that entry. A large frame can deliver multiple batches for one table.
// The visitor must keep changes private until the entire cut verifies.
type JournalChanges struct {
	root     string
	log      walLog
	headers  bytemap.Table[journalSource]
	marker   storeio.TxnMarkerHeader
	rows     []storeio.RecoveryBatchEntry
	decoder  storeio.ImageDecoder
	inflater storeio.ImageInflater
}

type journalSource struct {
	name   string
	header storeio.RecoveryJournalHeader
}

func (c *JournalChanges) open(root string, from Position) error {
	raw, e := dbimage.ReadFile(filepath.Join(root, from.Base+".manifest"), manifestLimit)
	if e != nil {
		return e
	}
	m, e := parseSnapshot(from.Base, raw)
	if e != nil {
		return e
	}
	c.root = root
	c.headers.Reset()
	c.log.pos, e = ParsePosition(from.Base)
	if e != nil {
		return e
	}
	var headers [1024]byte
	for _, entry := range m.Files {
		name, sum := entry.Name, entry.Hash
		if !validJournal(name) && name != "txn.vtm" {
			continue
		}
		f, e := openSnapshotObject(filepath.Join(root, blobName(sum)))
		if e != nil {
			return e
		}
		_, e = io.ReadFull(f, headers[:])
		f.Close()
		if e != nil {
			return e
		}
		if name == "txn.vtm" {
			if e = c.loadMarker(headers[:]); e != nil {
				return e
			}
			continue
		}
		best, e := bestDualHeader(headers[:], storeio.DecodeRecoveryJournalHeader, func(h storeio.RecoveryJournalHeader) uint64 { return h.RecycleCount }, storeio.RecoveryJournalHeader{})
		if e != nil {
			return e
		}
		c.headers.PutString(name, journalSource{name, best})
	}
	c.log.f, e = openSnapshotObject(filepath.Join(root, from.Base+".wal"))
	return e
}

// Close releases the journal descriptor and reusable decoder storage.
func (c *JournalChanges) Close() error {
	var e error
	if c.log.f != nil {
		e = c.log.f.Close()
	}
	_ = c.headers.Close()
	*c = JournalChanges{}
	return e
}

func (c *JournalChanges) loadMarker(b []byte) error {
	return updateJournalMarker(&c.marker, b)
}

func bestDualHeader[H any](b []byte, decode func([]byte) (H, error), recycle func(H) uint64, best H) (H, error) {
	if len(b) < 1024 {
		return best, errWAL
	}
	for _, slot := range [2][]byte{b[:512], b[512:1024]} {
		if h, e := decode(slot); e == nil && recycle(h) > recycle(best) {
			best = h
		}
	}
	if recycle(best) == 0 {
		return best, errWAL
	}
	return best, nil
}

func updateJournalMarker(marker *storeio.TxnMarkerHeader, b []byte) error {
	best, err := bestDualHeader(b, storeio.DecodeTxnMarkerHeader, func(h storeio.TxnMarkerHeader) uint64 { return h.RecycleCount }, *marker)
	if err != nil {
		return err
	}
	*marker = best
	return nil
}

func (c *JournalChanges) takeMarker(off uint64, data []byte, decisions *storeio.ImageDecisions) error {
	if off == 0 {
		if err := c.loadMarker(data); err != nil {
			return err
		}
		data = data[1024:]
	}
	decisions.Reset(data)
	return nil
}

type JournalVisitor func(string, []storeio.RecoveryBatchEntry) error

func (c *JournalChanges) Visit(root string, from, to Position, visit JournalVisitor) error {
	return c.VisitCheckpoint(root, from, to, nil, visit)
}

// VisitCheckpoint accepts a trusted promotion checkpoint previously returned
// by this reader and persisted with the applied cut. Only publish the new
// checkpoint after every visitor effect is durable. A missing or stale
// checkpoint falls back to verifying the entire prefix.
func (c *JournalChanges) VisitCheckpoint(root string, from, to Position, checkpoint *dbimage.JournalCheckpoint, visit JournalVisitor) error {
	if from.Base != to.Base || from.End > to.End || from.End == to.End && from != to || visit == nil {
		return storeio.ErrJournalGap
	}
	if c.log.f == nil || c.root != root || c.log.pos != from {
		if e := c.Close(); e != nil {
			return e
		}
		if e := c.open(root, from); e != nil {
			return e
		}
		if checkpoint != nil && from.End > 0 {
			if err := c.restoreCheckpoint(from, checkpoint); err != nil {
				return err
			}
		}
	}
	if err := c.visit(from, to, visit); err != nil {
		return err
	}
	if checkpoint != nil {
		*checkpoint = journalCheckpoint(to, c.marker)
	}
	return nil
}

// Conditional rows check marker identity and epoch. Preserve the recycle
// count too so the normal dual-header selection works on later frames.
func journalCheckpoint(pos Position, marker storeio.TxnMarkerHeader) (out dbimage.JournalCheckpoint) {
	out[0] = dbimage.JournalCheckpointVersion
	copy(out[1:17], marker.MarkerID[:])
	binary.LittleEndian.PutUint64(out[17:25], marker.Epoch)
	binary.LittleEndian.PutUint64(out[25:33], marker.RecycleCount)
	var buf [positionSize + 33]byte
	copy(buf[:], out[:33])
	sum := sha256.Sum256(pos.appendTo(buf[:33]))
	copy(out[33:], sum[:])
	return out
}

func checkpointMarker(from Position, checkpoint *dbimage.JournalCheckpoint) (storeio.TxnMarkerHeader, bool) {
	if checkpoint == nil || checkpoint[0] != dbimage.JournalCheckpointVersion || from.End <= 0 {
		return storeio.TxnMarkerHeader{}, false
	}
	marker := storeio.TxnMarkerHeader{
		MarkerID:     [16]byte(checkpoint[1:17]),
		Epoch:        binary.LittleEndian.Uint64(checkpoint[17:25]),
		RecycleCount: binary.LittleEndian.Uint64(checkpoint[25:33]),
	}
	return marker, journalCheckpoint(from, marker) == *checkpoint
}

func (c *JournalChanges) restoreCheckpoint(from Position, checkpoint *dbimage.JournalCheckpoint) error {
	marker, ok := checkpointMarker(from, checkpoint)
	if !ok {
		return nil
	}
	if err := c.log.verifyTrailer(from); err != nil {
		return err
	}
	c.marker, c.log.pos = marker, from
	return nil
}

func (c *JournalChanges) visit(from, to Position, visit JournalVisitor) error {
	f := c.log.f
	var e error
	if _, e = f.Seek(c.log.pos.End, io.SeekStart); e != nil {
		return e
	}
	if c.log.pos != from {
		if err := c.resume(from); err != nil {
			return err
		}
	}
	// A visitor can reject a cut after earlier frames changed both the
	// position and the transaction marker. Keep the verified prefix and
	// open descriptors for retry. The next visit seeks to this position.
	marker := c.marker
	complete := false
	defer func() {
		if !complete {
			c.log.pos, c.marker = from, marker
		}
	}()
	var decisions storeio.ImageDecisions
	for c.log.pos.End < to.End {
		if e = c.log.read(f); e != nil {
			return e
		}
		large := c.log.streamed != 0
		c.log.advance()
		if c.log.pos.End > to.End {
			return errWAL
		}
		if large {
			decisions.Reset(nil)
			blocks := c.log.blocks
			for blocks.offset < blocks.limit {
				d, err := blocks.next(f, nil)
				if err != nil {
					return err
				}
				name, off, _, data, err := c.inflater.Take(&d)
				if err != nil {
					return err
				}
				if string(name) == "txn.vtm" {
					if err = c.takeMarker(off, data, &decisions); err != nil {
						return err
					}
				} else if off != 0 {
					if err = c.deliver(name, data, &decisions, visit); err != nil {
						return err
					}
				}
			}
			continue
		}
		b := c.log.buf
		n := int(binary.LittleEndian.Uint16(b[48:]))
		payload := b[walHeader+n : len(b)-32]
		if n != 0 {
			if e = c.deliver(b[walHeader:walHeader+n], payload, nil, visit); e != nil {
				return e
			}
			continue
		}
		decisions.Reset(nil)
		for d := storeio.ImageDelta(payload); len(d) > 0; {
			name, off, _, data, e := d.Take()
			if e != nil {
				return e
			}
			if string(name) != "txn.vtm" {
				continue
			}
			if e = c.takeMarker(off, data, &decisions); e != nil {
				return e
			}
		}
		for d := storeio.ImageDelta(payload); len(d) > 0; {
			name, off, _, data, e := c.inflater.Take(&d)
			if e != nil {
				return e
			}
			if string(name) == "txn.vtm" || off == 0 {
				continue
			}
			if e = c.deliver(name, data, &decisions, visit); e != nil {
				return e
			}
		}
	}
	if c.log.pos != to {
		return errWAL
	}
	complete = true
	return nil
}
func (c *JournalChanges) deliver(name, data []byte, decisions *storeio.ImageDecisions, visit JournalVisitor) error {
	h, ok := c.headers.Get(name)
	if !ok {
		return errWAL
	}
	rows, e := c.decoder.ImageRows(c.rows[:0], h.header, data, c.marker, decisions)
	if e != nil {
		return e
	}
	c.rows = rows
	defer clear(rows)
	slices.SortStableFunc(rows, func(a, b storeio.RecoveryBatchEntry) int { return bytes.Compare(a.Key, b.Key) })
	n := 0
	for i, r := range rows {
		if i+1 < len(rows) && bytes.Equal(r.Key, rows[i+1].Key) {
			continue
		}
		rows[n] = r
		n++
	}
	if n == 0 {
		return nil
	}
	return visit(h.name, rows[:n])
}

// The pool holds only the hash and fixed-size header scratch. The reader
// borrows a separate 64 KiB block for the duration of a cold resume.
var historyReaders = memlife.NewPool(
	func() *walBlocks { return &walBlocks{digest: sha256.New()} },
	func(b *walBlocks) bool { b.digest.Reset(); return true },
)

func (c *JournalChanges) resume(from Position) error {
	b := historyReaders.Get()
	defer historyReaders.Put(b)
	scratch := imageblock.Borrow()
	defer scratch.Release()
	l := walLog{f: c.log.f, pos: c.log.pos, buf: scratch[:0]}
	pending := c.marker
	for l.pos.End < from.End {
		size, err := l.readSize(l.f)
		if err != nil {
			return err
		}
		if int64(size) > from.End-l.pos.End {
			return errWAL
		}
		if size > len(scratch) {
			if err = l.readHistory(b, size, scratch, &pending); err != nil {
				return err
			}
		} else {
			if err = l.readBody(l.f, size, walPayload); err != nil {
				return err
			}
			if binary.LittleEndian.Uint16(l.buf[48:]) == 0 {
				for d := storeio.ImageDelta(l.buf[walHeader : size-sha256.Size]); len(d) > 0; {
					name, off, _, data, err := d.Take()
					if err != nil {
						return err
					}
					if string(name) == "txn.vtm" && off == 0 {
						if err = updateJournalMarker(&pending, data); err != nil {
							return err
						}
					}
				}
			}
		}
		l.advance()
	}
	if l.pos != from {
		return errWAL
	}
	c.marker, c.log.pos = pending, l.pos
	return nil
}

// readHistory hashes a previously applied frame once. Entry boundaries and
// marker creation headers are the only data needed to resume decoding.
// Keep the marker private until the trailer verifies.
func (l *walLog) readHistory(b *walBlocks, size int, scratch *imageblock.Block, pending *storeio.TxnMarkerHeader) error {
	f := l.f
	b.offset, b.limit = 8, size-sha256.Size
	b.digest.Reset()
	b.digest.Write(l.buf)
	h := b.header[:walHeader]
	if err := b.read(f, h[8:]); err != nil {
		return err
	}
	n, ok := l.decodeTarget(h, size)
	if !ok {
		return errWAL
	}
	if n != 0 {
		if err := b.read(f, b.header[:n]); err != nil {
			return err
		}
		if !validJournalBytes(b.header[:n]) {
			return errWAL
		}
	}
	for b.offset < b.limit {
		left := b.limit - b.offset
		if n == 0 {
			entry, count, err := b.entryHeader(f, size > walMax)
			if err != nil {
				return err
			}
			left = count
			if string(entry[21:]) == "txn.vtm" && binary.LittleEndian.Uint64(entry[1:]) == 0 {
				raw := scratch[:2*storeio.TxnMarkerHeaderSize]
				if left < len(raw) {
					return errWAL
				}
				if err = b.read(f, raw); err != nil {
					return err
				}
				if err = updateJournalMarker(pending, raw); err != nil {
					return err
				}
				left -= len(raw)
			}
		}
		for left > 0 {
			chunk := scratch[:min(left, len(scratch))]
			if err := b.read(f, chunk); err != nil {
				return err
			}
			left -= len(chunk)
		}
	}
	return l.finishDigest(f, b, size)
}
