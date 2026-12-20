package snapshot

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
)

// JournalChanges retains decoder scratch for one immutable base. Visit
// borrows the final per-key writes of each journal in each complete frame.
// The visitor must keep changes private until the entire cut verifies.
type JournalChanges struct {
	root     string
	log      walLog
	headers  map[string]journalSource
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
	raw, e := dbimage.ReadFile(filepath.Join(root, from.Base+".manifest"), 4<<20)
	if e != nil {
		return e
	}
	m, e := parseSnapshot(from.Base, raw)
	if e != nil {
		return e
	}
	c.root = root
	c.headers = make(map[string]journalSource)
	c.log.pos, e = ParsePosition(from.Base)
	if e != nil {
		return e
	}
	var headers [1024]byte
	for name, sum := range m.Files {
		if !validJournal(name) && name != "txn.vtm" {
			continue
		}
		f, e := openSnapshotObject(filepath.Join(root, fmt.Sprintf("%x.blob", sum)))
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
		var best storeio.RecoveryJournalHeader
		for _, slot := range [][]byte{headers[:512], headers[512:]} {
			if h, e := storeio.DecodeRecoveryJournalHeader(slot); e == nil && h.RecycleCount > best.RecycleCount {
				best = h
			}
		}
		if best.RecycleCount == 0 {
			return errWAL
		}
		c.headers[name] = journalSource{name, best}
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
	*c = JournalChanges{}
	return e
}

func (c *JournalChanges) loadMarker(b []byte) error {
	if len(b) < 1024 {
		return errWAL
	}
	for _, slot := range [][]byte{b[:512], b[512:1024]} {
		if h, e := storeio.DecodeTxnMarkerHeader(slot); e == nil && h.RecycleCount > c.marker.RecycleCount {
			c.marker = h
		}
	}
	if c.marker.RecycleCount == 0 {
		return errWAL
	}
	return nil
}

type JournalVisitor func(string, []storeio.RecoveryBatchEntry) error

func (c *JournalChanges) Visit(root string, from, to Position, visit JournalVisitor) error {
	if from.Base != to.Base || from.End > to.End || visit == nil {
		return storeio.ErrJournalGap
	}
	if c.log.f == nil || c.root != root || c.log.pos != from {
		if e := c.Close(); e != nil {
			return e
		}
		if e := c.open(root, from); e != nil {
			return e
		}
	}
	f := c.log.f
	var e error
	if _, e = f.Seek(c.log.pos.End, io.SeekStart); e != nil {
		return e
	}
	var decisions storeio.ImageDecisions
	for c.log.pos.End < to.End {
		if e = c.log.read(f); e != nil {
			return e
		}
		if c.log.pos.End == from.End && c.log.pos != from {
			return errWAL
		}
		large := c.log.streamed != 0
		previous := c.log.pos.End
		c.log.advance()
		if c.log.pos.End > to.End || previous < from.End && c.log.pos.End > from.End {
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
					if off == 0 {
						if err = c.loadMarker(data); err != nil {
							return err
						}
						data = data[1024:]
					}
					decisions.Reset(data)
				} else if previous >= from.End && off != 0 {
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
			if previous >= from.End {
				if e = c.deliver(b[walHeader:walHeader+n], payload, nil, visit); e != nil {
					return e
				}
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
			if off == 0 {
				if e = c.loadMarker(data); e != nil {
					return e
				}
				data = data[1024:]
			}
			decisions.Reset(data)
		}
		if previous < from.End {
			continue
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
	return nil
}
func (c *JournalChanges) deliver(name, data []byte, decisions *storeio.ImageDecisions, visit JournalVisitor) error {
	h, ok := c.headers[string(name)]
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
