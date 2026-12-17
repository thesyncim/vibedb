package promotionbatch

import (
	"bytes"
	"cmp"
	"errors"
	"slices"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// A cut stays private until the supervisor activates it. Absolute puts and
// deletes can therefore be grouped by table and reduced to the last write
// per key. A window is independent of journal length and table count.
const (
	WindowBytes = 64 << 10
	WindowRows  = 512
)

type tailWrite struct {
	table             uint32
	start, split, end uint32
	kind              uint16
}

type Window struct {
	data   []byte
	writes []tailWrite
	rows   []storeio.RecoveryBatchEntry
}

type tailFlush func(uint32, []storeio.RecoveryBatchEntry) error

func (w *Window) Add(table uint32, rows []storeio.RecoveryBatchEntry, flush tailFlush) error {
	total := 0
	for _, r := range rows {
		if len(r.Key) > WindowBytes-total || len(r.Value) > WindowBytes-total-len(r.Key) {
			total = WindowBytes + 1
			break
		}
		total += len(r.Key) + len(r.Value)
	}
	if total > WindowBytes-len(w.data) || len(rows) > WindowRows-len(w.writes) {
		if err := w.Flush(flush); err != nil {
			return err
		}
	}
	// JournalChanges already orders and deduplicates each individual batch.
	if total >= WindowBytes || len(rows) >= WindowRows {
		return flush(table, rows)
	}
	for _, r := range rows {
		start := len(w.data)
		w.data = append(w.data, r.Key...)
		split := len(w.data)
		w.data = append(w.data, r.Value...)
		w.writes = append(w.writes, tailWrite{table, uint32(start), uint32(split), uint32(len(w.data)), r.Kind})
	}
	return nil
}

func (w *Window) Flush(visit tailFlush) error {
	return w.flush(visit, nil, nil)
}

// Peer owns one reusable worker for a private promotion. Peer.Flush borrows
// the sorted window until both submissions finish. Never share a table across
// workers, even when a single table holds most of the window.
type Peer struct {
	window Window
	start  chan tailFlush
	done   chan error
}

func (p *Peer) Close() {
	if p.start != nil {
		close(p.start)
		<-p.done
		p.start = nil
	}
}

// A single-table cut needs neither a worker nor additional row storage.
func (p *Peer) Flush(w *Window, local, remote tailFlush) error {
	return w.flush(local, p, remote)
}

func (p *Peer) submit(data []byte, writes []tailWrite, remote tailFlush) {
	if p.start == nil {
		p.start = make(chan tailFlush)
		p.done = make(chan error)
		go func() {
			defer close(p.done)
			for apply := range p.start {
				err := p.window.emit(apply)
				p.window.writes = nil
				p.window.data = nil
				p.done <- err
			}
		}()
	}
	p.window.data, p.window.writes = data, writes
	p.start <- remote
}

func (w *Window) flush(visit tailFlush, peer *Peer, remote tailFlush) error {
	if len(w.writes) == 0 {
		return nil
	}
	defer func() { w.writes = w.writes[:0]; w.data = w.data[:0] }()
	compare := func(a, b tailWrite) int {
		if a.table != b.table {
			return cmp.Compare(a.table, b.table)
		}
		return bytes.Compare(w.data[a.start:a.split], w.data[b.start:b.split])
	}
	slices.SortStableFunc(w.writes, compare)
	if peer != nil && w.writes[0].table != w.writes[len(w.writes)-1].table {
		// Choose the table boundary adjacent to the middle row.
		mid := len(w.writes) / 2
		for mid > 0 && w.writes[mid-1].table == w.writes[mid].table {
			mid--
		}
		if mid == 0 {
			for w.writes[mid].table == w.writes[0].table {
				mid++
			}
		}
		peer.submit(w.data, w.writes[mid:], remote)
		w.writes = w.writes[:mid]
		err := w.emit(visit)
		other := <-peer.done
		if other != nil {
			return errors.Join(err, other)
		}
		return err
	}
	return w.emit(visit)
}

func (w *Window) emit(visit tailFlush) error {
	for i, r := range w.writes {
		last := i+1 == len(w.writes)
		if !last {
			next := w.writes[i+1]
			if r.table == next.table && bytes.Equal(w.data[r.start:r.split], w.data[next.start:next.split]) {
				continue
			}
		}
		w.rows = append(w.rows, storeio.RecoveryBatchEntry{Kind: r.kind, Key: w.data[r.start:r.split:r.split], Value: w.data[r.split:r.end:r.end]})
		if last || r.table != w.writes[i+1].table {
			err := visit(r.table, w.rows)
			clear(w.rows)
			w.rows = w.rows[:0]
			if err != nil {
				return err
			}
		}
	}
	return nil
}
