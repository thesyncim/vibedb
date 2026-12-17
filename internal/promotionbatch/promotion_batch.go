package promotionbatch

import (
	"bytes"
	"cmp"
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
	for i, r := range w.writes {
		last := i+1 == len(w.writes)
		if !last && compare(r, w.writes[i+1]) == 0 {
			continue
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
