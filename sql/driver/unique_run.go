package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Unique validation over a write set of any size.
//
// Every unique index of a table is checked by one external sort instead of
// maps over the final image. Each live row of the write set contributes a
// record (index, tuple) -> primary key, and each key that shadows a row of
// the store contributes that row's old tuple. Sorted, the records of one
// tuple are adjacent, so a group proves its tuple injective with:
//
//	live rows in the write set                           <= 1
//	live rows + store rows holding the tuple - old rows  <= 1
//
// The store count comes from one probe of the physical unique index per
// candidate group, issued in tuple order. Only groups holding a candidate (a
// row this statement wrote) are probed: earlier statements already proved
// theirs. Memory is the sorter's arena; the records spill past it.

const (
	uniqueRunLive      = 0 // a live row the statement did not write
	uniqueRunCandidate = 1 // a live row the statement wrote
	uniqueRunOld       = 2 // the store image of a key the write set shadows
	uniqueRunStore     = 3 // an unshadowed store row of an index not in the store
)

// uniqueRunScope names what one validation covers.
type uniqueRunScope struct {
	state   *txTable
	indexes []indexMeta
	// table reads store images; snap is the store to check against, nil when
	// no store row is visible (a truncated or new table).
	table *table
	snap  *durable.Snapshot
	// mark, when set, makes only entries written after it candidates;
	// nil makes every entry a candidate.
	mark *savepointTableMark
	// staged holds statement-local mutations not yet in the write set. They
	// replace the write set's entries for their keys and are all candidates.
	staged []stagedTxMutation
	// sorter is reused across calls; nil allocates one.
	sorter     *ingestSorter
	spillLimit int64
}

// validateUniqueRun checks every unique index of scope in bounded memory.
func validateUniqueRun(ctx context.Context, scope *uniqueRunScope) error {
	compiled, err := compileUniqueIndexes(scope.indexes)
	if err != nil || len(compiled) == 0 {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sorter := scope.sorter
	if sorter == nil {
		sorter = new(ingestSorter)
	}
	sorter.reset(scope.spillLimit)
	defer sorter.close()

	// Which indexes the store holds physically. A transactional CREATE
	// UNIQUE INDEX is checked by scanning the store instead of probing it.
	var inStoreBuf [8]bool
	var inStore []bool
	snap := scope.snap
	if snap != nil {
		var infoBuf [8]store.IndexInfo
		names := snap.AppendIndexes(infoBuf[:0])
		if len(compiled) <= len(inStoreBuf) {
			inStore = inStoreBuf[:len(compiled)]
		} else {
			inStore = make([]bool, len(compiled))
		}
		for i := range compiled {
			for _, info := range names {
				if info.Name == compiled[i].name {
					inStore[i] = true
					break
				}
			}
		}
	}

	var stagedKeys bytemap.Table[int]
	if len(scope.staged) > 8 {
		stagedKeys.Reserve(len(scope.staged))
		for i := range scope.staged {
			stagedKeys.PutString(scope.staged[i].key, i)
		}
	}
	lookupStaged := func(key string) (int, bool) {
		if stagedKeys.Len() > 0 {
			return stagedKeys.GetString(key)
		}
		for i := len(scope.staged) - 1; i >= 0; i-- {
			if scope.staged[i].key == key {
				return i, true
			}
		}
		return 0, false
	}

	var recKey, recPay, raw []byte
	emit := func(index int, document []byte, kind byte, key string) error {
		recKey = binary.BigEndian.AppendUint16(recKey[:0], uint16(index))
		var present bool
		recKey, present, err = appendUniqueTupleKey(recKey, document, compiled[index])
		if err != nil || !present {
			return err
		}
		recPay = append(append(recPay[:0], kind), key...)
		return sorter.add(recKey, recPay)
	}
	emitRow := func(document []byte, kind byte, key string) error {
		for i := range compiled {
			if err := emit(i, document, kind, key); err != nil {
				return err
			}
		}
		return nil
	}
	emitOld := func(key string) error {
		if snap == nil {
			return nil
		}
		var found bool
		raw, found, err = snapshotAppendRawForTable(scope.table, snap, raw[:0], byteview.Bytes(key))
		if err != nil || !found {
			return err
		}
		for i := range compiled {
			if inStore[i] {
				if err := emit(i, raw, uniqueRunOld, key); err != nil {
					return err
				}
			}
		}
		return nil
	}

	w := &scope.state.writes
	mark := scope.mark
	for i := 0; i < w.count(); i++ {
		if i&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, m := w.at(i)
		if _, shadowed := lookupStaged(key); shadowed {
			continue
		}
		if m.existed {
			if err := emitOld(key); err != nil {
				return err
			}
		}
		if m.remove {
			continue
		}
		kind := byte(uniqueRunCandidate)
		if mark != nil && i < mark.orderLen {
			if mark.undo == nil || !mark.undo.HasString(key) {
				kind = uniqueRunLive
			}
		}
		if err := emitRow(m.document(), kind, key); err != nil {
			return err
		}
	}
	for i := range scope.staged {
		st := &scope.staged[i]
		if prev, ok := w.get(st.key); ok {
			if prev.existed {
				if err := emitOld(st.key); err != nil {
					return err
				}
			}
		} else if st.existed {
			if err := emitOld(st.key); err != nil {
				return err
			}
		}
		if !st.remove {
			if err := emitRow(st.document, uniqueRunCandidate, st.key); err != nil {
				return err
			}
		}
	}
	if snap != nil {
		for i := range compiled {
			if inStore[i] {
				continue
			}
			if err := rangeTableSnapshotRaw(scope.table, snap, scope.state.limits.MaxKeyBytes, func(key, doc []byte) error {
				k := byteview.String(key)
				if _, shadowed := lookupStaged(k); shadowed || w.has(k) {
					return nil
				}
				return emit(i, doc, uniqueRunStore, k)
			}); err != nil {
				return err
			}
		}
	}
	if sorter.empty() {
		return nil
	}
	if err := sorter.finish(); err != nil {
		return err
	}

	docFor := func(key string) []byte {
		if i, ok := lookupStaged(key); ok {
			return scope.staged[i].document
		}
		m, _ := w.get(key)
		return m.document()
	}
	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	var group, liveKey []byte
	var live, old, stored int
	candidate := false
	flush := func() error {
		if len(group) == 0 || !candidate {
			return nil
		}
		gi := binary.BigEndian.Uint16(group)
		index := compiled[gi]
		if live+stored > 1 {
			return uniqueConstraintError(index.name, string(liveKey))
		}
		if live == 0 || snap == nil || !inStore[gi] {
			return nil
		}
		var values [store.MaxIndexColumns]vibejson.Index
		var entries [store.MaxIndexColumns]vibejson.IndexEntry
		probe, present, err := uniqueProbeValues(docFor(byteview.String(liveKey)), index, &values, &entries)
		if err != nil || !present {
			return err
		}
		masks, err = snap.AppendIndexMasksInto(masks[:0], &workspace, index.name, probe...)
		if err != nil {
			return err
		}
		matches := 0
		for _, mask := range masks {
			matches += bits.OnesCount64(mask.Bits)
		}
		if live+matches-old > 1 {
			return uniqueConstraintError(index.name, string(liveKey))
		}
		return nil
	}
	for n := 0; ; n++ {
		if n&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, payload, ok, err := sorter.next()
		if err != nil {
			return err
		}
		if !ok || !bytes.Equal(key, group) {
			if err := flush(); err != nil {
				return err
			}
			if !ok {
				return nil
			}
			group = append(group[:0], key...)
			live, old, stored, candidate = 0, 0, 0, false
			liveKey = liveKey[:0]
		}
		switch payload[0] {
		case uniqueRunLive, uniqueRunCandidate:
			if payload[0] == uniqueRunCandidate {
				candidate = true
			}
			if live == 0 || payload[0] == uniqueRunCandidate {
				liveKey = append(liveKey[:0], payload[1:]...)
			}
			live++
		case uniqueRunOld:
			old++
		case uniqueRunStore:
			stored++
		}
	}
}
