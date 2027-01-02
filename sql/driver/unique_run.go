package driver

import (
	"bytes"
	"context"
	"encoding/binary"
	"math/bits"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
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

type uniqueRunState struct {
	scope      *uniqueRunScope
	compiled   []compiledUniqueIndex
	inStore    []bool
	stagedKeys bytemap.Table[int]
	sorter     *ingestSorter
	recKey     []byte
	recPay     []byte
	raw        []byte
	workspace  durable.IndexWorkspace
	masks      []store.Mask
	group      []byte
	liveKey    []byte
	live       int
	old        int
	stored     int
	candidate  bool
}

func uniqueRunInStoreFlags(snap *durable.Snapshot, compiled []compiledUniqueIndex, buf []bool) []bool {
	if snap == nil {
		return nil
	}
	var infoBuf [8]store.IndexInfo
	names := snap.AppendIndexes(infoBuf[:0])
	inStore := buf
	if len(compiled) <= len(buf) {
		inStore = buf[:len(compiled)]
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
	return inStore
}

func (r *uniqueRunState) lookupStaged(key string) (int, bool) {
	if r.stagedKeys.Len() > 0 {
		return r.stagedKeys.GetString(key)
	}
	staged := r.scope.staged
	for i := len(staged) - 1; i >= 0; i-- {
		if staged[i].key == key {
			return i, true
		}
	}
	return 0, false
}

func (r *uniqueRunState) emit(index int, document []byte, kind byte, key string) error {
	r.recKey = binary.BigEndian.AppendUint16(r.recKey[:0], uint16(index))
	var present bool
	var err error
	r.recKey, present, err = appendUniqueTupleKey(r.recKey, document, r.compiled[index])
	if err != nil || !present {
		return err
	}
	r.recPay = append(append(r.recPay[:0], kind), key...)
	return r.sorter.Add(r.recKey, r.recPay)
}

func (r *uniqueRunState) emitRow(document []byte, kind byte, key string) error {
	for i := range r.compiled {
		if err := r.emit(i, document, kind, key); err != nil {
			return err
		}
	}
	return nil
}

func (r *uniqueRunState) emitOld(key string) error {
	snap := r.scope.snap
	if snap == nil {
		return nil
	}
	var found bool
	var err error
	r.raw, found, err = r.scope.table.snapshotAppendRaw(snap, r.raw[:0], byteview.Bytes(key))
	if err != nil || !found {
		return err
	}
	for i := range r.compiled {
		if r.inStore[i] {
			if err := r.emit(i, r.raw, uniqueRunOld, key); err != nil {
				return err
			}
		}
	}
	return nil
}

func (r *uniqueRunState) emitInputs(ctx context.Context) error {
	w := &r.scope.state.writes
	mark := r.scope.mark
	for i := 0; i < w.count(); i++ {
		if i&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, m := w.at(i)
		if _, shadowed := r.lookupStaged(key); shadowed {
			continue
		}
		if m.Existed {
			if err := r.emitOld(key); err != nil {
				return err
			}
		}
		if m.Remove {
			continue
		}
		kind := byte(uniqueRunCandidate)
		if mark != nil && i < mark.orderLen {
			if mark.undo == nil || !mark.undo.HasString(key) {
				kind = uniqueRunLive
			}
		}
		if err := r.emitRow(m.Document(), kind, key); err != nil {
			return err
		}
	}
	for i := range r.scope.staged {
		st := &r.scope.staged[i]
		if prev, ok := w.get(st.key); ok {
			if prev.Existed {
				if err := r.emitOld(st.key); err != nil {
					return err
				}
			}
		} else if st.existed {
			if err := r.emitOld(st.key); err != nil {
				return err
			}
		}
		if !st.remove {
			if err := r.emitRow(st.document, uniqueRunCandidate, st.key); err != nil {
				return err
			}
		}
	}
	snap := r.scope.snap
	if snap == nil {
		return nil
	}
	for i := range r.compiled {
		if r.inStore[i] {
			continue
		}
		if err := r.scope.table.rangeSnapshotRaw(snap, r.scope.state.limits.MaxKeyBytes, func(key, doc []byte) error {
			k := byteview.String(key)
			if _, shadowed := r.lookupStaged(k); shadowed || w.has(k) {
				return nil
			}
			return r.emit(i, doc, uniqueRunStore, k)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (r *uniqueRunState) docFor(key string) []byte {
	if i, ok := r.lookupStaged(key); ok {
		return r.scope.staged[i].document
	}
	m, _ := r.scope.state.writes.get(key)
	return m.Document()
}

func (r *uniqueRunState) flushGroup() error {
	if len(r.group) == 0 || !r.candidate {
		return nil
	}
	gi := binary.BigEndian.Uint16(r.group)
	index := r.compiled[gi]
	if r.live+r.stored > 1 {
		return uniqueConstraintError(index.name, string(r.liveKey))
	}
	snap := r.scope.snap
	if r.live == 0 || snap == nil || !r.inStore[gi] {
		return nil
	}
	var values [store.MaxIndexColumns]vibejson.Index
	var entries [store.MaxIndexColumns]vibejson.IndexEntry
	probe, present, err := uniqueProbeValues(r.docFor(byteview.String(r.liveKey)), index, &values, &entries)
	if err != nil || !present {
		return err
	}
	r.masks, err = snap.AppendIndexMasksInto(r.masks[:0], &r.workspace, index.name, probe...)
	if err != nil {
		return err
	}
	matches := 0
	for _, mask := range r.masks {
		matches += bits.OnesCount64(mask.Bits)
	}
	if r.live+matches-r.old > 1 {
		return uniqueConstraintError(index.name, string(r.liveKey))
	}
	return nil
}

func (r *uniqueRunState) verifySorted(ctx context.Context) error {
	defer r.workspace.Release()
	for n := 0; ; n++ {
		if n&1023 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
		}
		key, payload, ok, err := r.sorter.Next()
		if err != nil {
			return err
		}
		if !ok || !bytes.Equal(key, r.group) {
			if err := r.flushGroup(); err != nil {
				return err
			}
			if !ok {
				return nil
			}
			r.group = append(r.group[:0], key...)
			r.live, r.old, r.stored, r.candidate = 0, 0, 0, false
			r.liveKey = r.liveKey[:0]
		}
		switch payload[0] {
		case uniqueRunLive, uniqueRunCandidate:
			if payload[0] == uniqueRunCandidate {
				r.candidate = true
			}
			if r.live == 0 || payload[0] == uniqueRunCandidate {
				r.liveKey = append(r.liveKey[:0], payload[1:]...)
			}
			r.live++
		case uniqueRunOld:
			r.old++
		case uniqueRunStore:
			r.stored++
		}
	}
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
	sorter.Reset(scope.spillLimit)
	defer sorter.Close()

	// Which indexes the store holds physically. A transactional CREATE
	// UNIQUE INDEX is checked by scanning the store instead of probing it.
	var inStoreBuf [8]bool
	r := uniqueRunState{
		scope:    scope,
		compiled: compiled,
		inStore:  uniqueRunInStoreFlags(scope.snap, compiled, inStoreBuf[:]),
		sorter:   sorter,
	}
	if len(scope.staged) > 8 {
		r.stagedKeys.Reserve(len(scope.staged))
		for i := range scope.staged {
			r.stagedKeys.PutString(scope.staged[i].key, i)
		}
	}
	if err := r.emitInputs(ctx); err != nil {
		return err
	}
	if sorter.Empty() {
		return nil
	}
	if err := sorter.Finish(); err != nil {
		return err
	}
	return r.verifySorted(ctx)
}
