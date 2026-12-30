package driver

import (
	"bytes"
	"context"
	"fmt"
	"math/bits"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibemem/memlife"
)

type uniquePostimageRep struct {
	key      string
	document []byte
	oldCount int
}

type uniquePostimageScratch struct {
	workspace   durable.IndexWorkspace
	masks       []store.Mask
	raw         []byte
	values      [store.MaxIndexColumns]vibejson.Index
	entries     [store.MaxIndexColumns]vibejson.IndexEntry
	finalIdx    bytemap.Table[uint32]
	affectedSet bytemap.Set
	byTuple     bytemap.Table[int]
	reps        []uniquePostimageRep
}

var uniquePostimageScratchPool = memlife.NewPool[uniquePostimageScratch](nil, (*uniquePostimageScratch).resetForPool)

func (s *uniquePostimageScratch) resetForPool() bool {
	s.reps = memlife.ResetSlice(s.reps[:cap(s.reps)], maxPooledUniqueBytes/48)
	clear(s.values[:])
	clear(s.entries[:])
	if s.finalIdx.SlotCount() > 8192 || s.byTuple.SlotCount() > 8192 || s.affectedSet.Len() > 4096 ||
		s.finalIdx.ArenaBytes() > maxPooledUniqueBytes || s.byTuple.ArenaBytes() > maxPooledUniqueBytes ||
		cap(s.raw) > maxPooledUniqueBytes || cap(s.masks) > maxPooledUniqueBytes/16 {
		s.workspace.Release()
		return false
	}
	s.finalIdx.Reset()
	s.affectedSet.Reset()
	s.byTuple.Reset()
	s.raw = memlife.ReuseBytes(s.raw, maxPooledUniqueBytes)
	return true
}

func compileUniqueIndexesInto(indexes []indexMeta, buf []compiledUniqueIndex) ([]compiledUniqueIndex, error) {
	uniqueCount := 0
	for i := range indexes {
		if indexes[i].Unique {
			uniqueCount++
		}
	}
	if uniqueCount == 0 {
		return nil, nil
	}
	compiled := buf[:0]
	if uniqueCount > len(buf) {
		compiled = make([]compiledUniqueIndex, 0, uniqueCount)
	}
	for i := range indexes {
		if !indexes[i].Unique {
			continue
		}
		c, err := indexes[i].compileUniqueIndex()
		if err != nil {
			return nil, err
		}
		compiled = append(compiled, c)
	}
	return compiled, nil
}

// validateUniquePostimages proves that replacing every affected key with the
// supplied final documents leaves each logical unique index injective. It
// checks statement-local siblings first, then probes the immutable pre-write
// snapshot and subtracts matching old images of keys the same atomic mutation
// replaces or removes. That subtraction permits a final-image swap while an
// unaffected owner still causes a violation.
func validateUniquePostimages(
	ctx context.Context,
	indexes []indexMeta,
	snapshot *durable.Snapshot,
	postimages []seedDocument,
	affectedKeys []string,
) error {
	var idxBuf [8]compiledUniqueIndex
	compiled, err := compileUniqueIndexesInto(indexes, idxBuf[:])
	if err != nil || len(compiled) == 0 {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var sc *uniquePostimageScratch
	var workspace *durable.IndexWorkspace
	var masks []store.Mask
	var raw []byte
	if snapshot != nil {
		sc = uniquePostimageScratchPool.Get()
		defer uniquePostimageScratchPool.Put(sc)
		workspace = &sc.workspace
		masks = sc.masks[:0]
		raw = sc.raw[:0]
	}

	// Fast path for single-row INSERT/UPDATE (the dominant OLTP path).
	if len(postimages) == 1 &&
		(len(affectedKeys) == 0 || (len(affectedKeys) == 1 && affectedKeys[0] == postimages[0].key)) {
		return validateUniquePostimagesSingle(ctx, compiled, snapshot, postimages[0].key, postimages[0].document, sc)
	}

	if len(postimages) <= 16 && len(affectedKeys) <= 16 {
		err = validateUniquePostimagesSmall(ctx, compiled, snapshot, postimages, affectedKeys, raw, &masks, workspace, sc)
		if sc != nil {
			sc.masks = masks
		}
		return err
	}

	if sc == nil {
		sc = uniquePostimageScratchPool.Get()
		defer uniquePostimageScratchPool.Put(sc)
	}
	return validateUniquePostimagesLarge(ctx, compiled, snapshot, postimages, affectedKeys, sc)
}

func validateUniquePostimagesSingle(
	ctx context.Context,
	compiled []compiledUniqueIndex,
	snapshot *durable.Snapshot,
	key string,
	document []byte,
	sc *uniquePostimageScratch,
) error {
	var tupleBuf [128]byte
	var oldTupleBuf [128]byte
	var oldLoaded, oldFound bool
	var rep [1]uniquePostimageRep
	for _, index := range compiled {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], document, index)
		if err != nil {
			return err
		}
		if !present || snapshot == nil {
			continue
		}
		if !oldLoaded {
			var raw []byte
			raw, oldFound, err = snapshot.AppendDocument(sc.raw[:0], byteview.Bytes(key))
			sc.raw = raw
			if err != nil {
				return err
			}
			oldLoaded = true
		}
		oldCount := 0
		if oldFound {
			oldTuple, oldPresent, tupleErr := appendUniqueTupleKey(oldTupleBuf[:0], sc.raw, index)
			if tupleErr != nil {
				return tupleErr
			}
			if oldPresent && bytes.Equal(oldTuple, tuple) {
				oldCount = 1
			}
		}
		rep[0] = uniquePostimageRep{key: key, document: document, oldCount: oldCount}
		if err := probeUniquePostimageReps(ctx, snapshot, index, rep[:], &sc.masks, &sc.workspace, &sc.values, &sc.entries); err != nil {
			return err
		}
	}
	return nil
}

func validateUniquePostimagesLarge(
	ctx context.Context,
	compiled []compiledUniqueIndex,
	snapshot *durable.Snapshot,
	postimages []seedDocument,
	affectedKeys []string,
	sc *uniquePostimageScratch,
) error {
	raw := sc.raw[:0]
	defer func() {
		sc.raw = raw
	}()
	finalIdx := &sc.finalIdx
	finalIdx.Reserve(len(postimages))
	for i := range postimages {
		finalIdx.PutString(postimages[i].key, uint32(i))
	}
	affectedSet := &sc.affectedSet
	if len(affectedKeys) > 0 {
		affectedSet.Reserve(len(affectedKeys))
		for _, key := range affectedKeys {
			affectedSet.AddString(key)
		}
	}

	var tupleBuf [128]byte
	byTuple := &sc.byTuple
	reps := sc.reps[:0]
	for _, index := range compiled {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		reps = reps[:0]
		byTuple.Reset()
		byTuple.Reserve(finalIdx.Len())
		var iterErr error
		finalIdx.Iterate(func(_ []byte, docIdx uint32) bool {
			doc := &postimages[docIdx]
			tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], doc.document, index)
			if err != nil {
				iterErr = err
				return false
			}
			if !present {
				return true
			}
			if idx, duplicate := byTuple.Get(tuple); duplicate {
				if reps[idx].key != doc.key {
					iterErr = uniqueConstraintError(index.name, doc.key)
					return false
				}
				reps[idx].document = doc.document
				return true
			}
			byTuple.Put(tuple, len(reps))
			reps = append(reps, uniquePostimageRep{key: doc.key, document: doc.document})
			return true
		})
		sc.reps = reps
		if iterErr != nil {
			return iterErr
		}
		if snapshot == nil || len(reps) == 0 {
			continue
		}

		visitAffected := func(key []byte) bool {
			if err := contextCheckpoint(ctx); err != nil {
				iterErr = err
				return false
			}
			var found bool
			raw, found, iterErr = snapshot.AppendDocument(raw[:0], key)
			if iterErr != nil {
				return false
			}
			if !found {
				return true
			}
			tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], raw, index)
			if tupleErr != nil {
				iterErr = tupleErr
				return false
			}
			if present {
				if idx, needed := byTuple.Get(tuple); needed {
					reps[idx].oldCount++
				}
			}
			return true
		}
		if affectedSet.Len() > 0 {
			affectedSet.Iterate(visitAffected)
		} else {
			finalIdx.Iterate(func(key []byte, _ uint32) bool {
				return visitAffected(key)
			})
		}
		if iterErr != nil {
			return iterErr
		}
		if err := probeUniquePostimageReps(ctx, snapshot, index, reps, &sc.masks, &sc.workspace, &sc.values, &sc.entries); err != nil {
			return err
		}
	}
	return nil
}

type uniqueInlineTupleSpan struct {
	off uint32
	len uint32
}

func collectUniqueSmallInputs(
	postimages []seedDocument,
	affectedKeys []string,
	hasSnapshot bool,
	finalBuf *[16]seedDocument,
	affectedBuf *[16]string,
) ([]seedDocument, []string) {
	finalCount := 0
	for i := range postimages {
		k := postimages[i].key
		replaced := false
		for j := range finalCount {
			if finalBuf[j].key == k {
				finalBuf[j].document = postimages[i].document
				replaced = true
				break
			}
		}
		if !replaced {
			finalBuf[finalCount] = postimages[i]
			finalCount++
		}
	}
	finalDocs := finalBuf[:finalCount]
	affectedCount := 0
	if hasSnapshot {
		if len(affectedKeys) == 0 {
			for i := range finalDocs {
				affectedBuf[i] = finalDocs[i].key
			}
			affectedCount = len(finalDocs)
		} else {
			for _, k := range affectedKeys {
				seen := false
				for j := range affectedCount {
					if affectedBuf[j] == k {
						seen = true
						break
					}
				}
				if !seen {
					affectedBuf[affectedCount] = k
					affectedCount++
				}
			}
		}
	}
	return finalDocs, affectedBuf[:affectedCount]
}

func findUniqueInlineTuple(spans []uniqueInlineTupleSpan, arena []byte, tuple []byte) int {
	for j, sp := range spans {
		if bytes.Equal(arena[sp.off:sp.off+sp.len], tuple) {
			return j
		}
	}
	return -1
}

func validateUniquePostimagesSmall(
	ctx context.Context,
	compiled []compiledUniqueIndex,
	snapshot *durable.Snapshot,
	postimages []seedDocument,
	affectedKeys []string,
	raw []byte,
	masks *[]store.Mask,
	workspace *durable.IndexWorkspace,
	sc *uniquePostimageScratch,
) error {
	var tupleBuf [128]byte
	var finalBuf [16]seedDocument
	var affectedBuf [16]string
	finalDocs, affected := collectUniqueSmallInputs(postimages, affectedKeys, snapshot != nil, &finalBuf, &affectedBuf)

	var arenaBuf [512]byte
	var spanBuf [16]uniqueInlineTupleSpan
	var repBuf [16]uniquePostimageRep
	var overflowArena []byte
	for _, index := range compiled {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		arena := arenaBuf[:0]
		overflowArena = overflowArena[:0]
		usingOverflow := false
		repCount := 0
		for i := range finalDocs {
			doc := finalDocs[i]
			tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], doc.document, index)
			if err != nil {
				return err
			}
			if !present {
				continue
			}
			activeArena := arena
			if usingOverflow {
				activeArena = overflowArena
			}
			if dupIdx := findUniqueInlineTuple(spanBuf[:repCount], activeArena, tuple); dupIdx >= 0 {
				if repBuf[dupIdx].key != doc.key {
					return uniqueConstraintError(index.name, doc.key)
				}
				repBuf[dupIdx].document = doc.document
				continue
			}
			if !usingOverflow && len(arena)+len(tuple) > len(arenaBuf) {
				overflowArena = append(overflowArena[:0], arena...)
				usingOverflow = true
			}
			var off int
			if usingOverflow {
				off = len(overflowArena)
				overflowArena = append(overflowArena, tuple...)
			} else {
				off = len(arena)
				arena = append(arena, tuple...)
			}
			spanBuf[repCount] = uniqueInlineTupleSpan{off: uint32(off), len: uint32(len(tuple))}
			repBuf[repCount] = uniquePostimageRep{key: doc.key, document: doc.document}
			repCount++
		}
		if snapshot == nil || repCount == 0 {
			continue
		}
		activeArena := arena
		if usingOverflow {
			activeArena = overflowArena
		}
		for _, key := range affected {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			var found bool
			var err error
			raw, found, err = snapshot.AppendDocument(raw[:0], byteview.Bytes(key))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], raw, index)
			if tupleErr != nil {
				return tupleErr
			}
			if !present {
				continue
			}
			if j := findUniqueInlineTuple(spanBuf[:repCount], activeArena, tuple); j >= 0 {
				repBuf[j].oldCount++
			}
		}
		if err := probeUniquePostimageReps(ctx, snapshot, index, repBuf[:repCount], masks, workspace, &sc.values, &sc.entries); err != nil {
			return err
		}
	}
	return nil
}

func probeUniquePostimageReps(
	ctx context.Context,
	snapshot *durable.Snapshot,
	index compiledUniqueIndex,
	reps []uniquePostimageRep,
	masks *[]store.Mask,
	workspace *durable.IndexWorkspace,
	values *[store.MaxIndexColumns]vibejson.Index,
	entries *[store.MaxIndexColumns]vibejson.IndexEntry,
) error {
	for i := range reps {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		representative := &reps[i]
		probe, present, probeErr := uniqueProbeValues(
			representative.document, index, values, entries,
		)
		if probeErr != nil {
			return probeErr
		}
		if !present {
			continue
		}
		var err error
		*masks, err = snapshot.AppendIndexMasksInto(
			(*masks)[:0], workspace, index.name, probe...,
		)
		if err != nil {
			return fmt.Errorf(
				"vibedb: probe unique index %q: %w", index.name, err,
			)
		}
		matches := 0
		for _, mask := range *masks {
			matches += bits.OnesCount64(mask.Bits)
		}
		if matches > representative.oldCount {
			return uniqueConstraintError(index.name, representative.key)
		}
	}
	return nil
}
