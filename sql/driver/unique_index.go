package driver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/bits"
	"strings"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

// compiledUniqueIndex is the mutation-side view of one logical unique exact
// index. Uniqueness is intentionally SQL-catalog metadata: the physical exact
// index may be shared with a non-unique alias over the same path vector.
type compiledUniqueIndex struct {
	name  string
	paths []vibejson.CompiledPointer
}

type cachedUniqueIndex struct {
	name     string
	paths    []string
	compiled compiledUniqueIndex
}

const uniqueIndexCacheSlots = 128

var uniqueIndexCache [uniqueIndexCacheSlots]atomic.Pointer[cachedUniqueIndex]

func uniqueIndexCacheHash(meta *indexMeta) uint64 {
	var h uint64 = 14695981039346656037
	for i := range len(meta.Name) {
		h ^= uint64(meta.Name[i])
		h *= 1099511628211
	}
	h ^= 0xff
	h *= 1099511628211
	for _, p := range meta.Paths {
		for i := range len(p) {
			h ^= uint64(p[i])
			h *= 1099511628211
		}
		h ^= 0xfe
		h *= 1099511628211
	}
	return h
}

func cachedUniqueIndexMatches(c *cachedUniqueIndex, meta *indexMeta) bool {
	if c == nil || c.name != meta.Name || len(c.paths) != len(meta.Paths) {
		return false
	}
	for i := range meta.Paths {
		if c.paths[i] != meta.Paths[i] {
			return false
		}
	}
	return true
}

func compileOneUniqueIndex(meta *indexMeta) (compiledUniqueIndex, error) {
	cacheable := len(meta.Name) <= 128 && len(meta.Paths) <= store.MaxIndexColumns
	if cacheable {
		for _, p := range meta.Paths {
			if len(p) > 128 {
				cacheable = false
				break
			}
		}
	}
	if cacheable {
		slot := &uniqueIndexCache[uniqueIndexCacheHash(meta)&(uniqueIndexCacheSlots-1)]
		if cached := slot.Load(); cachedUniqueIndexMatches(cached, meta) {
			return cached.compiled, nil
		}
		pathsCopy := make([]string, len(meta.Paths))
		compiledPaths := make([]vibejson.CompiledPointer, len(meta.Paths))
		for column := range meta.Paths {
			pointer, err := vibejson.CompilePointer(meta.Paths[column])
			if err != nil {
				return compiledUniqueIndex{}, fmt.Errorf(
					"vibedb: compile unique index %q path %q: %w",
					meta.Name, meta.Paths[column], err,
				)
			}
			pathsCopy[column] = strings.Clone(meta.Paths[column])
			compiledPaths[column] = pointer
		}
		nameCopy := strings.Clone(meta.Name)
		entry := &cachedUniqueIndex{
			name:     nameCopy,
			paths:    pathsCopy,
			compiled: compiledUniqueIndex{name: nameCopy, paths: compiledPaths},
		}
		slot.Store(entry)
		return entry.compiled, nil
	}
	paths := make([]vibejson.CompiledPointer, len(meta.Paths))
	for column := range meta.Paths {
		pointer, err := vibejson.CompilePointer(meta.Paths[column])
		if err != nil {
			return compiledUniqueIndex{}, fmt.Errorf(
				"vibedb: compile unique index %q path %q: %w",
				meta.Name, meta.Paths[column], err,
			)
		}
		paths[column] = pointer
	}
	return compiledUniqueIndex{name: meta.Name, paths: paths}, nil
}

func compileUniqueIndexes(indexes []indexMeta) ([]compiledUniqueIndex, error) {
	count := 0
	for i := range indexes {
		if indexes[i].Unique {
			count++
		}
	}
	if count == 0 {
		return nil, nil
	}
	compiled := make([]compiledUniqueIndex, 0, count)
	for i := range indexes {
		meta := &indexes[i]
		if !meta.Unique {
			continue
		}
		c, err := compileOneUniqueIndex(meta)
		if err != nil {
			return nil, err
		}
		compiled = append(compiled, c)
	}
	return compiled, nil
}

// appendUniqueTupleKey appends the same exact scalar identity used by the
// physical index. Each ordered-key component is canonical and prefix-free, so
// concatenation is an unambiguous compound tuple. PostgreSQL's default UNIQUE
// semantics make every tuple containing NULL distinct. Missing paths do not
// participate. Present arrays and objects fail closed: silently omitting a
// non-NULL value would make an accepted uniqueness constraint dishonest.
func appendUniqueTupleKey(
	dst []byte,
	document []byte,
	index compiledUniqueIndex,
) ([]byte, bool, error) {
	start := len(dst)
	participates := true
	for _, pointer := range index.paths {
		value, found, err := pointer.GetRaw(document)
		if err != nil {
			return dst[:start], false, fmt.Errorf(
				"vibedb: unique index %q could not read a JSON document: %w",
				index.name, err,
			)
		}
		if !found || value.IsNull() {
			participates = false
			continue
		}
		var ok bool
		switch value.Kind() {
		case jsondoc.Bool:
			boolean, _ := value.Bool()
			dst, ok = orderedkey.AppendBool(dst, boolean, orderedkey.Ascending)
		case jsondoc.Number:
			number, _ := value.NumberBytes()
			dst, ok = orderedkey.AppendNumber(dst, number, orderedkey.Ascending)
		case jsondoc.String:
			dst, ok = orderedkey.AppendJSONString(dst, value.Bytes(), orderedkey.Ascending)
		default:
			return dst[:start], false, fmt.Errorf(
				"vibedb: unique index %q found a non-scalar value: %w",
				index.name, store.ErrIndexScalar,
			)
		}
		if !ok {
			return dst[:start], false, fmt.Errorf(
				"vibedb: unique index %q found an invalid scalar value",
				index.name,
			)
		}
	}
	if !participates {
		return dst[:start], false, nil
	}
	return dst, true, nil
}

func uniqueProbeValues(
	document []byte,
	index compiledUniqueIndex,
	values *[store.MaxIndexColumns]vibejson.Index,
	entries *[store.MaxIndexColumns]vibejson.IndexEntry,
) ([]vibejson.Index, bool, error) {
	participates := true
	for column, pointer := range index.paths {
		value, found, err := pointer.GetRaw(document)
		if err != nil {
			return nil, false, err
		}
		if !found || value.IsNull() {
			participates = false
			continue
		}
		switch value.Kind() {
		case jsondoc.Bool, jsondoc.Number, jsondoc.String:
		default:
			return nil, false, fmt.Errorf(
				"vibedb: unique index %q found a non-scalar value: %w",
				index.name, store.ErrIndexScalar,
			)
		}
		built, err := vibejson.BuildIndex(
			value.Bytes(), entries[column:column+1:column+1],
		)
		if err != nil {
			return nil, false, fmt.Errorf(
				"vibedb: build unique index %q probe: %w", index.name, err,
			)
		}
		values[column] = built
	}
	if !participates {
		return nil, false, nil
	}
	return values[:len(index.paths)], true, nil
}

func uniqueConstraintError(index, key string) error {
	return fmt.Errorf(
		"%w: index %q exact scalar tuple is already claimed (primary key %q)",
		ErrUniqueConstraint, index, key,
	)
}

// mapDurableUniqueConstraintError preserves the durable sentinel for native
// callers while adding the SQL-driver class consumed by database/sql and
// pgwire. SQL normally detects the violation during final-image validation;
// this translation is the fail-closed boundary if durable admission catches a
// missed or externally raced mutation first.
func mapDurableUniqueConstraintError(err error) error {
	if err == nil || !errors.Is(err, store.ErrUniqueIndexViolation) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrUniqueConstraint, err)
}

type uniquePostimageRep struct {
	key      string
	document []byte
	oldCount int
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
	uniqueCount := 0
	for i := range indexes {
		if indexes[i].Unique {
			uniqueCount++
		}
	}
	if uniqueCount == 0 {
		return nil
	}
	var idxBuf [8]compiledUniqueIndex
	var compiled []compiledUniqueIndex
	if uniqueCount <= len(idxBuf) {
		compiled = idxBuf[:0]
	} else {
		compiled = make([]compiledUniqueIndex, 0, uniqueCount)
	}
	for i := range indexes {
		if !indexes[i].Unique {
			continue
		}
		c, err := compileOneUniqueIndex(&indexes[i])
		if err != nil {
			return err
		}
		compiled = append(compiled, c)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var workspace durable.IndexWorkspace
	defer workspace.Release()
	var masks []store.Mask
	var raw []byte
	var err error

	// Fast path for single-row INSERT/UPDATE (the dominant OLTP path):
	// avoid finalByKey, affected, owners, representatives, and oldCounts maps
	// and encode tuples into stack buffers with zero heap allocations.
	if len(postimages) == 1 &&
		(len(affectedKeys) == 0 || (len(affectedKeys) == 1 && affectedKeys[0] == postimages[0].key)) {
		key := postimages[0].key
		document := postimages[0].document
		var tupleBuf [128]byte
		var oldTupleBuf [128]byte
		var oldLoaded, oldFound bool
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
				raw, oldFound, err = snapshot.AppendRaw(raw[:0], byteview.Bytes(key))
				if err != nil {
					return err
				}
				if oldFound {
					if vrtSchema := snapshot.TypedTupleSchema(); vrtSchema != nil && durable.IsTypedTuple(raw) {
						var dec []byte
						dec, err = durable.AppendVRT1AsCanonicalJSON(nil, vrtSchema, raw)
						if err != nil {
							return err
						}
						raw = append(raw[:0], dec...)
					}
				}
				oldLoaded = true
			}
			oldCount := 0
			if oldFound {
				oldTuple, oldPresent, tupleErr := appendUniqueTupleKey(oldTupleBuf[:0], raw, index)
				if tupleErr != nil {
					return tupleErr
				}
				if oldPresent && bytes.Equal(oldTuple, tuple) {
					oldCount = 1
				}
			}
			var values [store.MaxIndexColumns]vibejson.Index
			var entries [store.MaxIndexColumns]vibejson.IndexEntry
			probe, probePresent, probeErr := uniqueProbeValues(
				document, index, &values, &entries,
			)
			if probeErr != nil {
				return probeErr
			}
			if !probePresent {
				continue
			}
			masks, err = snapshot.AppendIndexMasksInto(
				masks[:0], &workspace, index.name, probe...,
			)
			if err != nil {
				return fmt.Errorf(
					"vibedb: probe unique index %q: %w", index.name, err,
				)
			}
			matches := 0
			for _, mask := range masks {
				matches += bits.OnesCount64(mask.Bits)
			}
			if matches > oldCount {
				return uniqueConstraintError(index.name, key)
			}
		}
		return nil
	}

	if len(postimages) <= 16 && len(affectedKeys) <= 16 {
		return validateUniquePostimagesSmall(ctx, compiled, snapshot, postimages, affectedKeys, raw, &masks, &workspace)
	}

	finalByKey := make(map[string][]byte, len(postimages))
	for i := range postimages {
		finalByKey[postimages[i].key] = postimages[i].document
	}
	if len(affectedKeys) == 0 {
		affectedKeys = make([]string, 0, len(finalByKey))
		for key := range finalByKey {
			affectedKeys = append(affectedKeys, key)
		}
	}
	affected := make(map[string]struct{}, len(affectedKeys))
	for _, key := range affectedKeys {
		affected[key] = struct{}{}
	}

	var tupleBuf [128]byte
	var tupleArena []byte
	var reps []uniquePostimageRep
	for _, index := range compiled {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		tupleArena = tupleArena[:0]
		reps = reps[:0]
		byTuple := make(map[string]int, len(finalByKey))
		for key, document := range finalByKey {
			tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], document, index)
			if err != nil {
				return err
			}
			if !present {
				continue
			}
			if idx, duplicate := byTuple[string(tuple)]; duplicate {
				if reps[idx].key != key {
					return uniqueConstraintError(index.name, key)
				}
				reps[idx].document = document
				continue
			}
			start := len(tupleArena)
			tupleArena = append(tupleArena, tuple...)
			identity := byteview.String(tupleArena[start:len(tupleArena):len(tupleArena)])
			byTuple[identity] = len(reps)
			reps = append(reps, uniquePostimageRep{key: key, document: document})
		}
		if snapshot == nil || len(reps) == 0 {
			continue
		}

		for key := range affected {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			var found bool
			raw, found, err = snapshot.AppendRaw(raw[:0], byteview.Bytes(key))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			if vrtSchema := snapshot.TypedTupleSchema(); vrtSchema != nil && durable.IsTypedTuple(raw) {
				var dec []byte
				dec, err = durable.AppendVRT1AsCanonicalJSON(nil, vrtSchema, raw)
				if err != nil {
					return err
				}
				raw = append(raw[:0], dec...)
			}
			tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], raw, index)
			if tupleErr != nil {
				return tupleErr
			}
			if present {
				if idx, needed := byTuple[string(tuple)]; needed {
					reps[idx].oldCount++
				}
			}
		}

		var values [store.MaxIndexColumns]vibejson.Index
		var entries [store.MaxIndexColumns]vibejson.IndexEntry
		for i := range reps {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			representative := &reps[i]
			probe, present, probeErr := uniqueProbeValues(
				representative.document, index, &values, &entries,
			)
			if probeErr != nil {
				return probeErr
			}
			if !present {
				continue
			}
			masks, err = snapshot.AppendIndexMasksInto(
				masks[:0], &workspace, index.name, probe...,
			)
			if err != nil {
				return fmt.Errorf(
					"vibedb: probe unique index %q: %w", index.name, err,
				)
			}
			matches := 0
			for _, mask := range masks {
				matches += bits.OnesCount64(mask.Bits)
			}
			if matches > representative.oldCount {
				return uniqueConstraintError(index.name, representative.key)
			}
		}
	}
	return nil
}

type uniqueInlineTupleSpan struct {
	off uint32
	len uint32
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
) error {
	var tupleBuf [128]byte
	var finalBuf [16]seedDocument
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

	var affectedBuf [16]string
	affectedCount := 0
	if snapshot != nil {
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
	affected := affectedBuf[:affectedCount]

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
			dupIdx := -1
			for j := range repCount {
				sp := spanBuf[j]
				var existing []byte
				if usingOverflow {
					existing = overflowArena[sp.off : sp.off+sp.len]
				} else {
					existing = arena[sp.off : sp.off+sp.len]
				}
				if bytes.Equal(existing, tuple) {
					dupIdx = j
					break
				}
			}
			if dupIdx >= 0 {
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
		for _, key := range affected {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			var found bool
			var err error
			raw, found, err = snapshot.AppendRaw(raw[:0], byteview.Bytes(key))
			if err != nil {
				return err
			}
			if !found {
				continue
			}
			if vrtSchema := snapshot.TypedTupleSchema(); vrtSchema != nil && durable.IsTypedTuple(raw) {
				var dec []byte
				dec, err = durable.AppendVRT1AsCanonicalJSON(nil, vrtSchema, raw)
				if err != nil {
					return err
				}
				raw = append(raw[:0], dec...)
			}
			tuple, present, tupleErr := appendUniqueTupleKey(tupleBuf[:0], raw, index)
			if tupleErr != nil {
				return tupleErr
			}
			if !present {
				continue
			}
			for j := range repCount {
				sp := spanBuf[j]
				var existing []byte
				if usingOverflow {
					existing = overflowArena[sp.off : sp.off+sp.len]
				} else {
					existing = arena[sp.off : sp.off+sp.len]
				}
				if bytes.Equal(existing, tuple) {
					repBuf[j].oldCount++
					break
				}
			}
		}
		if err := probeUniquePostimageReps(ctx, snapshot, index, repBuf[:repCount], masks, workspace); err != nil {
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
) error {
	var values [store.MaxIndexColumns]vibejson.Index
	var entries [store.MaxIndexColumns]vibejson.IndexEntry
	for i := range reps {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		representative := &reps[i]
		probe, present, probeErr := uniqueProbeValues(
			representative.document, index, &values, &entries,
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

// checkTableUnique checks an autocommit statement's rows, in the order it
// writes them, against the table's unique indexes.
func checkTableUnique(ctx context.Context, table *table, rows []seedDocument) error {
	if len(rows) == 0 || !tableHasUniqueIndexes(table) {
		return nil
	}
	u := uniqueClaimsPool.Get().(*uniqueClaims)
	defer u.release()
	for i := range rows {
		u.own = append(u.own, stagedTxMutation{key: rows[i].key, document: rows[i].document, existed: true})
	}
	return u.checkTable(ctx, table)
}

// checkTableChanges is checkTableUnique for the first n changes of c.
func checkTableChanges(ctx context.Context, table *table, c *tableaccess.Changes, n int) error {
	if n == 0 || c.Kind(0) == tableaccess.Delete || !tableHasUniqueIndexes(table) {
		return nil
	}
	u := uniqueClaimsPool.Get().(*uniqueClaims)
	defer u.release()
	for i := range n {
		oldKey, _ := c.Old(i)
		key, document := c.New(i)
		moves := c.Moves(i)
		if moves {
			u.own = append(u.own, stagedTxMutation{key: byteview.String(oldKey), remove: true, existed: true})
		}
		u.own = append(u.own, stagedTxMutation{key: byteview.String(key), document: document, existed: c.Kind(i) == tableaccess.Update && !moves})
	}
	return u.checkTable(ctx, table)
}

// checkTable checks u.own against the table's stored rows.
func (u *uniqueClaims) checkTable(ctx context.Context, table *table) error {
	indexes, err := compileUniqueIndexes(table.meta.Indexes)
	if err != nil {
		return err
	}
	base := uniqueBase{table: table}
	if table.collection != nil {
		base.maxKeyBytes = table.collection.MaxKeyBytes()
		if base.snapshot, err = table.collection.Snapshot(); err != nil {
			return err
		}
		defer base.snapshot.Close()
	}
	u.indexes, u.base, u.changes = indexes, base, u.own
	_, err = u.check(ctx)
	return err
}

// checkTransactionUnique checks a statement's resolved changes, in the order
// it makes them, against the transaction's view of the table.
func checkTransactionUnique(ctx context.Context, state *txTable, changes []stagedTxMutation) error {
	if state == nil || len(state.uniqueIndexes) == 0 || len(changes) == 0 {
		return nil
	}
	indexes, err := compileUniqueIndexes(state.uniqueIndexes)
	if err != nil {
		return err
	}
	base := uniqueBase{table: state.incarnation, writes: &state.writes, metas: state.uniqueIndexes, maxKeyBytes: state.limits.MaxKeyBytes}
	if !state.truncated {
		base.snapshot = state.snapshot
	}
	_, err = checkUniqueChanges(ctx, indexes, base, changes)
	return err
}

func tableHasUniqueIndexes(table *table) bool {
	return table != nil && table.meta != nil && hasUniqueIndex(table.meta.Indexes)
}

func hasUniqueIndex(indexes []indexMeta) bool {
	for i := range indexes {
		if indexes[i].Unique {
			return true
		}
	}
	return false
}

func transactionUniqueImage(
	state *txTable,
	staged []stagedTxMutation,
) ([]seedDocument, []string) {
	if state.writes.count() == 0 && len(staged) == 1 {
		m := &staged[0]
		if m.remove {
			return nil, []string{m.key}
		}
		return []seedDocument{{key: m.key, document: m.document}}, []string{m.key}
	}
	final := make(map[string][]byte, state.writes.count()+len(staged))
	affected := make(map[string]struct{}, state.writes.count()+len(staged))
	for wi := range state.writes.count() {
		key, mutation := state.writes.at(wi)
		affected[key] = struct{}{}
		if !mutation.remove {
			final[key] = mutation.document()
		}
	}
	for i := range staged {
		mutation := &staged[i]
		affected[mutation.key] = struct{}{}
		if mutation.remove {
			delete(final, mutation.key)
		} else {
			final[mutation.key] = mutation.document
		}
	}
	postimages := make([]seedDocument, 0, len(final))
	for key, document := range final {
		postimages = append(postimages, seedDocument{key: key, document: document})
	}
	keys := make([]string, 0, len(affected))
	for key := range affected {
		keys = append(keys, key)
	}
	return postimages, keys
}

// validateTransactionUniqueStatement checks the final image of staged, for a
// foreign key plan and MERGE, which keep one entry per key and so have lost
// the order of a statement's changes.
func validateTransactionUniqueStatement(
	ctx context.Context,
	state *txTable,
	staged []stagedTxMutation,
) error {
	if state == nil || len(state.uniqueIndexes) == 0 {
		return nil
	}
	if uniqueRunPreferred(&state.writes) {
		// Earlier statements proved their rows; only staged rows are
		// candidates.
		snap := state.snapshot
		if state.truncated {
			snap = nil
		}
		return validateUniqueRun(ctx, &uniqueRunScope{
			state: state, indexes: state.uniqueIndexes, table: state.incarnation, snap: snap,
			mark: &savepointTableMark{orderLen: state.writes.count()}, staged: staged,
		})
	}
	postimages, affected := transactionUniqueImage(state, staged)
	if len(postimages) == 0 {
		return nil
	}
	snap := state.snapshot
	if state.truncated {
		snap = nil
	}
	if snap == nil {
		return validateUniquePostimages(
			ctx, state.uniqueIndexes, nil, postimages, affected,
		)
	}
	// Partition unique indexes into those physically present in snap and those
	// staged by transactional CREATE UNIQUE INDEX (not yet built in snap).
	var infoBuf [8]store.IndexInfo
	snapInfos := snap.AppendIndexes(infoBuf[:0])
	hasStagedOnly := false
	for _, idx := range state.uniqueIndexes {
		found := false
		for _, info := range snapInfos {
			if info.Name == idx.Name {
				found = true
				break
			}
		}
		if !found {
			hasStagedOnly = true
			break
		}
	}
	if !hasStagedOnly {
		return validateUniquePostimages(ctx, state.uniqueIndexes, snap, postimages, affected)
	}
	var backed, stagedOnly []indexMeta
	for _, idx := range state.uniqueIndexes {
		found := false
		for _, info := range snapInfos {
			if info.Name == idx.Name {
				found = true
				break
			}
		}
		if found {
			backed = append(backed, idx)
		} else {
			stagedOnly = append(stagedOnly, idx)
		}
	}
	if len(backed) > 0 {
		if err := validateUniquePostimages(ctx, backed, snap, postimages, affected); err != nil {
			return err
		}
	}
	if len(stagedOnly) > 0 {
		if err := validateStagedUniqueIndexesAgainstSnapshot(ctx, state, stagedOnly, snap, postimages, affected); err != nil {
			return err
		}
	}
	return nil
}

func validateStagedUniqueIndexesAgainstSnapshot(
	ctx context.Context,
	state *txTable,
	indexes []indexMeta,
	snap *durable.Snapshot,
	postimages []seedDocument,
	affectedKeys []string,
) error {
	compiled, err := compileUniqueIndexes(indexes)
	if err != nil {
		return err
	}
	if len(compiled) == 0 {
		return nil
	}
	var affected map[string]struct{}
	if len(affectedKeys) > 16 {
		affected = make(map[string]struct{}, len(affectedKeys))
		for _, k := range affectedKeys {
			affected[k] = struct{}{}
		}
	}
	isAffected := func(key []byte) bool {
		if affected != nil {
			_, ok := affected[string(key)]
			return ok
		}
		for _, k := range affectedKeys {
			if len(k) == len(key) && k == string(key) {
				return true
			}
		}
		return false
	}
	var tupleBuf [128]byte
	for _, idx := range compiled {
		seen := make(map[string]string, len(postimages))
		for i := range postimages {
			tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], postimages[i].document, idx)
			if err != nil {
				return err
			}
			if !present {
				continue
			}
			ts := string(tuple)
			if prevKey, dup := seen[ts]; dup && prevKey != postimages[i].key {
				return uniqueConstraintError(idx.name, postimages[i].key)
			}
			seen[ts] = postimages[i].key
		}
		if snap == nil || len(seen) == 0 {
			continue
		}
		if err := rangeTableSnapshotRaw(state.incarnation, snap, state.limits.MaxKeyBytes, func(key, doc []byte) error {
			if err := contextCheckpoint(ctx); err != nil {
				return err
			}
			if isAffected(key) {
				return nil
			}
			tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], doc, idx)
			if err != nil {
				return err
			}
			if !present {
				return nil
			}
			if conflictKey, dup := seen[string(tuple)]; dup {
				return uniqueConstraintError(idx.name, conflictKey)
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

// uniqueRunPreferred reports whether a write set is large enough that its
// unique checks should sort externally instead of building maps of the
// final image.
func uniqueRunPreferred(w *txWriteSet) bool {
	return w.spill != nil || w.count() > uniqueRunMinRows
}

// uniqueRunMinRows is the write-set size past which unique checks sort.
const uniqueRunMinRows = 4096

func validateTransactionUniqueCommit(
	table *table,
	state *txTable,
) error {
	if state == nil || !tableHasUniqueIndexes(table) {
		return nil
	}
	if uniqueRunPreferred(&state.writes) {
		snapshot, err := table.collection.Snapshot()
		if err != nil {
			return err
		}
		defer snapshot.Close()
		return validateUniqueRun(context.Background(), &uniqueRunScope{
			state: state, indexes: table.meta.Indexes, table: table, snap: snapshot,
		})
	}
	postimages, affected := transactionUniqueImage(state, nil)
	if len(postimages) == 0 {
		return nil
	}
	snapshot, err := table.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snapshot.Close()
	return validateUniquePostimages(
		context.Background(), table.meta.Indexes, snapshot, postimages, affected,
	)
}
