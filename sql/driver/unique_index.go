package driver

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibekit/orderedkey"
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

func (meta *indexMeta) uniqueCacheHash() uint64 {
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

func (c *cachedUniqueIndex) matches(meta *indexMeta) bool {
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

func (meta *indexMeta) compileUniqueIndex() (compiledUniqueIndex, error) {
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
		slot := &uniqueIndexCache[meta.uniqueCacheHash()&(uniqueIndexCacheSlots-1)]
		if cached := slot.Load(); cached.matches(meta) {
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
		c, err := meta.compileUniqueIndex()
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

// checkUnique checks an autocommit statement's rows, in the order it
// writes them, against the table's unique indexes.
func (table *table) checkUnique(ctx context.Context, rows []seedDocument) error {
	if len(rows) == 0 || !table.hasUniqueIndexes() {
		return nil
	}
	u := uniqueClaimsPool.Get()
	defer uniqueClaimsPool.Put(u)
	for i := range rows {
		u.own = append(u.own, stagedTxMutation{key: rows[i].key, document: rows[i].document, existed: true})
	}
	return u.checkTable(ctx, table)
}

// checkUniqueChanges is checkUnique for the first n changes of c.
func (table *table) checkUniqueChanges(ctx context.Context, c *tableaccess.Changes, n int) error {
	if n == 0 || c.Kind(0) == tableaccess.Delete || !table.hasUniqueIndexes() {
		return nil
	}
	u := uniqueClaimsPool.Get()
	defer uniqueClaimsPool.Put(u)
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
		if err := table.collection.SnapshotLatestInto(&u.snapshot); err != nil {
			return err
		}
		defer u.snapshot.Close()
		base.snapshot = &u.snapshot
	}
	u.indexes, u.base, u.changes = indexes, base, u.own
	_, err = u.check(ctx)
	return err
}

// checkUnique checks a statement's resolved changes, in the order
// it makes them, against the transaction's view of the table.
func (state *txTable) checkUnique(ctx context.Context, changes []stagedTxMutation) error {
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

func (table *table) hasUniqueIndexes() bool {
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

func transactionUniqueImageInto(
	dstDocs []seedDocument,
	dstKeys []string,
	state *txTable,
	staged []stagedTxMutation,
) ([]seedDocument, []string) {
	wCount := state.writes.count()
	if wCount == 0 && len(staged) == 1 {
		m := &staged[0]
		dstKeys = append(dstKeys, m.key)
		if !m.remove {
			dstDocs = append(dstDocs, seedDocument{key: m.key, document: m.document})
		}
		return dstDocs, dstKeys
	}
	const deletedSentinel = ^uint32(0)
	if wCount+len(staged) <= 16 {
		var docIdxBuf [16]uint32
		for wi := range wCount {
			key, mutation := state.writes.at(wi)
			val := deletedSentinel
			if !mutation.remove {
				val = uint32(len(dstDocs))
				dstDocs = append(dstDocs, seedDocument{key: key, document: mutation.document()})
			}
			docIdxBuf[len(dstKeys)] = val
			dstKeys = append(dstKeys, key)
		}
		for i := range staged {
			mutation := &staged[i]
			pos := -1
			for j := range dstKeys {
				if dstKeys[j] == mutation.key {
					pos = j
					break
				}
			}
			if pos < 0 {
				val := deletedSentinel
				if !mutation.remove {
					val = uint32(len(dstDocs))
					dstDocs = append(dstDocs, seedDocument{key: mutation.key, document: mutation.document})
				}
				docIdxBuf[len(dstKeys)] = val
				dstKeys = append(dstKeys, mutation.key)
				continue
			}
			prev := docIdxBuf[pos]
			if mutation.remove {
				if prev != deletedSentinel {
					dstDocs[prev].document = nil
				}
				docIdxBuf[pos] = deletedSentinel
				continue
			}
			if prev != deletedSentinel {
				dstDocs[prev].document = mutation.document
			} else {
				docIdxBuf[pos] = uint32(len(dstDocs))
				dstDocs = append(dstDocs, seedDocument{key: mutation.key, document: mutation.document})
			}
		}
		out := dstDocs[:0]
		for i := range dstDocs {
			if dstDocs[i].document != nil {
				out = append(out, dstDocs[i])
			}
		}
		return out, dstKeys
	}
	var seen bytemap.Table[uint32]
	seen.Reserve(wCount + len(staged))
	for wi := range wCount {
		key, mutation := state.writes.at(wi)
		var val uint32 = deletedSentinel
		if !mutation.remove {
			val = uint32(len(dstDocs))
			dstDocs = append(dstDocs, seedDocument{key: key, document: mutation.document()})
		}
		seen.PutString(key, val)
		dstKeys = append(dstKeys, key)
	}
	for i := range staged {
		mutation := &staged[i]
		prev, exists := seen.GetString(mutation.key)
		if !exists {
			dstKeys = append(dstKeys, mutation.key)
		}
		if mutation.remove {
			if exists && prev != deletedSentinel {
				dstDocs[prev].document = nil
			}
			seen.PutString(mutation.key, deletedSentinel)
			continue
		}
		if exists && prev != deletedSentinel {
			dstDocs[prev].document = mutation.document
		} else {
			seen.PutString(mutation.key, uint32(len(dstDocs)))
			dstDocs = append(dstDocs, seedDocument{key: mutation.key, document: mutation.document})
		}
	}
	// Compact any rows removed by staged mutations after being added from writes.
	out := dstDocs[:0]
	for i := range dstDocs {
		if dstDocs[i].document != nil {
			out = append(out, dstDocs[i])
		}
	}
	return out, dstKeys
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
	if state.writes.uniqueRunPreferred() {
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
	var postBuf [16]seedDocument
	var keyBuf [16]string
	postimages, affected := transactionUniqueImageInto(postBuf[:0], keyBuf[:0], state, staged)
	if len(postimages) == 0 {
		return nil
	}
	snap := state.snapshot
	if state.truncated {
		snap = nil
	}
	return validateUniqueIndexesWithSnapshot(
		ctx, state.incarnation, state.limits.MaxKeyBytes, state.uniqueIndexes, snap, postimages, affected,
	)
}

func validateUniqueIndexesWithSnapshot(
	ctx context.Context,
	tbl *table,
	maxKeyBytes int,
	indexes []indexMeta,
	snap *durable.Snapshot,
	postimages []seedDocument,
	affectedKeys []string,
) error {
	if snap == nil {
		return validateUniquePostimages(ctx, indexes, nil, postimages, affectedKeys)
	}
	// Partition unique indexes into those physically present in snap and those
	// not built in snap (columnar tables and transactional CREATE UNIQUE INDEX).
	var infoBuf [8]store.IndexInfo
	snapInfos := snap.AppendIndexes(infoBuf[:0])
	hasUnbacked := false
	for _, idx := range indexes {
		if !idx.Unique {
			continue
		}
		found := false
		for _, info := range snapInfos {
			if info.Name == idx.Name {
				found = true
				break
			}
		}
		if !found {
			hasUnbacked = true
			break
		}
	}
	if !hasUnbacked {
		return validateUniquePostimages(ctx, indexes, snap, postimages, affectedKeys)
	}
	var backedBuf, unbackedBuf [8]indexMeta
	var backed, unbacked []indexMeta
	if len(indexes) <= len(backedBuf) {
		backed = backedBuf[:0]
		unbacked = unbackedBuf[:0]
	}
	for _, idx := range indexes {
		if !idx.Unique {
			continue
		}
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
			unbacked = append(unbacked, idx)
		}
	}
	if len(backed) > 0 {
		if err := validateUniquePostimages(ctx, backed, snap, postimages, affectedKeys); err != nil {
			return err
		}
	}
	if len(unbacked) > 0 {
		if err := validateUnbackedUniqueIndexesAgainstSnapshot(ctx, tbl, maxKeyBytes, unbacked, snap, postimages, affectedKeys); err != nil {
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
	return validateUnbackedUniqueIndexesAgainstSnapshot(
		ctx, state.incarnation, state.limits.MaxKeyBytes, indexes, snap, postimages, affectedKeys,
	)
}

func validateUnbackedUniqueIndexesAgainstSnapshot(
	ctx context.Context,
	tbl *table,
	maxKeyBytes int,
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
	var affected bytemap.Set
	if len(affectedKeys) > 16 {
		affected.Reserve(len(affectedKeys))
		for _, k := range affectedKeys {
			affected.AddString(k)
		}
	}
	isAffected := func(key []byte) bool {
		if affected.Len() > 0 {
			return affected.Has(key)
		}
		ks := byteview.String(key)
		for _, k := range affectedKeys {
			if len(k) == len(ks) && k == ks {
				return true
			}
		}
		return false
	}
	var tupleBuf [128]byte
	var seen bytemap.Table[int]
	for _, idx := range compiled {
		seen.Reset()
		seen.Reserve(len(postimages))
		for i := range postimages {
			tuple, present, err := appendUniqueTupleKey(tupleBuf[:0], postimages[i].document, idx)
			if err != nil {
				return err
			}
			if !present {
				continue
			}
			if prevIdx, dup := seen.Put(tuple, i); dup && postimages[prevIdx].key != postimages[i].key {
				return uniqueConstraintError(idx.name, postimages[i].key)
			}
		}
		if snap == nil || seen.Len() == 0 {
			continue
		}
		if err := tbl.rangeSnapshotRaw(snap, maxKeyBytes, func(key, doc []byte) error {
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
			if conflictIdx, dup := seen.Get(tuple); dup {
				return uniqueConstraintError(idx.name, postimages[conflictIdx].key)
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
func (w *txWriteSet) uniqueRunPreferred() bool {
	return w.spill != nil || w.count() > uniqueRunMinRows
}

// uniqueRunMinRows is the write-set size past which unique checks sort.
const uniqueRunMinRows = 4096

func (table *table) validateTransactionUniqueCommit(state *txTable) error {
	if state == nil || !table.hasUniqueIndexes() {
		return nil
	}
	if state.writes.uniqueRunPreferred() {
		snapshot, err := table.collection.Snapshot()
		if err != nil {
			return err
		}
		defer snapshot.Close()
		return validateUniqueRun(context.Background(), &uniqueRunScope{
			state: state, indexes: table.meta.Indexes, table: table, snap: snapshot,
		})
	}
	var postBuf [16]seedDocument
	var keyBuf [16]string
	postimages, affected := transactionUniqueImageInto(postBuf[:0], keyBuf[:0], state, nil)
	if len(postimages) == 0 {
		return nil
	}
	var snapshot durable.Snapshot
	if err := table.collection.SnapshotLatestInto(&snapshot); err != nil {
		return err
	}
	defer snapshot.Close()
	return validateUniqueIndexesWithSnapshot(
		context.Background(), table, table.collection.MaxKeyBytes(), table.meta.Indexes, &snapshot, postimages, affected,
	)
}
