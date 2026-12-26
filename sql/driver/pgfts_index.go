package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/pgfts"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	pgftsCatalogSidecarFilename = "pgfts_indexes.json"
	pgftsDeadCompactMinDocs     = uint64(16)
	pgftsDeadCompactNum         = uint64(3) // >= 30% dead docs triggers inline compaction
	pgftsDeadCompactDen         = uint64(10)
)

var pgftsMapMagic = [8]byte{'V', 'F', 'M', 'A', 'P', '0', '0', '1'}

type pgftsIndexMeta struct {
	Table      string `json:"table"`
	Name       string `json:"name"`
	ColumnPath string `json:"column_path"`
	FileBase   string `json:"file_base"`
}

type pgftsCatalogFile struct {
	Version int              `json:"version"`
	Indexes []pgftsIndexMeta `json:"indexes,omitempty"`
}

type pgftsIndexEntry struct {
	mu              sync.RWMutex
	meta            pgftsIndexMeta
	vftsPath        string
	vbp1Path        string
	mapPath         string
	colPtr          vibejson.CompiledPointer
	idx             *tin.Index
	bp128           *pgfts.BP128Index
	bp128BMW        *pgfts.BP128BMWIndex
	bp128Delta      *pgfts.BP128DeltaOverlay
	mergeScratch    pgfts.BP128MergeScratch
	bp128DeltaKeys  *bytemap.Table[uint64] // keys appended via bp128Delta (bounded)
	bp128DocIDs     []uint32               // bp128DocID -> entry docID (empty when dense: docID == bpID+1)
	bp128Dead       []uint64               // bitset indexed by bp128DocID (1 = deleted since build)
	bp128HasDead    bool
	bp128Stale      bool
	bp128DirtyOps   int
	docIDBaseSorted int // docIDToKey[1 : docIDBaseSorted+1] strictly sorted (ignoring tombstones)
	nextDocID       uint64
	docIDToKey      *bytemap.OrderedSlab
	docIDDead       []uint64
	keyToDocID      *bytemap.Table[uint64]
	strBuf          []byte
	tsvScratch      pgfts.TSVector
	tokBuf          []byte
	posSlots        []int // reusable position -> lexeme index slot table
	dirty           bool
	dirtyOps        int
	deadDocs        uint64
	compactRuns     uint64
}

type pgftsRegistrySnap struct {
	byName  map[string]*pgftsIndexEntry
	byTable map[string][]*pgftsIndexEntry
}

type pgftsRegistry struct {
	mu      sync.RWMutex
	snap    atomic.Pointer[pgftsRegistrySnap]
	byName  map[string]*pgftsIndexEntry
	byTable map[string][]*pgftsIndexEntry
}

func (r *pgftsRegistry) publishLocked() {
	if len(r.byName) == 0 {
		r.snap.Store(nil)
		return
	}
	byName := make(map[string]*pgftsIndexEntry, len(r.byName))
	for k, v := range r.byName {
		byName[k] = v
	}
	var byTable map[string][]*pgftsIndexEntry
	if len(r.byTable) != 0 {
		byTable = make(map[string][]*pgftsIndexEntry, len(r.byTable))
		for k, v := range r.byTable {
			cp := make([]*pgftsIndexEntry, len(v))
			copy(cp, v)
			byTable[k] = cp[:len(cp):len(cp)]
		}
	}
	r.snap.Store(&pgftsRegistrySnap{byName: byName, byTable: byTable})
}

func newPGFTSRegistry() *pgftsRegistry {
	return &pgftsRegistry{
		byName:  make(map[string]*pgftsIndexEntry),
		byTable: make(map[string][]*pgftsIndexEntry),
	}
}

func (r *pgftsRegistry) hasIndexName(name string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	_, ok := snap.byName[name]
	return ok
}

func (r *pgftsRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.byTable[tableName]) > 0
}

func (r *pgftsRegistry) tableEntries(tableName string) []*pgftsIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.byTable[tableName]
}

func (r *pgftsRegistry) lookup(tableName, colPath string) *pgftsIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	for _, e := range snap.byTable[tableName] {
		if e.meta.ColumnPath == colPath {
			return e
		}
	}
	return nil
}

func (r *pgftsRegistry) addEntry(e *pgftsIndexEntry) {
	r.mu.Lock()
	r.byName[e.meta.Name] = e
	r.byTable[e.meta.Table] = append(r.byTable[e.meta.Table], e)
	r.publishLocked()
	r.mu.Unlock()
}

func (r *pgftsRegistry) removeEntry(name string) *pgftsIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.byName[name]
	if !ok {
		return nil
	}
	delete(r.byName, name)
	list := r.byTable[e.meta.Table]
	for i := range list {
		if list[i] == e {
			list = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(list) == 0 {
		delete(r.byTable, e.meta.Table)
	} else {
		r.byTable[e.meta.Table] = list
	}
	r.publishLocked()
	return e
}

func (r *pgftsRegistry) snapshotMetas() []pgftsIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.byName) == 0 {
		return nil
	}
	out := make([]pgftsIndexMeta, 0, len(r.byName))
	for _, e := range r.byName {
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b pgftsIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (d *database) pgftsCatalogPath() string {
	return filepath.Join(d.dataDir, pgftsCatalogSidecarFilename)
}

func (d *database) persistPGFTSCatalogLocked() error {
	if d.pgftsIdx == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for pgfts catalog: %w", err)
	}
	payload, err := json.Marshal(pgftsCatalogFile{
		Version: 1,
		Indexes: d.pgftsIdx.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode pgfts catalog: %w", err)
	}
	return atomicWriteFile(d.pgftsCatalogPath(), payload, d.directorySync)
}

func newPGFTSIndexEntry(dataDir string, meta pgftsIndexMeta) (*pgftsIndexEntry, error) {
	ptr, err := vibejson.CompilePointer(meta.ColumnPath)
	if err != nil {
		return nil, fmt.Errorf("vibedb: invalid pgfts column %q: %w", meta.ColumnPath, err)
	}
	return &pgftsIndexEntry{
		meta:       meta,
		vftsPath:   filepath.Join(dataDir, meta.FileBase+".vfts"),
		vbp1Path:   filepath.Join(dataDir, meta.FileBase+".vbp1"),
		mapPath:    filepath.Join(dataDir, meta.FileBase+".vfmap"),
		colPtr:     ptr,
		idx:        tin.NewIndexWithAnalyzer(tin.AnalyzerDefault),
		docIDToKey: newDocIDKeySlab(1, 0),
		keyToDocID: bytemap.NewTable[uint64](0),
	}, nil
}

// appendTSVectorLexemeStream reconstructs a position-preserving token stream
// from a parsed PostgreSQL TSVector so internal/tin (AnalyzerDefault) indexes
// the exact already-stemmed lexemes at their true relative positions across
// any language config (portuguese, english, simple) and setweight/|| builds.
func (e *pgftsIndexEntry) appendTSVectorLexemeStream(tsv *pgfts.TSVector) []byte {
	dst := e.tokBuf[:0]
	n := tsv.Len()
	if n == 0 {
		e.tokBuf = dst
		return dst
	}
	maxPos := uint16(0)
	for i := 0; i < n; i++ {
		for _, pe := range tsv.LexemePositions(i) {
			if p := pe.Pos(); p > maxPos {
				maxPos = p
			}
		}
	}
	if maxPos == 0 || maxPos > 4096 {
		// Position-stripped (or huge sparse) tsvector: emit all lexemes sequentially.
		for i := 0; i < n; i++ {
			if len(dst) > 0 {
				dst = append(dst, ' ')
			}
			dst = append(dst, tsv.LexemeBytes(i)...)
		}
		e.tokBuf = dst
		return dst
	}
	need := int(maxPos) + 1
	var stackSlots [64]int
	var slots []int
	useStack := need <= len(stackSlots)
	if useStack {
		slots = stackSlots[:need]
	} else {
		slots = e.posSlots
		if cap(slots) < need {
			slots = make([]int, need)
		} else {
			slots = slots[:need]
		}
	}
	for i := range slots {
		slots[i] = -1
	}
	for i := 0; i < n; i++ {
		positions := tsv.LexemePositions(i)
		if len(positions) == 0 {
			continue
		}
		for _, pe := range positions {
			if p := int(pe.Pos()); p > 0 && p < len(slots) {
				slots[p] = i
			}
		}
	}
	if !useStack {
		e.posSlots = slots
	}
	for pos := 1; pos <= int(maxPos); pos++ {
		if len(dst) > 0 {
			dst = append(dst, ' ')
		}
		if lexIdx := slots[pos]; lexIdx >= 0 {
			dst = append(dst, tsv.LexemeBytes(lexIdx)...)
		} else {
			// Placeholder token preserves stopword gaps for exact phrase distance.
			dst = append(dst, '_')
		}
	}
	// Append any lexemes that carried no position entries.
	for i := 0; i < n; i++ {
		if len(tsv.LexemePositions(i)) == 0 {
			if len(dst) > 0 {
				dst = append(dst, ' ')
			}
			dst = append(dst, tsv.LexemeBytes(i)...)
		}
	}
	e.tokBuf = dst
	return dst
}

func (e *pgftsIndexEntry) ensureKeyMapLocked() {
	if e.keyToDocID != nil {
		return
	}
	n := 0
	if e.docIDToKey != nil {
		n = e.docIDToKey.Len()
	}
	m := bytemap.NewTable[uint64](n)
	for i := 1; i < n; i++ {
		if k := docIDSlabKey(e.docIDToKey, e.docIDDead, uint64(i)); len(k) > 0 {
			m.Put(k, uint64(i))
		}
	}
	e.keyToDocID = m
}

// releaseRedundantTINLocked drops the duplicate in-RAM tin.Index, keyToDocID
// map, and build scratch buffers once a clean, dense BP128Index is live. Any
// subsequent mutation or non-BP128 fallback lazily reloads/rebuilds them via
// ensureTINLoadedLocked.
func (e *pgftsIndexEntry) releaseRedundantTINLocked() {
	if e.bp128 == nil || e.bp128Stale || e.bp128HasDead {
		return
	}
	e.idx = nil
	e.keyToDocID = nil
	e.strBuf = nil
	e.tokBuf = nil
	e.posSlots = nil
	e.tsvScratch = pgfts.TSVector{}
}

func (e *pgftsIndexEntry) ensureTINLoadedLocked(t *table) {
	e.ensureKeyMapLocked()
	if e.idx != nil {
		return
	}
	if !e.dirty && e.vftsPath != "" {
		if rawSnap, err := os.ReadFile(e.vftsPath); err == nil {
			if idx, uErr := tin.UnmarshalSnapshot(rawSnap); uErr == nil {
				e.idx = idx
				return
			}
		}
	}
	idx := tin.NewIndexWithAnalyzer(tin.AnalyzerDefault)
	if t != nil && t.collection != nil && e.keyToDocID.Len() > 0 {
		if limits, err := tableMutationLimits(t); err == nil {
			if snap, sErr := t.collection.Snapshot(); sErr == nil {
				_ = rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
					docID, ok := e.keyToDocID.Get(key)
					if !ok || docID == 0 {
						return nil
					}
					var hasStr bool
					var exErr error
					e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
					if exErr != nil || !hasStr || len(e.strBuf) == 0 {
						return nil
					}
					if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
						return nil
					}
					tokens := e.appendTSVectorLexemeStream(&e.tsvScratch)
					if len(tokens) == 0 {
						return nil
					}
					idx.AddBytes(tin.DocID(docID), tokens)
					return nil
				})
				snap.Close()
			}
		}
	}
	if idx.Docs() >= 256 {
		idx.Seal()
	}
	e.idx = idx
}

func (e *pgftsIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx == nil && e.bp128 != nil && !e.bp128Stale && len(e.bp128DocIDs) == 0 && e.bp128Delta != nil && !e.bp128Delta.IsEmpty() {
		e.mergeBP128DeltaLocked()
	}
	if e.idx != nil {
		raw, err := e.idx.MarshalSnapshot()
		if err != nil {
			return fmt.Errorf("vibedb: marshal pgfts tin snapshot %q: %w", e.meta.Name, err)
		}
		if err := atomicWriteFile(e.vftsPath, raw, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save pgfts tin snapshot %q: %w", e.meta.Name, err)
		}
	} else if e.bp128 != nil && !e.bp128Stale && !e.bp128HasDead {
		_ = os.Remove(e.vftsPath)
	}
	if e.bp128 != nil && !e.bp128Stale && !e.bp128HasDead {
		if e.bp128.HasDeadPostingBytes() {
			e.mergeScratch.CompactPostings(e.bp128)
		}
		rawBP := e.bp128.MarshalAppend(nil)
		if err := atomicWriteFile(e.vbp1Path, rawBP, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save pgfts bp128 snapshot %q: %w", e.meta.Name, err)
		}
	} else {
		_ = os.Remove(e.vbp1Path)
	}
	e.ensureKeyMapLocked()
	if err := saveSidecarMapSlab(e.mapPath, pgftsMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.docIDDead, e.keyToDocID, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save pgfts map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) pgftsRegistryLocked() (*pgftsRegistry, error) {
	if d.pgftsIdx != nil {
		return d.pgftsIdx, nil
	}
	reg := newPGFTSRegistry()
	d.pgftsIdx = reg

	raw, err := os.ReadFile(d.pgftsCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read pgfts catalog: %w", err)
	}
	var cat pgftsCatalogFile
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("vibedb: decode pgfts catalog: %w", err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables[meta.Table]
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vfts"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vbp1"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vfmap"))
			continue
		}
		entry, err := newPGFTSIndexEntry(d.dataDir, meta)
		if err != nil {
			return nil, err
		}
		var tableGen uint64
		if t.collection != nil {
			tableGen = t.collection.Generation()
		}
		loaded := false
		mapGen, nextID, idToKey, idDead, mErr := loadSidecarMapSlab(entry.mapPath, pgftsMapMagic)
		if mErr == nil && mapGen == tableGen {
			if isDenseDocIDSlab(idToKey, idDead, nextID) {
				if rawBP, bpErr := os.ReadFile(entry.vbp1Path); bpErr == nil {
					if bp, uBPErr := pgfts.UnmarshalBP128Index(rawBP); uBPErr == nil && bp.NumDocs() == int(nextID) {
						// BP128 serves all exact queries without loading the duplicate tin.Index
						// or keyToDocID map; mutations and non-BP128 fallbacks reload lazily.
						entry.setBP128Locked(bp)
						entry.nextDocID = nextID
						entry.docIDToKey = idToKey
						entry.docIDDead = idDead
						entry.docIDBaseSorted = sortedDocIDKeyPrefix(idToKey, idDead)
						entry.releaseRedundantTINLocked()
						loaded = true
					}
				}
			}
			if !loaded {
				if rawSnap, rErr := os.ReadFile(entry.vftsPath); rErr == nil {
					if idx, uErr := tin.UnmarshalSnapshot(rawSnap); uErr == nil {
						entry.idx = idx
						entry.nextDocID = nextID
						entry.docIDToKey = idToKey
						entry.docIDDead = idDead
						n := idToKey.Len()
						km := bytemap.NewTable[uint64](n)
						for i := 1; i < n; i++ {
							if k := docIDSlabKey(idToKey, idDead, uint64(i)); len(k) == 0 {
								entry.deadDocs++
							} else {
								km.Put(k, uint64(i))
							}
						}
						entry.keyToDocID = km
						loaded = true
						if rawBP, bpErr := os.ReadFile(entry.vbp1Path); bpErr == nil {
							if bp, uBPErr := pgfts.UnmarshalBP128Index(rawBP); uBPErr == nil &&
								bp.NumDocs() == int(nextID) && isDenseDocIDSlab(idToKey, idDead, nextID) {
								entry.setBP128Locked(bp)
								entry.releaseRedundantTINLocked()
							}
						}
					}
				}
			}
		}
		if !loaded {
			if err := d.rebuildPGFTSEntryLocked(entry, t); err != nil {
				return nil, err
			}
			_ = entry.persistLocked(tableGen, d.directorySync)
		}
		reg.addEntry(entry)
	}
	if pruned {
		_ = d.persistPGFTSCatalogLocked()
	}
	return reg, nil
}

func newDocIDKeySlab(countHint, byteHint int) *bytemap.OrderedSlab {
	s := bytemap.NewOrderedSlab(max(countHint, 1), byteHint)
	s.Append(nil) // slot 0 unused (docIDs are 1-based)
	return s
}

func resetDocIDKeySlab(s *bytemap.OrderedSlab) *bytemap.OrderedSlab {
	if s == nil {
		return newDocIDKeySlab(0, 0)
	}
	s.Reset()
	s.Append(nil)
	return s
}

func bitsetTest(bits []uint64, id uint64) bool {
	w := int(id >> 6)
	return w < len(bits) && (bits[w]&(1<<(id&63))) != 0
}

func bitsetSet(bits []uint64, id uint64) []uint64 {
	w := int(id >> 6)
	if w >= len(bits) {
		grow := make([]uint64, w+1)
		copy(grow, bits)
		bits = grow
	}
	bits[w] |= 1 << (id & 63)
	return bits
}

func docIDSlabKey(slab *bytemap.OrderedSlab, dead []uint64, docID uint64) []byte {
	if slab == nil || docID == 0 || int(docID) >= slab.Len() {
		return nil
	}
	if len(dead) != 0 && bitsetTest(dead, docID) {
		return nil
	}
	k := slab.Get(int(docID))
	if len(k) == 0 {
		return nil
	}
	return k
}

func isDenseDocIDSlab(slab *bytemap.OrderedSlab, dead []uint64, nextID uint64) bool {
	if slab == nil || uint64(slab.Len()) != nextID+1 {
		return false
	}
	for i := uint64(1); i <= nextID; i++ {
		if len(docIDSlabKey(slab, dead, i)) == 0 {
			return false
		}
	}
	return true
}

// sortedDocIDKeyPrefix returns slab.Len()-1 iff every live key in
// slab[1:] is strictly greater than the previous live key, enabling
// zero-alloc binary search without rebuilding keyToDocID.
func sortedDocIDKeyPrefix(slab *bytemap.OrderedSlab, dead []uint64) int {
	if slab == nil || slab.Len() <= 1 {
		return 0
	}
	var prev []byte
	hasPrev := false
	n := slab.Len()
	for i := 1; i < n; i++ {
		k := docIDSlabKey(slab, dead, uint64(i))
		if len(k) == 0 {
			continue
		}
		if hasPrev && bytes.Compare(k, prev) <= 0 {
			return 0
		}
		prev = k
		hasPrev = true
	}
	return n - 1
}

func (e *pgftsIndexEntry) canUseBP128DeltaLocked() bool {
	if e.idx != nil || e.bp128 == nil || e.bp128Stale || len(e.bp128DocIDs) != 0 {
		return false
	}
	return e.nextDocID == uint64(e.bp128.NumDocs())+uint64(e.bp128Delta.DeltaDocs())
}

func (e *pgftsIndexEntry) ensureBP128DeltaLocked() *pgfts.BP128DeltaOverlay {
	if e.bp128Delta == nil {
		e.bp128Delta = pgfts.NewBP128DeltaOverlay(e.bp128.NumDocs())
	}
	return e.bp128Delta
}

func (e *pgftsIndexEntry) setBP128Locked(bp *pgfts.BP128Index) {
	e.bp128 = bp
	if bp != nil && bp.NumDocs() > 0 && bp.NumTerms() > 0 {
		e.bp128BMW = pgfts.BuildBP128BMW(bp)
	} else {
		e.bp128BMW = nil
	}
}

func (e *pgftsIndexEntry) mergeBP128DeltaLocked() {
	if e.bp128Delta == nil || e.bp128Delta.IsEmpty() {
		return
	}
	hadDead := e.bp128HasDead || e.bp128Delta.HasDead()
	merged, mergedBMW := pgfts.MergeBP128DeltaReuse(e.bp128, e.bp128Delta, e.bp128BMW, &e.mergeScratch)
	e.bp128 = merged
	e.bp128BMW = mergedBMW
	e.bp128DocIDs = nil
	clear(e.bp128Dead)
	e.bp128Dead = e.bp128Dead[:0]
	e.bp128HasDead = hadDead
	e.bp128Stale = false
	e.bp128Delta.Reset(merged.NumDocs())
	e.bp128DirtyOps = 0
}

func saveSidecarMapSlab(
	path string,
	magic [8]byte,
	tableGen uint64,
	nextDocID uint64,
	docIDToKey *bytemap.OrderedSlab,
	docIDDead []uint64,
	keyToDocID *bytemap.Table[uint64],
	syncDirFn func(string) error,
) error {
	totalKeyBytes := 0
	live := 0
	if keyToDocID != nil {
		live = keyToDocID.Len()
		keyToDocID.Iterate(func(k []byte, _ uint64) bool {
			totalKeyBytes += len(k)
			return true
		})
	}
	const headerSize = 8 + 4 + 8 + 8 + 4
	bodySize := headerSize + live*(8+4) + totalKeyBytes
	buf := make([]byte, bodySize+sha256.Size)
	copy(buf[0:8], magic[:])
	binary.LittleEndian.PutUint32(buf[8:12], 1)
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], nextDocID)

	off := headerSize
	written := uint32(0)
	if keyToDocID != nil && docIDToKey != nil {
		n := uint64(docIDToKey.Len())
		for docID := uint64(1); docID < n; docID++ {
			k := docIDSlabKey(docIDToKey, docIDDead, docID)
			if len(k) == 0 {
				continue
			}
			if cur, ok := keyToDocID.Get(k); !ok || cur != docID {
				continue
			}
			binary.LittleEndian.PutUint64(buf[off:off+8], docID)
			off += 8
			binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(k)))
			off += 4
			copy(buf[off:off+len(k)], k)
			off += len(k)
			written++
		}
	}
	binary.LittleEndian.PutUint32(buf[28:32], written)
	buf = buf[:off+sha256.Size]
	sum := sha256.Sum256(buf[:off])
	copy(buf[off:], sum[:])
	return atomicWriteFile(path, buf, syncDirFn)
}

func loadSidecarMapSlab(path string, magic [8]byte) (tableGen uint64, nextDocID uint64, docIDToKey *bytemap.OrderedSlab, docIDDead []uint64, err error) {
	raw, err := readFileChecked(path, magic)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	payloadEnd := len(raw) - sha256.Size
	tableGen = binary.LittleEndian.Uint64(raw[12:20])
	nextDocID = binary.LittleEndian.Uint64(raw[20:28])
	count := binary.LittleEndian.Uint32(raw[28:32])
	if nextDocID > 1<<28 {
		return 0, 0, nil, nil, errors.New("vibedb: sidecar map nextDocID exceeds bounds")
	}
	totalKeyBytes := 0
	sorted := true
	prevID := uint64(0)
	off := 32
	for i := uint32(0); i < count; i++ {
		if off+12 > payloadEnd {
			return 0, 0, nil, nil, errors.New("vibedb: truncated sidecar map entry")
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || off+klen > payloadEnd {
			return 0, 0, nil, nil, errors.New("vibedb: truncated sidecar map key")
		}
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, errors.New("vibedb: sidecar map docID out of range")
		}
		if docID <= prevID {
			sorted = false
		}
		prevID = docID
		totalKeyBytes += klen
		off += klen
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, errors.New("vibedb: trailing bytes in sidecar map file")
	}
	slab := newDocIDKeySlab(int(nextDocID)+1, totalKeyBytes)
	if sorted {
		off = 32
		for i := uint32(0); i < count; i++ {
			docID := binary.LittleEndian.Uint64(raw[off : off+8])
			off += 8
			klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
			off += 4
			kb := raw[off : off+klen]
			off += klen
			for uint64(slab.Len()) < docID {
				slab.Append(nil)
			}
			slab.Append(kb)
		}
		for uint64(slab.Len()) <= nextDocID {
			slab.Append(nil)
		}
		return tableGen, nextDocID, slab, nil, nil
	}
	type keySpan struct {
		off  uint32
		klen uint32
	}
	spans := make([]keySpan, nextDocID+1)
	off = 32
	for i := uint32(0); i < count; i++ {
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := uint32(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		spans[docID] = keySpan{off: uint32(off), klen: klen}
		off += int(klen)
	}
	for docID := uint64(1); docID <= nextDocID; docID++ {
		sp := spans[docID]
		if sp.klen == 0 {
			slab.Append(nil)
		} else {
			slab.Append(raw[sp.off : sp.off+sp.klen])
		}
	}
	return tableGen, nextDocID, slab, nil, nil
}

func (c *conn) materializeDocIDSlabToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDToKey *bytemap.OrderedSlab,
	docIDDead []uint64,
	docIDs []uint64,
) (query.Source, error) {
	if len(docIDs) == 0 {
		return query.FromSnapshot(store.Snapshot{}), nil
	}
	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for i, docID := range docIDs {
		if i&31 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
		}
		key := docIDSlabKey(docIDToKey, docIDDead, docID)
		if len(key) == 0 {
			continue
		}
		var found bool
		var err error
		document, found, err = snapshotAppendRawForTable(t, snap, document[:0], key)
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		if !found {
			continue
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (e *pgftsIndexEntry) binarySearchBaseKeyLocked(key []byte) uint64 {
	lo, hi := 1, e.docIDBaseSorted+1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		p := mid
		for p < hi && len(docIDSlabKey(e.docIDToKey, e.docIDDead, uint64(p))) == 0 {
			p++
		}
		if p == hi {
			hi = mid
			continue
		}
		cmp := bytes.Compare(e.docIDToKey.Get(p), key)
		if cmp < 0 {
			lo = p + 1
		} else if cmp > 0 {
			hi = mid
		} else {
			return uint64(p)
		}
	}
	return 0
}

func (e *pgftsIndexEntry) lookupDocIDNoTINLocked(key []byte) uint64 {
	if e.keyToDocID != nil {
		id, _ := e.keyToDocID.Get(key)
		return id
	}
	if e.bp128DeltaKeys != nil {
		if id, ok := e.bp128DeltaKeys.Get(key); ok {
			return id
		}
	}
	if e.docIDBaseSorted > 0 {
		return e.binarySearchBaseKeyLocked(key)
	}
	if e.docIDBaseSorted == 0 && e.bp128 != nil && e.bp128.NumDocs() == 0 && e.bp128DeltaKeys != nil {
		// All live documents reside solely in bp128DeltaKeys; skip keyToDocID allocation.
		return 0
	}
	if e.docIDToKey != nil && e.docIDToKey.Len() > 1 {
		e.ensureKeyMapLocked()
		id, _ := e.keyToDocID.Get(key)
		return id
	}
	return 0
}

func (e *pgftsIndexEntry) killBP128DeltaIDLocked(oldID uint64, key []byte) {
	if oldID == 0 {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	if e.bp128DeltaKeys != nil {
		e.bp128DeltaKeys.Delete(key)
	}
	if e.keyToDocID != nil {
		e.keyToDocID.Delete(key)
	}
	delta := e.ensureBP128DeltaLocked()
	bpID := uint32(oldID - 1)
	delta.Kill(bpID, e.bp128.DocLen(bpID))
	e.bp128HasDead = true
	e.deadDocs++
}

func (e *pgftsIndexEntry) upsertDeltaTSVLocked(key []byte, tsv *pgfts.TSVector, knownNew bool) {
	if tsv == nil || len(tsv.Entries) == 0 {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if !knownNew {
		if oldID := e.lookupDocIDNoTINLocked(key); oldID > 0 {
			e.killBP128DeltaIDLocked(oldID, key)
		}
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(key)
	if e.bp128DeltaKeys == nil {
		e.bp128DeltaKeys = bytemap.NewTable[uint64](64)
	}
	e.bp128DeltaKeys.Put(key, docID)
	if e.keyToDocID != nil {
		e.keyToDocID.Put(key, docID)
	}
	delta := e.ensureBP128DeltaLocked()
	delta.AddTSVector(tsv)
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
	if delta.ShouldMerge(pgfts.DefaultBP128DeltaMaxDocs) {
		e.mergeBP128DeltaLocked()
	}
}

func (d *database) pgftsOnPutNewTSVLocked(tableName string, t *table, key []byte, colPath string, tsv *pgfts.TSVector, doc []byte) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			if e.meta.ColumnPath == colPath && tsv != nil {
				e.upsertDeltaTSVLocked(key, tsv, true)
			} else {
				e.upsertDeltaDocLocked(key, doc, true)
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		e.upsertDocLocked(key, doc)
		e.mu.Unlock()
	}
}

// pgftsOnPutNewTSVBatchLocked applies a wave of newly inserted rows to each
// pgfts index on tableName under a single e.mu acquisition per index.
func (d *database) pgftsOnPutNewTSVBatchLocked(tableName string, t *table, reqs []*directWriteReq, pub []bool) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			colPath := e.meta.ColumnPath
			for i, r := range reqs {
				if !pub[i] {
					continue
				}
				if r.hasGen && colPath == r.genColPath && r.tsv != nil {
					e.upsertDeltaTSVLocked(r.key, r.tsv, true)
				} else {
					e.upsertDeltaDocLocked(r.key, r.doc, true)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i, r := range reqs {
			if !pub[i] {
				continue
			}
			e.upsertDocLocked(r.key, r.doc)
		}
		e.mu.Unlock()
	}
}

// pgftsOnPutNewTSVEntriesBatchLocked applies a batch of newly inserted
// entries to each pgfts index on tableName under a single e.mu acquisition
// per index.
func (d *database) pgftsOnPutNewTSVEntriesBatchLocked(
	tableName string,
	t *table,
	entries []durable.TypedInsertEntry,
	pub []bool,
	rows []int,
	hasGen bool,
	genColPath string,
	tsvs []pgfts.TSVector,
) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			colPath := e.meta.ColumnPath
			for i := range entries {
				if !pub[i] {
					continue
				}
				if hasGen && colPath == genColPath {
					e.upsertDeltaTSVLocked(entries[i].Key, &tsvs[rows[i]], true)
				} else {
					e.upsertDeltaDocLocked(entries[i].Key, entries[i].Doc, true)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i := range entries {
			if !pub[i] {
				continue
			}
			e.upsertDocLocked(entries[i].Key, entries[i].Doc)
		}
		e.mu.Unlock()
	}
}

func (e *pgftsIndexEntry) upsertDeltaDocLocked(key []byte, doc []byte, knownNew bool) {
	var hasStr bool
	var err error
	e.strBuf, hasStr, err = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
	if err != nil || !hasStr || len(e.strBuf) == 0 {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if len(e.tsvScratch.Entries) == 0 {
		if !knownNew {
			e.deleteDeltaKeyLocked(key)
		}
		return
	}
	if !knownNew {
		if oldID := e.lookupDocIDNoTINLocked(key); oldID > 0 {
			e.killBP128DeltaIDLocked(oldID, key)
		}
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(key)
	if e.bp128DeltaKeys == nil {
		e.bp128DeltaKeys = bytemap.NewTable[uint64](64)
	}
	e.bp128DeltaKeys.Put(key, docID)
	if e.keyToDocID != nil {
		e.keyToDocID.Put(key, docID)
	}
	delta := e.ensureBP128DeltaLocked()
	delta.AddTSVector(&e.tsvScratch)
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
	if delta.ShouldMerge(pgfts.DefaultBP128DeltaMaxDocs) {
		e.mergeBP128DeltaLocked()
	}
}

func (e *pgftsIndexEntry) deleteDeltaKeyLocked(key []byte) {
	oldID := e.lookupDocIDNoTINLocked(key)
	if oldID == 0 {
		return
	}
	e.killBP128DeltaIDLocked(oldID, key)
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
}

func (e *pgftsIndexEntry) markBP128DeadLocked(docID uint64) {
	if e.bp128 == nil {
		return
	}
	if len(e.bp128DocIDs) != 0 {
		e.bp128Stale = true
		return
	}
	if docID == 0 {
		return
	}
	bpID := docID - 1
	if bpID >= uint64(e.bp128.NumDocs()) {
		e.bp128Stale = true
		return
	}
	word := int(bpID >> 6)
	if word >= len(e.bp128Dead) {
		grow := make([]uint64, word+1)
		copy(grow, e.bp128Dead)
		e.bp128Dead = grow
	}
	e.bp128Dead[word] |= 1 << (bpID & 63)
	e.bp128HasDead = true
}

func (e *pgftsIndexEntry) bp128IsDeadLocked(bpID uint32) bool {
	if !e.bp128HasDead {
		return false
	}
	word := int(bpID >> 6)
	if word >= len(e.bp128Dead) {
		return false
	}
	return (e.bp128Dead[word] & (1 << (bpID & 63))) != 0
}

func (e *pgftsIndexEntry) rebuildBP128Locked(t *table) error {
	if t == nil || t.collection == nil {
		e.setBP128Locked(pgfts.NewBP128Builder(pgfts.ConfigSimple).Build())
		e.bp128DocIDs = nil
		e.bp128Dead = e.bp128Dead[:0]
		e.bp128HasDead = false
		e.bp128Stale = false
		e.bp128DirtyOps = 0
		return nil
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	e.ensureKeyMapLocked()
	builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	docIDs := make([]uint32, 0, e.keyToDocID.Len())
	dense := true
	err = rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		docID, ok := e.keyToDocID.Get(key)
		if !ok || docID == 0 || docID > uint64(^uint32(0)) {
			return nil
		}
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr || len(e.strBuf) == 0 {
			return nil
		}
		if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
			return nil
		}
		if e.tsvScratch.Len() == 0 {
			return nil
		}
		bpID := builder.AddTSVector(&e.tsvScratch)
		docIDs = append(docIDs, uint32(docID))
		if uint64(bpID)+1 != docID {
			dense = false
		}
		return nil
	})
	if err != nil {
		return err
	}
	e.setBP128Locked(builder.Build())
	if dense && uint64(len(docIDs)) == e.nextDocID {
		e.bp128DocIDs = nil
	} else {
		e.bp128DocIDs = docIDs
	}
	clear(e.bp128Dead)
	e.bp128Dead = e.bp128Dead[:0]
	e.bp128HasDead = false
	e.bp128Stale = false
	e.bp128DirtyOps = 0
	e.bp128Delta = nil
	e.bp128DeltaKeys = nil
	e.docIDBaseSorted = sortedDocIDKeyPrefix(e.docIDToKey, e.docIDDead)
	return nil
}

func (e *pgftsIndexEntry) shouldCompactDeadLocked() bool {
	if e.nextDocID == 0 || e.deadDocs < pgftsDeadCompactMinDocs {
		return false
	}
	return e.deadDocs*pgftsDeadCompactDen >= e.nextDocID*pgftsDeadCompactNum
}

func (d *database) rebuildPGFTSEntryLocked(e *pgftsIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	return d.rebuildPGFTSEntryHoldLock(e, t)
}

func (d *database) rebuildPGFTSEntryHoldLock(e *pgftsIndexEntry, t *table) error {
	e.nextDocID = 0
	e.deadDocs = 0
	e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
	e.docIDDead = e.docIDDead[:0]
	e.keyToDocID = nil
	e.idx = nil
	e.bp128DocIDs = nil
	clear(e.bp128Dead)
	e.bp128Dead = e.bp128Dead[:0]
	e.bp128HasDead = false
	e.bp128Stale = false
	e.bp128DirtyOps = 0
	e.bp128Delta = nil
	e.bp128DeltaKeys = nil
	e.docIDBaseSorted = 0
	builder := pgfts.NewBP128Builder(pgfts.ConfigSimple)
	if t == nil || t.collection == nil {
		e.setBP128Locked(builder.Build())
		e.releaseRedundantTINLocked()
		return nil
	}
	limits, err := tableMutationLimits(t)
	if err != nil {
		return err
	}
	snap, err := t.collection.Snapshot()
	if err != nil {
		return err
	}
	defer snap.Close()
	sorted := true
	err = rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		var hasStr bool
		var exErr error
		e.strBuf, hasStr, exErr = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
		if exErr != nil || !hasStr || len(e.strBuf) == 0 {
			return nil
		}
		if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
			return nil
		}
		if len(e.tsvScratch.Entries) == 0 {
			return nil
		}
		if sorted && e.nextDocID > 0 && bytes.Compare(key, e.docIDToKey.Get(int(e.nextDocID))) <= 0 {
			sorted = false
		}
		e.nextDocID++
		e.docIDToKey.Append(key)
		builder.AddTSVector(&e.tsvScratch)
		return nil
	})
	if err != nil {
		return err
	}
	if sorted && e.nextDocID > 0 {
		e.docIDBaseSorted = int(e.nextDocID)
	}
	e.setBP128Locked(builder.Build())
	e.releaseRedundantTINLocked()
	return nil
}

func (c *conn) execPGFTSIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables[ddl.tableName]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.pgftsRegistryLocked()
	if err != nil {
		return nil, err
	}
	if reg.hasIndexName(ddl.indexName) || c.db.sidecarIndexNameExistsLocked(ddl.indexName) ||
		(c.db.hnsw != nil && c.db.hnsw.byName[ddl.indexName] != nil) {
		if ddl.ifNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	if tableMetaHasIndexName(t.meta, ddl.indexName) {
		if ddl.ifNotExists {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, ddl.indexName)
	}
	meta := pgftsIndexMeta{
		Table:      ddl.tableName,
		Name:       ddl.indexName,
		ColumnPath: ddl.colPath,
		FileBase:   sidecarFileBase("pgfts", ddl.tableName, ddl.indexName),
	}
	entry, err := newPGFTSIndexEntry(c.db.dataDir, meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildPGFTSEntryLocked(entry, t); err != nil {
		return nil, err
	}
	var tableGen uint64
	if t.collection != nil {
		tableGen = t.collection.Generation()
	}
	if err := entry.persistLocked(tableGen, c.db.directorySync); err != nil {
		return nil, err
	}
	entry.releaseRedundantTINLocked()
	reg.addEntry(entry)
	if err := c.db.persistPGFTSCatalogLocked(); err != nil {
		reg.removeEntry(meta.Name)
		_ = os.Remove(entry.vftsPath)
		_ = os.Remove(entry.vbp1Path)
		_ = os.Remove(entry.mapPath)
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) tryDropPGFTSIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.pgftsIdx == nil {
		return false, nil
	}
	removed := d.pgftsIdx.removeEntry(drop.Name)
	if removed == nil {
		return false, nil
	}
	if err := d.persistPGFTSCatalogLocked(); err != nil {
		d.pgftsIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vftsPath)
	_ = os.Remove(removed.vbp1Path)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
}

// --- Live Mutation Maintenance -----------------------------------------------

func (e *pgftsIndexEntry) upsertDocLocked(key []byte, doc []byte) {
	var hasStr bool
	var err error
	e.strBuf, hasStr, err = extractJSONStringBytes(e.colPtr, doc, e.strBuf)
	if err != nil || !hasStr || len(e.strBuf) == 0 {
		e.deleteKeyLocked(key)
		return
	}
	if pErr := pgfts.ParseTSVectorInto(&e.tsvScratch, byteview.String(e.strBuf)); pErr != nil {
		e.deleteKeyLocked(key)
		return
	}
	tokens := e.appendTSVectorLexemeStream(&e.tsvScratch)
	if len(tokens) == 0 {
		e.deleteKeyLocked(key)
		return
	}
	if oldID, exists := e.keyToDocID.Get(key); exists {
		e.idx.Remove(tin.DocID(oldID))
		e.idx.AddBytes(tin.DocID(oldID), tokens)
		e.markBP128DeadLocked(oldID)
		e.deadDocs++
		e.bp128Stale = true
		e.bp128DirtyOps++
		e.dirty = true
		e.dirtyOps++
		return
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(key)
	e.keyToDocID.Put(key, docID)
	e.idx.AddBytes(tin.DocID(docID), tokens)
	e.bp128Stale = true
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
}

func (e *pgftsIndexEntry) deleteKeyLocked(key []byte) {
	oldID, exists := e.keyToDocID.Delete(key)
	if !exists {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	e.idx.Remove(tin.DocID(oldID))
	e.markBP128DeadLocked(oldID)
	e.deadDocs++
	e.bp128DirtyOps++
	e.dirty = true
	e.dirtyOps++
}

// pgftsAllColumnsUnchanged reports whether every pgfts index entry on a table
// sees the exact same raw JSON value in oldDoc and newDoc.
// Safe without locking entry.mu because entry.colPtr is immutable.
func pgftsAllColumnsUnchanged(entries []*pgftsIndexEntry, oldDoc, newDoc []byte) bool {
	for _, e := range entries {
		oldVal, oldFound, oldErr := e.colPtr.GetRaw(oldDoc)
		if oldErr != nil {
			return false
		}
		newVal, newFound, newErr := e.colPtr.GetRaw(newDoc)
		if newErr != nil {
			return false
		}
		if !oldFound && !newFound {
			continue
		}
		if oldFound != newFound || oldVal.Kind() != newVal.Kind() || !bytes.Equal(oldVal.Bytes(), newVal.Bytes()) {
			return false
		}
	}
	return true
}

func (d *database) pgftsOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.pgftsIdx == nil || len(seeds) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for i := range seeds {
				e.upsertDeltaDocLocked(byteview.Bytes(seeds[i].key), seeds[i].document, false)
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for i := range seeds {
			e.upsertDocLocked(byteview.Bytes(seeds[i].key), seeds[i].document)
		}
		if len(seeds) >= 64 && e.idx != nil && e.idx.Docs() >= 256 {
			e.idx.Seal()
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.pgftsIdx == nil || len(keys) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for _, k := range keys {
				e.deleteDeltaKeyLocked(byteview.Bytes(k))
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for _, k := range keys {
			e.deleteKeyLocked(byteview.Bytes(k))
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.pgftsIdx == nil || state == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		if state.truncated {
			_ = d.rebuildPGFTSEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			e.mu.Unlock()
			continue
		}
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for wi := range state.writes.count() {
				k, mut := state.writes.at(wi)
				if !mut.existed && mut.remove {
					continue
				}
				if mut.remove || len(mut.document()) == 0 {
					e.deleteDeltaKeyLocked(byteview.Bytes(k))
				} else {
					e.upsertDeltaDocLocked(byteview.Bytes(k), mut.document(), !mut.existed)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for wi := range state.writes.count() {
			k, mut := state.writes.at(wi)
			if !mut.existed && mut.remove {
				continue
			}
			if mut.remove || len(mut.document()) == 0 {
				e.deleteKeyLocked(byteview.Bytes(k))
			} else {
				e.upsertDocLocked(byteview.Bytes(k), mut.document())
			}
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	if d.pgftsIdx == nil || len(keys) == 0 || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		if e.canUseBP128DeltaLocked() {
			for _, k := range keys {
				ed := edits[k]
				if ed == nil || (!ed.existed && ed.remove) {
					continue
				}
				if ed.remove || len(ed.newDoc) == 0 {
					e.deleteDeltaKeyLocked(byteview.Bytes(k))
				} else {
					e.upsertDeltaDocLocked(byteview.Bytes(k), ed.newDoc, !ed.existed)
				}
			}
			e.mu.Unlock()
			continue
		}
		e.ensureTINLoadedLocked(t)
		for _, k := range keys {
			ed := edits[k]
			if ed == nil || (!ed.existed && ed.remove) {
				continue
			}
			if ed.remove || len(ed.newDoc) == 0 {
				e.deleteKeyLocked(byteview.Bytes(k))
			} else {
				e.upsertDocLocked(byteview.Bytes(k), ed.newDoc)
			}
		}
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnTruncateTableLocked(tableName string, t *table) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	for _, e := range d.pgftsIdx.tableEntries(tableName) {
		e.mu.Lock()
		e.nextDocID = 0
		e.deadDocs = 0
		e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
		e.docIDDead = nil
		e.keyToDocID = bytemap.NewTable[uint64](0)
		e.idx = tin.NewIndexWithAnalyzer(tin.AnalyzerDefault)
		e.setBP128Locked(pgfts.NewBP128Builder(pgfts.ConfigSimple).Build())
		e.bp128DocIDs = nil
		clear(e.bp128Dead)
		e.bp128Dead = e.bp128Dead[:0]
		e.bp128HasDead = false
		e.bp128Stale = false
		e.bp128DirtyOps = 0
		e.bp128Delta = nil
		e.bp128DeltaKeys = nil
		e.docIDBaseSorted = 0
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) pgftsOnDropTableLocked(tableName string) {
	if d.pgftsIdx == nil || !d.pgftsIdx.hasTableIndexes(tableName) {
		return
	}
	entries := d.pgftsIdx.tableEntries(tableName)
	for _, e := range entries {
		d.pgftsIdx.removeEntry(e.meta.Name)
		_ = os.Remove(e.vftsPath)
		_ = os.Remove(e.vbp1Path)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistPGFTSCatalogLocked()
}

func (d *database) flushPGFTSIndexesLocked() error {
	if d.pgftsIdx == nil {
		return nil
	}
	d.pgftsIdx.mu.RLock()
	entries := make([]*pgftsIndexEntry, 0, len(d.pgftsIdx.byName))
	for _, e := range d.pgftsIdx.byName {
		entries = append(entries, e)
	}
	d.pgftsIdx.mu.RUnlock()
	var firstErr error
	for _, e := range entries {
		t := d.tables[e.meta.Table]
		var tableGen uint64
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		e.mu.Lock()
		if e.dirty {
			// Synchronous inline dead-doc compaction when >= 30% of postings
			// are dead on a flush/seal boundary (zero background goroutines).
			if e.shouldCompactDeadLocked() {
				if err := d.rebuildPGFTSEntryHoldLock(e, t); err != nil {
					if firstErr == nil {
						firstErr = err
					}
					e.mu.Unlock()
					continue
				}
				e.compactRuns++
			} else if e.dirtyOps >= 64 && e.idx != nil && e.idx.Docs() >= 256 {
				e.idx.Seal()
			}
			if err := e.persistLocked(tableGen, d.directorySync); err != nil && firstErr == nil {
				firstErr = err
			}
			e.releaseRedundantTINLocked()
		}
		e.mu.Unlock()
	}
	return firstErr
}

// --- PG FTS @@ Query Pushdown via pgfts.CompileToTINQLInto + tin.Index -------

type pgftsQueryBuilderKind uint8

const (
	pgftsBuildRaw pgftsQueryBuilderKind = iota + 1
	pgftsBuildToTSQuery
	pgftsBuildPlain
	pgftsBuildPhrase
	pgftsBuildWebsearch
)

type pgftsQueryPlan struct {
	tableName       string
	colPath         string
	builder         pgftsQueryBuilderKind
	cfg             pgfts.Config
	constText       string
	paramOrdinal    int // -1 when constText is used
	countOnly       bool
	constQueryValid bool
	constQuery      pgfts.TSQuery
	constTINQL      []byte
	constExactBP128 bool
}

type pgftsBP128Worker struct {
	bpScratch  pgfts.BP128Scratch
	bmwScratch pgfts.BP128BMWScratch
	hits       []pgfts.BM25Hit
	query      pgfts.TSQuery
}

var pgftsBP128Pool = sync.Pool{
	New: func() any { return &pgftsBP128Worker{} },
}

type pgftsCountRows struct {
	cols   []string
	val    int64
	done   bool
	closed bool
}

var pgftsCountRowsPool = sync.Pool{
	New: func() any { return &pgftsCountRows{} },
}

func (r *pgftsCountRows) Columns() []string { return r.cols }

func (r *pgftsCountRows) Close() error {
	if r.closed {
		return nil
	}
	r.closed = true
	r.cols = nil
	r.val = 0
	r.done = true
	pgftsCountRowsPool.Put(r)
	return nil
}

func (r *pgftsCountRows) Next(dest []sqldriver.Value) error {
	if r.closed || r.done {
		return io.EOF
	}
	r.done = true
	if len(dest) > 0 {
		dest[0] = r.val
	}
	return nil
}

func buildPGFTSQueryInto(dst *pgfts.TSQuery, builder pgftsQueryBuilderKind, cfg pgfts.Config, qText string) bool {
	switch builder {
	case pgftsBuildRaw:
		if err := pgfts.ParseTSQueryInto(dst, qText); err != nil {
			return false
		}
	case pgftsBuildToTSQuery:
		if err := pgfts.ToTSQueryInto(dst, cfg, qText); err != nil {
			return false
		}
	case pgftsBuildPlain:
		pgfts.PlainToTSQueryInto(dst, cfg, qText)
	case pgftsBuildPhrase:
		pgfts.PhraseToTSQueryInto(dst, cfg, qText)
	case pgftsBuildWebsearch:
		pgfts.WebsearchToTSQueryInto(dst, cfg, qText)
	default:
		return false
	}
	// Clear pre-stem RawLen so CompileToTINQLInto emits the stemmed lexemes
	// that match the AnalyzerDefault lexeme-stream TIN index 1-to-1.
	for i := range dst.Nodes {
		dst.Nodes[i].RawLen = 0
	}
	return true
}

func isSimpleCountStarSelect(sel *sqlast.SelectStmt) bool {
	if sel == nil || sel.Where == nil || sel.Where.Kind != sqlast.ExprScalarTruth {
		return false
	}
	if len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable || sel.From[0].Query != nil ||
		len(sel.GroupBy) != 0 || sel.Having != nil || sel.Distinct || len(sel.Windows) != 0 ||
		len(sel.OrderBy) != 0 || sel.Limit != nil || sel.Offset != nil ||
		sel.Set != nil || sel.With != nil || sel.LockMode != 0 || sel.Correlation != nil {
		return false
	}
	if len(sel.Columns) != 1 {
		return false
	}
	col := sel.Columns[0]
	return col.Agg == sqlast.AggCount && !col.AggDistinct &&
		col.AggFilter == nil && col.Path == nil &&
		col.Window == nil && col.Scalar == nil
}

func compilePGFTSQueryPlan(sel *sqlast.SelectStmt) *pgftsQueryPlan {
	if sel == nil || sel.Where == nil || len(sel.From) != 1 {
		return nil
	}
	tableName := sel.From[0].Name
	var found *pgftsQueryPlan
	var walk func(e *sqlast.Expr)
	walk = func(e *sqlast.Expr) {
		if e == nil || found != nil {
			return
		}
		if e.Kind == sqlast.ExprAnd {
			for _, kid := range e.Kids {
				walk(kid)
			}
			return
		}
		if e.Kind != sqlast.ExprScalarTruth {
			return
		}
		sc := unwrapScalarCast(e.ScalarLeft)
		if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != sqlast.ScalarTSMatch {
			return
		}
		l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
		if l == nil || r == nil {
			return
		}
		var colPath string
		var qExpr *sqlast.ScalarExpr
		if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && len(l.Path.Segments) > 0 {
			colPath, qExpr = string(l.Path.AppendPointer(nil)), r
		} else if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && len(r.Path.Segments) > 0 {
			colPath, qExpr = string(r.Path.AppendPointer(nil)), l
		} else {
			return
		}
		if p := parseTSQueryExprPlan(tableName, colPath, qExpr); p != nil {
			found = p
		}
	}
	walk(sel.Where)
	if found != nil {
		found.countOnly = isSimpleCountStarSelect(sel)
		if found.paramOrdinal < 0 {
			if buildPGFTSQueryInto(&found.constQuery, found.builder, found.cfg, found.constText) {
				found.constQueryValid = true
				found.constExactBP128 = pgfts.SupportsExactBP128Query(&found.constQuery)
				if !found.constQuery.Empty() {
					found.constTINQL, _ = pgfts.CompileToTINQLInto(nil, &found.constQuery)
				}
			}
		}
	}
	return found
}

func (e *pgftsIndexEntry) ensureBP128(t *table) {
	e.mu.RLock()
	needRebuild := e.bp128 == nil || e.bp128Stale
	e.mu.RUnlock()
	if !needRebuild || t == nil || t.collection == nil {
		return
	}
	e.mu.Lock()
	if e.bp128 == nil || e.bp128Stale {
		_ = e.rebuildBP128Locked(t)
		if e.bp128 != nil && !e.bp128Stale && !e.bp128HasDead {
			e.releaseRedundantTINLocked()
		} else if e.idx != nil && e.idx.Docs() >= 256 {
			e.idx.Seal()
		}
	}
	e.mu.Unlock()
}

func (s *stmt) tryExecPGFTSCount(ctx context.Context, args []any) (sqldriver.Rows, bool, error) {
	if s.sidecar == nil || s.sidecar.pgftsPlan == nil || !s.sidecar.pgftsPlan.countOnly {
		return nil, false, nil
	}
	if s.conn.tx != nil || s.conn.pointRead != nil || s.tempOp || s.hasTempDep ||
		s.explain || s.mutation != nil || s.views != nil || s.conn.columns != nil ||
		s.query == nil || s.outputProcedure() != nil || s.portal != nil {
		return nil, false, nil
	}
	plan := s.sidecar.pgftsPlan
	if s.query.Table() != plan.tableName {
		return nil, false, nil
	}
	if s.conn.db == nil || s.conn.db.pgftsIdx == nil {
		return nil, false, nil
	}
	if err := s.checkPositionalArgumentCount(len(args)); err != nil {
		clear(args)
		return nil, true, err
	}
	args, err := s.completeArgs(args)
	if err != nil {
		clear(args)
		return nil, true, err
	}
	if err := s.conn.usable(ctx); err != nil {
		clear(args)
		return nil, true, err
	}
	if s.conn.open {
		clear(args)
		return nil, true, errors.New("vibedb: close the current rows before querying again on this connection")
	}
	if err := s.checkRBAC(); err != nil {
		clear(args)
		return nil, true, err
	}
	if err := contextCheckpoint(ctx); err != nil {
		clear(args)
		return nil, true, err
	}

	c := s.conn
	if err := rlockContext(ctx, &c.db.mu); err != nil {
		clear(args)
		return nil, true, err
	}
	t := c.db.tables[plan.tableName]
	entry := c.db.pgftsIdx.lookup(plan.tableName, plan.colPath)
	if t == nil || entry == nil || (t.meta != nil && !t.meta.tableCaps().Has(TableCapPopulated)) {
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	if t.collection == nil {
		c.db.mu.RUnlock()
		clear(args)
		return s.newPGFTSCountRows(0), true, nil
	}

	var w *pgftsBP128Worker
	var q *pgfts.TSQuery
	if plan.constQueryValid {
		if !plan.constExactBP128 && !plan.constQuery.Empty() {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		q = &plan.constQuery
	} else if plan.paramOrdinal < 0 {
		// Invalid constant tsquery syntax: let normal path raise the exact error.
		c.db.mu.RUnlock()
		return nil, false, nil
	} else {
		qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
		if !ok {
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		w = pgftsBP128Pool.Get().(*pgftsBP128Worker)
		if !buildPGFTSQueryInto(&w.query, plan.builder, plan.cfg, byteview.String(qBytes)) {
			pgftsBP128Pool.Put(w)
			c.db.mu.RUnlock()
			return nil, false, nil
		}
		q = &w.query
	}
	if q.Empty() {
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		clear(args)
		return s.newPGFTSCountRows(0), true, nil
	}
	if !plan.constQueryValid && !pgfts.SupportsExactBP128Query(q) {
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		return nil, false, nil
	}

	entry.ensureBP128(t)
	entry.mu.RLock()
	bp := entry.bp128
	delta := entry.bp128Delta
	if bp == nil || entry.bp128Stale {
		entry.mu.RUnlock()
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
		entry.mu.RUnlock()
		if w != nil {
			pgftsBP128Pool.Put(w)
		}
		c.db.mu.RUnlock()
		clear(args)
		return s.newPGFTSCountRows(0), true, nil
	}
	if w == nil {
		w = pgftsBP128Pool.Get().(*pgftsBP128Worker)
	}
	var count int64
	var handled bool
	var bpErr error
	if delta != nil && !delta.IsEmpty() {
		count, handled, bpErr = pgfts.CountExactWithDeltaInto(bp, delta, q, &w.bpScratch)
	} else if !entry.bp128HasDead {
		count, handled, bpErr = bp.CountExactInto(q, &w.bpScratch, nil)
	} else {
		count, handled, bpErr = bp.CountExactInto(q, &w.bpScratch, entry.bp128IsDeadLocked)
	}
	if bpErr != nil || !handled {
		entry.mu.RUnlock()
		pgftsBP128Pool.Put(w)
		c.db.mu.RUnlock()
		return nil, false, nil
	}
	entry.mu.RUnlock()
	pgftsBP128Pool.Put(w)
	c.db.mu.RUnlock()
	clear(args)
	return s.newPGFTSCountRows(count), true, nil
}

func (s *stmt) newPGFTSCountRows(count int64) *pgftsCountRows {
	cols := s.query.Columns()
	if len(cols) != 1 {
		cols = pgftsDefaultCountCols
	}
	r := pgftsCountRowsPool.Get().(*pgftsCountRows)
	r.cols = cols
	r.val = count
	r.done = false
	r.closed = false
	return r
}

var pgftsDefaultCountCols = []string{"count"}

func parseTSQueryExprPlan(tableName, colPath string, qExpr *sqlast.ScalarExpr) *pgftsQueryPlan {
	if qExpr == nil {
		return nil
	}
	if qExpr.Kind == sqlast.ScalarLiteral {
		switch qExpr.Value.Kind {
		case sqlast.OperandString:
			return &pgftsQueryPlan{
				tableName:    tableName,
				colPath:      colPath,
				builder:      pgftsBuildRaw,
				cfg:          pgfts.ConfigSimple,
				constText:    qExpr.Value.Text,
				paramOrdinal: -1,
			}
		case sqlast.OperandParam:
			return &pgftsQueryPlan{
				tableName:    tableName,
				colPath:      colPath,
				builder:      pgftsBuildRaw,
				cfg:          pgfts.ConfigSimple,
				paramOrdinal: qExpr.Value.Ordinal,
			}
		}
		return nil
	}
	if qExpr.Kind != sqlast.ScalarFunc {
		return nil
	}
	var bKind pgftsQueryBuilderKind
	switch strings.ToLower(qExpr.Value.Text) {
	case "to_tsquery":
		bKind = pgftsBuildToTSQuery
	case "plainto_tsquery":
		bKind = pgftsBuildPlain
	case "phraseto_tsquery":
		bKind = pgftsBuildPhrase
	case "websearch_to_tsquery":
		bKind = pgftsBuildWebsearch
	default:
		return nil
	}
	cfg := pgfts.ConfigSimple
	var textExpr *sqlast.ScalarExpr
	switch len(qExpr.Whens) {
	case 1:
		textExpr = unwrapScalarCast(qExpr.Whens[0].Result)
	case 2:
		cfgExpr := unwrapScalarCast(qExpr.Whens[0].Result)
		if cfgExpr == nil || cfgExpr.Kind != sqlast.ScalarLiteral || cfgExpr.Value.Kind != sqlast.OperandString {
			return nil
		}
		parsedCfg, err := pgfts.ParseConfig(cfgExpr.Value.Text)
		if err != nil {
			return nil
		}
		cfg = parsedCfg
		textExpr = unwrapScalarCast(qExpr.Whens[1].Result)
	default:
		return nil
	}
	if textExpr == nil || textExpr.Kind != sqlast.ScalarLiteral {
		return nil
	}
	p := &pgftsQueryPlan{
		tableName:    tableName,
		colPath:      colPath,
		builder:      bKind,
		cfg:          cfg,
		paramOrdinal: -1,
	}
	switch textExpr.Value.Kind {
	case sqlast.OperandString:
		p.constText = textExpr.Value.Text
	case sqlast.OperandParam:
		p.paramOrdinal = textExpr.Value.Ordinal
	default:
		return nil
	}
	return p
}

// searchTopKBM25Locked evaluates exact Okapi BM25 top-K scoring over q using
// Block-Max WAND (BP128BMWIndex, 0.008 B/posting bounds) whenever the base
// BP128Index has no live delta overlay or pending base tombstones, and merges
// live BP128DeltaOverlay inserts/updates/deletes cleanly with exact live BM25
// stats without ever reviving tin.Index.
//
// Caller must hold e.mu.RLock() (or e.mu.Lock()).
// Warm calls reusing dst and w execute with 0 B/op, 0 allocs/op.
// countBP128Exact returns the exact live count of documents matching q using
// BP128Index and any active BP128DeltaOverlay without reviving tin.Index.
// Caller must hold db.mu.RLock() so entry remains consistent with table snapshots.
func (e *pgftsIndexEntry) countBP128Exact(t *table, q *pgfts.TSQuery) (int64, bool) {
	if e == nil || q == nil || q.Empty() || !pgfts.SupportsExactBP128Query(q) {
		return 0, false
	}
	e.ensureBP128(t)
	e.mu.RLock()
	bp := e.bp128
	delta := e.bp128Delta
	if bp == nil || e.bp128Stale {
		e.mu.RUnlock()
		return 0, false
	}
	if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
		e.mu.RUnlock()
		return 0, true
	}
	w := pgftsBP128Pool.Get().(*pgftsBP128Worker)
	var count int64
	var handled bool
	var bpErr error
	if delta != nil && !delta.IsEmpty() {
		count, handled, bpErr = pgfts.CountExactWithDeltaInto(bp, delta, q, &w.bpScratch)
	} else if !e.bp128HasDead {
		count, handled, bpErr = bp.CountExactInto(q, &w.bpScratch, nil)
	} else {
		count, handled, bpErr = bp.CountExactInto(q, &w.bpScratch, e.bp128IsDeadLocked)
	}
	pgftsBP128Pool.Put(w)
	e.mu.RUnlock()
	if bpErr != nil || !handled {
		return 0, false
	}
	return count, true
}

// collectBP128MatchKeys appends the primary keys of all live documents matching
// q from BP128Index and any active BP128DeltaOverlay without reviving tin.Index.
// Caller must hold db.mu.RLock() so keys remain consistent with table snapshots.
func (e *pgftsIndexEntry) collectBP128MatchKeys(t *table, q *pgfts.TSQuery, dst []string) ([]string, bool) {
	if e == nil || q == nil || q.Empty() || !pgfts.SupportsExactBP128Query(q) {
		return dst[:0], false
	}
	e.ensureBP128(t)
	e.mu.RLock()
	bp := e.bp128
	delta := e.bp128Delta
	if bp == nil || e.bp128Stale {
		e.mu.RUnlock()
		return dst[:0], false
	}
	if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
		e.mu.RUnlock()
		return dst[:0], true
	}
	hasDelta := delta != nil && !delta.IsEmpty()
	w := pgftsBP128Pool.Get().(*pgftsBP128Worker)
	hits, handled, _, bpErr := e.searchTopKBM25Locked(q, bp.NumDocs()+delta.DeltaDocs(), w.hits[:0], w)
	w.hits = hits
	if bpErr != nil || !handled {
		pgftsBP128Pool.Put(w)
		e.mu.RUnlock()
		return dst[:0], false
	}
	out := dst[:0]
	baseDocs := uint32(bp.NumDocs())
	for i := range hits {
		bpID := hits[i].DocID
		if bpID < baseDocs && e.bp128IsDeadLocked(bpID) {
			continue
		}
		var docID uint64
		if len(e.bp128DocIDs) == 0 {
			docID = uint64(bpID) + 1
		} else if int(bpID) < len(e.bp128DocIDs) {
			docID = uint64(e.bp128DocIDs[bpID])
		} else {
			continue
		}
		k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
		if len(k) == 0 {
			continue
		}
		out = append(out, string(k))
	}
	_ = hasDelta
	pgftsBP128Pool.Put(w)
	e.mu.RUnlock()
	return out, true
}

func (e *pgftsIndexEntry) searchTopKBM25Locked(
	q *pgfts.TSQuery,
	k int,
	dst []pgfts.BM25Hit,
	w *pgftsBP128Worker,
) (hits []pgfts.BM25Hit, handled bool, usedBMW bool, err error) {
	bp := e.bp128
	if bp == nil || e.bp128Stale || k <= 0 {
		return dst[:0], false, false, nil
	}
	delta := e.bp128Delta
	hasDelta := delta != nil && !delta.IsEmpty()
	if !hasDelta && len(e.bp128Dead) == 0 && e.bp128BMW != nil {
		hits, handled, err = e.bp128BMW.SearchTSQueryBMWInto(q, k, dst, &w.bmwScratch)
		if err != nil {
			return dst[:0], false, false, err
		}
		if handled {
			return hits, true, true, nil
		}
	}
	if hasDelta {
		hits, handled, err = pgfts.SearchBM25ExactWithDeltaInto(bp, delta, q, k, dst, &w.bpScratch)
		return hits, handled, false, err
	}
	hits, handled, err = bp.SearchBM25ExactInto(q, k, dst, &w.bpScratch)
	return hits, handled, false, err
}

func (c *conn) pgftsQuerySource(
	ctx context.Context,
	plan *pgftsQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.pgftsIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.pgftsIdx.lookup(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	sc := c.ensureSidecars()

	var q *pgfts.TSQuery
	var tinql []byte
	if plan.constQueryValid {
		q = &plan.constQuery
		tinql = plan.constTINQL
	} else {
		qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
		if !ok {
			return query.Source{}, false, nil
		}
		if !buildPGFTSQueryInto(&sc.pgftsQuery, plan.builder, plan.cfg, byteview.String(qBytes)) {
			return query.Source{}, false, nil
		}
		q = &sc.pgftsQuery
	}
	if q.Empty() {
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}

	entry.ensureBP128(t)
	exactBP := plan.constExactBP128
	if !plan.constQueryValid {
		exactBP = pgfts.SupportsExactBP128Query(q)
	}

	entry.mu.RLock()
	docIDs := sc.docIDs[:0]
	bpUsed := false
	if exactBP && entry.bp128 != nil && !entry.bp128Stale {
		bp := entry.bp128
		delta := entry.bp128Delta
		hasDelta := delta != nil && !delta.IsEmpty()
		if bp.NumDocs() == 0 && delta.LiveDeltaDocs() == 0 {
			entry.mu.RUnlock()
			return query.FromSnapshot(store.Snapshot{}), true, nil
		}
		w := pgftsBP128Pool.Get().(*pgftsBP128Worker)
		var hits []pgfts.BM25Hit
		var handled bool
		var bpErr error
		hits, handled, _, bpErr = entry.searchTopKBM25Locked(q, bp.NumDocs()+delta.DeltaDocs(), w.hits[:0], w)
		w.hits = hits
		if bpErr == nil && handled {
			bpUsed = true
			for i := range hits {
				bpID := hits[i].DocID
				if !hasDelta && entry.bp128IsDeadLocked(bpID) {
					continue
				}
				var docID uint64
				if len(entry.bp128DocIDs) == 0 {
					docID = uint64(bpID) + 1
				} else if int(bpID) < len(entry.bp128DocIDs) {
					docID = uint64(entry.bp128DocIDs[bpID])
				} else {
					continue
				}
				docIDs = append(docIDs, docID)
			}
		}
		pgftsBP128Pool.Put(w)
		if bpUsed {
			if len(docIDs) == 0 {
				sc.docIDs = docIDs
				entry.mu.RUnlock()
				return query.FromSnapshot(store.Snapshot{}), true, nil
			}
			if len(docIDs) > 1 {
				slices.Sort(docIDs)
			}
		}
	}

	if !bpUsed {
		if !plan.constQueryValid {
			tinql, _ = pgfts.CompileToTINQLInto(sc.pgftsTINQL[:0], q)
			sc.pgftsTINQL = tinql
		}
		if len(tinql) == 0 || (len(tinql) == 1 && tinql[0] == '*') {
			// Unselective match-all fallback: let full scan run directly.
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		idx := entry.idx
		var tinIDs []tin.DocID
		if idx == nil {
			entry.mu.RUnlock()
			entry.mu.Lock()
			entry.ensureTINLoadedLocked(t)
			idx = entry.idx
			if idx == nil {
				entry.mu.Unlock()
				return query.Source{}, false, nil
			}
			parsedTIN, err := idx.ParseTINQL(byteview.String(tinql))
			if err != nil {
				entry.mu.Unlock()
				return query.Source{}, false, nil
			}
			tinIDs = idx.Match(parsedTIN, sc.tinDocIDs[:0])
			entry.mu.Unlock()
			entry.mu.RLock()
		} else {
			parsedTIN, err := idx.ParseTINQL(byteview.String(tinql))
			if err != nil {
				entry.mu.RUnlock()
				return query.Source{}, false, nil
			}
			tinIDs = idx.Match(parsedTIN, sc.tinDocIDs[:0])
		}
		sc.tinDocIDs = tinIDs
		if len(tinIDs) == 0 {
			entry.mu.RUnlock()
			return query.FromSnapshot(store.Snapshot{}), true, nil
		}
		for _, id := range tinIDs {
			docIDs = append(docIDs, uint64(id))
		}
	}
	sc.docIDs = docIDs

	if t.collection == nil && snap == nil {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	var ownSnap bool
	if snap == nil {
		if err := t.collection.SnapshotInto(&sc.snap); err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, err
		}
		snap = &sc.snap
		ownSnap = true
	}
	if ownSnap {
		defer sc.snap.Close()
	}
	src, err := c.materializeDocIDSlabToSegment(ctx, t, snap, entry.docIDToKey, entry.docIDDead, docIDs)
	entry.mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
}
