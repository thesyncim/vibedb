//go:build !noext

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
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/rangeidx"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

const rangeCatalogSidecarFilename = "range_indexes.json"

var rangeMapMagic = [8]byte{'V', 'R', 'M', 'A', 'P', '0', '0', '1'}

// sentinelEqualityRange is stored in PartitionedRangeIndex for pure-equality
// EXCLUDE USING gist (col1 WITH =, col2 WITH =) constraints so any duplicate
// partition key triggers a range overlap exclusion conflict.
var sentinelEqualityRange = rangeidx.DateRange{Lower: 0, Upper: 1}

type rangeIndexMeta struct {
	Kind             string   `json:"kind"` // "exclude" or "gist"
	Table            string   `json:"table"`
	Name             string   `json:"name"`
	PartitionColumns []string `json:"partition_columns,omitempty"` // WITH = pointers
	RangeColumn      string   `json:"range_column,omitempty"`      // WITH && or gist column pointer
	WhereSQL         string   `json:"where_sql,omitempty"`
	FileBase         string   `json:"file_base"`
}

type rangeCatalogFile struct {
	Version int              `json:"version"`
	Indexes []rangeIndexMeta `json:"indexes,omitempty"`
}

type rangeIndexEntry struct {
	mu            sync.RWMutex
	meta          rangeIndexMeta
	vrngPath      string
	mapPath       string
	partPtrs      []vibejson.CompiledPointer
	rangePtr      vibejson.CompiledPointer
	hasRangePtr   bool
	wherePool     *compiledStmtPool
	rangeIdx      *rangeidx.RangeIndex
	partIdx       *rangeidx.PartitionedRangeIndex
	nextDocID     uint64
	docIDToKey    *bytemap.OrderedSlab // 1-based docID -> storage key (pointer-free)
	docIDDead     []uint64
	partSlab      *bytemap.OrderedSlab
	docPartSlot   []int32 // 1-based docID -> partSlab index + 1 (0 = empty)
	partDeadBytes int
	keyMap        *bytemap.Table[uint64]
	partBuf       []byte
	strBuf        []byte
	overlapBuf    []uint64
	dirty         bool
	dirtyOps      int
}

type rangeRegistrySnap struct {
	byName          map[string]*rangeIndexEntry
	byTable         map[string][]*rangeIndexEntry
	excludesByTable map[string][]*rangeIndexEntry
	gistByTable     map[string][]*rangeIndexEntry
}

type rangeRegistry struct {
	mu              sync.RWMutex
	snap            atomic.Pointer[rangeRegistrySnap]
	byName          map[string]*rangeIndexEntry
	byTable         map[string][]*rangeIndexEntry
	excludesByTable map[string][]*rangeIndexEntry
	gistByTable     map[string][]*rangeIndexEntry
}

func cloneRangeSliceMap(src map[string][]*rangeIndexEntry) map[string][]*rangeIndexEntry {
	if len(src) == 0 {
		return nil
	}
	dst := make(map[string][]*rangeIndexEntry, len(src))
	for k, v := range src {
		cp := make([]*rangeIndexEntry, len(v))
		copy(cp, v)
		dst[k] = cp[:len(cp):len(cp)]
	}
	return dst
}

func (r *rangeRegistry) publishLocked() {
	if len(r.byName) == 0 {
		r.snap.Store(nil)
		return
	}
	byName := make(map[string]*rangeIndexEntry, len(r.byName))
	for k, v := range r.byName {
		byName[k] = v
	}
	r.snap.Store(&rangeRegistrySnap{
		byName:          byName,
		byTable:         cloneRangeSliceMap(r.byTable),
		excludesByTable: cloneRangeSliceMap(r.excludesByTable),
		gistByTable:     cloneRangeSliceMap(r.gistByTable),
	})
}

func newRangeRegistry() *rangeRegistry {
	return &rangeRegistry{
		byName:          make(map[string]*rangeIndexEntry),
		byTable:         make(map[string][]*rangeIndexEntry),
		excludesByTable: make(map[string][]*rangeIndexEntry),
		gistByTable:     make(map[string][]*rangeIndexEntry),
	}
}

func (r *rangeRegistry) hasIndexName(name string) bool {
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

func (r *rangeRegistry) hasTableEntries(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.byTable[tableName]) > 0
}

func (r *rangeRegistry) hasExcludes(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.excludesByTable[tableName]) > 0
}

func (r *rangeRegistry) tableEntries(tableName string) []*rangeIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.byTable[tableName]
}

func (r *rangeRegistry) tableExcludes(tableName string) []*rangeIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.excludesByTable[tableName]
}

func (r *rangeRegistry) lookupGiST(tableName, colPath string) *rangeIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	for _, e := range snap.gistByTable[tableName] {
		if e.meta.RangeColumn == colPath {
			return e
		}
	}
	return nil
}

func (r *rangeRegistry) addEntry(e *rangeIndexEntry) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := rangeRegistryKey(e.meta)
	r.byName[key] = e
	r.byTable[e.meta.Table] = append(r.byTable[e.meta.Table], e)
	if e.meta.Kind == "exclude" {
		r.excludesByTable[e.meta.Table] = append(r.excludesByTable[e.meta.Table], e)
	} else {
		r.gistByTable[e.meta.Table] = append(r.gistByTable[e.meta.Table], e)
	}
	r.publishLocked()
}

func rangeRegistryKey(m rangeIndexMeta) string {
	if m.Kind == "exclude" {
		return m.Table + "\x00exclude\x00" + m.Name
	}
	return m.Name
}

func (r *rangeRegistry) removeByKey(key string) *rangeIndexEntry {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.byName[key]
	if !ok {
		return nil
	}
	delete(r.byName, key)
	removeFromSlice := func(m map[string][]*rangeIndexEntry) {
		list := m[e.meta.Table]
		for i := range list {
			if list[i] == e {
				list = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(list) == 0 {
			delete(m, e.meta.Table)
		} else {
			m[e.meta.Table] = list
		}
	}
	removeFromSlice(r.byTable)
	if e.meta.Kind == "exclude" {
		removeFromSlice(r.excludesByTable)
	} else {
		removeFromSlice(r.gistByTable)
	}
	r.publishLocked()
	return e
}

func (r *rangeRegistry) snapshotMetas() []rangeIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.byName) == 0 {
		return nil
	}
	out := make([]rangeIndexMeta, 0, len(r.byName))
	for _, e := range r.byName {
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b rangeIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (d *database) rangeCatalogPath() string {
	return filepath.Join(d.dataDir, rangeCatalogSidecarFilename)
}

func (d *database) persistRangeCatalogLocked() error {
	if d.rangeIdx == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create directory for range index catalog: %w", err)
	}
	payload, err := json.Marshal(rangeCatalogFile{
		Version: 1,
		Indexes: d.rangeIdx.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode range index catalog: %w", err)
	}
	return atomicWriteFile(d.rangeCatalogPath(), payload, d.directorySync)
}

func newRangeIndexEntry(dataDir string, meta rangeIndexMeta, table *tableMeta) (*rangeIndexEntry, error) {
	partPtrs := make([]vibejson.CompiledPointer, len(meta.PartitionColumns))
	for i, col := range meta.PartitionColumns {
		ptr, err := vibejson.CompilePointer(col)
		if err != nil {
			return nil, fmt.Errorf("vibedb: invalid range partition column %q: %w", col, err)
		}
		partPtrs[i] = ptr
	}
	var rangePtr vibejson.CompiledPointer
	hasRangePtr := false
	if meta.RangeColumn != "" {
		ptr, err := vibejson.CompilePointer(meta.RangeColumn)
		if err != nil {
			return nil, fmt.Errorf("vibedb: invalid range column %q: %w", meta.RangeColumn, err)
		}
		rangePtr = ptr
		hasRangePtr = true
	}
	var wherePool *compiledStmtPool
	if strings.TrimSpace(meta.WhereSQL) != "" {
		wherePool = &compiledStmtPool{}
		initCompiledStmtPool(wherePool, "SELECT ("+meta.WhereSQL+") FROM _exclude_where", table)
	}
	e := &rangeIndexEntry{
		meta:        meta,
		vrngPath:    filepath.Join(dataDir, meta.FileBase+".vrng"),
		mapPath:     filepath.Join(dataDir, meta.FileBase+".vrmap"),
		partPtrs:    partPtrs,
		rangePtr:    rangePtr,
		hasRangePtr: hasRangePtr,
		wherePool:   wherePool,
		docIDToKey:  newDocIDKeySlab(1, 0),
		partSlab:    bytemap.NewOrderedSlab(0, 0),
		docPartSlot: make([]int32, 1),
		keyMap:      bytemap.NewTable[uint64](0),
	}
	if meta.Kind == "exclude" {
		e.partIdx = rangeidx.NewPartitionedRangeIndex()
	} else {
		e.rangeIdx = rangeidx.NewRangeIndex()
	}
	return e, nil
}

func (e *rangeIndexEntry) resetPartStorage() {
	if e.partSlab == nil {
		e.partSlab = bytemap.NewOrderedSlab(0, 0)
	} else {
		e.partSlab.Reset()
	}
	e.docPartSlot = make([]int32, 1)
	e.partDeadBytes = 0
}

func (e *rangeIndexEntry) getDocPart(docID uint64) []byte {
	if int(docID) >= len(e.docPartSlot) {
		return nil
	}
	slot := e.docPartSlot[docID]
	if slot <= 0 {
		return nil
	}
	return e.partSlab.Get(int(slot - 1))
}

func (e *rangeIndexEntry) compactPartStorageLocked() {
	next := bytemap.NewOrderedSlab(len(e.docPartSlot), max(e.partSlab.Bytes()-e.partDeadBytes, 64))
	for docID := 1; docID < len(e.docPartSlot); docID++ {
		slot := e.docPartSlot[docID]
		if slot <= 0 {
			continue
		}
		pk := e.partSlab.Get(int(slot - 1))
		newIdx := next.Len()
		next.Append(pk)
		e.docPartSlot[docID] = int32(newIdx + 1)
	}
	e.partSlab = next
	e.partDeadBytes = 0
}

func (e *rangeIndexEntry) setDocPart(docID uint64, partKey []byte) {
	for uint64(len(e.docPartSlot)) <= docID {
		e.docPartSlot = append(e.docPartSlot, 0)
	}
	if prev := e.docPartSlot[docID]; prev > 0 {
		e.partDeadBytes += len(e.partSlab.Get(int(prev - 1)))
	}
	if len(partKey) == 0 {
		e.docPartSlot[docID] = 0
		return
	}
	if e.partSlab == nil {
		e.partSlab = bytemap.NewOrderedSlab(16, 256)
	} else if e.partDeadBytes > e.partSlab.Bytes()/2 && e.partDeadBytes >= 4096 {
		e.compactPartStorageLocked()
	}
	slot := e.partSlab.Len()
	e.partSlab.Append(partKey)
	e.docPartSlot[docID] = int32(slot + 1)
}

func (e *rangeIndexEntry) saveMapV1Locked(tableGen uint64, syncDirFn func(string) error) error {
	totalKeyBytes := 0
	e.keyMap.Iterate(func(k []byte, _ uint64) bool {
		totalKeyBytes += len(k)
		return true
	})
	const headerSize = 8 + 4 + 8 + 8 + 4
	bodySize := headerSize + e.keyMap.Len()*(8+4) + totalKeyBytes
	buf := make([]byte, bodySize+sha256.Size)
	copy(buf[0:8], rangeMapMagic[:])
	binary.LittleEndian.PutUint32(buf[8:12], 1)
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], e.nextDocID)
	off := headerSize
	written := uint32(0)
	if e.docIDToKey != nil {
		n := uint64(e.docIDToKey.Len())
		for docID := uint64(1); docID < n; docID++ {
			k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
			if len(k) == 0 {
				continue
			}
			if cur, ok := e.keyMap.Get(k); !ok || cur != docID {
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
	sum := sha256Sum(buf[:off])
	copy(buf[off:], sum[:])
	return atomicWriteFile(e.mapPath, buf, syncDirFn)
}

// saveMapWithPartsLocked persists docID <-> storageKey (and partitionKey for
// exclude entries) alongside the .vrng binary sidecar.
func (e *rangeIndexEntry) saveMapLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.meta.Kind != "exclude" {
		return e.saveMapV1Locked(tableGen, syncDirFn)
	}
	// For exclude entries, store (docID, key, partKey) per live doc.
	totalBytes := 0
	var docCount uint64
	if e.docIDToKey != nil {
		docCount = uint64(e.docIDToKey.Len())
	}
	for docID := uint64(1); docID < docCount; docID++ {
		k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
		if len(k) == 0 {
			continue
		}
		if cur, ok := e.keyMap.Get(k); !ok || cur != docID {
			continue
		}
		pk := e.getDocPart(docID)
		totalBytes += 8 + 4 + len(k) + 4 + len(pk)
	}
	const headerSize = 8 + 4 + 8 + 8 + 4
	buf := make([]byte, headerSize+totalBytes+32)
	copy(buf[0:8], rangeMapMagic[:])
	binary.LittleEndian.PutUint32(buf[8:12], 2) // v2 includes partKey
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], e.nextDocID)
	off := headerSize
	written := uint32(0)
	for docID := uint64(1); docID < docCount; docID++ {
		k := docIDSlabKey(e.docIDToKey, e.docIDDead, docID)
		if len(k) == 0 {
			continue
		}
		if cur, ok := e.keyMap.Get(k); !ok || cur != docID {
			continue
		}
		pk := e.getDocPart(docID)
		binary.LittleEndian.PutUint64(buf[off:off+8], docID)
		off += 8
		binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(k)))
		off += 4
		copy(buf[off:off+len(k)], k)
		off += len(k)
		binary.LittleEndian.PutUint32(buf[off:off+4], uint32(len(pk)))
		off += 4
		copy(buf[off:off+len(pk)], pk)
		off += len(pk)
		written++
	}
	binary.LittleEndian.PutUint32(buf[28:32], written)
	buf = buf[:off+32]
	sum := sha256Sum(buf[:off])
	copy(buf[off:], sum[:])
	return atomicWriteFile(e.mapPath, buf, syncDirFn)
}

func loadRangeExcludeMapFile(path string) (tableGen, nextDocID uint64, docIDToKey *bytemap.OrderedSlab, partSlab *bytemap.OrderedSlab, docPartSlot []int32, keyMap *bytemap.Table[uint64], err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, nil, nil, nil, nil, err
	}
	const minSize = 32 + 32
	if len(raw) < minSize {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map file")
	}
	payloadEnd := len(raw) - 32
	sum := sha256Sum(raw[:payloadEnd])
	if !bytes.Equal(sum[:], raw[payloadEnd:]) || !bytes.Equal(raw[0:8], rangeMapMagic[:]) {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: invalid range exclude map file")
	}
	if binary.LittleEndian.Uint32(raw[8:12]) != 2 {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: unsupported range exclude map version")
	}
	tableGen = binary.LittleEndian.Uint64(raw[12:20])
	nextDocID = binary.LittleEndian.Uint64(raw[20:28])
	count := binary.LittleEndian.Uint32(raw[28:32])
	if nextDocID > 1<<28 {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: range exclude map nextDocID exceeds bounds")
	}
	totalKeyBytes := 0
	sorted := true
	prevID := uint64(0)
	off := 32
	for i := uint32(0); i < count; i++ {
		if off+12 > payloadEnd {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map entry")
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || off+klen+4 > payloadEnd {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map key")
		}
		off += klen
		plen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if plen < 0 || off+plen > payloadEnd {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: truncated range exclude map partKey")
		}
		off += plen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, nil, nil, errors.New("vibedb: range exclude map docID out of range")
		}
		if docID <= prevID {
			sorted = false
		}
		prevID = docID
		totalKeyBytes += klen
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, nil, nil, errors.New("vibedb: trailing bytes in range exclude map")
	}
	docIDToKey = newDocIDKeySlab(int(nextDocID)+1, totalKeyBytes)
	partSlab = bytemap.NewOrderedSlab(int(count), int(count)*16)
	docPartSlot = make([]int32, nextDocID+1)
	keyMap = bytemap.NewTable[uint64](int(count))
	if sorted {
		off = 32
		for i := uint32(0); i < count; i++ {
			docID := binary.LittleEndian.Uint64(raw[off : off+8])
			off += 8
			klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
			off += 4
			kb := raw[off : off+klen]
			off += klen
			plen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
			off += 4
			pkb := raw[off : off+plen]
			off += plen
			for uint64(docIDToKey.Len()) < docID {
				docIDToKey.Append(nil)
			}
			docIDToKey.Append(kb)
			if plen > 0 {
				slot := partSlab.Len()
				partSlab.Append(pkb)
				docPartSlot[docID] = int32(slot + 1)
			}
			keyMap.Put(kb, docID)
		}
		for uint64(docIDToKey.Len()) <= nextDocID {
			docIDToKey.Append(nil)
		}
		return tableGen, nextDocID, docIDToKey, partSlab, docPartSlot, keyMap, nil
	}
	type exclSpan struct {
		kOff, kLen uint32
		pOff, pLen uint32
	}
	spans := make([]exclSpan, nextDocID+1)
	off = 32
	for i := uint32(0); i < count; i++ {
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := uint32(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		kOff := uint32(off)
		off += int(klen)
		plen := uint32(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		pOff := uint32(off)
		off += int(plen)
		spans[docID] = exclSpan{kOff: kOff, kLen: klen, pOff: pOff, pLen: plen}
	}
	for docID := uint64(1); docID <= nextDocID; docID++ {
		sp := spans[docID]
		if sp.kLen == 0 {
			docIDToKey.Append(nil)
			continue
		}
		kb := raw[sp.kOff : sp.kOff+sp.kLen]
		docIDToKey.Append(kb)
		if sp.pLen > 0 {
			slot := partSlab.Len()
			partSlab.Append(raw[sp.pOff : sp.pOff+sp.pLen])
			docPartSlot[docID] = int32(slot + 1)
		}
		keyMap.Put(kb, docID)
	}
	return tableGen, nextDocID, docIDToKey, partSlab, docPartSlot, keyMap, nil
}

func sha256Sum(b []byte) [32]byte {
	return sha256.Sum256(b)
}

func (e *rangeIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.meta.Kind == "exclude" {
		if e.partIdx != nil {
			if err := e.partIdx.SaveToFile(e.vrngPath); err != nil {
				return fmt.Errorf("vibedb: save EXCLUDE range index %q: %w", e.meta.Name, err)
			}
		}
	} else {
		if e.rangeIdx != nil {
			if err := e.rangeIdx.SaveToFile(e.vrngPath); err != nil {
				return fmt.Errorf("vibedb: save GiST range index %q: %w", e.meta.Name, err)
			}
		}
	}
	if err := e.saveMapLocked(tableGen, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save range map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) rangeRegistryLocked() (*rangeRegistry, error) {
	if d.rangeIdx != nil {
		return d.rangeIdx, nil
	}
	reg := newRangeRegistry()
	d.rangeIdx = reg

	raw, err := os.ReadFile(d.rangeCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read range index catalog: %w", err)
	}
	var cat rangeCatalogFile
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("vibedb: decode range index catalog: %w", err)
	}
	pruned := false
	for _, meta := range cat.Indexes {
		t, exists := d.tables[meta.Table]
		if !exists {
			pruned = true
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vrng"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vrmap"))
			continue
		}
		entry, err := newRangeIndexEntry(d.dataDir, meta, t.meta)
		if err != nil {
			return nil, err
		}
		var tableGen uint64
		if t.collection != nil {
			tableGen = t.collection.Generation()
		}
		loaded := false
		if meta.Kind == "exclude" {
			mapGen, nextID, idToKey, partSlab, docPartSlot, keyMap, mErr := loadRangeExcludeMapFile(entry.mapPath)
			if mErr == nil && mapGen == tableGen {
				if idx, oErr := rangeidx.OpenPartitionedRangeIndex(entry.vrngPath); oErr == nil {
					entry.partIdx = idx
					entry.nextDocID = nextID
					entry.docIDToKey = idToKey
					entry.partSlab = partSlab
					entry.docPartSlot = docPartSlot
					entry.keyMap = keyMap
					loaded = true
				}
			}
		} else {
			mapGen, nextID, idToKey, idDead, mErr := loadSidecarMapSlab(entry.mapPath, rangeMapMagic)
			if mErr == nil && mapGen == tableGen {
				if idx, oErr := rangeidx.OpenRangeIndex(entry.vrngPath); oErr == nil {
					entry.rangeIdx = idx
					entry.nextDocID = nextID
					entry.docIDToKey = idToKey
					entry.docIDDead = idDead
					n := idToKey.Len()
					km := bytemap.NewTable[uint64](n)
					for i := 1; i < n; i++ {
						if k := docIDSlabKey(idToKey, idDead, uint64(i)); len(k) > 0 {
							km.Put(k, uint64(i))
						}
					}
					entry.keyMap = km
					loaded = true
				}
			}
		}
		if !loaded {
			if err := d.rebuildRangeEntryLocked(entry, t); err != nil {
				return nil, err
			}
			_ = entry.persistLocked(tableGen, d.directorySync)
		}
		reg.addEntry(entry)
	}
	if pruned {
		_ = d.persistRangeCatalogLocked()
	}
	return reg, nil
}

// appendExcludePartitionKey encodes all WITH = partition columns of doc into a
// canonical length-framed key in dst[:0]. Returns (dst, false, nil) if any
// partition column is NULL or absent (PostgreSQL NULL never triggers EXCLUDE).
func appendExcludePartitionKey(dst []byte, doc []byte, ptrs []vibejson.CompiledPointer) ([]byte, bool, error) {
	out := dst[:0]
	for _, ptr := range ptrs {
		val, found, err := ptr.GetRaw(doc)
		if err != nil {
			return out[:0], false, err
		}
		if !found || val.IsNull() {
			return out[:0], false, nil
		}
		raw := val.Bytes()
		kind := byte(val.Kind())
		out = append(out, kind)
		var lenBuf [4]byte
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(raw)))
		out = append(out, lenBuf[:]...)
		out = append(out, raw...)
	}
	return out, true, nil
}

func evalRangeWhere(pool *compiledStmtPool, doc []byte) (bool, error) {
	if pool == nil {
		return true, nil
	}
	r, err := pool.acquire()
	if err != nil {
		return false, err
	}
	defer pool.release(r)
	r.rawSrc.Bind(doc)
	cursor, err := r.stmt.RunInto(&r.exec, query.FromValidatedRaw(&r.rawSrc), nil)
	if err != nil {
		return false, err
	}
	if !cursor.Next() {
		return false, nil
	}
	b, ok := cursor.Cell(0).Bool()
	return ok && b, nil
}

// extractRangeTuple extracts (partKey, dateRange, include) for an exclude or
// gist range entry. include==false means the row is NULL/empty/filtered-out.
func extractRangeTuple(e *rangeIndexEntry, doc []byte) (partKey []byte, dr rangeidx.DateRange, include bool, err error) {
	if e.wherePool != nil {
		ok, wErr := evalRangeWhere(e.wherePool, doc)
		if wErr != nil || !ok {
			return nil, rangeidx.EmptyRange, false, wErr
		}
	}
	if e.meta.Kind == "exclude" && len(e.partPtrs) > 0 {
		var hasPart bool
		e.partBuf, hasPart, err = appendExcludePartitionKey(e.partBuf, doc, e.partPtrs)
		if err != nil || !hasPart {
			return nil, rangeidx.EmptyRange, false, err
		}
		partKey = e.partBuf
	}
	if !e.hasRangePtr {
		return partKey, sentinelEqualityRange, true, nil
	}
	var hasStr bool
	e.strBuf, hasStr, err = extractJSONStringBytes(e.rangePtr, doc, e.strBuf)
	if err != nil || !hasStr {
		return nil, rangeidx.EmptyRange, false, err
	}
	dr, err = rangeidx.ParseDateRange(e.strBuf)
	if err != nil {
		return nil, rangeidx.EmptyRange, false, err
	}
	if dr.IsEmpty() {
		return nil, rangeidx.EmptyRange, false, nil
	}
	return partKey, dr, true, nil
}

func (d *database) rebuildRangeEntryLocked(e *rangeIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.nextDocID = 0
	e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
	e.docIDDead = e.docIDDead[:0]
	e.resetPartStorage()
	e.keyMap.Reset()
	if e.meta.Kind == "exclude" {
		e.partIdx = rangeidx.NewPartitionedRangeIndex()
	} else {
		e.rangeIdx = rangeidx.NewRangeIndex()
	}
	if t == nil || t.collection == nil {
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
	return rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		partKey, dr, include, err := extractRangeTuple(e, doc)
		if err != nil {
			if e.meta.Kind == "gist" {
				return nil // ignore malformed rows in non-constraint GiST index
			}
			return err
		}
		if !include {
			return nil
		}
		e.nextDocID++
		docID := e.nextDocID
		e.docIDToKey.Append(key)
		e.keyMap.Put(key, docID)
		if e.meta.Kind == "exclude" {
			e.setDocPart(docID, partKey)
			if err := e.partIdx.InsertChecked(partKey, docID, dr); err != nil {
				return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
			}
		} else {
			e.rangeIdx.Insert(docID, dr)
		}
		return nil
	})
}

// --- CREATE TABLE / ALTER TABLE EXCLUDE Registration -------------------------

func buildExcludeMeta(tableName string, def sqlast.ExcludeConstraintDef, existing []*rangeIndexEntry) (rangeIndexMeta, error) {
	var partCols []string
	var rangeCol string
	for _, el := range def.Elements {
		if el.Path == nil || len(el.Path.Segments) == 0 {
			return rangeIndexMeta{}, errors.New("vibedb: EXCLUDE element requires a column path")
		}
		ptr := string(el.Path.AppendPointer(nil))
		switch el.Operator {
		case "=":
			partCols = append(partCols, ptr)
		case "&&":
			if rangeCol != "" {
				return rangeIndexMeta{}, errors.New("vibedb: EXCLUDE USING gist supports at most one range overlap (&&) column")
			}
			rangeCol = ptr
		default:
			// Treat additional scalar operators as partition equality keys unless unsupported.
			partCols = append(partCols, ptr)
		}
	}
	if len(partCols) == 0 && rangeCol == "" {
		return rangeIndexMeta{}, errors.New("vibedb: EXCLUDE constraint requires at least one element")
	}
	name := def.Name
	if name == "" {
		base := tableName + "_excl"
		name = base
		for suffix := 1; ; suffix++ {
			collision := false
			for _, ex := range existing {
				if ex.meta.Name == name {
					collision = true
					break
				}
			}
			if !collision {
				break
			}
			name = fmt.Sprintf("%s%d", base, suffix)
		}
	}
	return rangeIndexMeta{
		Kind:             "exclude",
		Table:            tableName,
		Name:             name,
		PartitionColumns: partCols,
		RangeColumn:      rangeCol,
		WhereSQL:         def.WhereSQL,
		FileBase:         sidecarFileBase("rngexcl", tableName, name),
	}, nil
}

func (d *database) registerTableExcludeConstraintsLocked(tableName string, t *table, defs []sqlast.ExcludeConstraintDef) error {
	if len(defs) == 0 {
		return nil
	}
	reg, err := d.rangeRegistryLocked()
	if err != nil {
		return err
	}
	var added []*rangeIndexEntry
	for _, def := range defs {
		existing := reg.tableExcludes(tableName)
		meta, err := buildExcludeMeta(tableName, def, existing)
		if err != nil {
			for _, a := range added {
				reg.removeByKey(rangeRegistryKey(a.meta))
			}
			return err
		}
		entry, err := newRangeIndexEntry(d.dataDir, meta, t.meta)
		if err != nil {
			for _, a := range added {
				reg.removeByKey(rangeRegistryKey(a.meta))
			}
			return err
		}
		if t != nil && t.collection != nil {
			if err := d.rebuildRangeEntryLocked(entry, t); err != nil {
				for _, a := range added {
					reg.removeByKey(rangeRegistryKey(a.meta))
				}
				return err
			}
		}
		var tableGen uint64
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		if err := entry.persistLocked(tableGen, d.directorySync); err != nil {
			for _, a := range added {
				reg.removeByKey(rangeRegistryKey(a.meta))
			}
			return err
		}
		reg.addEntry(entry)
		added = append(added, entry)
	}
	return d.persistRangeCatalogLocked()
}

func (d *database) dropExcludeConstraintLocked(tableName, constraintName string) (bool, error) {
	if d.rangeIdx == nil || constraintName == "" {
		return false, nil
	}
	key := tableName + "\x00exclude\x00" + constraintName
	removed := d.rangeIdx.removeByKey(key)
	if removed == nil {
		return false, nil
	}
	if err := d.persistRangeCatalogLocked(); err != nil {
		d.rangeIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vrngPath)
	_ = os.Remove(removed.mapPath)
	return true, nil
}

// --- Write-Time Exclusion Enforcement (SQLSTATE 23P01) -----------------------

type stagedExcludeCheck struct {
	partSlot int
	dr       rangeidx.DateRange
}

// validateExcludeConstraintsLocked checks every EXCLUDE USING gist constraint
// on tableName against the batch of candidate postimages in seeds.
// replacedKeys lists existing storage keys being overwritten (UPDATE) and
// allowSelfKey allows a seed to replace its own existing key (ON CONFLICT DO UPDATE).
func (d *database) validateExcludeConstraintsLocked(
	tableName string,
	seeds []seedDocument,
	replacedKeys []string,
	allowSelfKey bool,
) error {
	if d.rangeIdx == nil || len(seeds) == 0 || !d.rangeIdx.hasExcludes(tableName) {
		return nil
	}
	entries := d.rangeIdx.tableExcludes(tableName)
	for _, e := range entries {
		if err := validateExcludeEntryBatch(e, seeds, replacedKeys, allowSelfKey); err != nil {
			return err
		}
	}
	return nil
}

func validateExcludeEntryBatch(
	e *rangeIndexEntry,
	seeds []seedDocument,
	replacedKeys []string,
	allowSelfKey bool,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	var replacedDocIDs map[uint64]struct{}
	if len(replacedKeys) > 0 {
		replacedDocIDs = make(map[uint64]struct{}, len(replacedKeys))
		for _, k := range replacedKeys {
			if id, ok := e.keyMap.Get(byteview.Bytes(k)); ok {
				replacedDocIDs[id] = struct{}{}
			}
		}
	}
	if allowSelfKey {
		for i := range seeds {
			if id, ok := e.keyMap.Get(byteview.Bytes(seeds[i].key)); ok {
				if replacedDocIDs == nil {
					replacedDocIDs = make(map[uint64]struct{}, len(seeds))
				}
				replacedDocIDs[id] = struct{}{}
			}
		}
	}

	var batch []stagedExcludeCheck
	var batchParts *bytemap.OrderedSlab
	if len(seeds) > 1 {
		batch = make([]stagedExcludeCheck, 0, len(seeds))
		batchParts = bytemap.NewOrderedSlab(len(seeds), len(seeds)*16)
	}

	for i := range seeds {
		partKey, dr, include, err := extractRangeTuple(e, seeds[i].document)
		if err != nil {
			return err
		}
		if !include {
			continue
		}
		// 1. Check against committed PartitionedRangeIndex (sub-30ns SIMD!).
		if len(replacedDocIDs) == 0 {
			if _, conflict := e.partIdx.CheckExclude(partKey, dr, 0); conflict {
				return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
			}
		} else if len(replacedDocIDs) == 1 {
			var skipID uint64
			for id := range replacedDocIDs {
				skipID = id
			}
			if _, conflict := e.partIdx.CheckExclude(partKey, dr, skipID); conflict {
				return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
			}
		} else {
			hits := e.partIdx.LookupOverlapInto(partKey, dr, e.overlapBuf[:0])
			e.overlapBuf = hits
			for _, cid := range hits {
				if _, ignored := replacedDocIDs[cid]; !ignored {
					return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
				}
			}
		}
		// 2. Check intra-batch overlaps.
		if len(seeds) > 1 {
			for j := range batch {
				if bytes.Equal(batchParts.Get(batch[j].partSlot), partKey) && batch[j].dr.Overlaps(dr) {
					return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
				}
			}
			slot := batchParts.Len()
			batchParts.Append(partKey)
			batch = append(batch, stagedExcludeCheck{partSlot: slot, dr: dr})
		}
	}
	return nil
}

// validateTxExcludeLocked checks EXCLUDE constraints against the committed
// PartitionedRangeIndex merged with pending transaction writes/deletes.
func (d *database) validateTxExcludeLocked(tableName string, state *txTable, staged []stagedTxMutation) error {
	if d.rangeIdx == nil || !d.rangeIdx.hasExcludes(tableName) {
		return nil
	}
	entries := d.rangeIdx.tableExcludes(tableName)
	for _, e := range entries {
		e.mu.Lock()
		// Build set of docIDs masked by tx pending/deleted/truncated state.
		var maskedDocIDs map[uint64]struct{}
		if state != nil && !state.truncated {
			if state.writes.count() > 0 || len(staged) > 0 {
				maskedDocIDs = make(map[uint64]struct{}, state.writes.count()+len(staged))
				for wi := range state.writes.count() {
					k, _ := state.writes.at(wi)
					if id, ok := e.keyMap.Get(byteview.Bytes(k)); ok {
						maskedDocIDs[id] = struct{}{}
					}
				}
				for i := range staged {
					if id, ok := e.keyMap.Get(byteview.Bytes(staged[i].key)); ok {
						maskedDocIDs[id] = struct{}{}
					}
				}
			}
		}

		// Collect live effective pending postimages (existing state.pending overlaid with staged).
		stagedByKey := bytemap.NewSet(len(staged))
		for i := range staged {
			stagedByKey.Add(byteview.Bytes(staged[i].key))
		}
		var livePending []stagedExcludeCheck
		pendingParts := bytemap.NewOrderedSlab(len(staged), len(staged)*16)
		if state != nil {
			for wi := range state.writes.count() {
				k, mut := state.writes.at(wi)
				if stagedByKey.Has(byteview.Bytes(k)) {
					continue
				}
				if mut.remove || len(mut.document()) == 0 {
					continue
				}
				pk, dr, inc, err := extractRangeTuple(e, mut.document())
				if err != nil {
					e.mu.Unlock()
					return err
				}
				if inc {
					slot := pendingParts.Len()
					pendingParts.Append(pk)
					livePending = append(livePending, stagedExcludeCheck{partSlot: slot, dr: dr})
				}
			}
		}

		// Validate each staged (or commit-time) postimage.
		checkDoc := func(doc []byte) error {
			pk, dr, inc, err := extractRangeTuple(e, doc)
			if err != nil || !inc {
				return err
			}
			// Check committed index unless table was truncated in this tx.
			if state == nil || !state.truncated {
				hits := e.partIdx.LookupOverlapInto(pk, dr, e.overlapBuf[:0])
				e.overlapBuf = hits
				for _, cid := range hits {
					if _, masked := maskedDocIDs[cid]; !masked {
						return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
					}
				}
			}
			for i := range livePending {
				if bytes.Equal(pendingParts.Get(livePending[i].partSlot), pk) && livePending[i].dr.Overlaps(dr) {
					return fmt.Errorf("%w: conflicting key value violates exclusion constraint %q", ErrExclusionViolation, e.meta.Name)
				}
			}
			slot := pendingParts.Len()
			pendingParts.Append(pk)
			livePending = append(livePending, stagedExcludeCheck{partSlot: slot, dr: dr})
			return nil
		}

		if len(staged) > 0 {
			for i := range staged {
				if staged[i].remove || len(staged[i].document) == 0 {
					continue
				}
				if err := checkDoc(staged[i].document); err != nil {
					e.mu.Unlock()
					return err
				}
			}
		} else if state != nil && state.writes.count() > 0 {
			// Commit-time re-check of all live pending writes against current committed index.
			livePending = livePending[:0]
			pendingParts.Reset()
			for wi := range state.writes.count() {
				_, mut := state.writes.at(wi)
				if mut.remove || len(mut.document()) == 0 {
					continue
				}
				if err := checkDoc(mut.document()); err != nil {
					e.mu.Unlock()
					return err
				}
			}
		}
		e.mu.Unlock()
	}
	return nil
}

// --- CREATE INDEX ... USING gist (range_col) ---------------------------------

func (c *conn) execRangeGiSTIndexDDL(ctx context.Context, ddl *preparedSidecarIndexDDL) (sqldriver.Result, error) {
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables[ddl.tableName]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, ddl.tableName)
	}
	reg, err := c.db.rangeRegistryLocked()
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
	meta := rangeIndexMeta{
		Kind:        "gist",
		Table:       ddl.tableName,
		Name:        ddl.indexName,
		RangeColumn: ddl.colPath,
		FileBase:    sidecarFileBase("rnggist", ddl.tableName, ddl.indexName),
	}
	entry, err := newRangeIndexEntry(c.db.dataDir, meta, t.meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildRangeEntryLocked(entry, t); err != nil {
		return nil, err
	}
	var tableGen uint64
	if t.collection != nil {
		tableGen = t.collection.Generation()
	}
	if err := entry.persistLocked(tableGen, c.db.directorySync); err != nil {
		return nil, err
	}
	reg.addEntry(entry)
	if err := c.db.persistRangeCatalogLocked(); err != nil {
		reg.removeByKey(rangeRegistryKey(meta))
		_ = os.Remove(entry.vrngPath)
		_ = os.Remove(entry.mapPath)
		return nil, err
	}
	c.db.advanceLayoutEpochLocked()
	return result{}, nil
}

func (d *database) tryDropRangeIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.rangeIdx == nil {
		return false, nil
	}
	removed := d.rangeIdx.removeByKey(drop.Name)
	if removed == nil {
		return false, nil
	}
	if err := d.persistRangeCatalogLocked(); err != nil {
		d.rangeIdx.addEntry(removed)
		return true, err
	}
	_ = os.Remove(removed.vrngPath)
	_ = os.Remove(removed.mapPath)
	d.advanceLayoutEpochLocked()
	return true, nil
}

// --- Live Mutation Maintenance -----------------------------------------------

func (e *rangeIndexEntry) upsertDocLocked(key string, doc []byte) {
	partKey, dr, include, err := extractRangeTuple(e, doc)
	if err != nil || !include {
		e.deleteKeyLocked(key)
		return
	}
	keyBytes := byteview.Bytes(key)
	if oldID, exists := e.keyMap.Get(keyBytes); exists {
		if e.meta.Kind == "exclude" {
			oldPart := e.getDocPart(oldID)
			e.partIdx.Delete(oldPart, oldID)
			e.partIdx.Insert(partKey, oldID, dr)
			e.setDocPart(oldID, partKey)
		} else {
			e.rangeIdx.Update(oldID, dr)
		}
		e.dirty = true
		e.dirtyOps++
		return
	}
	e.nextDocID++
	docID := e.nextDocID
	e.docIDToKey.Append(keyBytes)
	e.keyMap.Put(keyBytes, docID)
	if e.meta.Kind == "exclude" {
		e.setDocPart(docID, partKey)
		e.partIdx.Insert(partKey, docID, dr)
	} else {
		e.rangeIdx.Insert(docID, dr)
	}
	e.dirty = true
	e.dirtyOps++
}

func (e *rangeIndexEntry) deleteKeyLocked(key string) {
	keyBytes := byteview.Bytes(key)
	oldID, exists := e.keyMap.Delete(keyBytes)
	if !exists {
		return
	}
	if e.docIDToKey != nil && int(oldID) < e.docIDToKey.Len() {
		e.docIDDead = bitsetSet(e.docIDDead, oldID)
	}
	if e.meta.Kind == "exclude" {
		if oldPart := e.getDocPart(oldID); len(oldPart) > 0 {
			e.partIdx.Delete(oldPart, oldID)
		}
		if int(oldID) < len(e.docPartSlot) {
			e.setDocPart(oldID, nil)
		}
	} else {
		e.rangeIdx.Delete(oldID)
	}
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushRangeEntryLocked(e *rangeIndexEntry, t *table) {
	if !e.dirty || e.dirtyOps < sidecarFlushDirtyThreshold {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	_ = e.persistLocked(tableGen, d.directorySync)
}

func (d *database) rangeOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.rangeIdx == nil || len(seeds) == 0 || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	for _, e := range d.rangeIdx.tableEntries(tableName) {
		e.mu.Lock()
		for i := range seeds {
			e.upsertDocLocked(seeds[i].key, seeds[i].document)
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.rangeIdx == nil || len(keys) == 0 || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	for _, e := range d.rangeIdx.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.rangeIdx == nil || state == nil || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	for _, e := range d.rangeIdx.tableEntries(tableName) {
		if state.truncated {
			_ = d.rebuildRangeEntryLocked(e, t)
			e.mu.Lock()
			e.dirty = true
			e.dirtyOps = sidecarFlushDirtyThreshold
			d.maybeFlushRangeEntryLocked(e, t)
			e.mu.Unlock()
			continue
		}
		e.mu.Lock()
		for wi := range state.writes.count() {
			k, mut := state.writes.at(wi)
			if !mut.existed && mut.remove {
				continue
			}
			if mut.remove || len(mut.document()) == 0 {
				e.deleteKeyLocked(k)
			} else {
				e.upsertDocLocked(k, mut.document())
			}
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	if d.rangeIdx == nil || len(keys) == 0 || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	for _, e := range d.rangeIdx.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			ed := edits[k]
			if ed == nil || (!ed.existed && ed.remove) {
				continue
			}
			if ed.remove || len(ed.newDoc) == 0 {
				e.deleteKeyLocked(k)
			} else {
				e.upsertDocLocked(k, ed.newDoc)
			}
		}
		d.maybeFlushRangeEntryLocked(e, t)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnTruncateTableLocked(tableName string, t *table) {
	if d.rangeIdx == nil || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	var tableGen uint64
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	for _, e := range d.rangeIdx.tableEntries(tableName) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = resetDocIDKeySlab(e.docIDToKey)
		e.docIDDead = nil
		e.resetPartStorage()
		e.keyMap.Reset()
		if e.meta.Kind == "exclude" {
			e.partIdx = rangeidx.NewPartitionedRangeIndex()
		} else {
			e.rangeIdx = rangeidx.NewRangeIndex()
		}
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) rangeOnDropTableLocked(tableName string) {
	if d.rangeIdx == nil || !d.rangeIdx.hasTableEntries(tableName) {
		return
	}
	entries := d.rangeIdx.tableEntries(tableName)
	for _, e := range entries {
		d.rangeIdx.removeByKey(rangeRegistryKey(e.meta))
		_ = os.Remove(e.vrngPath)
		_ = os.Remove(e.mapPath)
	}
	_ = d.persistRangeCatalogLocked()
}

func (d *database) flushRangeIndexesLocked() error {
	if d.rangeIdx == nil {
		return nil
	}
	d.rangeIdx.mu.RLock()
	entries := make([]*rangeIndexEntry, 0, len(d.rangeIdx.byName))
	for _, e := range d.rangeIdx.byName {
		entries = append(entries, e)
	}
	d.rangeIdx.mu.RUnlock()
	var firstErr error
	for _, e := range entries {
		t := d.tables[e.meta.Table]
		var tableGen uint64
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		e.mu.Lock()
		if e.dirty {
			if err := e.persistLocked(tableGen, d.directorySync); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		e.mu.Unlock()
	}
	return firstErr
}

// --- GiST Range Query Pushdown (@>, &&, <@) ----------------------------------

type rangeQueryOp uint8

const (
	rangeOpContains    rangeQueryOp = iota + 1 // col @> date OR col @> range
	rangeOpOverlaps                            // col && range
	rangeOpContainedBy                         // col <@ range
)

type rangeQueryPlan struct {
	tableName    string
	colPath      string
	op           rangeQueryOp
	constText    string
	paramOrdinal int // -1 when constText is used
}

func compileRangeQueryPlan(sel *sqlast.SelectStmt) *rangeQueryPlan {
	if sel == nil || sel.Where == nil || len(sel.From) != 1 {
		return nil
	}
	var found *rangeQueryPlan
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
		if p := matchRangeExpr(sel.From[0].Name, e); p != nil {
			found = p
		}
	}
	walk(sel.Where)
	return found
}

func matchRangeExpr(tableName string, e *sqlast.Expr) *rangeQueryPlan {
	switch e.Kind {
	case sqlast.ExprContains:
		if e.Path != nil && e.Path.Source == 0 && len(e.Path.Segments) > 0 {
			if p := planFromOperand(tableName, string(e.Path.AppendPointer(nil)), rangeOpContains, e.Value); p != nil {
				return p
			}
		}
	case sqlast.ExprScalarTruth:
		sc := unwrapScalarCast(e.ScalarLeft)
		if sc == nil {
			return nil
		}
		if sc.Kind == sqlast.ScalarBinary && sc.Op == sqlast.ScalarOverlaps {
			l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
			if l != nil && r != nil {
				if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && r.Kind == sqlast.ScalarLiteral {
					return planFromOperand(tableName, string(l.Path.AppendPointer(nil)), rangeOpOverlaps, r.Value)
				}
				if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && l.Kind == sqlast.ScalarLiteral {
					return planFromOperand(tableName, string(r.Path.AppendPointer(nil)), rangeOpOverlaps, l.Value)
				}
			}
		}
		if sc.Kind == sqlast.ScalarFunc && len(sc.Whens) == 2 {
			var op rangeQueryOp
			switch strings.ToLower(sc.Value.Text) {
			case "daterange_contains_date", "daterange_contains_range":
				op = rangeOpContains
			case "daterange_overlaps":
				op = rangeOpOverlaps
			default:
				return nil
			}
			a0 := unwrapScalarCast(sc.Whens[0].Result)
			a1 := unwrapScalarCast(sc.Whens[1].Result)
			if a0 != nil && a1 != nil && a0.Kind == sqlast.ScalarPath && a0.Path != nil && a0.Path.Source == 0 && a1.Kind == sqlast.ScalarLiteral {
				return planFromOperand(tableName, string(a0.Path.AppendPointer(nil)), op, a1.Value)
			}
		}
	}
	return nil
}

func planFromOperand(tableName, colPath string, op rangeQueryOp, val sqlast.Operand) *rangeQueryPlan {
	switch val.Kind {
	case sqlast.OperandString, sqlast.OperandJSON:
		return &rangeQueryPlan{
			tableName:    tableName,
			colPath:      colPath,
			op:           op,
			constText:    val.Text,
			paramOrdinal: -1,
		}
	case sqlast.OperandParam:
		return &rangeQueryPlan{
			tableName:    tableName,
			colPath:      colPath,
			op:           op,
			paramOrdinal: val.Ordinal,
		}
	default:
		return nil
	}
}

func (c *conn) rangeQuerySource(
	ctx context.Context,
	plan *rangeQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, error) {
	if plan == nil || c.db == nil || c.db.rangeIdx == nil || t == nil {
		return query.Source{}, false, nil
	}
	entry := c.db.rangeIdx.lookupGiST(plan.tableName, plan.colPath)
	if entry == nil {
		return query.Source{}, false, nil
	}
	qBytes, ok := bindStringArg(plan.constText, plan.paramOrdinal, args)
	if !ok || len(qBytes) == 0 {
		return query.Source{}, false, nil
	}
	sc := c.ensureSidecars()

	entry.mu.RLock()
	idx := entry.rangeIdx
	if idx == nil {
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	var docIDs []uint64
	switch plan.op {
	case rangeOpContains:
		if day, err := rangeidx.ParseDate(qBytes); err == nil {
			docIDs = idx.LookupPointInto(day, sc.docIDs[:0])
		} else if dr, err := rangeidx.ParseDateRange(qBytes); err == nil {
			docIDs = idx.LookupContainsRangeInto(dr, sc.docIDs[:0])
		} else {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
	case rangeOpOverlaps:
		dr, err := rangeidx.ParseDateRange(qBytes)
		if err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		docIDs = idx.LookupOverlapInto(dr, sc.docIDs[:0])
	case rangeOpContainedBy:
		dr, err := rangeidx.ParseDateRange(qBytes)
		if err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, nil
		}
		docIDs = idx.LookupContainedByInto(dr, sc.docIDs[:0])
	default:
		entry.mu.RUnlock()
		return query.Source{}, false, nil
	}
	sc.docIDs = docIDs

	if len(docIDs) == 0 {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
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
