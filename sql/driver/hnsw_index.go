package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
)

const (
	hnswCatalogSidecarFilename = "hnsw_indexes.json"
	hnswMapVersion             = uint32(1)
	hnswFlushDirtyThreshold    = 256
	hnswMaxEfSearch            = 65536
)

var hnswMapMagic = [8]byte{'V', 'H', 'M', 'A', 'P', '0', '0', '1'}

type hnswIndexMeta struct {
	Table          string `json:"table"`
	Name           string `json:"name"`
	ColumnPath     string `json:"column_path"`
	Dim            int    `json:"dim"`
	Metric         string `json:"metric"`
	Quantization   string `json:"quantization"`
	KeepFloat32    bool   `json:"keep_float32"`
	M              int    `json:"m"`
	EfConstruction int    `json:"ef_construction"`
	EfSearch       int    `json:"ef_search"`
	RaBitQBits     int    `json:"rabitq_bits,omitempty"`
	UseVVR1        bool   `json:"use_vvr1,omitempty"`
	FileBase       string `json:"file_base"`
}

type hnswCatalogFile struct {
	Version int             `json:"version"`
	Indexes []hnswIndexMeta `json:"indexes,omitempty"`
}

type rbqEntryScratch struct {
	ivf       hnsw.IVFRaBitQExScratch
	candIDs   []uint64
	candDists []float32
	candFound []bool
	hnsw      hnsw.SearchScratch
}

type vvr1EntryScratch struct {
	vvr       hnsw.VamanaRaBitQScratch
	vvrIDs    []uint32
	vvrDists  []float32
	candIDs   []uint64
	candDists []float32
	candFound []bool
	hnsw      hnsw.SearchScratch
}

type hnswIndexEntry struct {
	mu             sync.RWMutex
	meta           hnswIndexMeta
	metric         hnsw.Metric
	quant          hnsw.Quantization
	vhnswPath      string
	mapPath        string
	rbqPath        string
	vvr1Path       string
	vvr1MapPath    string
	colPtr         vibejson.CompiledPointer
	idx            *hnsw.Index
	rbqEx          *hnsw.IVFRaBitQEx
	rbqDirty       bool
	rbqScratchPool sync.Pool
	vvr1           *hnsw.VamanaRaBitQ
	vvr1DocIDs     []uint64
	vvr1Dirty      bool
	vvr1Pool       sync.Pool
	nextDocID      uint64
	docIDToKey     []string // dense 1-based docID -> storage key (slot 0 unused)
	keyToDocID     map[string]uint64
	parseBuf       []float32
	strBuf         []byte
	dirty          bool
	metaDirty      bool
	dirtyOps       int
}

type hnswRegistrySnap struct {
	byTable map[string][]*hnswIndexEntry
}

type hnswVectorFallback struct {
	gen uint64
	mgr *ext.Manager
}

type hnswRegistry struct {
	mu                sync.RWMutex
	snap              atomic.Pointer[hnswRegistrySnap]
	vectorFallback    atomic.Pointer[hnswVectorFallback]
	byName            map[string]*hnswIndexEntry   // indexName -> entry
	byTable           map[string][]*hnswIndexEntry // tableName -> entries
	vectorFallbackGen uint64
	vectorFallbackM   *ext.Manager // cached ext.Manager with "vector" enabled
}

func (r *hnswRegistry) publishLocked() {
	if len(r.byTable) == 0 {
		r.snap.Store(nil)
		return
	}
	byTable := make(map[string][]*hnswIndexEntry, len(r.byTable))
	for k, v := range r.byTable {
		cp := make([]*hnswIndexEntry, len(v))
		copy(cp, v)
		byTable[k] = cp[:len(cp):len(cp)]
	}
	r.snap.Store(&hnswRegistrySnap{byTable: byTable})
}

func newHNSWRegistry() *hnswRegistry {
	return &hnswRegistry{
		byName:  make(map[string]*hnswIndexEntry),
		byTable: make(map[string][]*hnswIndexEntry),
	}
}

func (r *hnswRegistry) vectorFallbackExt(base *ext.Manager) *ext.Manager {
	if base != nil && base.IsEnabled("vector") {
		return base
	}
	var gen uint64
	if base != nil {
		gen = base.Generation() + 1
	}
	if cached := r.vectorFallback.Load(); cached != nil && cached.gen == gen {
		return cached.mgr
	}
	r.mu.Lock()
	if r.vectorFallbackM == nil || r.vectorFallbackGen != gen {
		m := ext.NewManager()
		if base != nil {
			for _, inst := range base.Installed() {
				_ = m.CreateExtension(inst.Name, ext.CreateOptions{IfNotExists: true})
			}
		}
		_ = m.CreateExtension("vector", ext.CreateOptions{IfNotExists: true})
		r.vectorFallbackM = m
		r.vectorFallbackGen = gen
		r.vectorFallback.Store(&hnswVectorFallback{gen: gen, mgr: m})
	}
	cached := r.vectorFallbackM
	r.mu.Unlock()
	return cached
}

func (r *hnswRegistry) snapshotMetas() []hnswIndexMeta {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.byName) == 0 {
		return nil
	}
	out := make([]hnswIndexMeta, 0, len(r.byName))
	for _, e := range r.byName {
		e.mu.RLock()
		out = append(out, e.meta)
		e.mu.RUnlock()
	}
	slices.SortFunc(out, func(a, b hnswIndexMeta) int {
		if c := strings.Compare(a.Table, b.Table); c != 0 {
			return c
		}
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *hnswRegistry) lookupForQuery(tableName, colPath string, metric hnsw.Metric) *hnswIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	for _, e := range snap.byTable[tableName] {
		if e.meta.ColumnPath == colPath && e.metric == metric {
			return e
		}
	}
	return nil
}

func (r *hnswRegistry) hasTableIndexes(tableName string) bool {
	if r == nil {
		return false
	}
	snap := r.snap.Load()
	if snap == nil {
		return false
	}
	return len(snap.byTable[tableName]) > 0
}

func (r *hnswRegistry) tableEntries(tableName string) []*hnswIndexEntry {
	if r == nil {
		return nil
	}
	snap := r.snap.Load()
	if snap == nil {
		return nil
	}
	return snap.byTable[tableName]
}

func (r *hnswRegistry) addEntryLocked(e *hnswIndexEntry) {
	r.mu.Lock()
	r.byName[e.meta.Name] = e
	r.byTable[e.meta.Table] = append(r.byTable[e.meta.Table], e)
	r.publishLocked()
	r.mu.Unlock()
}

func (r *hnswRegistry) removeEntryLocked(name string) *hnswIndexEntry {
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

func (e *hnswIndexEntry) hnswConfig(dim, initialCap int) hnsw.Config {
	return hnsw.Config{
		Dim:             dim,
		Metric:          e.metric,
		Quantization:    e.quant,
		KeepFloat32:     e.meta.KeepFloat32,
		M:               e.meta.M,
		EfConstruction:  e.meta.EfConstruction,
		EfSearch:        e.meta.EfSearch,
		InitialCapacity: initialCap,
	}
}

func parseHNSWMetricName(s string) (hnsw.Metric, string, error) {
	trimmed := strings.TrimSpace(s)
	switch {
	case trimmed == "" || sota5EqFoldASCII(trimmed, "cosine") || sota5EqFoldASCII(trimmed, "cos") || sota5EqFoldASCII(trimmed, "vector_cosine_ops"):
		return hnsw.MetricCosine, "cosine", nil
	case sota5EqFoldASCII(trimmed, "l2") || sota5EqFoldASCII(trimmed, "euclidean") || sota5EqFoldASCII(trimmed, "vector_l2_ops"):
		return hnsw.MetricL2, "l2", nil
	case sota5EqFoldASCII(trimmed, "ip") || sota5EqFoldASCII(trimmed, "inner_product") || sota5EqFoldASCII(trimmed, "dot") || sota5EqFoldASCII(trimmed, "vector_ip_ops"):
		return hnsw.MetricInnerProduct, "ip", nil
	default:
		return 0, "", fmt.Errorf("vibedb: unsupported HNSW metric %q (expected 'cosine', 'l2', or 'ip')", s)
	}
}

func parseHNSWQuantName(s string) (hnsw.Quantization, string, error) {
	q, _, norm, err := parseHNSWQuantAndRBQ(s)
	return q, norm, err
}

func parseHNSWQuantAndRBQ(s string) (hnsw.Quantization, int, string, error) {
	q, rbqBits, _, norm, err := parseHNSWQuantOptions(s)
	return q, rbqBits, norm, err
}

func parseHNSWQuantOptions(s string) (hnsw.Quantization, int, bool, string, error) {
	trimmed := strings.TrimSpace(s)
	switch {
	case trimmed == "" || sota5EqFoldASCII(trimmed, "sq8"):
		return hnsw.QuantSQ8, 0, false, "sq8", nil
	case sota5EqFoldASCII(trimmed, "sq4"):
		return hnsw.QuantSQ4, 0, false, "sq4", nil
	case sota5EqFoldASCII(trimmed, "f32") || sota5EqFoldASCII(trimmed, "float32") || sota5EqFoldASCII(trimmed, "none"):
		return hnsw.QuantNone, 0, false, "f32", nil
	case sota5EqFoldASCII(trimmed, "rabitq2") || sota5EqFoldASCII(trimmed, "rbq2"):
		return hnsw.QuantSQ4, 2, false, "rabitq2", nil
	case sota5EqFoldASCII(trimmed, "rabitq4") || sota5EqFoldASCII(trimmed, "rbq4") || sota5EqFoldASCII(trimmed, "rabitq"):
		return hnsw.QuantSQ4, 4, false, "rabitq4", nil
	case sota5EqFoldASCII(trimmed, "vamana2") || sota5EqFoldASCII(trimmed, "vvr2"):
		return hnsw.QuantSQ4, 2, true, "vamana2", nil
	case sota5EqFoldASCII(trimmed, "vamana") || sota5EqFoldASCII(trimmed, "vamana4") || sota5EqFoldASCII(trimmed, "vvr1") || sota5EqFoldASCII(trimmed, "vvr4"):
		return hnsw.QuantSQ4, 4, true, "vamana4", nil
	default:
		return 0, 0, false, "", fmt.Errorf("vibedb: unsupported HNSW quantization %q (expected 'sq8', 'sq4', 'f32', 'rabitq2', 'rabitq4', 'vamana2', or 'vamana4')", s)
	}
}

func hnswRBQLists(n int) int {
	if n < 64 {
		return 1
	}
	k := int(math.Sqrt(float64(n)))
	if k < 1 {
		return 1
	}
	if k > 256 {
		return 256
	}
	return k
}

func hnswRBQNProbe(kLists, ef, searchK int) int {
	if kLists <= 1 {
		return kLists
	}
	var nprobe int
	if ef > 0 {
		nprobe = ef / 2
		if nprobe < 4 {
			nprobe = 4
		}
	} else {
		nprobe = max(32, (kLists+3)/4)
	}
	if minForK := max(1, (searchK+7)/8); nprobe < minForK {
		nprobe = minForK
	}
	if nprobe > kLists {
		return kLists
	}
	return nprobe
}

func cmpHNSWSearchResult(a, b hnsw.SearchResult) int {
	if a.Distance < b.Distance {
		return -1
	}
	if a.Distance > b.Distance {
		return 1
	}
	if a.ID < b.ID {
		return -1
	}
	if a.ID > b.ID {
		return 1
	}
	return 0
}

func (e *hnswIndexEntry) acquireRBQScratch() *rbqEntryScratch {
	if v := e.rbqScratchPool.Get(); v != nil {
		return v.(*rbqEntryScratch)
	}
	return &rbqEntryScratch{}
}

func (e *hnswIndexEntry) releaseRBQScratch(s *rbqEntryScratch) {
	e.rbqScratchPool.Put(s)
}

func (e *hnswIndexEntry) acquireVVR1Scratch() *vvr1EntryScratch {
	if v := e.vvr1Pool.Get(); v != nil {
		return v.(*vvr1EntryScratch)
	}
	return &vvr1EntryScratch{}
}

func (e *hnswIndexEntry) releaseVVR1Scratch(s *vvr1EntryScratch) {
	e.vvr1Pool.Put(s)
}

func (e *hnswIndexEntry) searchVVR1Into(query []float32, searchK, ef int, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	s := e.acquireVVR1Scratch()
	defer e.releaseVVR1Scratch(s)
	return e.searchVVR1WithScratch(query, searchK, ef, s, dst)
}

func (e *hnswIndexEntry) searchVVR1WithScratch(query []float32, searchK, ef int, s *vvr1EntryScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	vvr := e.vvr1
	docIDs := e.vvr1DocIDs
	if vvr == nil || len(docIDs) != vvr.Len() {
		return dst[:0], nil
	}
	if ef <= 0 {
		ef = e.meta.EfSearch
	}
	if !e.meta.KeepFloat32 || e.idx == nil {
		if ef < searchK {
			ef = searchK
		}
		var err error
		s.vvrIDs, s.vvrDists, err = vvr.SearchInto(query, searchK, ef, &s.vvr, s.vvrIDs[:0], s.vvrDists[:0])
		if err != nil {
			return dst[:0], err
		}
		n := len(s.vvrIDs)
		if cap(dst) < n {
			dst = make([]hnsw.SearchResult, n)
		} else {
			dst = dst[:n]
		}
		for i := range n {
			dst[i] = hnsw.SearchResult{ID: docIDs[s.vvrIDs[i]], Distance: s.vvrDists[i]}
		}
		return dst, nil
	}

	rerankK := max(searchK*4, 64)
	if vvr.Bits() == 2 {
		rerankK = max(searchK*8, 96)
	}
	if rerankK > vvr.Len() {
		rerankK = vvr.Len()
	}
	searchEf := max(ef, rerankK)
	var err error
	s.vvrIDs, s.vvrDists, err = vvr.SearchInto(query, rerankK, searchEf, &s.vvr, s.vvrIDs[:0], s.vvrDists[:0])
	if err != nil {
		return dst[:0], err
	}
	nc := len(s.vvrIDs)
	if nc == 0 {
		return dst[:0], nil
	}
	if cap(s.candIDs) < nc {
		s.candIDs = make([]uint64, nc)
	} else {
		s.candIDs = s.candIDs[:nc]
	}
	if cap(s.candDists) < nc {
		s.candDists = make([]float32, nc)
	} else {
		s.candDists = s.candDists[:nc]
	}
	if cap(s.candFound) < nc {
		s.candFound = make([]bool, nc)
	} else {
		s.candFound = s.candFound[:nc]
	}
	for i := range nc {
		s.candIDs[i] = docIDs[s.vvrIDs[i]]
	}
	if err := e.idx.ScoreExactBatchWithScratch(query, s.candIDs, &s.hnsw, s.candDists, s.candFound); err != nil {
		return dst[:0], err
	}
	if cap(dst) < nc {
		dst = make([]hnsw.SearchResult, nc)
	} else {
		dst = dst[:nc]
	}
	out := 0
	for i := range nc {
		if !s.candFound[i] {
			continue
		}
		dst[out] = hnsw.SearchResult{ID: s.candIDs[i], Distance: s.candDists[i]}
		out++
	}
	dst = dst[:out]
	slices.SortFunc(dst, cmpHNSWSearchResult)
	if len(dst) > searchK {
		dst = dst[:searchK]
	}
	return dst, nil
}

var vvr1MapMagic = [8]byte{'V', 'V', 'R', 'M', 'A', 'P', '0', '1'}
var vvr1MapCRC32C = crc32c.Table

func saveVVR1MapFile(path string, docIDs []uint64, syncDirFn func(string) error) error {
	payloadLen := len(docIDs) * 8
	buf := make([]byte, 8+4+payloadLen+4)
	copy(buf[:8], vvr1MapMagic[:])
	binary.LittleEndian.PutUint32(buf[8:12], uint32(len(docIDs)))
	off := 12
	for _, id := range docIDs {
		binary.LittleEndian.PutUint64(buf[off:off+8], id)
		off += 8
	}
	sum := crc32.Checksum(buf[:off], vvr1MapCRC32C)
	binary.LittleEndian.PutUint32(buf[off:off+4], sum)
	return atomicWriteFile(path, buf, syncDirFn)
}

func loadVVR1MapFile(path string) ([]uint64, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) < 16 || !bytes.Equal(raw[:8], vvr1MapMagic[:]) {
		return nil, errors.New("vibedb: corrupt VVR1 docID map header")
	}
	n := int(binary.LittleEndian.Uint32(raw[8:12]))
	wantLen := 12 + n*8 + 4
	if n < 0 || len(raw) != wantLen {
		return nil, errors.New("vibedb: corrupt VVR1 docID map length")
	}
	wantCRC := binary.LittleEndian.Uint32(raw[wantLen-4:])
	if crc32.Checksum(raw[:wantLen-4], vvr1MapCRC32C) != wantCRC {
		return nil, errors.New("vibedb: corrupt VVR1 docID map CRC32C")
	}
	out := make([]uint64, n)
	off := 12
	for i := range n {
		out[i] = binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
	}
	return out, nil
}

func (e *hnswIndexEntry) searchRBQExInto(query []float32, searchK, ef int, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	s := e.acquireRBQScratch()
	defer e.releaseRBQScratch(s)
	return e.searchRBQExWithScratch(query, searchK, ef, s, dst)
}

func (e *hnswIndexEntry) searchRBQExWithScratch(query []float32, searchK, ef int, s *rbqEntryScratch, dst []hnsw.SearchResult) ([]hnsw.SearchResult, error) {
	rbq := e.rbqEx
	if rbq == nil {
		return dst[:0], nil
	}

	nprobe := hnswRBQNProbe(rbq.Lists(), ef, searchK)
	if !e.meta.KeepFloat32 || e.idx == nil {
		return rbq.SearchInto(query, nprobe, searchK, nil, &s.ivf, dst)
	}

	rerankK := max(searchK*4, 64)
	if rbq.Bits() == 2 {
		rerankK = max(searchK*8, 96)
	}
	if rerankK > rbq.Len() {
		rerankK = rbq.Len()
	}
	cands, err := rbq.SearchInto(query, nprobe, rerankK, nil, &s.ivf, dst)
	if err != nil {
		return cands[:0], err
	}
	nc := len(cands)
	if nc == 0 {
		return cands, nil
	}
	if cap(s.candIDs) < nc {
		s.candIDs = make([]uint64, nc)
	} else {
		s.candIDs = s.candIDs[:nc]
	}
	if cap(s.candDists) < nc {
		s.candDists = make([]float32, nc)
	} else {
		s.candDists = s.candDists[:nc]
	}
	if cap(s.candFound) < nc {
		s.candFound = make([]bool, nc)
	} else {
		s.candFound = s.candFound[:nc]
	}
	for i := range nc {
		s.candIDs[i] = cands[i].ID
	}
	if err := e.idx.ScoreExactBatchWithScratch(query, s.candIDs, &s.hnsw, s.candDists, s.candFound); err != nil {
		return cands[:0], err
	}
	out := 0
	for i := range nc {
		if !s.candFound[i] {
			continue
		}
		cands[out] = hnsw.SearchResult{ID: s.candIDs[i], Distance: s.candDists[i]}
		out++
	}
	cands = cands[:out]
	slices.SortFunc(cands, cmpHNSWSearchResult)
	if len(cands) > searchK {
		cands = cands[:searchK]
	}
	return cands, nil
}

func hnswFileBase(tableName, indexName string) string {
	h := sha256.Sum256([]byte(tableName + "\x00" + indexName))
	return "hnsw_" + hex.EncodeToString(h[:12])
}

func (d *database) hnswCatalogPath() string {
	return filepath.Join(d.dataDir, hnswCatalogSidecarFilename)
}

func (d *database) persistHNSWCatalogLocked() error {
	if d.hnsw == nil {
		return nil
	}
	if err := os.MkdirAll(d.dataDir, 0o700); err != nil {
		return fmt.Errorf("vibedb: create table directory for HNSW catalog: %w", err)
	}
	payload, err := json.Marshal(hnswCatalogFile{
		Version: 1,
		Indexes: d.hnsw.snapshotMetas(),
	})
	if err != nil {
		return fmt.Errorf("vibedb: encode HNSW catalog: %w", err)
	}
	return atomicWriteFile(d.hnswCatalogPath(), payload, d.directorySync)
}

func atomicWriteFile(path string, data []byte, syncDirFn func(string) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	if syncDirFn != nil {
		if err := syncDirFn(dir); err != nil {
			return err
		}
	}
	return nil
}

// saveMapFileLocked atomically persists the dense docID <-> storageKey mapping
// and the authoritative table generation alongside the .vhnsw file.
func (e *hnswIndexEntry) saveMapFileLocked(tableGen uint64, syncDirFn func(string) error) error {
	totalKeyBytes := 0
	for k := range e.keyToDocID {
		totalKeyBytes += len(k)
	}
	headerSize := 8 + 4 + 8 + 8 + 4
	bodySize := headerSize + len(e.keyToDocID)*(8+4) + totalKeyBytes
	buf := make([]byte, bodySize+sha256.Size)
	copy(buf[0:8], hnswMapMagic[:])
	binary.LittleEndian.PutUint32(buf[8:12], hnswMapVersion)
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], e.nextDocID)
	binary.LittleEndian.PutUint32(buf[28:32], uint32(len(e.keyToDocID)))

	off := headerSize
	written := uint32(0)
	// Write entries in dense docID order for deterministic binary files.
	for docID := uint64(1); docID < uint64(len(e.docIDToKey)); docID++ {
		k := e.docIDToKey[docID]
		if k == "" {
			continue
		}
		if cur, ok := e.keyToDocID[k]; !ok || cur != docID {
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
	binary.LittleEndian.PutUint32(buf[28:32], written)
	buf = buf[:off+sha256.Size]
	sum := sha256.Sum256(buf[:off])
	copy(buf[off:], sum[:])
	return atomicWriteFile(e.mapPath, buf, syncDirFn)
}

func loadHNSWMapFile(path string) (tableGen uint64, nextDocID uint64, docIDToKey []string, keyToDocID map[string]uint64, err error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	const minSize = 8 + 4 + 8 + 8 + 4 + sha256.Size
	if len(raw) < minSize {
		return 0, 0, nil, nil, errors.New("vibedb: truncated HNSW map file")
	}
	payloadEnd := len(raw) - sha256.Size
	sum := sha256.Sum256(raw[:payloadEnd])
	if !bytes.Equal(sum[:], raw[payloadEnd:]) {
		return 0, 0, nil, nil, errors.New("vibedb: HNSW map file checksum mismatch")
	}
	if !bytes.Equal(raw[0:8], hnswMapMagic[:]) {
		return 0, 0, nil, nil, errors.New("vibedb: invalid HNSW map magic")
	}
	if ver := binary.LittleEndian.Uint32(raw[8:12]); ver != hnswMapVersion {
		return 0, 0, nil, nil, fmt.Errorf("vibedb: unsupported HNSW map version %d", ver)
	}
	tableGen = binary.LittleEndian.Uint64(raw[12:20])
	nextDocID = binary.LittleEndian.Uint64(raw[20:28])
	count := binary.LittleEndian.Uint32(raw[28:32])

	if nextDocID > 1<<28 {
		return 0, 0, nil, nil, errors.New("vibedb: HNSW map nextDocID exceeds bounds")
	}
	docIDToKey = make([]string, nextDocID+1)
	keyToDocID = make(map[string]uint64, int(count))

	off := 32
	for i := uint32(0); i < count; i++ {
		if off+12 > payloadEnd {
			return 0, 0, nil, nil, errors.New("vibedb: truncated HNSW map entry")
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || off+klen > payloadEnd {
			return 0, 0, nil, nil, errors.New("vibedb: truncated HNSW map key")
		}
		key := string(raw[off : off+klen])
		off += klen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, errors.New("vibedb: HNSW map docID out of range")
		}
		docIDToKey[docID] = key
		keyToDocID[key] = docID
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, errors.New("vibedb: trailing bytes in HNSW map file")
	}
	return tableGen, nextDocID, docIDToKey, keyToDocID, nil
}

func (e *hnswIndexEntry) persistLocked(tableGen uint64, syncDirFn func(string) error) error {
	if e.idx != nil {
		if err := e.idx.SaveToFile(e.vhnswPath); err != nil {
			return fmt.Errorf("vibedb: save HNSW index %q: %w", e.meta.Name, err)
		}
	} else {
		_ = os.Remove(e.vhnswPath)
	}
	if e.rbqEx != nil && !e.rbqDirty {
		if err := e.rbqEx.SaveToFile(e.rbqPath); err != nil {
			return fmt.Errorf("vibedb: save RaBitQ-ex index %q: %w", e.meta.Name, err)
		}
	} else {
		_ = os.Remove(e.rbqPath)
	}
	if e.vvr1 != nil && !e.vvr1Dirty && len(e.vvr1DocIDs) == e.vvr1.Len() {
		raw := e.vvr1.MarshalAppend(nil)
		if err := atomicWriteFile(e.vvr1Path, raw, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save VVR1 index %q: %w", e.meta.Name, err)
		}
		if err := saveVVR1MapFile(e.vvr1MapPath, e.vvr1DocIDs, syncDirFn); err != nil {
			return fmt.Errorf("vibedb: save VVR1 map %q: %w", e.meta.Name, err)
		}
	} else {
		_ = os.Remove(e.vvr1Path)
		_ = os.Remove(e.vvr1MapPath)
	}
	if err := e.saveMapFileLocked(tableGen, syncDirFn); err != nil {
		return fmt.Errorf("vibedb: save HNSW map %q: %w", e.meta.Name, err)
	}
	e.dirty = false
	e.dirtyOps = 0
	return nil
}

func (d *database) hnswRegistryLocked() (*hnswRegistry, error) {
	if d.hnsw != nil {
		return d.hnsw, nil
	}
	reg := newHNSWRegistry()
	d.hnsw = reg

	raw, err := os.ReadFile(d.hnswCatalogPath())
	if os.IsNotExist(err) {
		return reg, nil
	}
	if err != nil {
		return nil, fmt.Errorf("vibedb: read HNSW catalog: %w", err)
	}
	var file hnswCatalogFile
	if err := json.Unmarshal(raw, &file); err != nil {
		return nil, fmt.Errorf("vibedb: decode HNSW catalog: %w", err)
	}

	catalogChanged := false
	for _, meta := range file.Indexes {
		t, exists := d.tables[meta.Table]
		if !exists {
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vhnsw"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".vhnsw.map"))
			_ = os.Remove(filepath.Join(d.dataDir, meta.FileBase+".rbq2"))
			catalogChanged = true
			continue
		}
		entry, err := d.newHNSWEntryFromMeta(meta)
		if err != nil {
			return nil, err
		}
		tableGen := uint64(0)
		if t.collection != nil {
			tableGen = t.collection.Generation()
		}
		loaded := false
		if mapGen, nextID, idToKey, keyToID, mapErr := loadHNSWMapFile(entry.mapPath); mapErr == nil && mapGen == tableGen {
			if meta.Dim == 0 && len(keyToID) == 0 {
				entry.nextDocID = nextID
				entry.docIDToKey = idToKey
				entry.keyToDocID = keyToID
				loaded = true
			} else if idx, loadErr := hnsw.LoadFromFile(entry.vhnswPath); loadErr == nil {
				entry.idx = idx
				entry.nextDocID = nextID
				entry.docIDToKey = idToKey
				entry.keyToDocID = keyToID
				entry.meta.Dim = idx.Config().Dim
				loaded = true
				if entry.meta.UseVVR1 && idx.Len() > 0 {
					vvrRaw, vvrErr := os.ReadFile(entry.vvr1Path)
					if vvrErr == nil {
						if vvr, openErr := hnsw.OpenVamanaRaBitQZeroCopy(vvrRaw); openErr == nil &&
							vvr.Bits() == entry.meta.RaBitQBits &&
							vvr.Dim() == entry.meta.Dim &&
							vvr.Metric() == entry.metric &&
							vvr.Len() == idx.Len() {
							if docIDs, mapErr := loadVVR1MapFile(entry.vvr1MapPath); mapErr == nil && len(docIDs) == vvr.Len() {
								entry.vvr1 = vvr
								entry.vvr1DocIDs = docIDs
								entry.vvr1Dirty = false
							} else {
								loaded = false
							}
						} else {
							loaded = false
						}
					} else {
						loaded = false
					}
				} else if entry.meta.RaBitQBits > 0 && idx.Len() > 0 {
					if rbq, rbqErr := hnsw.LoadIVFRaBitQExFromFile(entry.rbqPath); rbqErr == nil &&
						rbq.Bits() == entry.meta.RaBitQBits &&
						rbq.Dim() == entry.meta.Dim &&
						rbq.Metric() == entry.metric &&
						rbq.Len() == idx.Len() {
						entry.rbqEx = rbq
						entry.rbqDirty = false
					} else {
						loaded = false
					}
				}
			}
		}
		if !loaded {
			// Crash-consistency auto-reconciliation: rebuild from the authoritative
			// durable table and save atomically. The rebuilt graph has
			// the same nodes, levels and docIDs every time, but its links depend on
			// worker scheduling, so two rebuilds of one table are equivalent in
			// recall rather than byte-identical.
			if err := d.rebuildHNSWEntryLocked(entry, t); err != nil {
				return nil, fmt.Errorf("vibedb: rebuild HNSW index %q on open: %w", meta.Name, err)
			}
			if err := entry.persistLocked(tableGen, d.directorySync); err != nil {
				return nil, err
			}
			if entry.meta.Dim != meta.Dim {
				catalogChanged = true
			}
		}
		reg.addEntryLocked(entry)
	}
	if catalogChanged {
		if err := d.persistHNSWCatalogLocked(); err != nil {
			return nil, err
		}
	}
	return reg, nil
}

func (d *database) newHNSWEntryFromMeta(meta hnswIndexMeta) (*hnswIndexEntry, error) {
	metric, normMetric, err := parseHNSWMetricName(meta.Metric)
	if err != nil {
		return nil, err
	}
	quant, rbqBits, useVVR1, normQuant, err := parseHNSWQuantOptions(meta.Quantization)
	if err != nil {
		return nil, err
	}
	colPtr, err := vibejson.CompilePointer(meta.ColumnPath)
	if err != nil {
		return nil, fmt.Errorf("vibedb: compile HNSW index %q pointer %q: %w", meta.Name, meta.ColumnPath, err)
	}
	meta.Metric = normMetric
	meta.Quantization = normQuant
	if rbqBits > 0 {
		meta.RaBitQBits = rbqBits
	}
	if useVVR1 {
		meta.UseVVR1 = true
	}
	if meta.M <= 0 {
		meta.M = hnsw.DefaultM
	}
	if meta.EfConstruction <= 0 {
		meta.EfConstruction = hnsw.DefaultEfConstruction
	}
	if meta.EfSearch <= 0 {
		meta.EfSearch = hnsw.DefaultEfSearch
	}
	if meta.FileBase == "" {
		meta.FileBase = hnswFileBase(meta.Table, meta.Name)
	}
	return &hnswIndexEntry{
		meta:        meta,
		metric:      metric,
		quant:       quant,
		vhnswPath:   filepath.Join(d.dataDir, meta.FileBase+".vhnsw"),
		mapPath:     filepath.Join(d.dataDir, meta.FileBase+".vhnsw.map"),
		rbqPath:     filepath.Join(d.dataDir, meta.FileBase+".rbq2"),
		vvr1Path:    filepath.Join(d.dataDir, meta.FileBase+".vvr1"),
		vvr1MapPath: filepath.Join(d.dataDir, meta.FileBase+".vvr1map"),
		colPtr:      colPtr,
		docIDToKey:  make([]string, 1),
		keyToDocID:  make(map[string]uint64),
	}, nil
}

// extractVectorFromJSON extracts a float32 vector from doc at colPtr into dst[:0].
// Returns (vec, true, nil) when present and non-null, (dst[:0], false, nil) when
// absent or null, or an error when malformed.
func extractVectorFromJSON(colPtr vibejson.CompiledPointer, doc []byte, dst []float32, strScratch []byte) ([]float32, []byte, bool, error) {
	val, found, err := colPtr.GetRaw(doc)
	if err != nil {
		return dst[:0], strScratch, false, err
	}
	if !found || val.IsNull() {
		return dst[:0], strScratch, false, nil
	}
	switch val.Kind() {
	case jsondoc.Array:
		vec, err := ext.ParseVectorTextF32(dst[:0], val.Bytes())
		if err != nil {
			return vec[:0], strScratch, false, err
		}
		if len(vec) == 0 {
			return vec[:0], strScratch, false, nil
		}
		return vec, strScratch, true, nil
	case jsondoc.String:
		raw := val.Bytes()
		var text []byte
		if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' && bytes.IndexByte(raw[1:len(raw)-1], '\\') < 0 {
			text = raw[1 : len(raw)-1]
		} else {
			var decoded string
			if decErr := json.Unmarshal(raw, &decoded); decErr != nil {
				return dst[:0], strScratch, false, decErr
			}
			strScratch = append(strScratch[:0], decoded...)
			text = strScratch
		}
		vec, err := ext.ParseVectorTextF32(dst[:0], text)
		if err != nil {
			return vec[:0], strScratch, false, err
		}
		if len(vec) == 0 {
			return vec[:0], strScratch, false, nil
		}
		return vec, strScratch, true, nil
	default:
		return dst[:0], strScratch, false, fmt.Errorf("vibedb: HNSW vector column must be a vector string or JSON number array, got %v", val.Kind())
	}
}

// HNSW rebuild pipeline bounds. The scan copies rows into one of two
// rotating chunks of at most hnswBuildChunkRows rows / hnswBuildChunkBytes of
// key+document bytes (a single larger row still forms its own chunk), so the
// rebuild holds at most two chunks of raw rows plus one chunk of parsed
// vectors outside the index's own storage, independent of table size.
const (
	hnswBuildChunkRows  = 4096
	hnswBuildChunkBytes = 32 << 20
	hnswExtractBlock    = 16 // rows claimed per extract-worker step
)

// hnswBuildChunk is one batch of scanned rows plus their extracted vectors.
type hnswBuildChunk struct {
	arena  []byte // row r: key = arena[start(r):keyEnd[r]], doc = arena[keyEnd[r]:docEnd[r]]
	keyEnd []int
	docEnd []int

	// Extraction results per row, filled by extract workers.
	vecWorker []int32 // worker arena holding the vector, -1 when the row has none
	vecOff    []int
	vecLen    []int
	rowErr    []error
}

func (c *hnswBuildChunk) reset() {
	c.arena = c.arena[:0]
	c.keyEnd = c.keyEnd[:0]
	c.docEnd = c.docEnd[:0]
}

func (c *hnswBuildChunk) rows() int { return len(c.docEnd) }

func (c *hnswBuildChunk) row(r int) (key, doc []byte) {
	start := 0
	if r > 0 {
		start = c.docEnd[r-1]
	}
	return c.arena[start:c.keyEnd[r]], c.arena[c.keyEnd[r]:c.docEnd[r]]
}

// hnswExtractWorker holds one extract worker's reusable buffers. arena holds
// the worker's vectors for the current chunk; offsets are recorded per row
// because arena may grow while the worker appends.
type hnswExtractWorker struct {
	parse []float32
	str   []byte
	arena []float32
}

// rebuildHNSWEntryLocked rebuilds e from a snapshot of t.
//
// Pipeline: the scan (serial, in key order) copies rows into bounded chunks;
// a processing goroutine extracts each chunk's vectors from JSON with
// GOMAXPROCS workers, then assigns docIDs and the key<->docID map serially in
// scan order (identical to a serial rebuild, including which row's error is
// reported first), then links the chunk into the graph with a parallel
// hnsw.ParallelBuilder. Scanning the next chunk overlaps processing.
func (d *database) rebuildHNSWEntryLocked(e *hnswIndexEntry, t *table) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.nextDocID = 0
	e.docIDToKey = make([]string, 1)
	e.keyToDocID = make(map[string]uint64)
	e.idx = nil
	e.rbqEx = nil
	e.rbqDirty = false
	e.vvr1 = nil
	e.vvr1DocIDs = nil
	e.vvr1Dirty = false

	if t == nil || t.collection == nil {
		if e.meta.Dim > 0 {
			idx, err := hnsw.New(e.hnswConfig(e.meta.Dim, 0))
			if err != nil {
				return err
			}
			e.idx = idx
		}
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

	estRows := int(snap.Len())
	if estRows < 0 {
		estRows = 0
	}
	e.docIDToKey = make([]string, 1, estRows+1)
	e.keyToDocID = make(map[string]uint64, estRows)

	workers := runtime.GOMAXPROCS(0)
	b := &hnswRebuild{
		e:       e,
		estRows: estRows,
		dim:     e.meta.Dim,
		workers: make([]hnswExtractWorker, workers),
	}

	free := make(chan *hnswBuildChunk, 2)
	free <- &hnswBuildChunk{}
	free <- &hnswBuildChunk{}
	work := make(chan *hnswBuildChunk, 2)
	var failed atomic.Bool
	var procErr error
	procDone := make(chan struct{})
	go func() {
		defer close(procDone)
		for c := range work {
			if procErr == nil {
				if err := b.processChunk(c); err != nil {
					procErr = err
					failed.Store(true)
				}
			}
			free <- c
		}
	}()

	errStopped := errors.New("hnsw rebuild stopped")
	cur := <-free
	cur.reset()
	scanErr := rangeTableSnapshotRaw(t, snap, limits.MaxKeyBytes, func(key, doc []byte) error {
		if failed.Load() {
			return errStopped
		}
		cur.arena = append(cur.arena, key...)
		cur.keyEnd = append(cur.keyEnd, len(cur.arena))
		cur.arena = append(cur.arena, doc...)
		cur.docEnd = append(cur.docEnd, len(cur.arena))
		if cur.rows() >= hnswBuildChunkRows || len(cur.arena) >= hnswBuildChunkBytes {
			work <- cur
			cur = <-free
			cur.reset()
		}
		return nil
	})
	if scanErr == nil && cur.rows() > 0 {
		work <- cur
	}
	close(work)
	<-procDone
	if procErr != nil {
		return procErr
	}
	if scanErr != nil {
		return scanErr
	}

	dim := b.dim
	if e.idx == nil && dim > 0 {
		idx, err := hnsw.New(e.hnswConfig(dim, 0))
		if err != nil {
			return err
		}
		e.idx = idx
	}
	if e.meta.UseVVR1 && dim > 0 && len(b.rbqDocIDs) > 0 {
		maxDeg := min(max(e.meta.M*2, 16), 64)
		lBuild := max(e.meta.EfConstruction, 64)
		vvr, vvrErr := hnsw.BuildVamanaRaBitQ(hnsw.VamanaRaBitQConfig{
			Dim:       dim,
			Metric:    e.metric,
			Bits:      e.meta.RaBitQBits,
			MaxDegree: maxDeg,
			LBuild:    lBuild,
			Alpha:     1.2,
			Seed:      hnsw.DefaultSeed,
		}, b.rbqVecs)
		if vvrErr != nil {
			return vvrErr
		}
		e.vvr1 = vvr
		e.vvr1DocIDs = slices.Clone(b.rbqDocIDs)
		e.vvr1Dirty = false
	} else if e.meta.RaBitQBits > 0 && dim > 0 && len(b.rbqDocIDs) > 0 {
		kLists := hnswRBQLists(len(b.rbqDocIDs))
		rbq, rbqErr := hnsw.BuildIVFRaBitQEx(b.rbqVecs, b.rbqDocIDs, dim, e.meta.RaBitQBits, kLists, 8, e.metric, hnsw.DefaultSeed)
		if rbqErr != nil {
			return rbqErr
		}
		e.rbqEx = rbq
		e.rbqDirty = false
	}
	return nil
}

// hnswRebuild is the state of one rebuildHNSWEntryLocked call, owned by the
// processing goroutine.
type hnswRebuild struct {
	e         *hnswIndexEntry
	estRows   int
	dim       int
	workers   []hnswExtractWorker
	builder   *hnsw.ParallelBuilder
	ids       []uint64
	vecs      [][]float32
	rbqDocIDs []uint64
	rbqVecs   []float32
}

// processChunk extracts c's vectors in parallel, assigns docIDs in row order
// and links the chunk's vectors into the index.
func (b *hnswRebuild) processChunk(c *hnswBuildChunk) error {
	e := b.e
	n := c.rows()
	c.vecWorker = slices.Grow(c.vecWorker[:0], n)[:n]
	c.vecOff = slices.Grow(c.vecOff[:0], n)[:n]
	c.vecLen = slices.Grow(c.vecLen[:0], n)[:n]
	c.rowErr = slices.Grow(c.rowErr[:0], n)[:n]

	var next atomic.Int64
	var wg sync.WaitGroup
	nw := min(len(b.workers), (n+hnswExtractBlock-1)/hnswExtractBlock)
	wg.Add(nw)
	for w := 0; w < nw; w++ {
		go func(w int) {
			defer wg.Done()
			ws := &b.workers[w]
			ws.arena = ws.arena[:0]
			for {
				lo := int(next.Add(hnswExtractBlock)) - hnswExtractBlock
				if lo >= n {
					return
				}
				hi := min(lo+hnswExtractBlock, n)
				for r := lo; r < hi; r++ {
					_, doc := c.row(r)
					vec, strBuf, hasVec, err := extractVectorFromJSON(e.colPtr, doc, ws.parse, ws.str)
					ws.parse = vec
					ws.str = strBuf
					c.rowErr[r] = err
					c.vecWorker[r] = -1
					if err != nil || !hasVec {
						continue
					}
					c.vecWorker[r] = int32(w)
					c.vecOff[r] = len(ws.arena)
					c.vecLen[r] = len(vec)
					ws.arena = append(ws.arena, vec...)
				}
			}
		}(w)
	}
	wg.Wait()

	b.ids = b.ids[:0]
	b.vecs = b.vecs[:0]
	for r := 0; r < n; r++ {
		if err := c.rowErr[r]; err != nil {
			return err
		}
		w := c.vecWorker[r]
		if w < 0 {
			continue
		}
		vec := b.workers[w].arena[c.vecOff[r] : c.vecOff[r]+c.vecLen[r]]
		if b.dim == 0 {
			b.dim = len(vec)
			e.meta.Dim = b.dim
		}
		if e.idx == nil {
			idx, err := hnsw.New(e.hnswConfig(b.dim, b.estRows))
			if err != nil {
				return err
			}
			e.idx = idx
		}
		if len(vec) != b.dim {
			return fmt.Errorf("vibedb: HNSW index %q dimension mismatch: expected %d, got %d", e.meta.Name, b.dim, len(vec))
		}
		key, _ := c.row(r)
		e.nextDocID++
		docID := e.nextDocID
		keyStr := string(key)
		e.docIDToKey = append(e.docIDToKey, keyStr)
		e.keyToDocID[keyStr] = docID
		b.ids = append(b.ids, docID)
		b.vecs = append(b.vecs, vec)
		if e.meta.RaBitQBits > 0 {
			b.rbqDocIDs = append(b.rbqDocIDs, docID)
			b.rbqVecs = append(b.rbqVecs, vec...)
		}
	}
	if len(b.ids) == 0 {
		return nil
	}
	if b.builder == nil {
		b.builder = e.idx.NewParallelBuilder(len(b.workers))
	}
	return b.builder.InsertBatch(b.ids, b.vecs)
}

// --- DDL: CREATE INDEX ... USING hnsw & DROP INDEX ---------------------------

type preparedHNSWIndexDDL struct {
	create *sqlast.CreateIndexStmt
}

func (c *conn) prepareHNSWIndexDDL(tree *sqlast.Statement) (*preparedHNSWIndexDDL, error) {
	if tree == nil || tree.Kind != sqlast.KindCreateIndex || tree.CreateIndex == nil {
		return nil, errors.New("vibedb: invalid CREATE INDEX ... USING hnsw descriptor")
	}
	if len(tree.CreateIndex.Paths) != 1 {
		return nil, errors.New("vibedb: USING hnsw requires exactly one vector column")
	}
	if tree.CreateIndex.Unique {
		return nil, errors.New("vibedb: USING hnsw does not support UNIQUE")
	}
	return &preparedHNSWIndexDDL{create: tree.CreateIndex}, nil
}

func (c *conn) execHNSWIndexDDL(ctx context.Context, ddl *preparedHNSWIndexDDL) (sqldriver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if c.tx != nil {
		return nil, ErrDDLInTransaction
	}
	if ddl == nil || ddl.create == nil {
		return nil, errors.New("vibedb: missing prepared HNSW index DDL")
	}
	spec := ddl.create
	colPtr := string(spec.Paths[0].AppendPointer(nil))
	colName := columnNameFromPointer(colPtr)
	idxName := spec.Name
	if idxName == "" {
		idxName = fmt.Sprintf("%s_%s_hnsw_idx", spec.Table, colName)
	}

	meta := hnswIndexMeta{
		Table:          spec.Table,
		Name:           idxName,
		ColumnPath:     colPtr,
		Metric:         "cosine",
		Quantization:   "sq8",
		KeepFloat32:    true,
		M:              hnsw.DefaultM,
		EfConstruction: hnsw.DefaultEfConstruction,
		EfSearch:       hnsw.DefaultEfSearch,
		FileBase:       hnswFileBase(spec.Table, idxName),
	}
	explicitMetric := false
	explicitKeepF32 := false
	if len(spec.OpClasses) > 0 && spec.OpClasses[0] != "" {
		if _, normMetric, err := parseHNSWMetricName(spec.OpClasses[0]); err == nil {
			meta.Metric = normMetric
		}
	}
	for _, opt := range spec.WithParams {
		key := sota5ToLowerASCIIFast(strings.TrimSpace(opt.Name))
		val := strings.TrimSpace(opt.Value)
		switch key {
		case "m":
			n, err := strconv.Atoi(val)
			if err != nil || n < 2 || n > 256 {
				return nil, fmt.Errorf("vibedb: HNSW option m=%q must be an integer in [2, 256]", val)
			}
			meta.M = n
		case "ef_construction":
			n, err := strconv.Atoi(val)
			if err != nil || n < 1 || n > hnswMaxEfSearch {
				return nil, fmt.Errorf("vibedb: HNSW option ef_construction=%q must be a positive integer", val)
			}
			meta.EfConstruction = n
		case "ef_search":
			n, err := strconv.Atoi(val)
			if err != nil || n < 1 || n > hnswMaxEfSearch {
				return nil, fmt.Errorf("vibedb: HNSW option ef_search=%q must be a positive integer", val)
			}
			meta.EfSearch = n
		case "quantization", "quant":
			_, rbqBits, useVVR1, normQuant, err := parseHNSWQuantOptions(val)
			if err != nil {
				return nil, err
			}
			meta.Quantization = normQuant
			meta.RaBitQBits = rbqBits
			meta.UseVVR1 = useVVR1
		case "keep_float32":
			b, err := strconv.ParseBool(sota5ToLowerASCIIFast(val))
			if err != nil {
				return nil, fmt.Errorf("vibedb: HNSW option keep_float32=%q must be boolean", val)
			}
			meta.KeepFloat32 = b
			explicitKeepF32 = true
		case "metric", "distance":
			_, normMetric, err := parseHNSWMetricName(val)
			if err != nil {
				return nil, err
			}
			meta.Metric = normMetric
			explicitMetric = true
		case "opclass":
			if !explicitMetric {
				_, normMetric, err := parseHNSWMetricName(val)
				if err != nil {
					return nil, err
				}
				meta.Metric = normMetric
			}
		default:
			return nil, fmt.Errorf("vibedb: unsupported HNSW index option %q", opt.Name)
		}
	}
	if meta.Quantization == "f32" && !explicitKeepF32 {
		meta.KeepFloat32 = true
	}

	if err := lockContext(ctx, &c.db.mu); err != nil {
		return nil, err
	}
	defer c.db.mu.Unlock()

	t, ok := c.db.tables[spec.Table]
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, spec.Table)
	}
	// Check duplicate name against regular indexes on all tables.
	for tblName, tbl := range c.db.tables {
		for i := range tbl.meta.Indexes {
			if tbl.meta.Indexes[i].Name == idxName {
				if spec.IfNotExists && tblName == spec.Table {
					return result{}, nil
				}
				return nil, fmt.Errorf("%w: %q", ErrIndexExists, idxName)
			}
		}
	}
	reg, err := c.db.hnswRegistryLocked()
	if err != nil {
		return nil, err
	}
	reg.mu.RLock()
	existing, dup := reg.byName[idxName]
	reg.mu.RUnlock()
	if dup {
		if spec.IfNotExists && existing.meta.Table == spec.Table {
			return result{}, nil
		}
		return nil, fmt.Errorf("%w: %q", ErrIndexExists, idxName)
	}

	if err := os.MkdirAll(c.db.dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("vibedb: create table directory for HNSW index: %w", err)
	}
	entry, err := c.db.newHNSWEntryFromMeta(meta)
	if err != nil {
		return nil, err
	}
	if err := c.db.rebuildHNSWEntryLocked(entry, t); err != nil {
		return nil, err
	}
	tableGen := uint64(0)
	if t.collection != nil {
		tableGen = t.collection.Generation()
	}
	entry.mu.Lock()
	persistErr := entry.persistLocked(tableGen, c.db.directorySync)
	entry.mu.Unlock()
	if persistErr != nil {
		return nil, persistErr
	}
	reg.addEntryLocked(entry)
	if err := c.db.persistHNSWCatalogLocked(); err != nil {
		reg.removeEntryLocked(idxName)
		_ = os.Remove(entry.vhnswPath)
		_ = os.Remove(entry.mapPath)
		_ = os.Remove(entry.rbqPath)
		_ = os.Remove(entry.vvr1Path)
		_ = os.Remove(entry.vvr1MapPath)
		return nil, err
	}
	return result{}, nil
}

// validateDropHNSWIndexLocked checks during prepare-time surface validation whether
// drop targets an existing HNSW index.
func (d *database) validateDropHNSWIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.hnsw == nil {
		return false, nil
	}
	d.hnsw.mu.RLock()
	entry, ok := d.hnsw.byName[drop.Name]
	d.hnsw.mu.RUnlock()
	if !ok {
		return false, nil
	}
	if drop.Table != "" && entry.meta.Table != drop.Table {
		if drop.IfExists {
			return true, nil
		}
		return true, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	return true, nil
}

// tryDropHNSWIndexLocked checks if drop targets an HNSW index.
// Returns (handled, err). When handled is true, the caller skips durable table rebuild.
func (d *database) tryDropHNSWIndexLocked(drop *sqlast.DropIndexStmt) (bool, error) {
	if drop == nil || d.hnsw == nil {
		return false, nil
	}
	d.hnsw.mu.RLock()
	entry, ok := d.hnsw.byName[drop.Name]
	d.hnsw.mu.RUnlock()
	if !ok {
		return false, nil
	}
	if drop.Table != "" && entry.meta.Table != drop.Table {
		if drop.IfExists {
			return true, nil
		}
		return true, fmt.Errorf("%w: %q on table %q", ErrIndexNotFound, drop.Name, drop.Table)
	}
	removed := d.hnsw.removeEntryLocked(drop.Name)
	if removed == nil {
		return true, nil
	}
	if err := d.persistHNSWCatalogLocked(); err != nil {
		d.hnsw.addEntryLocked(removed)
		return true, err
	}
	_ = os.Remove(removed.vhnswPath)
	_ = os.Remove(removed.mapPath)
	_ = os.Remove(removed.rbqPath)
	_ = os.Remove(removed.vvr1Path)
	_ = os.Remove(removed.vvr1MapPath)
	_ = d.directorySync(d.dataDir)
	return true, nil
}

// --- Live Mutation & Lifecycle Maintenance Hooks -----------------------------

func (e *hnswIndexEntry) upsertKeyDocLocked(key string, doc []byte) {
	vec, strBuf, hasVec, err := extractVectorFromJSON(e.colPtr, doc, e.parseBuf, e.strBuf)
	e.parseBuf = vec
	e.strBuf = strBuf
	if err != nil || !hasVec {
		e.deleteKeyLocked(key)
		return
	}
	if e.idx == nil {
		idx, newErr := hnsw.New(e.hnswConfig(len(vec), 64))
		if newErr != nil {
			return
		}
		e.idx = idx
		e.meta.Dim = len(vec)
		e.metaDirty = true
	}
	if len(vec) != e.meta.Dim {
		e.deleteKeyLocked(key)
		return
	}
	docID, exists := e.keyToDocID[key]
	if !exists {
		e.nextDocID++
		docID = e.nextDocID
		keyCopy := strings.Clone(key)
		for uint64(len(e.docIDToKey)) <= docID {
			e.docIDToKey = append(e.docIDToKey, "")
		}
		e.docIDToKey[docID] = keyCopy
		e.keyToDocID[keyCopy] = docID
	}
	if err := e.idx.Insert(docID, vec); err == nil {
		if exists && e.rbqEx != nil {
			e.rbqEx.MarkDeleted(docID)
		}
		if e.meta.RaBitQBits > 0 {
			e.rbqDirty = true
		}
		if e.meta.UseVVR1 {
			e.vvr1Dirty = true
		}
		e.dirty = true
		e.dirtyOps++
	}
}

func (e *hnswIndexEntry) deleteKeyLocked(key string) {
	docID, exists := e.keyToDocID[key]
	if !exists {
		return
	}
	if e.idx != nil {
		e.idx.Delete(docID)
	}
	if e.rbqEx != nil {
		e.rbqEx.MarkDeleted(docID)
	}
	if e.meta.RaBitQBits > 0 {
		e.rbqDirty = true
	}
	if e.meta.UseVVR1 {
		e.vvr1Dirty = true
	}
	delete(e.keyToDocID, key)
	if docID < uint64(len(e.docIDToKey)) {
		e.docIDToKey[docID] = ""
	}
	e.dirty = true
	e.dirtyOps++
}

func (d *database) maybeFlushHNSWEntryLocked(e *hnswIndexEntry, t *table) {
	metaDirty := false
	e.mu.Lock()
	if e.metaDirty {
		metaDirty = true
		e.metaDirty = false
	}
	shouldFlush := e.dirty && (e.dirtyOps >= hnswFlushDirtyThreshold || metaDirty)
	if shouldFlush {
		tableGen := uint64(0)
		if t != nil && t.collection != nil {
			tableGen = t.collection.Generation()
		}
		_ = e.persistLocked(tableGen, d.directorySync)
	}
	e.mu.Unlock()
	if metaDirty {
		_ = d.persistHNSWCatalogLocked()
	}
}

func (d *database) hnswOnPutSeedsLocked(tableName string, t *table, seeds []seedDocument) {
	if d.hnsw == nil || len(seeds) == 0 || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.hnsw.tableEntries(tableName) {
		e.mu.Lock()
		for i := range seeds {
			e.upsertKeyDocLocked(seeds[i].key, seeds[i].document)
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnDeleteKeysLocked(tableName string, t *table, keys []string) {
	if d.hnsw == nil || len(keys) == 0 || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.hnsw.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			e.deleteKeyLocked(k)
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnTxTableCommitLocked(tableName string, t *table, state *txTable) {
	if d.hnsw == nil || state == nil || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.hnsw.tableEntries(tableName) {
		e.mu.Lock()
		for wi := range state.writes.count() {
			k, m := state.writes.at(wi)
			if !m.existed && m.remove {
				continue
			}
			if m.remove {
				e.deleteKeyLocked(k)
			} else {
				e.upsertKeyDocLocked(k, m.document())
			}
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnFKEditsLocked(tableName string, t *table, keys []string, edits map[string]*fkPlannedEdit) {
	if d.hnsw == nil || len(keys) == 0 || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	for _, e := range d.hnsw.tableEntries(tableName) {
		e.mu.Lock()
		for _, k := range keys {
			ed := edits[k]
			if ed == nil || (!ed.existed && ed.remove) {
				continue
			}
			if ed.remove {
				e.deleteKeyLocked(k)
			} else {
				e.upsertKeyDocLocked(k, ed.newDoc)
			}
		}
		e.mu.Unlock()
		d.maybeFlushHNSWEntryLocked(e, t)
	}
}

func (d *database) hnswOnTruncateTableLocked(tableName string, t *table) {
	if d.hnsw == nil || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	tableGen := uint64(0)
	if t != nil && t.collection != nil {
		tableGen = t.collection.Generation()
	}
	for _, e := range d.hnsw.tableEntries(tableName) {
		e.mu.Lock()
		e.nextDocID = 0
		e.docIDToKey = make([]string, 1)
		e.keyToDocID = make(map[string]uint64)
		e.rbqEx = nil
		e.rbqDirty = false
		if e.meta.Dim > 0 {
			if idx, err := hnsw.New(e.hnswConfig(e.meta.Dim, 0)); err == nil {
				e.idx = idx
			} else {
				e.idx = nil
			}
		} else {
			e.idx = nil
		}
		_ = e.persistLocked(tableGen, d.directorySync)
		e.mu.Unlock()
	}
}

func (d *database) hnswOnDropTableLocked(tableName string) {
	if d.hnsw == nil || !d.hnsw.hasTableIndexes(tableName) {
		return
	}
	entries := d.hnsw.tableEntries(tableName)
	for _, e := range entries {
		d.hnsw.removeEntryLocked(e.meta.Name)
		_ = os.Remove(e.vhnswPath)
		_ = os.Remove(e.mapPath)
		_ = os.Remove(e.rbqPath)
		_ = os.Remove(e.vvr1Path)
		_ = os.Remove(e.vvr1MapPath)
	}
	_ = d.persistHNSWCatalogLocked()
	_ = d.directorySync(d.dataDir)
}

func (d *database) flushHNSWIndexesLocked() error {
	if d.hnsw == nil {
		return nil
	}
	d.hnsw.mu.RLock()
	entries := make([]*hnswIndexEntry, 0, len(d.hnsw.byName))
	for _, e := range d.hnsw.byName {
		entries = append(entries, e)
	}
	d.hnsw.mu.RUnlock()

	var firstErr error
	metaChanged := false
	for _, e := range entries {
		e.mu.Lock()
		if e.metaDirty {
			metaChanged = true
			e.metaDirty = false
		}
		if e.dirty {
			tableGen := uint64(0)
			if t := d.tables[e.meta.Table]; t != nil && t.collection != nil {
				tableGen = t.collection.Generation()
			}
			if err := e.persistLocked(tableGen, d.directorySync); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		e.mu.Unlock()
	}
	if metaChanged {
		if err := d.persistHNSWCatalogLocked(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// --- SET [LOCAL] hnsw.ef_search = <N> ----------------------------------------

func (c *conn) execSetConfig(stmt *sqlast.SetConfigStmt) (sqldriver.Result, error) {
	if stmt == nil {
		return nil, errors.New("vibedb: missing SET configuration descriptor")
	}
	switch sota5ToLowerASCIIFast(stmt.Name) {
	case "hnsw.ef_search":
		local := c.txLocalSettings()
		if stmt.Reset {
			if stmt.Local && local != nil {
				local.hnswEfSearch = 0
				local.hasHNSWEfSearch = true
			} else {
				c.hnswEfSearch = 0
			}
			return result{}, nil
		}
		val, err := strconv.Atoi(strings.TrimSpace(stmt.Value))
		if err != nil || val < 1 || val > hnswMaxEfSearch {
			return nil, fmt.Errorf("vibedb: invalid value %q for parameter \"hnsw.ef_search\" (expected integer in [1, %d])", stmt.Value, hnswMaxEfSearch)
		}
		if stmt.Local && local != nil {
			local.hnswEfSearch = val
			local.hasHNSWEfSearch = true
		} else if !stmt.Local {
			c.hnswEfSearch = val
		}
		return result{}, nil
	case "pg_trgm.similarity_threshold":
		local := c.txLocalSettings()
		if stmt.Reset {
			if stmt.Local && local != nil {
				local.trgmSimThreshold = 0.3
				local.hasTrgmSimThreshold = true
			} else if c.sidecars != nil {
				c.sidecars.trgmSimThreshold = 0
				c.sidecars.hasTrgmSimThreshold = false
			}
			return result{}, nil
		}
		f, err := strconv.ParseFloat(strings.TrimSpace(stmt.Value), 32)
		if err != nil || f < 0 || f > 1 {
			return nil, fmt.Errorf("vibedb: invalid value %q for parameter \"pg_trgm.similarity_threshold\" (expected float in [0, 1])", stmt.Value)
		}
		if stmt.Local && local != nil {
			local.trgmSimThreshold = float32(f)
			local.hasTrgmSimThreshold = true
		} else if !stmt.Local {
			sc := c.ensureSidecars()
			sc.trgmSimThreshold = float32(f)
			sc.hasTrgmSimThreshold = true
		}
		return result{}, nil
	case "pg_trgm.word_similarity_threshold", "ivfflat.probes":
		return result{}, nil
	case "client_encoding":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !sota5EqFoldASCII(v, "UTF8") && !sota5EqFoldASCII(v, "UTF-8") && !sota5EqFoldASCII(v, "UNICODE") && !sota5EqFoldASCII(v, "DEFAULT") {
				return nil, fmt.Errorf("vibedb: unsupported client_encoding %q (expected UTF8)", stmt.Value)
			}
		}
		return result{}, nil
	case "standard_conforming_strings":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !sota5EqFoldASCII(v, "on") && !sota5EqFoldASCII(v, "true") && v != "1" && !sota5EqFoldASCII(v, "yes") && !sota5EqFoldASCII(v, "default") {
				return nil, fmt.Errorf("vibedb: standard_conforming_strings must be on (got %q)", stmt.Value)
			}
		}
		return result{}, nil
	case "search_path":
		if !stmt.Reset {
			for _, part := range strings.Split(stmt.Value, ",") {
				p := strings.Trim(strings.TrimSpace(part), `"`)
				if p == "" || sota5EqFoldASCII(p, "public") || sota5EqFoldASCII(p, "pg_catalog") || sota5EqFoldASCII(p, "$user") || sota5EqFoldASCII(p, "default") {
					continue
				}
				return nil, fmt.Errorf("vibedb: unsupported search_path schema %q", p)
			}
		}
		return result{}, nil
	case "statement_timeout",
		"lock_timeout",
		"idle_in_transaction_session_timeout",
		"idle_session_timeout",
		"check_function_bodies",
		"xmloption",
		"client_min_messages",
		"row_security",
		"default_tablespace",
		"default_table_access_method",
		"default_transaction_isolation",
		"default_transaction_read_only",
		"application_name",
		"bytea_output",
		"datestyle",
		"extra_float_digits",
		"intervalstyle",
		"synchronous_commit",
		"timezone",
		"transaction_timeout",
		"all":
		return result{}, nil
	default:
		return nil, fmt.Errorf("vibedb: unrecognized configuration parameter %q", stmt.Name)
	}
}

func (c *conn) effectiveHNSWEfSearch() int {
	if local := c.txLocalSettings(); local != nil && local.hasHNSWEfSearch {
		return local.hnswEfSearch
	}
	return c.hnswEfSearch
}

// --- Query Pushdown Planning & Execution -------------------------------------

type hnswQueryPlan struct {
	tableName       string
	colPath         string
	metric          hnsw.Metric
	nullsFirst      bool // NULL distances sort first, and the index has no NULL vectors
	constVec        []float32
	vecParamOrdinal int // -1 when constVec is used
	constLimit      int
	limitOrdinal    int // -1 when constLimit is used
	constOffset     int
	offsetOrdinal   int // -1 when constOffset is used
	fastPred        []hnswFastPredTerm
	filterStmt      *query.Statement
}

// hnswFastPredTerm is a pre-compiled direct JSON-pointer predicate evaluated
// inside SearchFilteredInto without indexing full documents (0 allocs/op).
type hnswFastPredTerm struct {
	ptr     vibejson.CompiledPointer
	kind    sqlast.ExprKind // ExprCompare or ExprIsNull
	op      sqlast.CmpOp
	negated bool
	val     sqlast.Operand
}

func compileHNSWFastPred(expr *sqlast.Expr) ([]hnswFastPredTerm, bool) {
	if expr == nil {
		return nil, false
	}
	var terms []hnswFastPredTerm
	var walk func(e *sqlast.Expr) bool
	walk = func(e *sqlast.Expr) bool {
		if e == nil {
			return false
		}
		switch e.Kind {
		case sqlast.ExprAnd:
			if len(e.Kids) == 0 {
				return false
			}
			for _, k := range e.Kids {
				if !walk(k) {
					return false
				}
			}
			return true
		case sqlast.ExprCompare:
			if e.Path == nil || e.Path.Source != 0 || len(e.Path.Segments) == 0 ||
				e.RightPath != nil || e.Subquery != nil {
				return false
			}
			switch e.Value.Kind {
			case sqlast.OperandString, sqlast.OperandNumber, sqlast.OperandBool, sqlast.OperandParam:
			default:
				return false
			}
			ptr, err := vibejson.CompilePointer(string(e.Path.AppendPointer(nil)))
			if err != nil {
				return false
			}
			terms = append(terms, hnswFastPredTerm{
				ptr:  ptr,
				kind: sqlast.ExprCompare,
				op:   e.Op,
				val:  e.Value,
			})
			return true
		case sqlast.ExprIsNull:
			if e.Path == nil || e.Path.Source != 0 || len(e.Path.Segments) == 0 {
				return false
			}
			ptr, err := vibejson.CompilePointer(string(e.Path.AppendPointer(nil)))
			if err != nil {
				return false
			}
			terms = append(terms, hnswFastPredTerm{
				ptr:     ptr,
				kind:    sqlast.ExprIsNull,
				negated: e.Negated,
			})
			return true
		default:
			return false
		}
	}
	if !walk(expr) || len(terms) == 0 {
		return nil, false
	}
	return terms, true
}

func evalHNSWFastPred(terms []hnswFastPredTerm, doc []byte, args []any) (matched bool, ok bool) {
	for i := range terms {
		t := &terms[i]
		v, found, err := t.ptr.GetRaw(doc)
		if err != nil {
			return false, false
		}
		if t.kind == sqlast.ExprIsNull {
			isNull := !found || v.IsNull()
			if t.negated {
				if isNull {
					return false, true
				}
			} else if !isNull {
				return false, true
			}
			continue
		}
		if !found || v.IsNull() {
			return false, true
		}
		var cmp int
		switch t.val.Kind {
		case sqlast.OperandString:
			if v.Kind() != jsondoc.String {
				return false, true
			}
			raw := v.Bytes()
			if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || bytes.IndexByte(raw[1:len(raw)-1], '\\') >= 0 {
				return false, false
			}
			cmp = strings.Compare(byteview.String(raw[1:len(raw)-1]), t.val.Text)
		case sqlast.OperandBool:
			if v.Kind() != jsondoc.Bool {
				return false, true
			}
			bv, _ := v.Bool()
			switch {
			case bv == t.val.Bool:
				cmp = 0
			case !bv && t.val.Bool:
				cmp = -1
			default:
				cmp = 1
			}
		case sqlast.OperandNumber:
			if v.Kind() != jsondoc.Number {
				return false, true
			}
			numBytes, _ := v.NumberBytes()
			lv, err1 := strconv.ParseFloat(byteview.String(numBytes), 64)
			rv, err2 := strconv.ParseFloat(t.val.Text, 64)
			if err1 != nil || err2 != nil {
				return false, false
			}
			switch {
			case lv < rv:
				cmp = -1
			case lv > rv:
				cmp = 1
			default:
				cmp = 0
			}
		case sqlast.OperandParam:
			if t.val.Ordinal >= len(args) {
				return false, false
			}
			arg := args[t.val.Ordinal]
			if arg == nil {
				return false, true
			}
			switch av := arg.(type) {
			case string:
				if v.Kind() != jsondoc.String {
					return false, true
				}
				raw := v.Bytes()
				if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || bytes.IndexByte(raw[1:len(raw)-1], '\\') >= 0 {
					return false, false
				}
				cmp = strings.Compare(byteview.String(raw[1:len(raw)-1]), av)
			case int64:
				if v.Kind() != jsondoc.Number {
					return false, true
				}
				numBytes, _ := v.NumberBytes()
				lv, err := strconv.ParseInt(byteview.String(numBytes), 10, 64)
				if err != nil {
					lf, err2 := strconv.ParseFloat(byteview.String(numBytes), 64)
					if err2 != nil {
						return false, false
					}
					rf := float64(av)
					if lf < rf {
						cmp = -1
					} else if lf > rf {
						cmp = 1
					}
				} else if lv < av {
					cmp = -1
				} else if lv > av {
					cmp = 1
				}
			case float64:
				if v.Kind() != jsondoc.Number {
					return false, true
				}
				numBytes, _ := v.NumberBytes()
				lf, err := strconv.ParseFloat(byteview.String(numBytes), 64)
				if err != nil {
					return false, false
				}
				if lf < av {
					cmp = -1
				} else if lf > av {
					cmp = 1
				}
			case bool:
				if v.Kind() != jsondoc.Bool {
					return false, true
				}
				bv, _ := v.Bool()
				switch {
				case bv == av:
					cmp = 0
				case !bv && av:
					cmp = -1
				default:
					cmp = 1
				}
			default:
				return false, false
			}
		default:
			return false, false
		}
		var pass bool
		switch t.op {
		case sqlast.OpEq:
			pass = cmp == 0
		case sqlast.OpNe:
			pass = cmp != 0
		case sqlast.OpLt:
			pass = cmp < 0
		case sqlast.OpLe:
			pass = cmp <= 0
		case sqlast.OpGt:
			pass = cmp > 0
		case sqlast.OpGe:
			pass = cmp >= 0
		}
		if !pass {
			return false, true
		}
	}
	return true, true
}

func (p *hnswQueryPlan) release() {
	if p != nil && p.filterStmt != nil {
		p.filterStmt.Release()
		p.filterStmt = nil
	}
}

func unwrapScalarCast(e *sqlast.ScalarExpr) *sqlast.ScalarExpr {
	for e != nil && e.Kind == sqlast.ScalarCast {
		e = e.Left
	}
	return e
}

func extractHNSWDistanceOrder(sel *sqlast.SelectStmt) (colPath string, metric hnsw.Metric, qExpr *sqlast.ScalarExpr, ok bool) {
	if sel == nil || len(sel.OrderBy) == 0 {
		return "", 0, nil, false
	}
	term := sel.OrderBy[0]
	if term.Nulls == sqlast.WindowNullsFirst {
		return "", 0, nil, false
	}
	expr := term.Scalar
	if term.Output > 0 && term.Output <= len(sel.Columns) {
		expr = sel.Columns[term.Output-1].Scalar
	}
	expr = unwrapScalarCast(expr)
	if expr == nil {
		return "", 0, nil, false
	}

	var arg0, arg1 *sqlast.ScalarExpr

	// Handle pgvector binary operators (<=>, <->, <#>) and (const - (col <=> q)) DESC.
	if expr.Kind == sqlast.ScalarBinary {
		switch expr.Op {
		case sqlast.ScalarVecCosineDist:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricCosine
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarVecL2Dist:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricL2
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarVecInnerProduct:
			if term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricInnerProduct
			arg0, arg1 = unwrapScalarCast(expr.Left), unwrapScalarCast(expr.Right)
		case sqlast.ScalarSubtract:
			// Support ORDER BY (1.0 - (embedding <=> q)) DESC (cosine similarity).
			right := unwrapScalarCast(expr.Right)
			if term.Desc && expr.Left != nil && expr.Left.Kind == sqlast.ScalarLiteral &&
				right != nil && right.Kind == sqlast.ScalarBinary && right.Op == sqlast.ScalarVecCosineDist {
				metric = hnsw.MetricCosine
				arg0, arg1 = unwrapScalarCast(right.Left), unwrapScalarCast(right.Right)
			} else {
				return "", 0, nil, false
			}
		default:
			return "", 0, nil, false
		}
	} else {
		// Recognize function calls: cosine_distance(col, q) ASC, l2_distance(col, q) ASC,
		// -inner_product(col, q) ASC, or inner_product(col, q) DESC.
		negated := false
		if expr.Kind == sqlast.ScalarUnary && expr.Op == sqlast.ScalarNegative {
			negated = true
			expr = unwrapScalarCast(expr.Left)
		}
		if expr == nil || expr.Kind != sqlast.ScalarFunc || len(expr.Whens) != 2 {
			return "", 0, nil, false
		}

		funcName := expr.Value.Text
		switch funcName {
		case "cosine_distance":
			if negated || term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricCosine
		case "l2_distance":
			if negated || term.Desc {
				return "", 0, nil, false
			}
			metric = hnsw.MetricL2
		case "inner_product":
			if (negated && !term.Desc) || (!negated && term.Desc) {
				metric = hnsw.MetricInnerProduct
			} else {
				return "", 0, nil, false
			}
		default:
			return "", 0, nil, false
		}
		arg0 = unwrapScalarCast(expr.Whens[0].Result)
		arg1 = unwrapScalarCast(expr.Whens[1].Result)
	}

	if arg0 == nil || arg1 == nil {
		return "", 0, nil, false
	}

	var pathExpr *sqlast.PathExpr
	switch {
	case arg0.Kind == sqlast.ScalarPath && arg0.Path != nil && arg0.Path.Source == 0 && len(arg0.Path.Segments) > 0:
		pathExpr = arg0.Path
		qExpr = arg1
	case arg1.Kind == sqlast.ScalarPath && arg1.Path != nil && arg1.Path.Source == 0 && len(arg1.Path.Segments) > 0:
		pathExpr = arg1.Path
		qExpr = arg0
	default:
		return "", 0, nil, false
	}
	if qExpr.Kind != sqlast.ScalarLiteral {
		return "", 0, nil, false
	}
	return string(pathExpr.AppendPointer(nil)), metric, qExpr, true
}

func compileHNSWQueryPlan(src string, sel *sqlast.SelectStmt) *hnswQueryPlan {
	if sel == nil || len(sel.From) != 1 || sel.From[0].Kind != sqlast.RelationTable {
		return nil
	}
	if sel.Set != nil || sel.With != nil || len(sel.GroupBy) != 0 ||
		sel.Having != nil || sel.Distinct || len(sel.Windows) != 0 ||
		(sel.Extensions != nil && len(sel.Extensions.DistinctOn) != 0) {
		return nil
	}
	if sel.Limit == nil {
		return nil
	}

	colPath, metric, qExpr, ok := extractHNSWDistanceOrder(sel)
	if !ok {
		return nil
	}

	plan := &hnswQueryPlan{
		tableName:       sel.From[0].Name,
		colPath:         colPath,
		metric:          metric,
		nullsFirst:      sel.OrderBy[0].Desc && sel.OrderBy[0].Nulls == sqlast.WindowNullsDefault,
		vecParamOrdinal: -1,
		limitOrdinal:    -1,
		offsetOrdinal:   -1,
	}

	switch qExpr.Value.Kind {
	case sqlast.OperandString:
		vec, err := ext.ParseVectorTextF32(nil, byteview.Bytes(qExpr.Value.Text))
		if err != nil || len(vec) == 0 {
			return nil
		}
		plan.constVec = vec
	case sqlast.OperandParam:
		plan.vecParamOrdinal = qExpr.Value.Ordinal
	default:
		return nil
	}

	switch sel.Limit.Kind {
	case sqlast.OperandNumber:
		n, err := strconv.Atoi(sel.Limit.Text)
		if err != nil || n < 0 {
			return nil
		}
		plan.constLimit = n
	case sqlast.OperandParam:
		plan.limitOrdinal = sel.Limit.Ordinal
	default:
		return nil
	}

	if sel.Offset != nil {
		switch sel.Offset.Kind {
		case sqlast.OperandNumber:
			n, err := strconv.Atoi(sel.Offset.Text)
			if err != nil || n < 0 {
				return nil
			}
			plan.constOffset = n
		case sqlast.OperandParam:
			plan.offsetOrdinal = sel.Offset.Ordinal
		default:
			return nil
		}
	}

	if sel.Where != nil {
		if fastPred, ok := compileHNSWFastPred(sel.Where); ok {
			plan.fastPred = fastPred
		}
		// Prepare a minimal filter-only query reusing the exact placeholder ordinals.
		// Projecting one lightweight path avoids activating statementScalar unless
		// the WHERE predicate itself uses scalar expressions.
		filterSel := &sqlast.SelectStmt{
			Columns: []sqlast.ResultColumn{{
				Path: &sqlast.PathExpr{
					Source:   0,
					Segments: []sqlast.Segment{{Key: "__hnsw_f"}},
				},
			}},
			From:   sel.From,
			Where:  sel.Where,
			Params: sel.Params,
		}
		filterStmt, err := query.PrepareParsedStatement(src, filterSel)
		if err != nil || filterStmt.RequiresCatalog() {
			if filterStmt != nil {
				filterStmt.Release()
			}
			return nil
		}
		plan.filterStmt = filterStmt
	}
	return plan
}

func bindHNSWIntOperand(constVal, ordinal int, args []any) (int, bool) {
	if ordinal < 0 {
		return constVal, true
	}
	if ordinal >= len(args) {
		return 0, false
	}
	switch v := args[ordinal].(type) {
	case int64:
		if v < 0 || v > math.MaxInt32 {
			return 0, false
		}
		return int(v), true
	case int:
		if v < 0 || v > math.MaxInt32 {
			return 0, false
		}
		return v, true
	case int32:
		if v < 0 {
			return 0, false
		}
		return int(v), true
	case uint64:
		if v > math.MaxInt32 {
			return 0, false
		}
		return int(v), true
	case query.Number:
		n, err := strconv.Atoi(string(v))
		if err != nil || n < 0 {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func parseHNSWQueryVectorParam(dst []float32, arg any) ([]float32, bool) {
	switch v := arg.(type) {
	case string:
		vec, err := ext.ParseVectorTextF32(dst[:0], byteview.Bytes(v))
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case []byte:
		vec, err := ext.ParseVectorTextF32(dst[:0], v)
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case vibejson.RawValue:
		vec, err := ext.ParseVectorTextF32(dst[:0], v.Bytes())
		if err != nil || len(vec) == 0 {
			return dst[:0], false
		}
		return vec, true
	case []float32:
		if len(v) == 0 {
			return dst[:0], false
		}
		dst = append(dst[:0], v...)
		return dst, true
	default:
		return dst[:0], false
	}
}

// hnswFilterEval holds reusable per-connection state for zero-closure-alloc
// hybrid filtered HNSW search via SearchFilteredInto.
type hnswFilterEval struct {
	entry      *hnswIndexEntry
	table      *table
	snap       *durable.Snapshot
	fastPred   []hnswFastPredTerm
	filterStmt *query.Statement
	exec       query.Exec
	args       []any
	rawBuf     []byte
	rawSrc     query.ValidatedRawSource
	err        error
}

func (f *hnswFilterEval) match(docID uint64) bool {
	if f.err != nil {
		return false
	}
	if docID == 0 || docID >= uint64(len(f.entry.docIDToKey)) {
		return false
	}
	key := f.entry.docIDToKey[docID]
	if key == "" {
		return false
	}
	raw, found, err := snapshotAppendRawForTable(f.table, f.snap, f.rawBuf[:0], byteview.Bytes(key))
	f.rawBuf = raw
	if err != nil {
		f.err = err
		return false
	}
	if !found {
		return false
	}
	if len(f.fastPred) > 0 {
		if matched, ok := evalHNSWFastPred(f.fastPred, raw, f.args); ok {
			return matched
		}
	}
	f.rawSrc.Bind(raw)
	cursor, err := f.filterStmt.RunInto(&f.exec, query.FromValidatedRaw(&f.rawSrc), f.args)
	if err != nil {
		f.err = err
		return false
	}
	return cursor.Next()
}

// hnswQuerySource attempts to push an ORDER BY <distance> LIMIT K query straight
// into an HNSW index (SearchInto or SearchFilteredInto).
//
// Caller holds db.mu.RLock() (or owns a clean tx snapshot).
// Returns (source, used, needVectorExt, err). When used is false, the caller falls
// back transparently to the regular full-scan path.
func (c *conn) hnswQuerySource(
	ctx context.Context,
	plan *hnswQueryPlan,
	t *table,
	snap *durable.Snapshot,
	args []any,
) (query.Source, bool, bool, error) {
	if plan == nil || c.db == nil || c.db.hnsw == nil || t == nil {
		return query.Source{}, false, false, nil
	}
	entry := c.db.hnsw.lookupForQuery(plan.tableName, plan.colPath, plan.metric)
	if entry == nil {
		return query.Source{}, false, false, nil
	}

	limit, ok := bindHNSWIntOperand(plan.constLimit, plan.limitOrdinal, args)
	if !ok {
		return query.Source{}, false, false, nil
	}
	offset, ok := bindHNSWIntOperand(plan.constOffset, plan.offsetOrdinal, args)
	if !ok {
		return query.Source{}, false, false, nil
	}
	if limit == 0 {
		return query.FromSnapshot(store.Snapshot{}), true, false, nil
	}
	searchK := limit + offset
	if searchK <= 0 || searchK > hnswMaxEfSearch {
		return query.Source{}, false, false, nil
	}

	var qvec []float32
	if plan.vecParamOrdinal >= 0 {
		if plan.vecParamOrdinal >= len(args) {
			return query.Source{}, false, false, nil
		}
		var parsed bool
		c.hnswQueryVec, parsed = parseHNSWQueryVectorParam(c.hnswQueryVec, args[plan.vecParamOrdinal])
		if !parsed {
			return query.Source{}, false, false, nil
		}
		qvec = c.hnswQueryVec
	} else {
		qvec = plan.constVec
	}

	entry.mu.RLock()
	idx := entry.idx
	if idx == nil || len(qvec) != entry.meta.Dim {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	if t.collection == nil && snap == nil {
		entry.mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, false, nil
	}

	var ownSnap bool
	if snap == nil {
		if err := t.collection.SnapshotInto(&c.hnswSnap); err != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
		snap = &c.hnswSnap
		ownSnap = true
	}
	if ownSnap {
		defer c.hnswSnap.Close()
	}

	indexedCount := idx.Len()
	totalRows := int(snap.Len())
	if plan.nullsFirst && indexedCount < totalRows {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	ef := c.effectiveHNSWEfSearch()

	var results []hnsw.SearchResult
	var searchErr error
	if plan.filterStmt == nil && entry.vvr1 != nil && !entry.vvr1Dirty {
		results, searchErr = entry.searchVVR1Into(qvec, searchK, ef, c.hnswResults[:0])
	} else if plan.filterStmt == nil && entry.rbqEx != nil && !entry.rbqDirty {
		results, searchErr = entry.searchRBQExInto(qvec, searchK, ef, c.hnswResults[:0])
	} else if plan.filterStmt == nil {
		results, searchErr = idx.SearchInto(qvec, searchK, ef, c.hnswResults[:0])
	} else {
		// For filtered hybrid queries, expand ef slightly when caller left it default
		// so selective filters retain high recall while keeping sub-ms latency.
		if ef <= 0 {
			ef = entry.meta.EfSearch
			if minFiltered := max(searchK*4, 128); ef < minFiltered {
				ef = minFiltered
			}
			if indexedCount > 0 && ef > indexedCount {
				ef = indexedCount
			}
		}
		c.hnswFilter.entry = entry
		c.hnswFilter.table = t
		c.hnswFilter.snap = snap
		c.hnswFilter.fastPred = plan.fastPred
		c.hnswFilter.filterStmt = plan.filterStmt
		c.hnswFilter.exec.Options = c.exec.Options
		c.hnswFilter.exec.Options.Workers = 1
		if c.db.extensions == nil || !c.db.extensions.IsEnabled("vector") {
			c.hnswFilter.exec.Options.Extensions = c.db.hnsw.vectorFallbackExt(c.db.extensions)
		}
		c.hnswFilter.args = args
		c.hnswFilter.err = nil
		if c.hnswFilterFn == nil {
			c.hnswFilterFn = c.hnswFilter.match
		}
		results, searchErr = idx.SearchFilteredInto(qvec, searchK, ef, c.hnswFilterFn, c.hnswResults[:0])
		filterErr := c.hnswFilter.err
		// Clear borrowed pointers so idle connections never pin snapshots/args.
		c.hnswFilter.entry = nil
		c.hnswFilter.table = nil
		c.hnswFilter.snap = nil
		c.hnswFilter.fastPred = nil
		c.hnswFilter.filterStmt = nil
		c.hnswFilter.args = nil
		c.hnswFilter.rawSrc.Bind(nil)
		if filterErr != nil {
			entry.mu.RUnlock()
			return query.Source{}, false, false, filterErr
		}
	}
	c.hnswResults = results
	if searchErr != nil {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}
	// If the table contains unindexed NULL-vector rows and HNSW returned fewer
	// than searchK results, fall back so NULL-vector tail rows remain SQL-exact.
	if len(results) < searchK && indexedCount < totalRows {
		entry.mu.RUnlock()
		return query.Source{}, false, false, nil
	}

	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for i := range results {
		if i&31 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				entry.mu.RUnlock()
				return query.Source{}, false, false, err
			}
		}
		docID := results[i].ID
		if docID == 0 || docID >= uint64(len(entry.docIDToKey)) {
			continue
		}
		key := entry.docIDToKey[docID]
		if key == "" {
			continue
		}
		var found bool
		var err error
		document, found, err = snapshotAppendRawForTable(t, snap, document[:0], byteview.Bytes(key))
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
		if !found {
			continue
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			entry.mu.RUnlock()
			return query.Source{}, false, false, err
		}
	}
	c.pointRaw = document
	entry.mu.RUnlock()

	needVectorExt := c.db.extensions == nil || !c.db.extensions.IsEnabled("vector")
	return query.FromSegment(&c.pointDocs), true, needVectorExt, nil
}

// populatePGHNSWIndexes appends HNSW vector indexes to pg_catalog.pg_indexes.
func populatePGHNSWIndexes(col *store.Table, snap *pgCatalogSnapshot, seq int, buf []byte) (int, []byte, error) {
	if snap == nil || len(snap.hnswIndexes) == 0 {
		return seq, buf, nil
	}
	for _, idx := range snap.hnswIndexes {
		colName := columnNameFromPointer(idx.ColumnPath)
		indexDef := fmt.Sprintf(
			"CREATE INDEX %s ON public.%s USING hnsw (%s) WITH (m=%d, ef_construction=%d, quantization='%s', metric='%s')",
			idx.Name, idx.Table, colName, idx.M, idx.EfConstruction, idx.Quantization, idx.Metric,
		)
		seq++
		w := newPGJSONBuilder(buf[:0])
		w = w.RawUnchecked(`{"schemaname":"public","tablename":`).String(idx.Table).
			RawUnchecked(`,"indexname":`).String(idx.Name).
			RawUnchecked(`,"tablespace":null,"indexdef":`).String(indexDef).
			RawByteUnchecked('}')
		buf = w.Bytes()
		if err := putCatalogRow(col, seq, buf); err != nil {
			return seq, buf, err
		}
	}
	return seq, buf, nil
}
