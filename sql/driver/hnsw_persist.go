//go:build !noext

package driver

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/hnsw"
	"github.com/thesyncim/vibejson"
)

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
	if err := saveVectorMap(e.mapPath, hnswMapMagic, tableGen, e.nextDocID, e.docIDToKey, e.keyToDocID, syncDirFn); err != nil {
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
		t, exists := d.tables.find(meta.Table)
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
		if mapGen, nextID, idToKey, keyToID, mapErr := loadVectorMap(entry.mapPath, hnswMapMagic, "HNSW"); mapErr == nil && mapGen == tableGen {
			if meta.Dim == 0 && keyToID.Len() == 0 {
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
		meta.FileBase = sidecarFileBase("hnsw", meta.Table, meta.Name)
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
		keyToDocID:  bytemap.NewTable[uint64](0),
	}, nil
}
