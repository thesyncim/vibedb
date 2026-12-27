package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

const sidecarMapHeaderSize = 8 + 4 + 8 + 8 + 4

// All map files share a header, an ordered stream of live entries and a
// checksum. Version 2 adds a length-prefixed partition key after each key.
type sidecarMapWriter struct {
	buf     []byte
	written uint32
}

func newSidecarMapWriter(magic [8]byte, version uint32, tableGen, nextDocID uint64, entryBytes int) sidecarMapWriter {
	buf := make([]byte, sidecarMapHeaderSize, sidecarMapHeaderSize+entryBytes+sha256.Size)
	copy(buf[:8], magic[:])
	binary.LittleEndian.PutUint32(buf[8:12], version)
	binary.LittleEndian.PutUint64(buf[12:20], tableGen)
	binary.LittleEndian.PutUint64(buf[20:28], nextDocID)
	return sidecarMapWriter{buf: buf}
}

func (w *sidecarMapWriter) appendKey(key []byte) {
	w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(key)))
	w.buf = append(w.buf, key...)
}

func (w *sidecarMapWriter) add(docID uint64, key []byte) {
	w.buf = binary.LittleEndian.AppendUint64(w.buf, docID)
	w.appendKey(key)
	w.written++
}

func (w *sidecarMapWriter) save(path string, syncDirFn func(string) error) error {
	binary.LittleEndian.PutUint32(w.buf[28:32], w.written)
	sum := sha256.Sum256(w.buf)
	return atomicWriteFile(path, append(w.buf, sum[:]...), syncDirFn)
}

func readSidecarMap(path string, magic [8]byte, kind string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	const minSize = sidecarMapHeaderSize + sha256.Size
	if len(raw) < minSize {
		return nil, fmt.Errorf("vibedb: truncated %s map file", kind)
	}
	payloadEnd := len(raw) - sha256.Size
	sum := sha256.Sum256(raw[:payloadEnd])
	if !bytes.Equal(sum[:], raw[payloadEnd:]) {
		if kind == "HNSW" {
			return nil, errors.New("vibedb: HNSW map file checksum mismatch")
		}
		return nil, errors.New("vibedb: sidecar map checksum mismatch")
	}
	if !bytes.Equal(raw[0:8], magic[:]) {
		return nil, fmt.Errorf("vibedb: invalid %s map magic", kind)
	}
	if ver := binary.LittleEndian.Uint32(raw[8:12]); ver != 1 {
		return nil, fmt.Errorf("vibedb: unsupported %s map version %d", kind, ver)
	}
	return raw, nil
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
	w := newSidecarMapWriter(magic, 1, tableGen, nextDocID, live*12+totalKeyBytes)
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
			w.add(docID, k)
		}
	}
	return w.save(path, syncDirFn)
}

func loadSidecarMapSlab(path string, magic [8]byte) (tableGen uint64, nextDocID uint64, docIDToKey *bytemap.OrderedSlab, docIDDead []uint64, err error) {
	raw, err := readSidecarMap(path, magic, "sidecar")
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
	off := sidecarMapHeaderSize
	for i := uint32(0); i < count; i++ {
		if payloadEnd-off < 12 {
			return 0, 0, nil, nil, errors.New("vibedb: truncated sidecar map entry")
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || klen > payloadEnd-off {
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
		off = sidecarMapHeaderSize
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
	off = sidecarMapHeaderSize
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
