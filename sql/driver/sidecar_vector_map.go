//go:build !noext

package driver

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibejson/x/byteview"
)

func resetSidecarKeyMap(keys *bytemap.Table[uint64], hint int) *bytemap.Table[uint64] {
	if keys == nil {
		return bytemap.NewTable[uint64](hint)
	}
	keys.Reset()
	if hint > 0 {
		keys.Reserve(hint)
	}
	return keys
}

// Vector indexes retain a dense string slice and a byte-keyed reverse index.
// Only write entries still owned by the reverse index, in document ID order.
func saveVectorMap(
	path string,
	magic [8]byte,
	tableGen uint64,
	nextDocID uint64,
	docIDToKey []string,
	keyToDocID *bytemap.Table[uint64],
	syncDirFn func(string) error,
) error {
	totalKeyBytes := 0
	for docID := uint64(1); docID < uint64(len(docIDToKey)); docID++ {
		totalKeyBytes += len(docIDToKey[docID])
	}
	keyCount := 0
	if keyToDocID != nil {
		keyCount = keyToDocID.Len()
	}
	w := newSidecarMapWriter(magic, 1, tableGen, nextDocID, keyCount*12+totalKeyBytes)
	for docID := uint64(1); docID < uint64(len(docIDToKey)); docID++ {
		k := docIDToKey[docID]
		if k == "" || keyToDocID == nil {
			continue
		}
		if cur, ok := keyToDocID.Get(byteview.Bytes(k)); !ok || cur != docID {
			continue
		}
		w.add(docID, byteview.Bytes(k))
	}
	return w.save(path, syncDirFn)
}

func loadVectorMap(path string, magic [8]byte, kind string) (tableGen uint64, nextDocID uint64, docIDToKey []string, keyToDocID *bytemap.Table[uint64], err error) {
	raw, err := readSidecarMap(path, magic, kind)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	payloadEnd := len(raw) - sha256.Size
	tableGen = binary.LittleEndian.Uint64(raw[12:20])
	nextDocID = binary.LittleEndian.Uint64(raw[20:28])
	count := binary.LittleEndian.Uint32(raw[28:32])
	if nextDocID > 1<<28 {
		return 0, 0, nil, nil, fmt.Errorf("vibedb: %s map nextDocID exceeds bounds", kind)
	}
	docIDToKey = make([]string, nextDocID+1)
	keyToDocID = bytemap.NewTable[uint64](int(count))

	off := sidecarMapHeaderSize
	for i := uint32(0); i < count; i++ {
		if payloadEnd-off < 12 {
			return 0, 0, nil, nil, fmt.Errorf("vibedb: truncated %s map entry", kind)
		}
		docID := binary.LittleEndian.Uint64(raw[off : off+8])
		off += 8
		klen := int(binary.LittleEndian.Uint32(raw[off : off+4]))
		off += 4
		if klen < 0 || klen > payloadEnd-off {
			return 0, 0, nil, nil, fmt.Errorf("vibedb: truncated %s map key", kind)
		}
		rawKey := raw[off : off+klen]
		off += klen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, fmt.Errorf("vibedb: %s map docID out of range", kind)
		}
		docIDToKey[docID] = string(rawKey)
		keyToDocID.Put(rawKey, docID)
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, fmt.Errorf("vibedb: trailing bytes in %s map file", kind)
	}
	return tableGen, nextDocID, docIDToKey, keyToDocID, nil
}
