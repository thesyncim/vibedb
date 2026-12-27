package driver

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
)

// Keep an independent string-map reader in tests to check the persisted
// representation against both the slab and vector readers.
func loadSidecarMapFile(path string, magic [8]byte) (tableGen uint64, nextDocID uint64, docIDToKey []string, keyToDocID map[string]uint64, err error) {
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
	docIDToKey = make([]string, nextDocID+1)
	keyToDocID = make(map[string]uint64, int(count))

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
		key := string(raw[off : off+klen])
		off += klen
		if docID == 0 || docID > nextDocID {
			return 0, 0, nil, nil, errors.New("vibedb: sidecar map docID out of range")
		}
		docIDToKey[docID] = key
		keyToDocID[key] = docID
	}
	if off != payloadEnd {
		return 0, 0, nil, nil, errors.New("vibedb: trailing bytes in sidecar map file")
	}
	return tableGen, nextDocID, docIDToKey, keyToDocID, nil
}
