package graphwalk

import "encoding/binary"

// Contains checks a validated little-endian batch before inserting any of
// the layer into the frontier. A hit makes the rest of the layer irrelevant,
// even if inserting all its distinct IDs would exhaust the queue budget.
func Contains(ids []byte, target uint32) bool {
	if len(ids) >= 64 {
		return containsWide(ids, target)
	}
	return containsScalar(ids, target)
}

func containsScalar(ids []byte, target uint32) bool {
	for len(ids) >= 4 {
		if binary.LittleEndian.Uint32(ids) == target {
			return true
		}
		ids = ids[4:]
	}
	return false
}
