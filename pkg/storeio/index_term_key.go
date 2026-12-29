package storeio

import "github.com/thesyncim/vibetin/termleaf"

const (
	// IndexTermMaxComponents matches the table's bounded compound-index
	// width.
	IndexTermMaxComponents = termleaf.MaxComponents

	// IndexTermMaxKeyBytes bounds the complete canonical tuple, including its
	// format byte and terminator.
	IndexTermMaxKeyBytes = termleaf.MaxKeyBytes
)

// IndexTermKind is the JSON family carried by one canonical index component.
type IndexTermKind = termleaf.KeyKind

const (
	IndexTermInvalid = termleaf.KindInvalid
	IndexTermNull    = termleaf.KindNull
	IndexTermBool    = termleaf.KindBool
	IndexTermNumber  = termleaf.KindNumber
	IndexTermString  = termleaf.KindString
	IndexTermArray   = termleaf.KindArray
	IndexTermObject  = termleaf.KindObject
)

// IndexTermDirection is persisted as part of each ordered scalar component.
type IndexTermDirection = termleaf.KeyDirection

const (
	IndexTermAscending = termleaf.Ascending
)

// IndexTermComponent is one exact JSON scalar in a compound index term.
type IndexTermComponent = termleaf.KeyComponent

// IndexTermKeyRecord pairs a routing fingerprint with canonical identity bytes.
type IndexTermKeyRecord = termleaf.KeyRecord

// IndexTermKeyEncodedSize reports the exact byte length AppendIndexTermKey
// would append while applying the same validation.
func IndexTermKeyEncodedSize(components []IndexTermComponent) (int, bool) {
	return termleaf.KeyEncodedSize(components)
}

// AppendIndexTermKey appends one versioned, prefix-free canonical scalar tuple.
func AppendIndexTermKey(dst []byte, components []IndexTermComponent) ([]byte, bool) {
	return termleaf.AppendKey(dst, components)
}

// AppendIndexTermPrefixLower appends the inclusive lower bound for a prefix.
func AppendIndexTermPrefixLower(dst []byte, components []IndexTermComponent) ([]byte, bool) {
	return termleaf.AppendPrefixLower(dst, components)
}

// AppendIndexTermPrefixUpper appends the exclusive upper bound for a prefix.
func AppendIndexTermPrefixUpper(dst []byte, components []IndexTermComponent) ([]byte, bool) {
	return termleaf.AppendPrefixUpper(dst, components)
}

// IndexTermKeyContainsNull reports whether any component of canonical key is null.
func IndexTermKeyContainsNull(key []byte) (containsNull, valid bool) {
	return termleaf.KeyContainsNull(key)
}

// IndexTermKeyArity counts the components of a canonical key.
func IndexTermKeyArity(key []byte) (count int, containsNull, valid bool) {
	return termleaf.KeyArity(key)
}

// ValidIndexTermKey validates one complete canonical term key.
func ValidIndexTermKey(key []byte) bool {
	return termleaf.ValidKey(key)
}

// IndexTermRouteHash computes the StoreID-keyed SipHash-1-3 routing hash.
func IndexTermRouteHash(storeID [16]byte, canonical []byte) uint64 {
	return termleaf.RouteHash(storeID, canonical)
}

// OpenIndexTermKeyRecord validates canonical and builds its keyed route.
func OpenIndexTermKeyRecord(storeID [16]byte, canonical []byte) (IndexTermKeyRecord, bool) {
	return termleaf.OpenKeyRecord(storeID, canonical)
}

// AdmittedIndexTermKeyRecord constructs a key record for an already-admitted key.
func AdmittedIndexTermKeyRecord(storeID [16]byte, canonical []byte) IndexTermKeyRecord {
	return termleaf.AdmittedKeyRecord(storeID, canonical)
}
