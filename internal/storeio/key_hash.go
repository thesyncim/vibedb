package storeio

import "github.com/thesyncim/vibekit/keyhash"

// KeyHashBytes returns the deterministic 64-bit keyed hash of a document key.
// It is SipHash-1-3 with its 128-bit key derived from StoreID. Hashes only
// prune; leaves still verify complete key bytes. It is the shared key-hash the
// ordered primary graph — leaves, anchors, tablet routers, and the exact-index
// codec — all route with, so it lives on its own rather than beside any one
// consumer. It takes []byte because batch writers retain keys in byte arenas,
// and hashing them must not allocate.
func KeyHashBytes(storeID [16]byte, key []byte) uint64 {
	return keyhash.KeyHashBytes(storeID, key)
}
