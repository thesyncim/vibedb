// Package vitessroute maps keys to eight-byte Vitess keyspace IDs.
// Its distribution.Mapper implementations reproduce the xxhash and
// multicol Vindexes. The adapter lives in a separate Go module so the
// root VibeDB module can use native routing independently.
//
// The algorithms derive from github.com/vitessio/vitess/go/vt/vtgate/vindexes
// under the Apache License, Version 2.0. See LICENSE-VITESS. The adapter
// uses github.com/cespare/xxhash/v2 for hashing. Differential tests compare
// the mapping against golden vectors from a pinned Vitess revision.
// Investigate any mismatch before changing placements or fixtures.
package vitessroute
