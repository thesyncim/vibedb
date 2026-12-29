package query

import "github.com/thesyncim/vibedb-ext/pinnedjoin"

// DefaultPinnedDimCacheMaxEntries bounds the default number of immutable
// snapshot-pinned dimension hash tables retained concurrently by a
// PinnedDimJoinCache.
const DefaultPinnedDimCacheMaxEntries = pinnedjoin.DefaultPinnedDimCacheMaxEntries

// ErrPinnedDimInputMismatch is returned when keys and rows slice lengths differ.
var ErrPinnedDimInputMismatch = pinnedjoin.ErrPinnedDimInputMismatch

// PinnedDimCacheKey uniquely stamps an immutable cached dimension hash table to
// a specific table ID, visible MVCC/snapshot generation, and join-key column mask.
type PinnedDimCacheKey = pinnedjoin.PinnedDimCacheKey

// PinnedDimJoinCache is a lock-free generation-stamped cache mapping
// (tableID, visibleGen, keyColMask) to immutable noscan *PinnedDimTable entries.
type PinnedDimJoinCache = pinnedjoin.PinnedDimJoinCache

// PinnedDimTable is an immutable, concurrent-read-safe, pointer-free dimension
// hash table paired with a blocked SIMD Bloom filter.
type PinnedDimTable = pinnedjoin.PinnedDimTable

// PinnedDimProbeScratch holds caller-owned reusable flat buffers for batch
// Bloom + exact probes.
type PinnedDimProbeScratch = pinnedjoin.PinnedDimProbeScratch

// NewPinnedDimJoinCache creates a PinnedDimJoinCache retaining up to
// maxEntries immutable snapshot-pinned dimension hash tables.
func NewPinnedDimJoinCache(maxEntries int) *PinnedDimJoinCache {
	return pinnedjoin.NewPinnedDimJoinCache(maxEntries)
}

// BuildPinnedDimTableFromInt64 constructs an immutable noscan dimension hash
// table for canonical exact int64 keys.
func BuildPinnedDimTableFromInt64(
	key PinnedDimCacheKey,
	keys []int64,
	rows []uint64,
	bloomEnabled bool,
) (*PinnedDimTable, error) {
	return pinnedjoin.BuildPinnedDimTableFromInt64(key, keys, rows, bloomEnabled)
}

// BuildPinnedDimTableFromScalars constructs an immutable noscan dimension hash
// table for general typed query scalars.
func BuildPinnedDimTableFromScalars(
	key PinnedDimCacheKey,
	cells []scalar,
	rows []uint64,
	bloomEnabled bool,
) (*PinnedDimTable, error) {
	pcells := make([]pinnedjoin.Scalar, len(cells))
	for i, c := range cells {
		pcells[i] = toPinnedJoinScalar(c)
	}
	return pinnedjoin.BuildPinnedDimTableFromScalars(key, pcells, rows, bloomEnabled)
}

func toPinnedJoinScalar(s scalar) pinnedjoin.Scalar {
	switch s.kind {
	case kindBool:
		return pinnedjoin.NewBoolScalar(s.bval)
	case kindNumber:
		if s.isInt {
			return pinnedjoin.NewIntScalar(s.ival)
		}
		if len(s.num) > 0 {
			return pinnedjoin.NewNumberScalar(s.num)
		}
		return pinnedjoin.NewNumberScalar(s.raw)
	case kindString:
		return pinnedjoin.NewStringScalar(s.sval)
	default:
		return pinnedjoin.NewNullScalar()
	}
}
