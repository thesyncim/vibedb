package clusterdriver

import (
	"errors"

	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

var (
	// ErrCrossShardWrite reports a multi-row INSERT whose rows do not all route
	// to one physical shard.
	ErrCrossShardWrite = repldriver.ErrCrossShardWrite
	// ErrShardKeyImmutable reports a whole-document UPDATE whose replacement would
	// move a row to a different shard by changing a shard-key column.
	ErrShardKeyImmutable = repldriver.ErrShardKeyImmutable
	// ErrScatterWrite reports a distributed UPDATE or DELETE whose predicate does
	// not resolve to exactly one physical shard.
	ErrScatterWrite = repldriver.ErrScatterWrite
	// ErrShardKeyNotLocal reports a placed table whose primary or unique key does
	// not contain every shard-key column.
	ErrShardKeyNotLocal = repldriver.ErrShardKeyNotLocal
)

// wrapShardErr preserves errors.Is compatibility with both repldriver/clusterdriver
// sentinels and sql/driver's untagged seam sentinels with zero allocs on nil.
func wrapShardErr(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, ErrCrossShardWrite):
		return errors.Join(err, sqldriver.ErrCrossShardWrite)
	case errors.Is(err, ErrShardKeyImmutable):
		return errors.Join(err, sqldriver.ErrShardKeyImmutable)
	case errors.Is(err, ErrScatterWrite):
		return errors.Join(err, sqldriver.ErrScatterWrite)
	case errors.Is(err, ErrShardKeyNotLocal):
		return errors.Join(err, sqldriver.ErrShardKeyNotLocal)
	default:
		return err
	}
}
