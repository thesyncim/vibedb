//go:build !norepl

package driver

import "github.com/thesyncim/vibedb/internal/repldriver"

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
