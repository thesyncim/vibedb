//go:build norepl

package driver

import "errors"

var (
	// ErrCrossShardWrite reports a multi-row INSERT whose rows do not all route
	// to one physical shard.
	ErrCrossShardWrite = errors.New("vibedb: cross-shard write unsupported")
	// ErrShardKeyImmutable reports a whole-document UPDATE whose replacement would
	// move a row to a different shard by changing a shard-key column.
	ErrShardKeyImmutable = errors.New("vibedb: shard key is immutable")
	// ErrScatterWrite reports a distributed UPDATE or DELETE whose predicate does
	// not resolve to exactly one physical shard.
	ErrScatterWrite = errors.New("vibedb: write does not resolve to a single shard")
	// ErrShardKeyNotLocal reports a placed table whose primary or unique key does
	// not contain every shard-key column.
	ErrShardKeyNotLocal = errors.New("vibedb: unique or primary key does not contain every shard-key column")
)
