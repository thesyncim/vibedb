//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibejson"
)

type shardStoreIdentityVibe ShardStoreIdentity
type shardStoreFenceVibe ShardStoreFence

func (i *shardStoreIdentityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return replstore.AppendShardStoreIdentity(w, toRSShardStoreIdentity(ShardStoreIdentity(*i)))
}

func (i *shardStoreIdentityVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ShardStoreIdentity
	if err := decodeShardStoreIdentityVibe(&c, &decoded); err != nil {
		return c, err
	}
	*i = shardStoreIdentityVibe(decoded)
	return c, nil
}

func decodeShardStoreIdentityVibe(c *vibejson.DecodeCursor, dst *ShardStoreIdentity) error {
	var decoded replstore.ShardStoreIdentity
	if err := replstore.DecodeShardStoreIdentityVibe(replstoreValidationHost(), c, &decoded); err != nil {
		return err
	}
	*dst = fromRSShardStoreIdentity(decoded)
	return nil
}

func (f *shardStoreFenceVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return replstore.AppendShardStoreFence(w, toRSShardStoreFence(ShardStoreFence(*f)))
}

func (f *shardStoreFenceVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ShardStoreFence
	if err := decodeShardStoreFenceVibe(&c, &decoded); err != nil {
		return c, err
	}
	*f = shardStoreFenceVibe(decoded)
	return c, nil
}

func decodeShardStoreFenceVibe(c *vibejson.DecodeCursor, dst *ShardStoreFence) error {
	var decoded replstore.ShardStoreFence
	if err := replstore.DecodeShardStoreFenceVibe(replstoreValidationHost(), c, &decoded); err != nil {
		return err
	}
	*dst = fromRSShardStoreFence(decoded)
	return nil
}
