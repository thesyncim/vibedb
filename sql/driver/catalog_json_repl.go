//go:build !norepl

package driver

import (
	"errors"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibejson"
)

type shardStoreIdentityVibe ShardStoreIdentity
type shardStoreFenceVibe ShardStoreFence

var (
	shardStoreIdentityFields = vibejson.MakeFieldSet("distribution", "shard", "allocation_generation", "log_id")
	shardStoreFenceFields    = vibejson.MakeFieldSet("ownership_epoch", "routing_version")
)

func (i *shardStoreIdentityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return appendShardStoreIdentity(w, ShardStoreIdentity(*i))
}

func appendShardStoreIdentity(w vibejson.TrustedAppender, i ShardStoreIdentity) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"distribution":`).String(string(i.Distribution)).RawUnchecked(`,"shard":`).String(string(i.Shard)).RawUnchecked(`,"allocation_generation":`).Uint(uint64(i.AllocationGeneration)).RawUnchecked(`,"log_id":`)
	w = appendReplicatedHexString(w, i.LogID[:])
	return w.RawByteUnchecked('}')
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
	if err := c.BeginObject("shard store identity"); err != nil {
		return errors.New("vibedb: SQL catalog shard store identity must be a JSON object")
	}
	var decoded ShardStoreIdentity
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := shardStoreIdentityFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("shard store identity", name)
		}
		if err := markCatalogField(&seen, index, "shard store identity", name); err != nil {
			return err
		}
		switch index {
		case 0:
			var value string
			err = c.String(&value)
			decoded.Distribution = distribution.DistributionName(strings.Clone(value))
		case 1:
			var value string
			err = c.String(&value)
			decoded.Shard = distribution.ShardID(strings.Clone(value))
		case 2:
			err = c.Uint(&decoded.AllocationGeneration)
		case 3:
			err = decodeReplicatedLowerHex(c, decoded.LogID[:], "vibedb: shard store log id must contain exactly 128 bits of lowercase hexadecimal", "vibedb: shard store log id")
		}
		if err != nil {
			return err
		}
	}
	names := [...]string{"distribution", "shard", "allocation_generation", "log_id"}
	if err := requireReplicatedFields(seen, names[:], "shard store identity"); err != nil {
		return err
	}
	if err := validateShardStoreIdentity(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func appendShardStoreFence(w vibejson.TrustedAppender, f ShardStoreFence) vibejson.TrustedAppender {
	return w.RawUnchecked(`{"ownership_epoch":`).Uint(uint64(f.OwnershipEpoch)).RawUnchecked(`,"routing_version":`).Uint(uint64(f.RoutingVersion)).RawByteUnchecked('}')
}

func (f *shardStoreFenceVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return appendShardStoreFence(w, ShardStoreFence(*f))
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
	if err := c.BeginObject("shard store fence"); err != nil {
		return errors.New("vibedb: SQL catalog shard store fence must be a JSON object")
	}
	var decoded ShardStoreFence
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return err
		}
		if !ok {
			break
		}
		index, known := shardStoreFenceFields.Lookup(name, true)
		if !known {
			return unknownCatalogMember("shard store fence", name)
		}
		if err := markCatalogField(&seen, index, "shard store fence", name); err != nil {
			return err
		}
		if index == 0 {
			err = c.Uint(&decoded.OwnershipEpoch)
		} else {
			err = c.Uint(&decoded.RoutingVersion)
		}
		if err != nil {
			return err
		}
	}
	names := [...]string{"ownership_epoch", "routing_version"}
	if err := requireReplicatedFields(seen, names[:], "shard store fence"); err != nil {
		return err
	}
	if err := validateShardStoreFence(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}
