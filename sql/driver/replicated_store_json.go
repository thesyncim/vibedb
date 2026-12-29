//go:build !norepl

package driver

import (
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
)

// Replicated store metadata uses one bounded vibejson grammar. The fixed
// appenders avoid interface/map materialization, while the cursor decoders
// reject unknown, duplicate, missing, oversized, and trailing input before a
// decoded identity can reach catalog validation.

const (
	maxReplicatedAuthorityJSONBytes = 1 << 10
	maxReplicatedBindingJSONBytes   = 4 << 10
	maxReplicatedLimitsJSONBytes    = 512
	maxReplicatedSidecarsJSONBytes  = 512
	maxReplicatedRelationJSONBytes  = 4 << 10
	maxReplicatedStoreJSONBytes     = 256 << 10
)

type replicatedAuthorityVibe ReplicatedAuthorityProfile
type replicatedBindingVibe ReplicatedShardStoreBinding
type replicatedLimitsVibe ReplicatedShardStoreLimits
type replicatedRelationVibe ReplicatedShardRelationIdentity

// Only the explicit cursor and appender hooks define this grammar. Keep the
// payload private so vibejson need not build unused structural field plans
// for the entire nested identity on a cold open.
type replicatedStoreIdentityVibe struct{ identity ReplicatedShardStoreIdentity }

var (
	replicatedAuthorityFields = vibejson.MakeFieldSet(
		"active_policy_generation", "protection_epoch", "ownership_epoch",
		"schema_generation", "routing_version", "route_generation",
	)
	replicatedBindingFields = vibejson.MakeFieldSet(
		"cluster_id", "cluster_incarnation", "topology_recovery_epoch",
		"distribution", "shard", "allocation_generation", "shard_incarnation",
		"group_id", "member_id", "store_id", "authority",
	)
	replicatedRelationFields = vibejson.MakeFieldSet(
		"relation", "kind", "table", "storage", "limits", "local_index_digest",
		"index_id", "incarnation", "locator_count", "unique", "key_encoding",
		"key_arity", "tuple_version", "mapper_version", "bucket_bits",
		"schema_digest", "columnar",
	)
	replicatedStoreFields = vibejson.MakeFieldSet(
		"format", "binding", "log_id", "user_table", "user_storage",
		"user_primary_keys", "user_limits", "sidecars",
		"relation_schema_generation", "relation_manifest_digest", "relations",
	)
)

var (
	replicatedAuthorityFieldNames = [...]string{
		"active_policy_generation", "protection_epoch", "ownership_epoch",
		"schema_generation", "routing_version", "route_generation",
	}
	replicatedBindingFieldNames = [...]string{
		"cluster_id", "cluster_incarnation", "topology_recovery_epoch",
		"distribution", "shard", "allocation_generation", "shard_incarnation",
		"group_id", "member_id", "store_id", "authority",
	}
	replicatedRelationFieldNames = [...]string{
		"relation", "kind", "table", "storage", "limits", "local_index_digest",
		"index_id", "incarnation", "locator_count", "unique", "key_encoding",
		"key_arity", "tuple_version", "mapper_version", "bucket_bits",
	}
	replicatedStoreFieldNames = [...]string{
		"format", "binding", "log_id", "user_table", "user_storage",
		"user_primary_keys", "user_limits", "sidecars",
		"relation_schema_generation", "relation_manifest_digest", "relations",
	}
)

func validateReplicatedAuthorityGrammar(a ReplicatedAuthorityProfile) error {
	if a.ActivePolicyGeneration == 0 || a.ProtectionEpoch == 0 ||
		a.OwnershipEpoch == 0 || a.SchemaGeneration == 0 ||
		a.RoutingVersion == 0 || a.RouteGeneration == 0 {
		return errors.New("vibedb: replicated authority profile contains a zero generation")
	}
	return nil
}

func validateReplicatedRelationGrammar(r ReplicatedShardRelationIdentity) error {
	if r.Relation == 0 || r.Relation > replication.MaxRelationsPerBundle ||
		validateReplicatedBundleRelationName(r.Table) != nil ||
		r.Storage == "" || validateStorageIdentity(r.Storage) != nil ||
		validateReplicatedShardStoreLimits(r.Limits) != nil {
		return fmt.Errorf("%w: invalid relation identity", ErrReplicatedShardStoreProfile)
	}
	switch r.Kind {
	case ReplicatedShardRelationJSON:
		if r.IndexID != 0 || r.Incarnation != 0 || r.LocatorCount != 0 || r.Unique ||
			r.KeyEncoding != 0 || r.KeyArity != 0 || r.TupleVersion != 0 ||
			r.MapperVersion != 0 || r.BucketBits != 0 {
			return fmt.Errorf("%w: invalid JSON relation identity", ErrReplicatedShardStoreProfile)
		}
	case ReplicatedShardRelationGlobalIndex:
		if r.LocalIndexDigest != ([sha256.Size]byte{}) || r.SchemaDigest != ([sha256.Size]byte{}) || r.Columnar || r.IndexID == 0 ||
			r.Incarnation == 0 || r.LocatorCount == 0 || r.LocatorCount > 8 ||
			!validReplicatedGlobalIndexPlacement(
				r.KeyEncoding, r.KeyArity, r.TupleVersion, r.MapperVersion, r.BucketBits,
			) {
			return fmt.Errorf("%w: invalid global-index relation identity", ErrReplicatedShardStoreProfile)
		}
	default:
		return fmt.Errorf("%w: unknown relation kind", ErrReplicatedShardStoreProfile)
	}
	return nil
}

func (a ReplicatedAuthorityProfile) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedAuthorityGrammar(a); err != nil {
		return nil, err
	}
	encoded := replicatedAuthorityVibe(a)
	return vibejson.Marshal(&encoded)
}

func (b ReplicatedShardStoreBinding) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedShardStoreBinding(b); err != nil {
		return nil, err
	}
	encoded := replicatedBindingVibe(b)
	return vibejson.Marshal(&encoded)
}

func (l ReplicatedShardStoreLimits) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedShardStoreLimits(l); err != nil {
		return nil, err
	}
	encoded := replicatedLimitsVibe(l)
	return vibejson.Marshal(&encoded)
}

func (r ReplicatedShardRelationIdentity) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedRelationGrammar(r); err != nil {
		return nil, err
	}
	encoded := replicatedRelationVibe(r)
	return vibejson.Marshal(&encoded)
}

func (i ReplicatedShardStoreIdentity) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedShardStoreIdentity(i); err != nil {
		return nil, err
	}
	encoded := replicatedStoreIdentityVibe{identity: i}
	return vibejson.Marshal(&encoded)
}

func (a *ReplicatedAuthorityProfile) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedAuthorityJSONBytes {
		return errors.New("vibedb: replicated authority profile exceeds its byte bound")
	}
	var decoded replicatedAuthorityVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*a = ReplicatedAuthorityProfile(decoded)
	return nil
}

func (b *ReplicatedShardStoreBinding) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedBindingJSONBytes {
		return errors.New("vibedb: replicated shard store binding exceeds its byte bound")
	}
	var decoded replicatedBindingVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*b = ReplicatedShardStoreBinding(decoded)
	return nil
}

func (l *ReplicatedShardStoreLimits) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedLimitsJSONBytes {
		return errors.New("vibedb: replicated shard store limits exceed their byte bound")
	}
	var decoded replicatedLimitsVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*l = ReplicatedShardStoreLimits(decoded)
	return nil
}

func (r *ReplicatedShardRelationIdentity) UnmarshalJSON(data []byte) error {
	return decodeBoundedReplicatedRelation(data, r)
}

func (i *ReplicatedShardStoreIdentity) UnmarshalJSON(data []byte) error {
	if len(data) > maxReplicatedStoreJSONBytes {
		return errors.New("vibedb: replicated shard store identity exceeds its byte bound")
	}
	var decoded replicatedStoreIdentityVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*i = decoded.identity
	return nil
}

func (a *replicatedAuthorityVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	return appendReplicatedAuthority(w, ReplicatedAuthorityProfile(*a))
}

func (b *replicatedBindingVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	return appendReplicatedBinding(w, ReplicatedShardStoreBinding(*b))
}

func (l *replicatedLimitsVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	return appendReplicatedLimits(w, ReplicatedShardStoreLimits(*l))
}

func (r *replicatedRelationVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	return appendReplicatedRelation(w, ReplicatedShardRelationIdentity(*r))
}

func (i *replicatedStoreIdentityVibe) MarshalVibeJSON(
	w vibejson.TrustedAppender,
) vibejson.TrustedAppender {
	identity := &i.identity
	w = w.RawUnchecked(`{"format":`).Uint(uint64(identity.Format))
	w = w.RawUnchecked(`,"binding":`)
	w = appendReplicatedBinding(w, identity.Binding)
	w = w.RawUnchecked(`,"log_id":`)
	w = appendReplicatedHexString(w, identity.LogID[:])
	w = w.RawUnchecked(`,"user_table":`).String(identity.UserTable)
	w = w.RawUnchecked(`,"user_storage":`).String(identity.UserStorage)
	w = w.RawUnchecked(`,"user_primary_keys":`)
	w = appendStringArray(w, identity.UserPrimaryKeys)
	w = w.RawUnchecked(`,"user_limits":`)
	w = appendReplicatedLimits(w, identity.UserLimits)
	w = w.RawUnchecked(`,"sidecars":`)
	w = appendReplicatedShardSidecars(w, identity.Sidecars)
	w = w.RawUnchecked(`,"relation_schema_generation":`).Uint(
		identity.RelationSchemaGeneration,
	)
	w = w.RawUnchecked(`,"relation_manifest_digest":`)
	w = appendReplicatedHexString(w, identity.RelationManifestDigest[:])
	w = w.RawUnchecked(`,"relations":[`)
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = appendReplicatedRelation(w, identity.Relations[ordinal])
	}
	return w.RawUnchecked(`]}`)
}

func appendReplicatedAuthority(
	w vibejson.TrustedAppender,
	a ReplicatedAuthorityProfile,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"active_policy_generation":`).Uint(a.ActivePolicyGeneration)
	w = w.RawUnchecked(`,"protection_epoch":`).Uint(a.ProtectionEpoch)
	w = w.RawUnchecked(`,"ownership_epoch":`).Uint(a.OwnershipEpoch)
	w = w.RawUnchecked(`,"schema_generation":`).Uint(a.SchemaGeneration)
	w = w.RawUnchecked(`,"routing_version":`).Uint(a.RoutingVersion)
	w = w.RawUnchecked(`,"route_generation":`).Uint(a.RouteGeneration)
	return w.RawByteUnchecked('}')
}

func appendReplicatedBinding(
	w vibejson.TrustedAppender,
	b ReplicatedShardStoreBinding,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"cluster_id":`)
	w = appendReplicatedHexString(w, b.ClusterID[:])
	w = w.RawUnchecked(`,"cluster_incarnation":`)
	w = appendReplicatedHexString(w, b.ClusterIncarnation[:])
	w = w.RawUnchecked(`,"topology_recovery_epoch":`).Uint(b.TopologyRecoveryEpoch)
	w = w.RawUnchecked(`,"distribution":`).String(b.Distribution)
	w = w.RawUnchecked(`,"shard":`).String(b.Shard)
	w = w.RawUnchecked(`,"allocation_generation":`).Uint(b.AllocationGeneration)
	w = w.RawUnchecked(`,"shard_incarnation":`)
	w = appendReplicatedHexString(w, b.ShardIncarnation[:])
	w = w.RawUnchecked(`,"group_id":`)
	w = appendReplicatedHexString(w, b.GroupID[:])
	w = w.RawUnchecked(`,"member_id":`).Uint(b.MemberID)
	w = w.RawUnchecked(`,"store_id":`)
	w = appendReplicatedHexString(w, b.StoreID[:])
	w = w.RawUnchecked(`,"authority":`)
	w = appendReplicatedAuthority(w, b.Authority)
	return w.RawByteUnchecked('}')
}

func appendReplicatedRelation(
	w vibejson.TrustedAppender,
	r ReplicatedShardRelationIdentity,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"relation":`).Uint(uint64(r.Relation))
	w = w.RawUnchecked(`,"kind":`).Uint(uint64(r.Kind))
	w = w.RawUnchecked(`,"table":`).String(r.Table)
	w = w.RawUnchecked(`,"storage":`).String(r.Storage)
	w = w.RawUnchecked(`,"limits":`)
	w = appendReplicatedLimits(w, r.Limits)
	w = w.RawUnchecked(`,"local_index_digest":`)
	w = appendReplicatedHexString(w, r.LocalIndexDigest[:])
	w = w.RawUnchecked(`,"index_id":`).Uint(r.IndexID)
	w = w.RawUnchecked(`,"incarnation":`).Uint(r.Incarnation)
	w = w.RawUnchecked(`,"locator_count":`).Uint(uint64(r.LocatorCount))
	w = w.RawUnchecked(`,"unique":`).Bool(r.Unique)
	w = w.RawUnchecked(`,"key_encoding":`).Uint(uint64(r.KeyEncoding))
	w = w.RawUnchecked(`,"key_arity":`).Uint(uint64(r.KeyArity))
	w = w.RawUnchecked(`,"tuple_version":`).Uint(uint64(r.TupleVersion))
	w = w.RawUnchecked(`,"mapper_version":`).Uint(uint64(r.MapperVersion))
	w = w.RawUnchecked(`,"bucket_bits":`).Uint(uint64(r.BucketBits))
	if r.SchemaDigest != ([sha256.Size]byte{}) {
		w = w.RawUnchecked(`,"schema_digest":`)
		w = appendReplicatedHexString(w, r.SchemaDigest[:])
	}
	if r.Columnar {
		w = w.RawUnchecked(`,"columnar":true`)
	}
	return w.RawByteUnchecked('}')
}

func appendReplicatedShardSidecars(
	w vibejson.TrustedAppender,
	p ReplicatedShardStoreSidecarProfile,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"user_recovery_journal_bytes":`).Uint(
		p.UserRecoveryJournalBytes,
	)
	w = w.RawUnchecked(`,"transaction_marker_bytes":`).Uint(p.TransactionMarkerBytes)
	return w.RawByteUnchecked('}')
}

func (a *replicatedAuthorityVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedAuthorityProfile
	if err := decodeReplicatedAuthorityVibe(&c, &decoded); err != nil {
		return c, err
	}
	*a = replicatedAuthorityVibe(decoded)
	return c, nil
}

func (b *replicatedBindingVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedShardStoreBinding
	if err := decodeReplicatedBindingVibe(&c, &decoded); err != nil {
		return c, err
	}
	*b = replicatedBindingVibe(decoded)
	return c, nil
}

func (l *replicatedLimitsVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedShardStoreLimits
	if err := decodeReplicatedLimitsVibe(&c, &decoded); err != nil {
		return c, err
	}
	*l = replicatedLimitsVibe(decoded)
	return c, nil
}

func (r *replicatedRelationVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedShardRelationIdentity
	if err := decodeReplicatedRelationVibe(&c, &decoded); err != nil {
		return c, err
	}
	*r = replicatedRelationVibe(decoded)
	return c, nil
}

func (i *replicatedStoreIdentityVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedShardStoreIdentity
	if err := decodeReplicatedStoreIdentityVibe(&c, &decoded); err != nil {
		return c, err
	}
	i.identity = decoded
	return c, nil
}

func decodeReplicatedAuthorityVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedAuthorityProfile,
) error {
	var decoded ReplicatedAuthorityProfile
	seen, err := decodeVibeObject(c, "replicated authority profile", "replicated authority profile", "replicated authority profile", replicatedAuthorityFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return c.Uint(&decoded.ActivePolicyGeneration)
		case 1:
			return c.Uint(&decoded.ProtectionEpoch)
		case 2:
			return c.Uint(&decoded.OwnershipEpoch)
		case 3:
			return c.Uint(&decoded.SchemaGeneration)
		case 4:
			return c.Uint(&decoded.RoutingVersion)
		case 5:
			return c.Uint(&decoded.RouteGeneration)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := requireReplicatedFields(seen, replicatedAuthorityFieldNames[:], "replicated authority profile"); err != nil {
		return err
	}
	if err := validateReplicatedAuthorityGrammar(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedBindingVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardStoreBinding,
) error {
	var decoded ReplicatedShardStoreBinding
	seen, err := decodeVibeObject(c, "replicated shard store binding", "replicated shard store binding", "replicated shard store binding", replicatedBindingFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return decodeReplicatedLowerHex(c, decoded.ClusterID[:],
				"vibedb: replicated cluster_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated cluster_id")
		case 1:
			return decodeReplicatedLowerHex(c, decoded.ClusterIncarnation[:],
				"vibedb: replicated cluster_incarnation must be 128-bit lowercase hexadecimal",
				"vibedb: replicated cluster_incarnation")
		case 2:
			return c.Uint(&decoded.TopologyRecoveryEpoch)
		case 3:
			return c.String(&decoded.Distribution)
		case 4:
			return c.String(&decoded.Shard)
		case 5:
			return c.Uint(&decoded.AllocationGeneration)
		case 6:
			return decodeReplicatedLowerHex(c, decoded.ShardIncarnation[:],
				"vibedb: replicated shard_incarnation must be 128-bit lowercase hexadecimal",
				"vibedb: replicated shard_incarnation")
		case 7:
			return decodeReplicatedLowerHex(c, decoded.GroupID[:],
				"vibedb: replicated group_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated group_id")
		case 8:
			return c.Uint(&decoded.MemberID)
		case 9:
			return decodeReplicatedLowerHex(c, decoded.StoreID[:],
				"vibedb: replicated store_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated store_id")
		case 10:
			if err := checkReplicatedValueByteBound(
				c, maxReplicatedAuthorityJSONBytes,
				"vibedb: replicated authority profile exceeds its byte bound",
			); err != nil {
				return err
			}
			return decodeReplicatedAuthorityVibe(c, &decoded.Authority)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := requireReplicatedFields(seen, replicatedBindingFieldNames[:], "replicated shard store binding"); err != nil {
		return err
	}
	if err := validateReplicatedShardStoreBinding(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedLimitsVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardStoreLimits,
) error {
	var decoded ReplicatedShardStoreLimits
	if err := decodeReplicatedSystemLimitsVibe(c, &decoded); err != nil {
		return err
	}
	if err := validateReplicatedShardStoreLimits(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedRelationVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardRelationIdentity,
) error {
	var decoded ReplicatedShardRelationIdentity
	seen, err := decodeVibeObject(c, "replicated shard relation", "replicated shard relation", "replicated shard relation", replicatedRelationFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return c.Uint(&decoded.Relation)
		case 1:
			var kind uint8
			err := c.Uint(&kind)
			decoded.Kind = ReplicatedShardRelationKind(kind)
			return err
		case 2:
			return c.String(&decoded.Table)
		case 3:
			return c.String(&decoded.Storage)
		case 4:
			if err := checkReplicatedValueByteBound(
				c, maxReplicatedLimitsJSONBytes,
				"vibedb: replicated shard store limits exceed their byte bound",
			); err != nil {
				return err
			}
			return decodeReplicatedLimitsVibe(c, &decoded.Limits)
		case 5:
			return decodeReplicatedLowerHex(c, decoded.LocalIndexDigest[:],
				"vibedb: replicated local_index_digest must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated local_index_digest")
		case 6:
			return c.Uint(&decoded.IndexID)
		case 7:
			return c.Uint(&decoded.Incarnation)
		case 8:
			return c.Uint(&decoded.LocatorCount)
		case 9:
			return c.Bool(&decoded.Unique)
		case 10:
			var encoding uint8
			err := c.Uint(&encoding)
			decoded.KeyEncoding = ReplicatedRelationKeyEncoding(encoding)
			return err
		case 11:
			return c.Uint(&decoded.KeyArity)
		case 12:
			var version uint32
			err := c.Uint(&version)
			decoded.TupleVersion = distribution.TupleVersion(version)
			return err
		case 13:
			var version uint32
			err := c.Uint(&version)
			decoded.MapperVersion = distribution.MapperVersion(version)
			return err
		case 14:
			return c.Uint(&decoded.BucketBits)
		case 15:
			return decodeReplicatedLowerHex(c, decoded.SchemaDigest[:],
				"vibedb: replicated schema_digest must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated schema_digest")
		case 16:
			return c.Bool(&decoded.Columnar)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := requireReplicatedFields(seen, replicatedRelationFieldNames[:], "replicated shard relation"); err != nil {
		return err
	}
	if err := validateReplicatedRelationGrammar(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedStoreIdentityVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardStoreIdentity,
) error {
	var decoded ReplicatedShardStoreIdentity
	seen, err := decodeVibeObject(c, "replicated shard store identity", "replicated shard store identity", "replicated shard store identity", replicatedStoreFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return decodeRequiredReplicatedUint16(c, "replicated shard store format", &decoded.Format)
		case 1:
			if err := checkReplicatedValueByteBound(
				c, maxReplicatedBindingJSONBytes,
				"vibedb: replicated shard store binding exceeds its byte bound",
			); err != nil {
				return err
			}
			return decodeReplicatedBindingVibe(c, &decoded.Binding)
		case 2:
			return decodeReplicatedLowerHex(c, decoded.LogID[:],
				"vibedb: replicated log_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated log_id")
		case 3:
			return c.String(&decoded.UserTable)
		case 4:
			return c.String(&decoded.UserStorage)
		case 5:
			return decodeReplicatedPointerArray(
				c, "replicated user_primary_keys", distribution.KeyspaceWidth,
				&decoded.UserPrimaryKeys,
			)
		case 6:
			if err := checkReplicatedValueByteBound(
				c, maxReplicatedLimitsJSONBytes,
				"vibedb: replicated shard store limits exceed their byte bound",
			); err != nil {
				return err
			}
			return decodeReplicatedLimitsVibe(c, &decoded.UserLimits)
		case 7:
			if err := checkReplicatedValueByteBound(
				c, maxReplicatedSidecarsJSONBytes,
				"vibedb: replicated shard store sidecars exceed their byte bound",
			); err != nil {
				return err
			}
			return decodeReplicatedShardSidecarsVibe(c, &decoded.Sidecars)
		case 8:
			return c.Uint(&decoded.RelationSchemaGeneration)
		case 9:
			return decodeReplicatedLowerHex(c, decoded.RelationManifestDigest[:],
				"vibedb: replicated relation_manifest_digest must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated relation_manifest_digest")
		case 10:
			return decodeReplicatedRelationArrayVibe(c, &decoded)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := requireReplicatedFields(seen, replicatedStoreFieldNames[:], "replicated shard store identity"); err != nil {
		return err
	}
	if err := validateReplicatedShardStoreIdentity(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedRelationArrayVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardStoreIdentity,
) error {
	if err := c.BeginArray("replicated relations"); err != nil {
		return errors.New("vibedb: replicated relations must be an array")
	}
	var relations [replication.MaxRelationsPerBundle]ReplicatedShardRelationIdentity
	count := 0
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if count >= len(relations) {
			return fmt.Errorf(
				"vibedb: replicated relation manifest exceeds %d slots", len(relations),
			)
		}
		// Probe and bound the encoded element before any escaped table or storage
		// text is materialized. DecodeCursor copies are detached parser state, so
		// Raw validates the exact element without advancing the live cursor or
		// retaining decoded strings. The live decode then keeps one arena for the
		// entire catalog instead of allocating one decoder per relation.
		if err := checkReplicatedValueByteBound(
			c, maxReplicatedRelationJSONBytes,
			"vibedb: replicated shard relation exceeds its byte bound",
		); err != nil {
			return err
		}
		if err := decodeReplicatedRelationVibe(c, &relations[count]); err != nil {
			return err
		}
		count++
	}
	dst.RelationCount = uint16(count)
	dst.Relations = make([]ReplicatedShardRelationIdentity, count)
	copy(dst.Relations, relations[:count])
	return nil
}

func decodeBoundedReplicatedRelation(
	data []byte,
	dst *ReplicatedShardRelationIdentity,
) error {
	if len(data) > maxReplicatedRelationJSONBytes {
		return errors.New("vibedb: replicated shard relation exceeds its byte bound")
	}
	var decoded replicatedRelationVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*dst = ReplicatedShardRelationIdentity(decoded)
	return nil
}

func decodeReplicatedShardSidecarsVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardStoreSidecarProfile,
) error {
	var decoded replicatedShardStoreSidecarVibe
	next, err := decoded.UnmarshalVibeJSON(*c)
	*c = next
	if err != nil {
		return err
	}
	*dst = ReplicatedShardStoreSidecarProfile(decoded)
	return nil
}

func requireReplicatedFields(seen uint64, names []string, kind string) error {
	for index, name := range names {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: %s is missing member %q", kind, name)
		}
	}
	return nil
}
