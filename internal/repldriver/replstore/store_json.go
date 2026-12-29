package replstore

import (
	"crypto/sha256"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
)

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

// ValidateAuthorityGrammar verifies all six authority generations are non-zero.
func ValidateAuthorityGrammar(a AuthorityProfile) error {
	if a.ActivePolicyGeneration == 0 || a.ProtectionEpoch == 0 ||
		a.OwnershipEpoch == 0 || a.SchemaGeneration == 0 ||
		a.RoutingVersion == 0 || a.RouteGeneration == 0 {
		return errors.New("vibedb: replicated authority profile contains a zero generation")
	}
	return nil
}

// ValidateRelationGrammar validates a single decoded relation descriptor.
func ValidateRelationGrammar(h ValidationHost, r RelationIdentity) error {
	if r.Relation == 0 || r.Relation > replication.MaxRelationsPerBundle ||
		ValidateBundleRelationName(h, r.Table) != nil ||
		r.Storage == "" || h.ValidateStorageIdentity(r.Storage) != nil ||
		ValidateStoreLimits(h, r.Limits) != nil {
		return fmt.Errorf("%w: invalid relation identity", h.Errors.StoreProfile)
	}
	switch r.Kind {
	case RelationJSON:
		if r.IndexID != 0 || r.Incarnation != 0 || r.LocatorCount != 0 || r.Unique ||
			r.KeyEncoding != 0 || r.KeyArity != 0 || r.TupleVersion != 0 ||
			r.MapperVersion != 0 || r.BucketBits != 0 {
			return fmt.Errorf("%w: invalid JSON relation identity", h.Errors.StoreProfile)
		}
	case RelationGlobalIndex:
		if r.LocalIndexDigest != ([sha256.Size]byte{}) || r.SchemaDigest != ([sha256.Size]byte{}) || r.Columnar || r.IndexID == 0 ||
			r.Incarnation == 0 || r.LocatorCount == 0 || r.LocatorCount > 8 ||
			!ValidGlobalIndexPlacement(
				r.KeyEncoding, r.KeyArity, r.TupleVersion, r.MapperVersion, r.BucketBits,
			) {
			return fmt.Errorf("%w: invalid global-index relation identity", h.Errors.StoreProfile)
		}
	default:
		return fmt.Errorf("%w: unknown relation kind", h.Errors.StoreProfile)
	}
	return nil
}

// AppendAuthority appends canonical JSON for AuthorityProfile.
func AppendAuthority(w vibejson.TrustedAppender, a AuthorityProfile) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"active_policy_generation":`).Uint(a.ActivePolicyGeneration)
	w = w.RawUnchecked(`,"protection_epoch":`).Uint(a.ProtectionEpoch)
	w = w.RawUnchecked(`,"ownership_epoch":`).Uint(a.OwnershipEpoch)
	w = w.RawUnchecked(`,"schema_generation":`).Uint(a.SchemaGeneration)
	w = w.RawUnchecked(`,"routing_version":`).Uint(a.RoutingVersion)
	w = w.RawUnchecked(`,"route_generation":`).Uint(a.RouteGeneration)
	return w.RawByteUnchecked('}')
}

// AppendBinding appends canonical JSON for StoreBinding.
func AppendBinding(w vibejson.TrustedAppender, b StoreBinding) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"cluster_id":`)
	w = AppendHexString(w, b.ClusterID[:])
	w = w.RawUnchecked(`,"cluster_incarnation":`)
	w = AppendHexString(w, b.ClusterIncarnation[:])
	w = w.RawUnchecked(`,"topology_recovery_epoch":`).Uint(b.TopologyRecoveryEpoch)
	w = w.RawUnchecked(`,"distribution":`).String(b.Distribution)
	w = w.RawUnchecked(`,"shard":`).String(b.Shard)
	w = w.RawUnchecked(`,"allocation_generation":`).Uint(b.AllocationGeneration)
	w = w.RawUnchecked(`,"shard_incarnation":`)
	w = AppendHexString(w, b.ShardIncarnation[:])
	w = w.RawUnchecked(`,"group_id":`)
	w = AppendHexString(w, b.GroupID[:])
	w = w.RawUnchecked(`,"member_id":`).Uint(b.MemberID)
	w = w.RawUnchecked(`,"store_id":`)
	w = AppendHexString(w, b.StoreID[:])
	w = w.RawUnchecked(`,"authority":`)
	w = AppendAuthority(w, b.Authority)
	return w.RawByteUnchecked('}')
}

// AppendLimits appends canonical JSON for StoreLimits.
func AppendLimits(w vibejson.TrustedAppender, l StoreLimits) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"max_key_bytes":`).Int(int64(l.MaxKeyBytes))
	w = w.RawUnchecked(`,"max_document_bytes":`).Int(int64(l.MaxDocumentBytes))
	w = w.RawUnchecked(`,"max_batch_documents":`).Int(int64(l.MaxBatchDocuments))
	w = w.RawUnchecked(`,"max_batch_bytes":`).Int(int64(l.MaxBatchBytes))
	return w.RawByteUnchecked('}')
}

// AppendRelation appends canonical JSON for RelationIdentity.
func AppendRelation(w vibejson.TrustedAppender, r RelationIdentity) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"relation":`).Uint(uint64(r.Relation))
	w = w.RawUnchecked(`,"kind":`).Uint(uint64(r.Kind))
	w = w.RawUnchecked(`,"table":`).String(r.Table)
	w = w.RawUnchecked(`,"storage":`).String(r.Storage)
	w = w.RawUnchecked(`,"limits":`)
	w = AppendLimits(w, r.Limits)
	w = w.RawUnchecked(`,"local_index_digest":`)
	w = AppendHexString(w, r.LocalIndexDigest[:])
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
		w = AppendHexString(w, r.SchemaDigest[:])
	}
	if r.Columnar {
		w = w.RawUnchecked(`,"columnar":true`)
	}
	return w.RawByteUnchecked('}')
}

// AppendShardSidecars appends canonical JSON for SidecarProfile.
func AppendShardSidecars(w vibejson.TrustedAppender, p SidecarProfile) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"user_recovery_journal_bytes":`).Uint(p.UserRecoveryJournalBytes)
	w = w.RawUnchecked(`,"transaction_marker_bytes":`).Uint(p.TransactionMarkerBytes)
	return w.RawByteUnchecked('}')
}

// AppendStoreIdentity appends canonical JSON for StoreIdentity.
func AppendStoreIdentity(w vibejson.TrustedAppender, identity *StoreIdentity) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"format":`).Uint(uint64(identity.Format))
	w = w.RawUnchecked(`,"binding":`)
	w = AppendBinding(w, identity.Binding)
	w = w.RawUnchecked(`,"log_id":`)
	w = AppendHexString(w, identity.LogID[:])
	w = w.RawUnchecked(`,"user_table":`).String(identity.UserTable)
	w = w.RawUnchecked(`,"user_storage":`).String(identity.UserStorage)
	w = w.RawUnchecked(`,"user_primary_keys":`)
	w = AppendStringArray(w, identity.UserPrimaryKeys)
	w = w.RawUnchecked(`,"user_limits":`)
	w = AppendLimits(w, identity.UserLimits)
	w = w.RawUnchecked(`,"sidecars":`)
	w = AppendShardSidecars(w, identity.Sidecars)
	w = w.RawUnchecked(`,"relation_schema_generation":`).Uint(identity.RelationSchemaGeneration)
	w = w.RawUnchecked(`,"relation_manifest_digest":`)
	w = AppendHexString(w, identity.RelationManifestDigest[:])
	w = w.RawUnchecked(`,"relations":[`)
	for ordinal := 0; ordinal < int(identity.RelationCount); ordinal++ {
		if ordinal != 0 {
			w = w.RawByteUnchecked(',')
		}
		w = AppendRelation(w, identity.Relations[ordinal])
	}
	return w.RawUnchecked(`]}`)
}

// DecodeAuthorityVibe decodes a strict AuthorityProfile JSON object from c.
func DecodeAuthorityVibe(h ValidationHost, c *vibejson.DecodeCursor, dst *AuthorityProfile) error {
	var decoded AuthorityProfile
	seen, err := DecodeVibeObject(c, "replicated authority profile", "replicated authority profile", "replicated authority profile", replicatedAuthorityFields, h.MarkCatalogField, func(index int) error {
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
	if err := RequireFields(seen, replicatedAuthorityFieldNames[:], "replicated authority profile"); err != nil {
		return err
	}
	if err := ValidateAuthorityGrammar(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodeBindingVibe decodes a strict StoreBinding JSON object from c.
func DecodeBindingVibe(h ValidationHost, c *vibejson.DecodeCursor, dst *StoreBinding) error {
	var decoded StoreBinding
	seen, err := DecodeVibeObject(c, "replicated shard store binding", "replicated shard store binding", "replicated shard store binding", replicatedBindingFields, h.MarkCatalogField, func(index int) error {
		switch index {
		case 0:
			return DecodeLowerHex(c, decoded.ClusterID[:],
				"vibedb: replicated cluster_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated cluster_id")
		case 1:
			return DecodeLowerHex(c, decoded.ClusterIncarnation[:],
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
			return DecodeLowerHex(c, decoded.ShardIncarnation[:],
				"vibedb: replicated shard_incarnation must be 128-bit lowercase hexadecimal",
				"vibedb: replicated shard_incarnation")
		case 7:
			return DecodeLowerHex(c, decoded.GroupID[:],
				"vibedb: replicated group_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated group_id")
		case 8:
			return c.Uint(&decoded.MemberID)
		case 9:
			return DecodeLowerHex(c, decoded.StoreID[:],
				"vibedb: replicated store_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated store_id")
		case 10:
			if err := h.CheckValueByteBound(
				c, MaxAuthorityJSONBytes,
				"vibedb: replicated authority profile exceeds its byte bound",
			); err != nil {
				return err
			}
			return DecodeAuthorityVibe(h, c, &decoded.Authority)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := RequireFields(seen, replicatedBindingFieldNames[:], "replicated shard store binding"); err != nil {
		return err
	}
	if err := ValidateBinding(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodeLimitsVibe decodes and validates a StoreLimits JSON object from c.
func DecodeLimitsVibe(h ValidationHost, c *vibejson.DecodeCursor, dst *StoreLimits) error {
	var decoded StoreLimits
	if err := h.DecodeSystemLimits(c, &decoded); err != nil {
		return err
	}
	if err := ValidateStoreLimits(h, decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodeRelationVibe decodes a strict RelationIdentity JSON object from c.
func DecodeRelationVibe(h ValidationHost, c *vibejson.DecodeCursor, dst *RelationIdentity) error {
	var decoded RelationIdentity
	seen, err := DecodeVibeObject(c, "replicated shard relation", "replicated shard relation", "replicated shard relation", replicatedRelationFields, h.MarkCatalogField, func(index int) error {
		switch index {
		case 0:
			return c.Uint(&decoded.Relation)
		case 1:
			var kind uint8
			err := c.Uint(&kind)
			decoded.Kind = RelationKind(kind)
			return err
		case 2:
			return c.String(&decoded.Table)
		case 3:
			return c.String(&decoded.Storage)
		case 4:
			if err := h.CheckValueByteBound(
				c, MaxLimitsJSONBytes,
				"vibedb: replicated shard store limits exceed their byte bound",
			); err != nil {
				return err
			}
			return DecodeLimitsVibe(h, c, &decoded.Limits)
		case 5:
			return DecodeLowerHex(c, decoded.LocalIndexDigest[:],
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
			decoded.KeyEncoding = KeyEncoding(encoding)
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
			return DecodeLowerHex(c, decoded.SchemaDigest[:],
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
	if err := RequireFields(seen, replicatedRelationFieldNames[:], "replicated shard relation"); err != nil {
		return err
	}
	if err := ValidateRelationGrammar(h, decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodeStoreIdentityVibe decodes a strict StoreIdentity JSON object from c.
func DecodeStoreIdentityVibe(h ValidationHost, c *vibejson.DecodeCursor, dst *StoreIdentity) error {
	var decoded StoreIdentity
	seen, err := DecodeVibeObject(c, "replicated shard store identity", "replicated shard store identity", "replicated shard store identity", replicatedStoreFields, h.MarkCatalogField, func(index int) error {
		switch index {
		case 0:
			return DecodeRequiredUint16(c, "replicated shard store format", &decoded.Format)
		case 1:
			if err := h.CheckValueByteBound(
				c, MaxBindingJSONBytes,
				"vibedb: replicated shard store binding exceeds its byte bound",
			); err != nil {
				return err
			}
			return DecodeBindingVibe(h, c, &decoded.Binding)
		case 2:
			return DecodeLowerHex(c, decoded.LogID[:],
				"vibedb: replicated log_id must be 128-bit lowercase hexadecimal",
				"vibedb: replicated log_id")
		case 3:
			return c.String(&decoded.UserTable)
		case 4:
			return c.String(&decoded.UserStorage)
		case 5:
			return DecodePointerArray(
				c, "replicated user_primary_keys", distribution.KeyspaceWidth,
				&decoded.UserPrimaryKeys,
			)
		case 6:
			if err := h.CheckValueByteBound(
				c, MaxLimitsJSONBytes,
				"vibedb: replicated shard store limits exceed their byte bound",
			); err != nil {
				return err
			}
			return DecodeLimitsVibe(h, c, &decoded.UserLimits)
		case 7:
			if err := h.CheckValueByteBound(
				c, MaxSidecarsJSONBytes,
				"vibedb: replicated shard store sidecars exceed their byte bound",
			); err != nil {
				return err
			}
			return h.DecodeSidecars(c, &decoded.Sidecars)
		case 8:
			return c.Uint(&decoded.RelationSchemaGeneration)
		case 9:
			return DecodeLowerHex(c, decoded.RelationManifestDigest[:],
				"vibedb: replicated relation_manifest_digest must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated relation_manifest_digest")
		case 10:
			return decodeRelationArrayVibe(h, c, &decoded)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if err := RequireFields(seen, replicatedStoreFieldNames[:], "replicated shard store identity"); err != nil {
		return err
	}
	if err := ValidateStoreIdentity(h, decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeRelationArrayVibe(h ValidationHost, c *vibejson.DecodeCursor, dst *StoreIdentity) error {
	if err := c.BeginArray("replicated relations"); err != nil {
		return errors.New("vibedb: replicated relations must be an array")
	}
	var relations [replication.MaxRelationsPerBundle]RelationIdentity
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
		if err := h.CheckValueByteBound(
			c, MaxRelationJSONBytes,
			"vibedb: replicated shard relation exceeds its byte bound",
		); err != nil {
			return err
		}
		if err := DecodeRelationVibe(h, c, &relations[count]); err != nil {
			return err
		}
		count++
	}
	dst.RelationCount = uint16(count)
	dst.Relations = make([]RelationIdentity, count)
	copy(dst.Relations, relations[:count])
	return nil
}
