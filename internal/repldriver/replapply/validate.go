package replapply

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/orderedkey"
)

// RelationApplyManifestDigest returns the portable deterministic schema
// contract shared by every replica (excluding physical image names).
func RelationApplyManifestDigest(identity StoreIdentity) [sha256.Size]byte {
	return RelationDescriptorDigest(RelationApplyManifestDomain, identity, false)
}

// GlobalIndexValidationDigest computes the validation digest for one global-index relation.
func GlobalIndexValidationDigest(
	base StoreIdentity,
	relation RelationIdentity,
	logicalManifest [sha256.Size]byte,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(GlobalIndexValidationDomain)
	_, _ = h.Write(logicalManifest[:])
	var fixed [40]byte
	binary.LittleEndian.PutUint64(fixed[0:8], base.RelationSchemaGeneration)
	binary.LittleEndian.PutUint16(fixed[8:10], relation.Relation)
	fixed[10] = relation.LocatorCount
	if relation.Unique {
		fixed[11] = 1
	}
	fixed[12] = byte(relation.KeyEncoding)
	fixed[13] = relation.KeyArity
	fixed[14] = relation.BucketBits
	binary.LittleEndian.PutUint64(fixed[16:24], relation.IndexID)
	binary.LittleEndian.PutUint64(fixed[24:32], relation.Incarnation)
	binary.LittleEndian.PutUint32(fixed[32:36], uint32(relation.TupleVersion))
	binary.LittleEndian.PutUint32(fixed[36:40], uint32(relation.MapperVersion))
	_, _ = h.Write(fixed[:])
	var result [sha256.Size]byte
	_ = h.Sum(result[:0])
	return result
}

// GlobalIndexMutationValidator validates global-index mutations against a relation's
// stored-key contract and owned keyspace range.
type GlobalIndexMutationValidator struct {
	Relation  RelationIdentity
	Placement distribution.KeyRange
}

func (v GlobalIndexMutationValidator) ValidatePut(key, _ []byte) replicatedstate.MutationValidation {
	point, ok := v.Relation.GlobalIndexStorageKeyPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !v.Placement.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v GlobalIndexMutationValidator) ValidateDelete(key, _ []byte, _ bool) replicatedstate.MutationValidation {
	return v.ValidatePut(key, nil)
}

func (v GlobalIndexMutationValidator) ValidatePutOwnership(
	key, _ []byte, owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	point, ok := v.Relation.GlobalIndexStorageKeyPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v GlobalIndexMutationValidator) ValidateDeleteOwnership(
	key, _ []byte, _ bool, owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.ValidatePutOwnership(key, nil, owned)
}

func (v GlobalIndexMutationValidator) ValidatePointOwnership(
	key []byte, owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.ValidatePutOwnership(key, nil, owned)
}

func (v GlobalIndexMutationValidator) GlobalIndexPlacementPoint(key []byte) (distribution.KeyspacePoint, bool) {
	return v.Relation.GlobalIndexStorageKeyPoint(key)
}

func (v GlobalIndexMutationValidator) GlobalIndexPlacementRange() distribution.KeyRange {
	return v.Placement
}

// ClassifySchemaValidation classifies a document schema violation into the
// replicated mutation-validation code.
func ClassifySchemaValidation(err error) replicatedstate.MutationValidation {
	var violation *store.SchemaViolationError
	switch {
	case !errors.As(err, &violation) || violation == nil || violation.Path == "":
		return replicatedstate.MutationValidationInvalid
	case violation.NotNull():
		return replicatedstate.MutationValidationNotNull
	default:
		return replicatedstate.MutationValidationType
	}
}

// PointForEncodedKey maps an already-validated orderedkey primary-key encoding
// into keyspace without reparsing the JSON document.
func PointForEncodedKey(
	mapper *distribution.NativeMapper,
	arity int,
	key []byte,
	decodeScratch []byte,
) (distribution.KeyspacePoint, []byte, bool) {
	if arity < 1 || arity > distribution.KeyspaceWidth {
		return distribution.KeyspacePoint{}, decodeScratch, false
	}
	var scalars [distribution.KeyspaceWidth]distribution.Scalar
	decoded := decodeScratch[:0]
	offset := 0
	for i := 0; i < arity; i++ {
		if offset >= len(key) {
			return distribution.KeyspacePoint{}, decoded, false
		}
		component, nextDecoded, next, err := orderedkey.DecodeComponent(decoded, key, offset)
		decoded = nextDecoded
		if err != nil || component.Descending || component.Kind == orderedkey.KindNull {
			return distribution.KeyspacePoint{}, decoded, false
		}
		payload := decoded[component.PayloadStart:component.PayloadEnd]
		switch component.Kind {
		case orderedkey.KindString:
			scalars[i] = distribution.NewString(byteview.String(payload))
		case orderedkey.KindNumber:
			var scalarErr error
			scalars[i], scalarErr = distribution.NewNumber(byteview.String(payload))
			if scalarErr != nil {
				return distribution.KeyspacePoint{}, decoded, false
			}
		default:
			return distribution.KeyspacePoint{}, decoded, false
		}
		offset = next
	}
	if offset != len(key) {
		return distribution.KeyspacePoint{}, decoded, false
	}
	point, err := mapper.PointFor(scalars[:arity])
	if err != nil {
		return distribution.KeyspacePoint{}, decoded, false
	}
	return point, decoded, true
}

// ValidateOwnedKey checks that key decodes to a keyspace point inside owned.
func ValidateOwnedKey(
	mapper *distribution.NativeMapper,
	arity int,
	key []byte,
	owned distribution.KeyRange,
	decodeScratch []byte,
) (replicatedstate.MutationValidation, []byte) {
	point, decoded, ok := PointForEncodedKey(mapper, arity, key, decodeScratch)
	if !ok {
		return replicatedstate.MutationValidationInvalid, decoded
	}
	if !owned.Contains(point) {
		return replicatedstate.MutationValidationWrongShard, decoded
	}
	return replicatedstate.MutationValidationAccept, decoded
}
