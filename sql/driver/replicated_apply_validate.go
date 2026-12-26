//go:build !norepl

package driver

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

var replicatedGlobalIndexValidationDomain = []byte(
	"vibedb/sql/replicated-global-index-validation\x00",
)

var replicatedRelationApplyManifestDomain = []byte(
	"vibedb/sql/replicated-relation-apply-manifest\x00",
)

// replicatedRelationApplyManifestDigest is the portable deterministic schema
// contract shared by every replica. The retained catalog manifest separately
// authenticates each replica's local storage identities; those physical names
// must never enter replicated results, data-chain witnesses, or snapshot
// identities because healthy replicas necessarily use different files.
func replicatedRelationApplyManifestDigest(
	identity ReplicatedShardStoreIdentity,
) [sha256.Size]byte {
	return relationDescriptorDigest(replicatedRelationApplyManifestDomain, identity, false)
}

func replicatedGlobalIndexValidationDigest(
	base ReplicatedShardStoreIdentity,
	relation ReplicatedShardRelationIdentity,
	logicalManifest [sha256.Size]byte,
) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(replicatedGlobalIndexValidationDomain)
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

type replicatedGlobalIndexMutationValidator struct {
	relation  ReplicatedShardRelationIdentity
	placement distribution.KeyRange
}

func (v replicatedGlobalIndexMutationValidator) ValidatePut(
	key, _ []byte,
) replicatedstate.MutationValidation {
	point, ok := v.relation.GlobalIndexStorageKeyPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !v.placement.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v replicatedGlobalIndexMutationValidator) ValidateDelete(
	key, _ []byte, _ bool,
) replicatedstate.MutationValidation {
	return v.ValidatePut(key, nil)
}

func (v replicatedGlobalIndexMutationValidator) ValidatePutOwnership(
	key, _ []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	point, ok := v.relation.GlobalIndexStorageKeyPoint(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

func (v replicatedGlobalIndexMutationValidator) ValidateDeleteOwnership(
	key, _ []byte,
	_ bool,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.ValidatePutOwnership(key, nil, owned)
}

func (v replicatedGlobalIndexMutationValidator) ValidatePointOwnership(
	key []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.ValidatePutOwnership(key, nil, owned)
}

func (v replicatedGlobalIndexMutationValidator) GlobalIndexPlacementPoint(
	key []byte,
) (distribution.KeyspacePoint, bool) {
	return v.relation.GlobalIndexStorageKeyPoint(key)
}

func (v replicatedGlobalIndexMutationValidator) GlobalIndexPlacementRange() distribution.KeyRange {
	return v.placement
}

type replicatedSQLMutationValidator struct {
	conflict *replicatedConflictPlan
	// Machine apply is serial, but detached snapshot audits may share this
	// validator concurrently. The mutex gives the reusable owned scratch one
	// caller at a time; request-backed placement Scalars remain stack-local.
	mu               sync.Mutex
	primaryKeys      []string
	primary          vibejson.CompiledPointer
	primaries        []vibejson.CompiledPointer
	maxKeyBytes      int
	placement        replicatedSQLPlacementValidator
	keyScratch       []byte
	decodeScratch    []byte
	schema           *store.Schema
	meta             *tableMeta
	schemaTape       []vibejson.IndexEntry
	maxDocumentBytes int
}

type replicatedSQLPlacementValidator struct {
	mapper *distribution.NativeMapper
	target distribution.KeyRange
}

func (v *replicatedSQLMutationValidator) ValidateTableSchema(schema *store.Schema) bool {
	return v.schema != nil && schema != nil &&
		replicatedSchemaDigest(schemaMetaFrom(v.schema)) == replicatedSchemaDigest(schemaMetaFrom(schema))
}

func newReplicatedSQLMutationValidator(
	identity ReplicatedShardStoreIdentity,
	table *table,
	profile ReplicatedPlacementProfile,
) *replicatedSQLMutationValidator {
	primaries := table.primaries
	if len(primaries) == 0 && len(identity.UserPrimaryKeys) > 1 {
		primaries = make([]vibejson.CompiledPointer, len(identity.UserPrimaryKeys))
		for i, pk := range identity.UserPrimaryKeys {
			cp, _ := vibejson.CompilePointer(pk)
			primaries[i] = cp
		}
	}
	validator := &replicatedSQLMutationValidator{
		primaryKeys: cloneStringSlice(identity.UserPrimaryKeys),
		primary:     table.primary,
		primaries:   primaries,
		maxKeyBytes: identity.UserLimits.MaxKeyBytes,
		schema:      table.schema, meta: table.meta, maxDocumentBytes: identity.UserLimits.MaxDocumentBytes,
	}
	arity := len(identity.UserPrimaryKeys)
	if arity < 1 {
		arity = 1
	}
	mapper := distribution.NewNativeMapper(arity)
	validator.placement = replicatedSQLPlacementValidator{
		mapper: mapper, target: profile.Range,
	}
	return validator
}

func (v *replicatedSQLMutationValidator) appendEncodedKeyLocked(value []byte) ([]byte, error) {
	if len(v.primaryKeys) <= 1 {
		encoded, _, err := appendDocumentKey(
			v.keyScratch[:0], value, v.primaryKeys[0], v.primary, v.maxKeyBytes,
		)
		v.keyScratch = encoded
		return encoded, err
	}
	buf := v.keyScratch[:0]
	for i, cp := range v.primaries {
		var err error
		buf, _, err = appendDocumentKey(buf, value, v.primaryKeys[i], cp, v.maxKeyBytes-len(buf))
		if err != nil {
			v.keyScratch = buf
			return nil, err
		}
	}
	v.keyScratch = buf
	return buf, nil
}

// replicatedSchemaValidation classifies a refused document. A declared
// column's NOT NULL and type are data refusals the client sees as their own
// SQL class; every other failure (malformed JSON, a non-object root, the
// document bound) stays an invalid document.
func replicatedSchemaValidation(err error) replicatedstate.MutationValidation {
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

func (v *replicatedSQLMutationValidator) ValidatePut(
	key, value []byte,
) replicatedstate.MutationValidation {
	return v.ValidatePutAt(key, value, nil)
}

// ValidatePutAt judges a row being written. CHECK and predicate triggers read
// only the row and the statement's times, never this replica's clock, so every
// replica of the entry decides alike.
func (v *replicatedSQLMutationValidator) ValidatePutAt(key, value []byte, times *hlc.StatementTimes) replicatedstate.MutationValidation {
	return v.ValidatePutDetailed(key, value, times, nil)
}

// ValidatePutDetailed implements replicatedstate.DetailedMutationValidator,
// populating refusal with the exact PG16 SQLSTATE and column or constraint name
// without allocating.
func (v *replicatedSQLMutationValidator) ValidatePutDetailed(key, value []byte, times *hlc.StatementTimes, refusal *replicatedstate.MutationRefusal) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	if validation := v.validateRowDetailedLocked(key, value, v.placement.target, refusal); validation != replicatedstate.MutationValidationAccept {
		return validation
	}
	if v.meta == nil || len(v.meta.Checks)+len(v.meta.Triggers) == 0 {
		return replicatedstate.MutationValidationAccept
	}
	return v.validateRowChecksDetailedLocked(value, times, refusal)
}

func (v *replicatedSQLMutationValidator) validateRowChecksDetailedLocked(value []byte, times *hlc.StatementTimes, refusal *replicatedstate.MutationRefusal) replicatedstate.MutationValidation {
	cc := v.meta.compiledConstraintsFor()
	if cc == nil || len(cc.checks) == 0 {
		return replicatedstate.MutationValidationAccept
	}
	first := 0
	if hasTriggerActions(v.meta) {
		first = len(v.meta.Triggers)
	}
	env := replayEnv(times)
	for i := first; i < len(cc.checks); i++ {
		if i < len(v.meta.Triggers) && v.meta.Triggers[i].special() {
			continue
		}
		check := &cc.checks[i]
		if check.runner.compileErr != nil {
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateInternalError
			}
			return replicatedstate.MutationValidationInvalid
		}
		r, err := check.runner.acquire()
		if err != nil {
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateInternalError
			}
			return replicatedstate.MutationValidationInvalid
		}
		r.rawSrc.Bind(value)
		env.bind(&r.exec.Options)
		violated, runErr := r.stmt.SelectsRow(&r.exec, &r.rawSrc)
		check.runner.release(r)
		if runErr != nil {
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateDataException
			}
			return replicatedstate.MutationValidationInvalid
		}
		if violated {
			if i < len(v.meta.Triggers) {
				if refusal != nil {
					refusal.SQLState = [5]byte{'P', '0', '0', '0', '1'}
					refusal.SetDetailString(v.meta.Triggers[i].Message)
				}
				return replicatedstate.MutationValidationInvalid
			}
			if refusal != nil {
				refusal.SQLState = replicatedstate.SQLStateCheckViolation
				ci := i - len(v.meta.Triggers)
				if ci >= 0 && ci < len(v.meta.CheckNames) && v.meta.CheckNames[ci] != "" {
					refusal.SetDetailString(v.meta.CheckNames[ci])
				} else {
					refusal.SetDetailString(check.sql)
				}
			}
			return replicatedstate.MutationValidationType
		}
	}
	return replicatedstate.MutationValidationAccept
}

func (v *replicatedSQLMutationValidator) validateRowDetailedLocked(key, value []byte, owned distribution.KeyRange, refusal *replicatedstate.MutationRefusal) replicatedstate.MutationValidation {
	if v.schema != nil {
		if err := validateDocument(v.schema, value, v.maxDocumentBytes, &v.schemaTape); err != nil {
			validation := replicatedSchemaValidation(err)
			if refusal != nil {
				var violation *store.SchemaViolationError
				if errors.As(err, &violation) && violation != nil {
					if violation.NotNull() {
						refusal.SQLState = replicatedstate.SQLStateNotNullViolation
					} else {
						refusal.SQLState = replicatedstate.SQLStateInvalidTextRep
					}
					if violation.Path != "" {
						refusal.SetDetailString(strings.TrimPrefix(violation.Path, "/"))
					}
				} else {
					refusal.SQLState = replicatedstate.SQLStateInvalidTextRep
				}
			}
			return validation
		}
	}
	encoded, err := v.appendEncodedKeyLocked(value)
	if errors.Is(err, durable.ErrKeyTooLarge) {
		if refusal != nil {
			refusal.SQLState = replicatedstate.SQLStateProgramLimit
		}
		return replicatedstate.MutationValidationTargetBound
	}
	if err != nil || !bytes.Equal(encoded, key) {
		if refusal != nil {
			refusal.SQLState = replicatedstate.SQLStateInvalidTextRep
		}
		return replicatedstate.MutationValidationInvalid
	}
	return v.validateOwnedKeyLocked(key, owned)
}

// ValidateImageRow checks a row that is already stored. CHECK constraints and
// triggers are rules for writing a row: they do not apply to it again.
func (v *replicatedSQLMutationValidator) ValidateImageRow(key, value []byte) replicatedstate.MutationValidation {
	return v.validateRow(key, value, v.placement.target)
}

func (v *replicatedSQLMutationValidator) validateRow(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateRowLocked(key, value, owned)
}

func (v *replicatedSQLMutationValidator) validateRowLocked(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	return v.validateRowDetailedLocked(key, value, owned, nil)
}

func (v *replicatedSQLMutationValidator) ValidateDelete(
	key, current []byte,
	found bool,
) replicatedstate.MutationValidation {
	return v.ValidateDeleteOwnership(key, current, found, v.placement.target)
}

// ValidatePutOwnership checks a row's schema, key and placement. The rules for
// writing it are ValidatePutAt's, which apply runs first.
func (v *replicatedSQLMutationValidator) ValidatePutOwnership(
	key, value []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	return v.validateRow(key, value, owned)
}

func (v *replicatedSQLMutationValidator) ValidateDeleteOwnership(
	key, current []byte,
	found bool,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	if found {
		return v.validateRow(key, current, owned)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) ValidatePointOwnership(
	key []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) validateOwnedKeyLocked(
	key []byte,
	owned distribution.KeyRange,
) replicatedstate.MutationValidation {
	point, ok := v.pointForEncodedKeyLocked(key)
	if !ok {
		return replicatedstate.MutationValidationInvalid
	}
	if !owned.Contains(point) {
		return replicatedstate.MutationValidationWrongShard
	}
	return replicatedstate.MutationValidationAccept
}

// pointForEncodedKeyLocked maps the already-validated primary-key encoding.
// Replicated placement freezes the shard key to that same primary key, so this
// avoids reparsing the document and bounds decode scratch by the compact key
// profile plus canonical-number expansion, never by document size.
func (v *replicatedSQLMutationValidator) pointForEncodedKeyLocked(
	key []byte,
) (distribution.KeyspacePoint, bool) {
	arity := len(v.primaryKeys)
	if arity < 1 || arity > distribution.KeyspaceWidth {
		return distribution.KeyspacePoint{}, false
	}
	var scalars [distribution.KeyspaceWidth]distribution.Scalar
	decoded := v.decodeScratch[:0]
	offset := 0
	for i := 0; i < arity; i++ {
		if offset >= len(key) {
			v.decodeScratch = decoded
			return distribution.KeyspacePoint{}, false
		}
		component, nextDecoded, next, err := orderedkey.DecodeComponent(decoded, key, offset)
		decoded = nextDecoded
		if err != nil || component.Descending || component.Kind == orderedkey.KindNull {
			v.decodeScratch = decoded
			return distribution.KeyspacePoint{}, false
		}
		payload := decoded[component.PayloadStart:component.PayloadEnd]
		switch component.Kind {
		case orderedkey.KindString:
			scalars[i] = distribution.NewString(byteview.String(payload))
		case orderedkey.KindNumber:
			var scalarErr error
			scalars[i], scalarErr = distribution.NewNumber(byteview.String(payload))
			if scalarErr != nil {
				v.decodeScratch = decoded
				return distribution.KeyspacePoint{}, false
			}
		default:
			v.decodeScratch = decoded
			return distribution.KeyspacePoint{}, false
		}
		offset = next
	}
	v.decodeScratch = decoded
	if offset != len(key) {
		return distribution.KeyspacePoint{}, false
	}
	point, err := v.placement.mapper.PointFor(scalars[:arity])
	if err != nil {
		return distribution.KeyspacePoint{}, false
	}
	return point, true
}
