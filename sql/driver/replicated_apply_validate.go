//go:build !norepl

package driver

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func replicatedRelationApplyManifestDigest(identity ReplicatedShardStoreIdentity) [sha256.Size]byte {
	return replapply.RelationApplyManifestDigest(toReplStoreIdentity(identity))
}

func replicatedGlobalIndexValidationDigest(
	base ReplicatedShardStoreIdentity,
	relation ReplicatedShardRelationIdentity,
	logicalManifest [sha256.Size]byte,
) [sha256.Size]byte {
	return replapply.GlobalIndexValidationDigest(toReplStoreIdentity(base), toReplRelation(relation), logicalManifest)
}

type replicatedGlobalIndexMutationValidator struct {
	relation  ReplicatedShardRelationIdentity
	placement distribution.KeyRange
}

func (v replicatedGlobalIndexMutationValidator) inner() replapply.GlobalIndexMutationValidator {
	return replapply.GlobalIndexMutationValidator{
		Relation:  toReplRelation(v.relation),
		Placement: v.placement,
	}
}

func (v replicatedGlobalIndexMutationValidator) ValidatePut(key, value []byte) replicatedstate.MutationValidation {
	return v.inner().ValidatePut(key, value)
}

func (v replicatedGlobalIndexMutationValidator) ValidateDelete(key, current []byte, found bool) replicatedstate.MutationValidation {
	return v.inner().ValidateDelete(key, current, found)
}

func (v replicatedGlobalIndexMutationValidator) ValidatePutOwnership(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	return v.inner().ValidatePutOwnership(key, value, owned)
}

func (v replicatedGlobalIndexMutationValidator) ValidateDeleteOwnership(key, current []byte, found bool, owned distribution.KeyRange) replicatedstate.MutationValidation {
	return v.inner().ValidateDeleteOwnership(key, current, found, owned)
}

func (v replicatedGlobalIndexMutationValidator) ValidatePointOwnership(key []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	return v.inner().ValidatePointOwnership(key, owned)
}

func (v replicatedGlobalIndexMutationValidator) GlobalIndexPlacementPoint(key []byte) (distribution.KeyspacePoint, bool) {
	return v.inner().GlobalIndexPlacementPoint(key)
}

func (v replicatedGlobalIndexMutationValidator) GlobalIndexPlacementRange() distribution.KeyRange {
	return v.inner().GlobalIndexPlacementRange()
}

type replicatedSQLMutationValidator struct {
	conflict         *replicatedConflictPlan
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
		schemaMetaFrom(v.schema).replicatedDigest() == schemaMetaFrom(schema).replicatedDigest()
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
	arity := len(identity.UserPrimaryKeys)
	if arity < 1 {
		arity = 1
	}
	return &replicatedSQLMutationValidator{
		primaryKeys: cloneStringSlice(identity.UserPrimaryKeys),
		primary:     table.primary,
		primaries:   primaries,
		maxKeyBytes: identity.UserLimits.MaxKeyBytes,
		placement: replicatedSQLPlacementValidator{
			mapper: distribution.NewNativeMapper(arity),
			target: profile.Range,
		},
		schema:           table.schema,
		meta:             table.meta,
		maxDocumentBytes: identity.UserLimits.MaxDocumentBytes,
	}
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

func (v *replicatedSQLMutationValidator) ValidatePut(key, value []byte) replicatedstate.MutationValidation {
	return v.ValidatePutDetailed(key, value, nil, nil)
}

func (v *replicatedSQLMutationValidator) ValidatePutAt(key, value []byte, times *hlc.StatementTimes) replicatedstate.MutationValidation {
	return v.ValidatePutDetailed(key, value, times, nil)
}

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
	if v.meta.hasTriggerActions() {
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
			validation := replapply.ClassifySchemaValidation(err)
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

func (v *replicatedSQLMutationValidator) ValidateImageRow(key, value []byte) replicatedstate.MutationValidation {
	return v.validateRow(key, value, v.placement.target)
}

func (v *replicatedSQLMutationValidator) validateRow(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateRowDetailedLocked(key, value, owned, nil)
}

func (v *replicatedSQLMutationValidator) ValidateDelete(key, current []byte, found bool) replicatedstate.MutationValidation {
	return v.ValidateDeleteOwnership(key, current, found, v.placement.target)
}

func (v *replicatedSQLMutationValidator) ValidatePutOwnership(key, value []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	return v.validateRow(key, value, owned)
}

func (v *replicatedSQLMutationValidator) ValidateDeleteOwnership(key, current []byte, found bool, owned distribution.KeyRange) replicatedstate.MutationValidation {
	if found {
		return v.validateRow(key, current, owned)
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) ValidatePointOwnership(key []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.validateOwnedKeyLocked(key, owned)
}

func (v *replicatedSQLMutationValidator) validateOwnedKeyLocked(key []byte, owned distribution.KeyRange) replicatedstate.MutationValidation {
	validation, decoded := replapply.ValidateOwnedKey(v.placement.mapper, len(v.primaryKeys), key, owned, v.decodeScratch)
	v.decodeScratch = decoded
	return validation
}
