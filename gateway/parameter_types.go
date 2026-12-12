package gateway

import (
	"context"
	"fmt"
	"hash/maphash"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

const (
	maxGatewaySQLParameters          = 1 << 16
	maxGatewaySQLBatchStatements     = 10_000_000
	maxGatewaySQLBatchBytes          = uint64(1 << 30)
	typedQueryValidationCacheSlots   = 1024
	maxCachedTypedValidationSQLBytes = 4 << 10
	maxCachedTypedValidationParams   = 64
)

// cachedTypedQueryValidation records a catalog-independent semantic validation
// proof for a bounded (SQL, ParamTypes) pair. Transport parameter validation
// (values, kinds, lengths) still runs on every invocation before consultation.
type cachedTypedQueryValidation struct {
	hash       uint64
	sql        string
	paramTypes []sqldriver.ParamType
}

var (
	typedQueryValidationHashSeed = maphash.MakeSeed()
	typedQueryValidationCache    [typedQueryValidationCacheSlots]atomic.Pointer[cachedTypedQueryValidation]
)

func validateQueryBatchAdmission(queries []Query, profile Profile) error {
	statements := profile.MaxTransactionMutations
	if statements > maxGatewaySQLBatchStatements {
		statements = maxGatewaySQLBatchStatements
	}
	bytes := profile.MaxTransactionBytes
	if bytes > maxGatewaySQLBatchBytes {
		bytes = maxGatewaySQLBatchBytes
	}
	return validateQueryBatchPhysicalAdmission(queries, statements, bytes)
}

// validateDurableSQLReplayAdmission is deliberately independent of mutable
// workload profiles and SQL analysis. It admits only caller bytes that fit the
// immutable digest envelope and have a canonical transport representation, so
// a retained request remains replayable after profiles or analyzers change.
func validateDurableSQLReplayAdmission(queries []Query) error {
	return validateQueryBatchPhysicalAdmission(
		queries, maxGatewaySQLBatchStatements, maxGatewaySQLBatchBytes,
	)
}

// validateQueryBatchPhysicalAdmission makes one complete, non-parsing pass
// over a batch. Callers run it before catalog pinning or semantic preparation,
// preventing an early statement from consuming parser/catalog work before a
// later statement's malformed metadata or oversized payload is discovered.
func validateQueryBatchPhysicalAdmission(
	queries []Query,
	maxStatements uint64,
	maxBytes uint64,
) error {
	if len(queries) == 0 || maxStatements == 0 || maxBytes == 0 ||
		uint64(len(queries)) > maxStatements {
		return ErrTransactionMutationLimit
	}
	class := queries[0].Class
	if class > ClassAdmin {
		return fmt.Errorf("%w: invalid operation class %d", ErrBatchClassMismatch, class)
	}
	var bytes uint64
	for index := range queries {
		candidate := &queries[index]
		if candidate.Class != class {
			return ErrBatchClassMismatch
		}
		if err := validateSQLParameterTypes(candidate.Params, candidate.ParamTypes); err != nil {
			return err
		}
		queryBytes := uint64(16) + uint64(len(candidate.SQL)) +
			uint64(len(candidate.ParamTypes))
		for parameter := range candidate.Params {
			payloadBytes := uint64(8) +
				uint64(len(candidate.Params[parameter].Bytes))
			if queryBytes > maxBytes || payloadBytes > maxBytes-queryBytes {
				return ErrTransactionByteLimit
			}
			queryBytes += payloadBytes
		}
		if bytes > maxBytes || queryBytes > maxBytes-bytes {
			return ErrTransactionByteLimit
		}
		bytes += queryBytes
	}
	return nil
}

func validateTypedQueries(ctx context.Context, queries []Query) error {
	for index := range queries {
		if err := validateTypedQuery(ctx, &queries[index]); err != nil {
			return err
		}
	}
	return nil
}

// validateTypedQueriesSemantic runs only the semantic portion of typed-query
// validation for callers that already validated transport metadata via
// validateQueryBatchAdmission or validateSQLParameterTypes.
func validateTypedQueriesSemantic(ctx context.Context, queries []Query) error {
	for index := range queries {
		if err := validateTypedQuerySemantic(ctx, &queries[index]); err != nil {
			return err
		}
	}
	return nil
}

// validatePreparedQueryParameters checks the mutable execution inputs for a
// statement whose SQL and parameter domains were already semantically prepared
// by the pgwire session. The retained compiled statement supplies the trusted
// arity; transport values and type metadata remain untrusted on every bind.
func validatePreparedQueryParameters(candidate *Query, preparedParams int) error {
	if candidate == nil || preparedParams < 0 || len(candidate.Params) != preparedParams {
		actual := 0
		if candidate != nil {
			actual = len(candidate.Params)
		}
		return fmt.Errorf(
			"%w: prepared statement has %d parameters, request has %d",
			ErrPlanParameters, preparedParams, actual,
		)
	}
	return validateSQLParameterTypes(candidate.Params, candidate.ParamTypes)
}

// validateSQLParameterTypes validates only the bounded transport metadata. It
// deliberately does not parse SQL, so callers can use it during physical
// admission before attacker-controlled text reaches the parser.
func validateSQLParameterTypes(
	params []shardservice.Param,
	parameterTypes []sqldriver.ParamType,
) error {
	if len(params) > maxGatewaySQLParameters ||
		len(parameterTypes) > maxGatewaySQLParameters {
		return fmt.Errorf(
			"%w: %d parameter types for %d values",
			ErrPlanParameters, len(parameterTypes), len(params),
		)
	}
	for index := range params {
		if !params[index].Valid() {
			return fmt.Errorf(
				"%w: parameter %d has an invalid payload",
				ErrPlanParameters, index+1,
			)
		}
	}
	if len(parameterTypes) == 0 {
		return nil
	}
	if len(parameterTypes) != len(params) {
		return fmt.Errorf(
			"%w: %d parameter types for %d values",
			ErrPlanParameters, len(parameterTypes), len(params),
		)
	}
	hasType := false
	for index, parameterType := range parameterTypes {
		if parameterType >= sqldriver.ParamTypeInvalid {
			return fmt.Errorf(
				"%w: parameter %d has invalid SQL type %d",
				ErrPlanParameters, index+1, parameterType,
			)
		}
		if parameterType != sqldriver.ParamTypeUnspecified {
			if params[index].Kind == shardservice.ParamDocument {
				return fmt.Errorf(
					"%w: document parameter %d has scalar SQL type %s",
					ErrPlanParameters, index+1, parameterType,
				)
			}
			hasType = true
		}
	}
	if !hasType {
		return fmt.Errorf("%w: parameter type vector is all unspecified", ErrPlanParameters)
	}
	return nil
}

func typedQueryValidationHash(sqlText string, paramTypes []sqldriver.ParamType) uint64 {
	var h maphash.Hash
	h.SetSeed(typedQueryValidationHashSeed)
	_, _ = h.WriteString(sqlText)
	_ = h.WriteByte(0)
	var buf [maxCachedTypedValidationParams]byte
	for i, pt := range paramTypes {
		buf[i] = byte(pt)
	}
	_, _ = h.Write(buf[:len(paramTypes)])
	return h.Sum64()
}

func lookupTypedQueryValidationCache(sqlText string, paramTypes []sqldriver.ParamType) (uint64, bool, bool) {
	if len(sqlText) > maxCachedTypedValidationSQLBytes || len(paramTypes) > maxCachedTypedValidationParams {
		return 0, false, false
	}
	sum := typedQueryValidationHash(sqlText, paramTypes)
	entry := typedQueryValidationCache[sum&(typedQueryValidationCacheSlots-1)].Load()
	if entry != nil && entry.hash == sum && entry.sql == sqlText &&
		slices.Equal(entry.paramTypes, paramTypes) {
		return sum, true, true
	}
	return sum, true, false
}

func storeTypedQueryValidationCache(sum uint64, sqlText string, paramTypes []sqldriver.ParamType) {
	slot := &typedQueryValidationCache[sum&(typedQueryValidationCacheSlots-1)]
	if current := slot.Load(); current != nil && current.hash == sum &&
		current.sql == sqlText && slices.Equal(current.paramTypes, paramTypes) {
		return
	}
	slot.Store(&cachedTypedQueryValidation{
		hash:       sum,
		sql:        strings.Clone(sqlText),
		paramTypes: slices.Clone(paramTypes),
	})
}

func resolveQueryParameterTypesInto(
	dst []query.ParameterType,
	parameterTypes []sqldriver.ParamType,
	params int,
) ([]query.ParameterType, error) {
	if len(parameterTypes) == 0 {
		return nil, nil
	}
	if len(parameterTypes) > params {
		return nil, fmt.Errorf(
			"gateway: %d parameter type hints exceed %d placeholders",
			len(parameterTypes), params,
		)
	}
	hasType := false
	for _, parameterType := range parameterTypes {
		if parameterType >= sqldriver.ParamTypeInvalid {
			return nil, fmt.Errorf(
				"gateway: invalid parameter type hint %d", parameterType,
			)
		}
		hasType = hasType || parameterType != sqldriver.ParamTypeUnspecified
	}
	if !hasType {
		return nil, nil
	}
	if cap(dst) < len(parameterTypes) {
		dst = make([]query.ParameterType, len(parameterTypes))
	} else {
		dst = dst[:len(parameterTypes)]
	}
	for index, parameterType := range parameterTypes {
		switch parameterType {
		case sqldriver.ParamTypeBool:
			dst[index] = query.ParameterTypeBool
		case sqldriver.ParamTypeText:
			dst[index] = query.ParameterTypeText
		case sqldriver.ParamTypeVarchar:
			dst[index] = query.ParameterTypeVarchar
		case sqldriver.ParamTypeName:
			dst[index] = query.ParameterTypeName
		case sqldriver.ParamTypeBPChar:
			dst[index] = query.ParameterTypeBPChar
		case sqldriver.ParamTypeOther:
			dst[index] = query.ParameterTypeOther
		default:
			dst[index] = query.ParameterTypeUnspecified
		}
	}
	return dst, nil
}

func checkTypedWriteDocumentParameters(parsed *sqlast.Statement, paramTypes []sqldriver.ParamType) error {
	checkOp := func(op sqlast.Operand) error {
		if op.Kind == sqlast.OperandParam && op.Ordinal < len(paramTypes) &&
			paramTypes[op.Ordinal] != sqldriver.ParamTypeUnspecified {
			return fmt.Errorf(
				"%w: whole-document parameter %d has scalar SQL type %s",
				ErrPlanParameters, op.Ordinal+1, paramTypes[op.Ordinal],
			)
		}
		return nil
	}
	if parsed.Kind == sqlast.KindInsert && parsed.Insert != nil && len(parsed.Insert.Columns) == 0 {
		for i := range parsed.Insert.Rows {
			for j := range parsed.Insert.Rows[i].Values {
				if err := checkOp(parsed.Insert.Rows[i].Values[j]); err != nil {
					return err
				}
			}
		}
	}
	if parsed.Kind == sqlast.KindUpdate && parsed.Update != nil && len(parsed.Update.Assignments) == 0 {
		if err := checkOp(parsed.Update.Doc); err != nil {
			return err
		}
	}
	return nil
}

// validateTypedQuery performs the optional typed path's complete semantic
// preparation before routing, durable staging, or hashing can make the request
// externally observable. Nil metadata returns immediately and preserves the
// ordinary parser/allocation path.
func validateTypedQuery(ctx context.Context, candidate *Query) error {
	if candidate == nil || len(candidate.ParamTypes) == 0 {
		return nil
	}
	if err := validateSQLParameterTypes(candidate.Params, candidate.ParamTypes); err != nil {
		return err
	}
	return validateTypedQuerySemantic(ctx, candidate)
}

func validateTypedQuerySemantic(ctx context.Context, candidate *Query) error {
	if candidate == nil || len(candidate.ParamTypes) == 0 {
		return nil
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	sum, cacheable, hit := lookupTypedQueryValidationCache(candidate.SQL, candidate.ParamTypes)
	if hit {
		return nil
	}

	var parser sqlast.Parser
	if ctx != nil {
		parser.SetCancellationCheck(ctx.Err)
	}
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, candidate.SQL); err != nil {
		return err
	}
	if parsed.Params() != len(candidate.Params) {
		return fmt.Errorf(
			"%w: SQL has %d parameters, request has %d",
			ErrPlanParameters, parsed.Params(), len(candidate.Params),
		)
	}
	var paramTypesBuf [maxCachedTypedValidationParams]query.ParameterType
	parameterTypes, err := resolveQueryParameterTypesInto(
		paramTypesBuf[:0], candidate.ParamTypes, parsed.Params(),
	)
	if err != nil {
		return err
	}
	if parsed.Kind == sqlast.KindSelect {
		statement, err := query.PrepareParsedStatementWithParameterTypes(
			candidate.SQL, parsed.Select, parameterTypes,
		)
		if err != nil {
			return err
		}
		statement.Release()
		if cacheable {
			storeTypedQueryValidationCache(sum, candidate.SQL, candidate.ParamTypes)
		}
		return nil
	}
	if parsed.Kind != sqlast.KindInsert && parsed.Kind != sqlast.KindUpdate &&
		parsed.Kind != sqlast.KindDelete {
		return fmt.Errorf(
			"%w: %s cannot carry SQL parameter type metadata",
			ErrPlanParameters, parsed.Kind,
		)
	}
	if err := checkTypedWriteDocumentParameters(&parsed, candidate.ParamTypes); err != nil {
		return err
	}
	// Conflict columns require the live catalog to diagnose ambiguous bare
	// names. Replicated mutation planning compiles and validates typed bindings
	// immediately after catalog preparation, before routing or dispatch.
	if parsed.Kind == sqlast.KindInsert && parsed.Insert != nil &&
		parsed.Insert.OnConflictUpdate != nil {
		if cacheable {
			storeTypedQueryValidationCache(sum, candidate.SQL, candidate.ParamTypes)
		}
		return nil
	}
	statement, err := query.PrepareParsedDMLWithParameterTypes(
		candidate.SQL, &parsed, parameterTypes,
	)
	if err != nil {
		return err
	}
	statement.Release()
	if cacheable {
		storeTypedQueryValidationCache(sum, candidate.SQL, candidate.ParamTypes)
	}
	return nil
}
