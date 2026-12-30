package query

import (
	"fmt"

	"github.com/thesyncim/vibedb-ext/cte"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// recursiveSQLPreparedDefinition owns cold preparation state until install
// atomically transfers it to the owning Statement catalog.
type recursiveSQLPreparedDefinition struct {
	plan          *cte.RecursiveDefinitionPlan
	anchorStmt    *Statement
	recursiveStmt *Statement
	anchor        *RecursiveCTEStatementTerm
	recursive     *RecursiveCTEStatementTerm
	descriptor    *RecursiveCTEDescriptor
	base          string
	transferred   bool
}

func prepareRecursiveSQLDefinition(src string, owner *Statement, catalog *statementCTEs, plan *cte.RecursiveDefinitionPlan, options RecursiveSQLStatementOptions) (prepared recursiveSQLPreparedDefinition, err error) {
	prepared.plan = plan
	if owner == nil || catalog == nil || plan == nil {
		return prepared, fmt.Errorf("query: recursive SQL preparation has no owning catalog: %w", errStatementRecursiveDefinition)
	}
	definition := catalog.find(plan.Anchor)
	if definition == nil || definition.definition != plan.Definition {
		return prepared, fmt.Errorf("query: recursive SQL definition %q has no prepared owner identity: %w", plan.Definition.Name, errStatementRecursiveDefinition)
	}
	ownerParams := owner.NumParams()
	anchorTree, err := cte.CloneFullFrameTree(plan.Anchor, plan.AbsoluteAnchorBase, ownerParams)
	if err != nil {
		return prepared, positionedRecursiveSQLCloneError(src, plan.Anchor, err)
	}
	prepared.anchorStmt, err = prepareTreeInContext(src, anchorTree, 0, catalog, 0, options.parameterTypes,
		unknownOutputPrepareMode{preserveDocument: options.preserveDocumentUnknown})
	if err != nil {
		return prepared, err
	}
	defer func() {
		if err != nil {
			prepared.release()
		}
	}()

	recursiveTree, recursiveName, err := plan.FullFrameTermTree(definition.names, ownerParams)
	if err != nil {
		return prepared, positionedRecursiveSQLCloneError(src, plan.Term, err)
	}
	catalogBase := len(catalog.defs)
	prepared.recursiveStmt, err = prepareTreeInContext(src, recursiveTree, 0, catalog, 0, options.parameterTypes,
		unknownOutputPrepareMode{deferScalar: true, preserveDocument: options.preserveDocumentUnknown})
	added := append([]*statementCTE(nil), catalog.defs[catalogBase:]...)
	clear(catalog.defs[catalogBase:])
	catalog.defs = catalog.defs[:catalogBase]
	if err != nil {
		releaseRecursiveSQLDetachedCatalog(added)
		return prepared, err
	}
	if len(added) != 1 || added[0] == nil || added[0].definition == nil || added[0].definition.Name != recursiveName {
		releaseRecursiveSQLDetachedCatalog(added)
		return prepared, fmt.Errorf("query: recursive SQL term published %d private delta definitions: %w", len(added), errStatementRecursiveDefinition)
	}
	// Every prepared reference already owns an exact statementCTE pointer. The
	// term needs the owner catalog only during preparation. Give it ownership of
	// exactly the detached synthetic delta afterwards, so ordinary dependencies
	// remain owner-managed and the private target is released exactly once.
	prepared.recursiveStmt.ensureNested().ctes = &statementCTEs{defs: added}
	prepared.recursiveStmt.nested.ownsCTEs = true

	anchorCoercions, recursiveCoercions, err := definition.prepareRecursiveSQLCommonTypes(prepared.anchorStmt, prepared.recursiveStmt, options.parameterTypes)
	if err != nil {
		return prepared, err
	}
	if prepared.anchor, err = prepared.anchorStmt.PrepareRecursiveCTETerm(RecursiveCTEStatementTermOptions{ParamBase: 0}); err != nil {
		return prepared, err
	}
	prepared.anchor.coercions = anchorCoercions
	if prepared.recursive, err = prepared.recursiveStmt.PrepareRecursiveCTETerm(RecursiveCTEStatementTermOptions{ParamBase: 0, RecursiveRelation: recursiveName}); err != nil {
		return prepared, err
	}
	prepared.recursive.coercions = recursiveCoercions
	union := RecursiveUnionDistinct
	if plan.Operation == sqlast.SetUnionAll {
		union = RecursiveUnionAll
	}
	materialization := RecursiveCTEShared
	if plan.Definition.Materialization == sqlast.CTENotMaterialized {
		materialization = RecursiveCTEReferenceLocal
	}
	prepared.descriptor, err = PrepareRecursiveCTEDescriptor(plan.Definition.Name, definition.names, prepared.anchor, prepared.recursive, union, materialization, options.Limits)
	if err != nil {
		return prepared, err
	}
	prepared.descriptor.stopAfterRows = plan.StopAfterRows
	prepared.base = prepared.anchorStmt.Table()
	if prepared.base == "" {
		if source, ok := cte.PhysicalSource(plan.Anchor, plan.Anchor, 0); ok {
			prepared.base = source.Name
		}
	}
	return prepared, nil
}

// prepareRecursiveSQLCommonTypes mirrors PostgreSQL's two-stage recursive
// UNION analysis for the scalar domains represented by OutputRepresentation.
// The non-recursive term is prepared normally, which finalizes an unknown
// output to TEXT before the UNION. The recursive term defers that boundary so
// its direct unknown literals and parameters can inherit the selected type.
// PostgreSQL then requires the selected UNION type to be exactly the anchor's
// type; this second check is observable for varchar/bpchar followed by name.
// Every slice returned here is nil unless a direct unknown output needs a
// runtime conversion.
func (definition *statementCTE) prepareRecursiveSQLCommonTypes(anchor, recursive *Statement, parameterTypes []ParameterType) (anchorCoercions, recursiveCoercions []setStatementColumnCoercion, err error) {
	if definition == nil || definition.definition == nil || anchor == nil || recursive == nil || anchor.tree == nil || recursive.tree == nil {
		return nil, nil, fmt.Errorf("query: recursive SQL common-type analysis has incomplete state: %w", errStatementRecursiveDefinition)
	}
	anchorSchema, recursiveSchema := anchor.AppendSchema(nil), recursive.AppendSchema(nil)
	if len(anchorSchema) != len(recursiveSchema) {
		return nil, nil, &RecursiveCTEArityError{Name: definition.definition.Name, Term: "recursive term", Expected: len(anchorSchema), Actual: len(recursiveSchema)}
	}
	if len(definition.schema) != len(anchorSchema) {
		return nil, nil, &RecursiveCTEArityError{Name: definition.definition.Name, Term: "owning definition", Expected: len(anchorSchema), Actual: len(definition.schema)}
	}
	anchorResolved := resolveSetSQLConcreteSchema(anchorSchema)
	// Retain the anchor's authored unknown provenance only for bind-time cell
	// conversion. Its common-type input is the already-finalized schema above.
	anchorAuthored := resolveSetSQLSelect(anchor.tree, anchorSchema, parameterTypes, 0)
	recursiveResolved := resolveSetSQLSelect(recursive.tree, recursiveSchema, parameterTypes, 0)
	for column := range anchorResolved {
		left, right := anchorResolved[column], recursiveResolved[column]
		resolved := mergeSetSQLColumns(left, right)
		if !resolved.active {
			continue
		}
		if resolved.kind == setSQLDynamicType && canWidenDynamicSetSQL(left, right) {
			definition.schema[column].Type = TypeAny
			definition.schema[column].Representation = OutputJSON
			continue
		}
		if resolved.kind == setSQLConflictingType || resolved.kind == setSQLDynamicType {
			return nil, nil, setSQLCommonTypeError(sqlast.SetUnionAll, recursiveSQLResultPosition(recursive.tree, column), setSQLValueTypeForKind(left.kind), setSQLValueTypeForKind(right.kind))
		}
		target, ok := setSQLRepresentationForColumn(resolved)
		if !ok || target == OutputSQLNumber && resolved.unknown&(setSQLUnknownText|setSQLUnknownParameter) != 0 {
			return nil, nil, setSQLCommonTypeError(sqlast.SetUnionAll, recursiveSQLResultPosition(recursive.tree, column), setSQLValueTypeForKind(left.kind), setSQLValueTypeForKind(right.kind))
		}
		anchorTarget, anchorOK := setSQLRepresentationForColumn(left)
		if !anchorOK || anchorTarget != target {
			// PostgreSQL reports the recursive-query exact-type check at the
			// non-recursive output, after ordinary UNION candidate selection.
			return nil, nil, &ScalarTypeError{
				Pos: recursiveSQLResultPosition(anchor.tree, column), Operation: "recursive UNION result type",
				Left: setSQLValueTypeForRepresentation(anchorTarget), Right: setSQLValueTypeForRepresentation(target),
			}
		}
		definition.schema[column].Type = setSQLValueTypeForRepresentation(target)
		definition.schema[column].Representation = target
		if column < len(anchorAuthored) && anchorAuthored[column].kind == setSQLUnknownType {
			if anchorCoercions, err = applyRecursiveSQLUnknownOutput(anchorCoercions, anchor, column, target); err != nil {
				return nil, nil, err
			}
		}
		if right.kind == setSQLUnknownType {
			if recursiveCoercions, err = applyRecursiveSQLUnknownOutput(recursiveCoercions, recursive, column, target); err != nil {
				return nil, nil, err
			}
		}
	}
	return anchorCoercions, recursiveCoercions, nil
}

func applyRecursiveSQLUnknownOutput(coercions []setStatementColumnCoercion, statement *Statement, column int, target OutputRepresentation) ([]setStatementColumnCoercion, error) {
	if statement == nil || statement.tree == nil || column < 0 || column >= len(statement.tree.Columns) {
		return nil, fmt.Errorf("query: recursive SQL unknown output %d is invalid: %w", column, errStatementRecursiveDefinition)
	}
	expr := statement.tree.Columns[column].Scalar
	if expr == nil || expr.Kind == sqlast.ScalarNull {
		return coercions, nil
	}
	needsRuntime, position := false, expr.Pos
	if expr.Kind == sqlast.ScalarLiteral {
		position = expr.Value.Pos
		switch expr.Value.Kind {
		case sqlast.OperandString:
			if target == OutputSQLBool {
				if err := validateUnknownStringBooleanCast(expr, target); err != nil {
					return nil, err
				}
				needsRuntime = true
			}
		case sqlast.OperandParam:
			paramType := parameterTypeForRepresentation(target)
			if paramType == ParameterTypeUnspecified {
				return nil, fmt.Errorf("query: recursive SQL output target %d has no parameter type: %w", target, ErrParameterType)
			}
			if err := statement.mergeParameterType(statement.paramBase+expr.Value.Ordinal, paramType, position); err != nil {
				return nil, err
			}
			needsRuntime = true
		}
	}
	if !needsRuntime {
		return coercions, nil
	}
	if coercions == nil {
		coercions = make([]setStatementColumnCoercion, len(statement.tree.Columns))
	}
	coercions[column] = setStatementColumnCoercion{target: target, pos: position}
	return coercions, nil
}

func recursiveSQLResultPosition(tree *sqlast.SelectStmt, column int) int {
	return setSQLSelectOutputPosition(tree, column, false)
}

func positionedRecursiveSQLCloneError(src string, tree *sqlast.SelectStmt, err error) error {
	return sqlast.NewFeatureNotSupportedError(src, cte.SelectPos(tree),
		"recursive SQL placeholder ranges cannot be represented safely: "+err.Error())
}

func releaseRecursiveSQLDetachedCatalog(definitions []*statementCTE) {
	if len(definitions) == 0 {
		return
	}
	catalog := statementCTEs{defs: definitions}
	catalog.release()
}

func (p *recursiveSQLPreparedDefinition) release() {
	if p == nil || p.transferred {
		return
	}
	releaseRecursiveTermPair(p.anchor, p.recursive, p.anchorStmt, p.recursiveStmt)
	*p = recursiveSQLPreparedDefinition{}
}

func (p *recursiveSQLPreparedDefinition) install(owner *Statement, catalog *statementCTEs) error {
	if p == nil || p.plan == nil || p.transferred || owner == nil || catalog == nil || p.descriptor == nil ||
		p.anchor == nil || p.recursive == nil || p.anchorStmt == nil || p.recursiveStmt == nil {
		return fmt.Errorf("query: recursive SQL installation has incomplete prepared state: %w", errStatementRecursiveDefinition)
	}
	definition := catalog.find(p.plan.Anchor)
	if definition == nil || definition.definition != p.plan.Definition {
		return fmt.Errorf("query: recursive SQL definition %q lost its owner identity: %w", p.plan.Definition.Name, errStatementRecursiveDefinition)
	}
	if err := owner.installFullFrameRecursiveSQLDefinition(definition, p.descriptor, p.anchor, p.recursive, p.anchorStmt, p.recursiveStmt, p.base); err != nil {
		return err
	}
	p.transferred = true
	return nil
}

// installFullFrameRecursiveSQLDefinition is the SQL-specific ownership hook.
// Both terms intentionally view the complete owner argument frame so earlier
// CTE parameter ranges retain their original absolute ordinals. The generic
// callback installer rejects overlapping term slices; this hook instead proves
// exact full-frame identity before publishing the same runtime sidecar.
func (owner *Statement) installFullFrameRecursiveSQLDefinition(
	definition *statementCTE, descriptor *RecursiveCTEDescriptor,
	anchor, recursive *RecursiveCTEStatementTerm, anchorStmt, recursiveStmt *Statement, baseTable string,
) error {
	if owner == nil || definition == nil || descriptor == nil || definition.definition == nil || definition.recursiveDefinition != nil ||
		anchor == nil || recursive == nil || anchor == recursive || anchorStmt == nil || recursiveStmt == nil ||
		anchorStmt == recursiveStmt || anchor.statement != anchorStmt || recursive.statement != recursiveStmt ||
		anchor.target != nil || recursive.target == nil {
		return fmt.Errorf("query: recursive SQL definition has invalid term ownership: %w", errStatementRecursiveDefinition)
	}
	if err := owner.validateRecursiveDefinitionColumns(definition, descriptor); err != nil {
		return err
	}
	params := owner.NumParams()
	if anchor.paramBase != 0 || recursive.paramBase != 0 || anchorStmt.NumParams() != params || recursiveStmt.NumParams() != params {
		return fmt.Errorf("query: recursive SQL definition %q does not use the exact %d-value owner frame: %w", descriptor.name, params, errStatementRecursiveDefinition)
	}
	if baseTable == "" {
		baseTable = anchorStmt.Table()
	}
	_, err := publishRecursiveDefinition(definition, descriptor, anchor, recursive, anchorStmt, recursiveStmt, baseTable, params)
	return err
}
