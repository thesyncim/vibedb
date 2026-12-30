package query

import (
	"fmt"

	"github.com/thesyncim/vibedb-ext/cte"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// RecursiveSQLStatementOptions supplies physical limits for every recursive
// definition in one SQL statement. Zero values select RecursiveFixpoint's
// finite defaults; -1 disables the corresponding limit.
type RecursiveSQLStatementOptions struct {
	Limits RecursiveCTELimits
	// preserveDocumentUnknown is set only by INSERT ... SELECT preparation. The
	// recursive bridge prepares detached anchor/term statements before document
	// lineage can be marked, so they must inherit that cold analysis context.
	preserveDocumentUnknown bool
	parameterTypes          []ParameterType
}

// RecursiveSQLStatementRequired is the zero-allocation detector shared prepare
// dispatchers call before ordinary CTE/set lowering. pos is the first recursive
// definition's byte offset when required is true. Keeping detection here lets
// the set lowerer connect this bridge without duplicating recursive AST rules
// or importing publication internals.
func RecursiveSQLStatementRequired(
	tree *sqlast.SelectStmt,
) (required bool, pos int) {
	return cte.RecursiveSQLStatementRequired(tree)
}

// PrepareRecursiveSQLStatement is the isolated WITH RECURSIVE prepare bridge.
// The ordinary prepare dispatcher calls RecursiveSQLStatementRequired before
// set lowering and enters this hook for a supported top-level recursive SELECT.
// Keeping construction here leaves set and recursive ownership independently
// testable and gives nested/compound positions one typed refusal boundary.
func PrepareRecursiveSQLStatement(
	src string,
	options RecursiveSQLStatementOptions,
) (*Statement, error) {
	tree, err := sqlast.Parse(src)
	if err != nil {
		return nil, err
	}
	return PrepareParsedRecursiveSQLStatement(src, tree, options)
}

// PrepareParsedRecursiveSQLStatement prepares a validated parser tree through
// the owning recursive-definition publication bridge. It mutates no caller AST
// state after return, including on failure. The tree and its Parser storage must
// obey the same lifetime contract as PrepareParsedStatement.
func PrepareParsedRecursiveSQLStatement(src string, tree *sqlast.SelectStmt, options RecursiveSQLStatementOptions) (_ *Statement, err error) {
	if tree == nil {
		return nil, fmt.Errorf("query: recursive SQL prepare received a nil SELECT")
	}
	if tree.Set != nil {
		return nil, sqlast.NewFeatureNotSupportedError(src, tree.Set.Pos,
			"a top-level compound query containing WITH RECURSIVE awaits the general set-statement lowerer")
	}
	plans, err := cte.PlanRecursiveDefinitions(src, tree)
	if err != nil {
		return nil, err
	}
	if len(plans) == 0 {
		return prepareTreeInContext(src, tree, 0, nil, 0, options.parameterTypes,
			unknownOutputPrepareMode{preserveDocument: options.preserveDocumentUnknown})
	}
	// The ordinary owner prepare below temporarily substitutes recursive bodies
	// with their anchors. Capture the complete authored reachability first so a
	// physical relation used only by a recursive term is not lost from the
	// source contract.
	requiresCatalog := selectRequiresCatalog(tree)
	var references []cte.ReferenceRewrite
	for i := range plans {
		plan := &plans[i]
		cte.RewriteReferences(tree, plan.Authored, plan.Anchor, &references)
		plan.Definition.Query = plan.Anchor
		plan.Anchor.ParamBase = plan.AbsoluteAnchorBase
	}
	defer func() {
		for i := len(references) - 1; i >= 0; i-- {
			references[i].Ref.Query = references[i].Query
		}
		for i := range plans {
			plans[i].Definition.Query = plans[i].Authored
			plans[i].Anchor.ParamBase = plans[i].RelativeAnchorBase
		}
	}()
	owner, err := prepareTreeInContext(src, tree, 0, nil, 0, options.parameterTypes,
		unknownOutputPrepareMode{preserveDocument: options.preserveDocumentUnknown})
	if err != nil {
		return nil, err
	}
	committed := false
	defer func() {
		if !committed {
			owner.Release()
		}
	}()
	catalog := owner.cteCatalog()
	prepared := make([]recursiveSQLPreparedDefinition, 0, len(plans))
	defer func() {
		for i := range prepared {
			if !prepared[i].transferred {
				prepared[i].release()
			}
		}
	}()
	for i := range plans {
		definition, prepareErr := prepareRecursiveSQLDefinition(src, owner, catalog, &plans[i], options)
		if prepareErr != nil {
			return nil, prepareErr
		}
		prepared = append(prepared, definition)
		// Detached recursive terms use the owner's complete parameter frame.
		// Merge their analyzed domains back before publication so protocol
		// metadata sees parameters used only by the recursive arm and the usual
		// Statement conflict path retains the later authored position. Both
		// child vectors stay nil for an untyped recursive query, so this adds no
		// sidecar allocation to that path.
		current := &prepared[len(prepared)-1]
		if err := owner.mergeChildParameterTypes(current.anchorStmt); err != nil {
			return nil, err
		}
		if err := owner.mergeChildParameterTypes(current.recursiveStmt); err != nil {
			return nil, err
		}
	}
	// Preparing every term first makes reference counts final before any
	// recursive publication snapshots them. This is essential when a later
	// legal definition reads an earlier recursive definition.
	for i := range prepared {
		if err := prepared[i].install(owner, catalog); err != nil {
			return nil, err
		}
	}
	owner.requiresCatalog = owner.requiresCatalog || requiresCatalog
	committed = true
	return owner, nil
}
