package driver

import "github.com/thesyncim/vibedb/query"

// validateConflictAction checks an ON CONFLICT DO UPDATE clause and its
// arguments before any row is read. A statement without one passes.
func validateConflictAction(statement *query.DMLStatement, table string, meta *tableMeta, args []any) error {
	tree := statement.Tree().Insert
	action := tree.OnConflictUpdate
	if action == nil {
		return nil
	}
	if err := validateUpsertConflictAction(table, mutationTargetRelation(table, tree.Alias), meta, action); err != nil {
		return err
	}
	if err := validateColumnAssignmentBindings(action.Assignments, args); err != nil {
		return err
	}
	return statement.ValidateConflictUpdateExpressionBindings(args)
}
