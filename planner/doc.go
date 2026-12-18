// Package planner chooses a physical plan for a relational expression.
//
// Callers supply transformation rules and a cost model. A [Memo] groups
// expressions that produce the same logical result. Rules add alternatives
// to each group and the planner suppresses duplicates.
//
// [Optimizer.Optimize] searches from the requested result down to its inputs. It
// keeps a winner for each combination of group and required properties.
// For example, an ordered consumer and a partitioned consumer can choose
// different implementations of the same expression. The search accounts
// for the cost of enforcing a missing property and respects cancellation
// and search budgets.
package planner
