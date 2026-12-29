package query

import "github.com/thesyncim/vibekit/qutil"

// ErrCardinalityViolation classifies a query whose result cardinality is not
// valid for the expression consuming it.
var ErrCardinalityViolation = qutil.ErrCardinalityViolation

// CardinalityViolationError reports that a scalar subquery produced more than
// one row.
type CardinalityViolationError = qutil.CardinalityViolationError
