package query

import "github.com/thesyncim/vibekit/qutil"

var (
	ErrWorkBudget   = qutil.ErrWorkBudget
	ErrSpillBudget  = qutil.ErrSpillBudget
	ErrSpillCorrupt = qutil.ErrSpillCorrupt
)

type (
	WorkBudgetError  = qutil.WorkBudgetError
	SpillBudgetError = qutil.SpillBudgetError
)
