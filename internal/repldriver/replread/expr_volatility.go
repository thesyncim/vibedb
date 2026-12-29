package replread

import (
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
)

// ReplayClock projects replica statement timestamps into a query.Clock.
func ReplayClock(times *hlc.StatementTimes) query.Clock {
	if times == nil {
		return query.Clock{}
	}
	return query.Clock{
		Transaction: times.Transaction(),
		Statement:   times.Statement(),
		Submitted:   times.Submitted(),
	}
}
