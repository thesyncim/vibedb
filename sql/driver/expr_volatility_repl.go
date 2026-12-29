//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/query"
)

// replayEnv is the environment in which a replica evaluates a row's rules.
func replayEnv(times *hlc.StatementTimes) ExprEnv {
	if times == nil {
		return replayClockEnv(query.Clock{})
	}
	return replayClockEnv(query.Clock{
		Transaction: times.Transaction(),
		Statement:   times.Statement(),
		Submitted:   times.Submitted(),
	})
}
