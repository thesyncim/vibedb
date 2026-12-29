package clusterdriver

import (
	"github.com/thesyncim/vibedb/pkg/hlc"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// replayEnv is the environment in which a replica evaluates a row's rules.
func replayEnv(times *hlc.StatementTimes) sqldriver.ExprEnv {
	if times == nil {
		return sqldriver.ReplayClockEnv(query.Clock{})
	}
	return sqldriver.ReplayClockEnv(query.Clock{
		Transaction: times.Transaction(),
		Statement:   times.Statement(),
		Submitted:   times.Submitted(),
	})
}
