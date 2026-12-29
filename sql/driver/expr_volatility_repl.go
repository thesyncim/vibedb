//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
)

// replayEnv is the environment in which a replica evaluates a row's rules.
func replayEnv(times *hlc.StatementTimes) ExprEnv {
	return replayClockEnv(replread.ReplayClock(times))
}
