package main

import (
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/shardservice"
)

// bindRF3ReadClock gives the native server the process HLC that admits
// session and strong read cuts and that an embedded gateway mints ReadStale
// cuts from. A ReadStale cut is admitted against the closed timestamp each
// group publishes with its applied state, so the lane owners need no clock or
// tracker of their own. server is nil when no native listener is configured.
func bindRF3ReadClock(server *shardservice.ReplicatedServer) {
	if server != nil {
		server.BindHLCClock(hlc.NewClock(nil, hlc.DefaultMaxOffset))
	}
}
