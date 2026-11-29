package main

import (
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

// bindRF3ClosedTimestamps gives the process its single closed-timestamp time
// base: one HLC shared by every lane owner's emission, the native server's
// ReadStale admission and, through the server, an embedded gateway's cut
// minting; and one tracker the owners advance and the server reads. Two
// clocks in one process could close a cut on one time base and mint it on
// another.
//
// Emission is safe to enable: a leader emits only a timestamp read before a
// quorum barrier that succeeded in its term, so no lease, tick or step-down
// timing is assumed. Lanes are fixed at construction and groups installed
// later (manifest reload, split children, enrollment) land on one of them, so
// this one binding covers them too. server is nil when no native listener is
// configured.
func bindRF3ClosedTimestamps(owners *raftservice.ExecutionOwners, server *shardservice.ReplicatedServer) error {
	if owners == nil {
		return errRF3Serving
	}
	clock := hlc.NewClock(nil, hlc.DefaultMaxOffset)
	tracker := hlc.NewClosedTimestampTracker()
	owners.BindClosedTimestampTracker(tracker)
	if err := owners.BindClosedTimestampPropagation(raftservice.ClosedTimestampPropagationConfig{
		Clock: clock, EmitInterval: raftservice.DefaultClosedTimestampEmitInterval,
	}); err != nil {
		return err
	}
	if server != nil {
		server.BindHLCClock(clock)
		server.BindClosedTimestampTracker(tracker)
	}
	return nil
}
