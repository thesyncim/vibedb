package main

import "github.com/thesyncim/vibedb/internal/hlc"

// newRF3EntryClock returns the clock that stamps every Raft entry a leader on
// this process appends. It is deliberately not the process HLC that closes
// timestamps and mints ReadStale cuts: each stamp absorbs the group's commit
// clock without any maximum-offset refusal, so a commit clock that a skewed
// leader pushed ahead would otherwise drag closed timestamps and minted cuts
// ahead of this process's physical time. Every stamp still exceeds the commit
// clock because Absorb seeds the clock from it. The shared time base returns
// once a clock-offset guard refuses such commit clocks.
func newRF3EntryClock() *hlc.Clock {
	return hlc.NewClock(nil, 0)
}
