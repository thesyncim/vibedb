// Package raftsim replays Raft faults under a caller-controlled schedule.
//
// The caller controls event order and logical time. The simulator bounds
// its queues and records a trace that can be replayed without reading a
// wall clock. The same pinned Raft core used by internal/raftmodel handles
// the protocol transitions.
//
// Follower and candidate election timeouts draw jitter from crypto/rand.
// To reproduce an election, schedule EventCampaign, which calls
// RawNode.Campaign explicitly. The simulator never ticks a follower or
// candidate. It accepts EventLeaderTick only when BasicStatus identifies
// the local node as leader. Heartbeats and quorum checks then use the
// configured election threshold. A passing replay says nothing about
// whether production timers keep making progress.
package raftsim
