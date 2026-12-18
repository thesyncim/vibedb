// Package snapshotmodel simulates timestamped reads across Raft groups.
// Use [Run] with the same seeded [Config] to replay a schedule. The model
// runs on one thread and emits client histories for internal/histcheck.
// [Result] also reports closure stalls, invariant failures, coverage,
// write latency and StrictOrder confirmation times. A [Mutation] deliberately
// breaks a rule to test whether a check detects it.
//
// # Scheduling and faults
//
// Every node hosts every group. Each group commits proposals in log order
// after a delay. Followers apply entries at their own pace. Every node and
// gateway has a hybrid logical clock (HLC) and a fixed physical clock offset
// within MaxSkew. Independent message delays can reorder delivery.
//
// During the faulty phase the model can drop messages, transfer leadership,
// restart nodes, isolate followers, change ownership or schema, and kill a
// coordinator. Followers recover by replay or snapshot installation.
// Restarts lose volatile clocks and history windows. StrictOrder also
// exercises pairwise cuts, whole-node isolation, late joins and permanent
// node loss. After faults stop, each session finishes with a strong read
// covering every group.
//
// # Assigning commit times
//
// Gateways route requests and coordinate transactions. Leaders assign
// timestamps. Each request carries the larger of the gateway's highest
// observed timestamp and the session's floor from prior reads and commits.
// The leader absorbs that time before acting.
//
// A group's CommitClock is the timestamp of its last applied entry.
// Before stamping a proposal the leader absorbs CommitClock into its HLC.
// This keeps timestamps increasing across leader changes. Entries retain
// proposal order within a term.
//
// A single-key write fails on an active intent. Otherwise its entry stamp
// becomes the version timestamp. In the default mode the leader acknowledges
// after applying the entry, without waiting for physical time to advance.
//
// For a transaction each participant logs a prepare, takes intents and
// records the entry stamp p. A conflicting intent or a previously aborted
// transaction causes a no vote. The coordinator chooses s, the largest p,
// and logs the decision in the first participant's group. The first
// recorded decision wins.
//
// Each committing leader absorbs s before logging its commit, so the entry
// stamp exceeds s. A participant rejects s below its own p. All participants
// version the changes at s and release intents. An abort releases intents
// and leaves a tombstone to reject late prepares. Acknowledgement requires
// a durable decision and application by every participant.
//
// If the coordinator dies, recovery asks every participant. It proposes
// commit at the largest p if all are prepared or committed, and abort
// otherwise. It uses the same decision log and delivers whichever decision
// won, even if the coordinator died just after recording it.
//
// # Answering a read at T
//
// Each replica keeps at most Window before-images. Discarding an image
// raises the earliest readable time to its version timestamp. Reopening,
// installing a snapshot or changing ownership or schema clears the window
// and sets that floor to the current CommitClock.
//
// The latest closed time is the smaller of CommitClock and the instant
// just before the earliest pending prepare. Below the floor, the replica
// returns history-unavailable. Above the closed time, it returns not-closed.
// Between those bounds it undoes changes newer than T.
//
// On not-closed, the gateway sends T to the leader. The leader absorbs T
// and proposes an empty tick with a later stamp unless T is already closed
// or a tick is in flight. The gateway retries on a random replica. Exceeding
// StallBound records a closure stall.
//
// A strong read first obtains each leader's applied CommitClock through
// a barrier. It takes the maximum of those times and the request's causal
// timestamp, then reads every group at that same T. This includes writes
// acknowledged on those groups before the read began. A stale read uses
// the gateway's physical time minus the bound, raised to the session floor.
// A leader read goes to the current leader and refuses on an intent.
//
// StrictOrder adds stamping leases and clock confirmation rounds. See
// strict.go for the quorum, drift and restart rules.
package snapshotmodel
