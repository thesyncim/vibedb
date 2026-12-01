// Package snapshotmodel is an executable reference model of timestamped
// snapshot reads across Raft groups. It is a specification, not an
// implementation: a deterministic, seeded, single-threaded discrete-event
// simulation that emits client histories in the histcheck format. It
// imports no production package except the hlc value types and clock.
//
// The world: Groups Raft groups, each replicated on all Nodes nodes; one
// log per group whose entries commit in proposal order after a replication
// delay; followers apply with their own lag. Gateways coordinate
// transactions and route reads; they never stamp. Every node and gateway
// has a constant clock skew within [-MaxSkew, MaxSkew] of true time and its
// own HLC. Messages are delayed, reordered by independent delays, and
// dropped during the faulty phase. Faults: leader transfers, node restarts
// (the node's HLC and in-memory windows are lost), follower partitions
// healed by replay or snapshot install, ownership or schema transitions,
// coordinator death, and in StrictOrder mode node-pair cuts, whole-node
// isolations, a late joiner and a node that dies for good. A fault-free
// drain follows, ending with one strong read of every group per session.
//
// Rules (each is what a mutation in Mutation breaks):
//
//   - Stamp. A leader stamps an entry at proposal with its HLC after
//     absorbing the group's applied CommitClock, so the stamp is
//     max(leader HLC, CommitClock.Next()) and exceeds every stamp the
//     leader assigned before. That absorption is the clock handoff a new
//     leader needs. Log order is first-in-first-out per term.
//   - CommitClock(g) is the stamp of the last applied entry.
//   - Single-key write: one entry; its version timestamp is the stamp.
//     A write to a key with an active intent fails.
//   - 2PC. Prepare is an entry on each participant: it takes intents and
//     records prepare ts p = its stamp, or votes no on an intent conflict
//     or a tombstoned transaction. The coordinator (a gateway) commits at
//     s = max(p) and records the decision as an entry in the first
//     participant's group, where the first decision recorded wins. Commit
//     is an entry on each participant; the leader first absorbs s into its
//     HLC, so the entry's stamp exceeds s. A target refuses s < p. Writes
//     are versioned at s and intents released. Abort releases intents and
//     tombstones the transaction so a late prepare votes no.
//   - Acknowledgement. There is no commit wait. A single-key write is
//     acknowledged when its entry applied on the leader; a transaction
//     when its decision is durable and every participant applied it.
//   - Coordinator death between prepare and commit (or right after the
//     decision): recovery asks every participant; if all are prepared or
//     committed it decides commit at max(p), otherwise abort, through the
//     same first-wins decision entry, then delivers the winner.
//   - Causality. A gateway keeps the highest timestamp it observed (write
//     acknowledgements, read timestamps) and a session its floor (its own
//     commit timestamps and read timestamps); every request carries the
//     maximum of both, and a leader absorbs it into its HLC before acting.
//   - Closure. closed(r) = min(CommitClock(r), MinPreparedTS(r).Prev()).
//   - Window. A replica keeps at most Window before-images (key, version
//     ts, previous value). Pruning one raises the floor to its version ts.
//     Snapshot install, an ownership or schema transition entry, and a
//     replica reopen discard the window and set the floor to the
//     replica's CommitClock (to the transition's stamp for a transition).
//   - Read at T. A replica refuses with history-unavailable if T < floor,
//     answers not-closed if T > closed, and otherwise undoes every
//     before-image with version ts > T. On not-closed the gateway sends the
//     leader a tick request carrying T; the leader absorbs T into its HLC
//     and, unless it already closed T or has a tick for T in flight,
//     proposes an empty tick entry, whose stamp exceeds T. The gateway
//     retries on a random replica. A read that cannot close within
//     StallBound is recorded as a closure stall.
//   - Strong read. Step 1: the barrier each group's leader already answers
//     returns its applied CommitClock, after absorbing the request's causal
//     timestamp; T is the maximum of those and of the causal timestamp, never
//     a gateway clock. Step 2 reads every group at T as above. T is at
//     least the timestamp of every write acknowledged on these groups before
//     the read began, whatever the clocks.
//   - Stale read. T is the gateway's physical clock minus the bound, raised
//     to the session floor.
//   - Leader reads are served by the current leader, refusing on an intent.
//   - StrictOrder mode adds clock rounds and stamping leases (strict.go).
//
// Run is deterministic for a Config. Result carries the history, closure
// stalls, internal invariant failures, coverage counters, write latencies
// and StrictOrder confirmation times.
package snapshotmodel
