// Package histcheck checks client-observed histories of a replicated store
// against the snapshot-read contract: one HLC timestamp T per read across
// groups, linearizable strong reads and writes, commit timestamps ordered by
// real time where the design promises it, and refusal rather than a wrong
// answer. It is written independently of the implementation and imports
// nothing from it except the hlc.Timestamp value type.
//
// A History is a set of operations, each with real-time invocation and
// completion instants (nanoseconds on the recorder's clock), an outcome (ok,
// fail, unknown, refused), optionally the gateway that served it and the
// groups a write touched, and, when the system exposes them, a commit
// timestamp (writes) or a read timestamp T (snapshot, stale and strong
// reads). The stable JSON-lines encoding is documented on the jsonOp type
// and in docs/design/snapshot-history-checker.md. Input contract: every put
// value is unique per key, so an observed value names its writer; absence
// is ambiguous between the initial state and every delete of the key, and
// every check treats it so. Completed operations of one session never
// overlap.
//
// Checks, each reported as a named Violation with a witness:
//
//   - unexplained-read: exact. An observed value that no write put, or that
//     only a definitely failed write put. O(observations).
//   - fractured-read: sound, exact relative to the known version order. A
//     multi-key read observed write W on one key and, on another key W also
//     wrote, a version known to precede W. Version order is commit-timestamp
//     order when both writes report one, else real-time order (a completed
//     before b invoked); an unordered pair is never reported. Works without
//     any T, so it applies to today's per-group-cut reads.
//     O(reads x keys^2 x deletes).
//   - snapshot-inconsistent: exact when every committable write reports a
//     commit timestamp (then O(observations x log writes)); otherwise a
//     backtracking search over resolutions of the unknown-outcome and
//     untimestamped writes (commit or not, and where their timestamp falls),
//     exact up to SearchBudget nodes per independent component and
//     inconclusive beyond it, never a false violation. One resolution must
//     explain every read. The search is exponential in the number of
//     ambiguous observations of a component; without commit timestamps it
//     decides only short histories, so a history recorded from today's code
//     must stay small (the raftservice real-history test has four
//     operations). Witnesses are minimal by deletion of whole reads.
//   - timestamp-realtime-order: exact. If OK write A completed before OK
//     write B was invoked and they share a key, a group, a session or a
//     gateway, then ts(A) < ts(B). For any other pair a reversal is a
//     causal-reverse Note, counted and never a violation, unless the wall
//     times differ by more than 2*MaxSkew (the most two clocks within
//     MaxSkew of true time can differ), which is a violation. With
//     Options.StrictRealTime every reversal is a violation. A note names a
//     read that exposes the reversal, if any: one whose T lies between the
//     two timestamps and that saw B but not A. O(n log n + n x scopes).
//   - nonlinearizable: per-key Wing-Gong search with Lowe's memoization
//     over writes (projected to the key), leader reads, and each key a
//     strong read observed. Sound but incomplete: multi-key operations are
//     only checked per key. Exponential in per-key concurrency in the worst
//     case, capped by SearchBudget (inconclusive beyond). Witnesses are
//     minimal by deletion.
//   - session-timestamp-regression and read-your-writes: exact. Within a
//     session, every OK snapshot, stale or strong read reports T at least
//     every earlier OK read's T and every earlier OK write's commit
//     timestamp. O(n log n).
//   - staleness-bound: exact given Options.MaxSkew. HLC wall time and the
//     recorder's instants are both Unix nanoseconds, and every clock that
//     picks a stale read's T is within MaxSkew of the recorder's, so a stale
//     read with bound b invoked at i must report T.WallTime >= i - b -
//     MaxSkew.
//
// Refused operations (history-unavailable and the like), failed reads, and
// unknown-outcome reads are never violations and carry no observations.
// Inconclusive results are reported separately and are neither a pass nor
// a violation.
package histcheck
