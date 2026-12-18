// Package histcheck checks whether the operations clients observed could
// have come from a consistent replicated store. It uses only the timestamp
// value type from the system under test.
//
// # Recording a history
//
// Record invocation and completion in Unix nanoseconds on the recorder's
// clock. Include the outcome (ok, fail, unknown or refused), the serving
// gateway and affected groups when known, and any reported commit or read
// timestamp. See jsonOp and docs/design/snapshot-history-checker.md for
// the JSON Lines format.
//
// Give every put on a key a distinct value so a read identifies its writer.
// An absent key could reflect its initial state or any delete. The checker
// allows either explanation. Completed operations in one session must
// never overlap. Only successful reads contribute observations. A refusal
// such as history-unavailable is allowed.
//
// # Interpreting a result
//
// Each [Violation] identifies a failed check and its witness. A note
// describes a permitted observation. An inconclusive search establishes
// neither success nor failure.
//
// An unexplained-read has no possible writer, even after considering
// unknown outcomes. This check is exact and linear in observations.
//
// A fractured-read sees one part of a write and an older version of a
// second key changed by that write. Commit timestamps order the writers
// when both are available. Otherwise one must finish before the other
// starts. Unordered pairs cannot prove a fracture. This works even without
// read timestamps and costs O(reads × keys² × deletes).
//
// A snapshot-inconsistent history has no single assignment of write
// outcomes and timestamps that explains every snapshot at its reported
// time T. With timestamps for all possible commits the check is exact in
// O(observations × log writes). Otherwise the checker tries possible
// outcomes and timestamp placements. This search can grow exponentially.
// Keep histories short when timestamps are missing. SearchBudget limits
// nodes per independent component. The checker minimizes witnesses by
// removing whole reads.
//
// A nonlinearizable history fails a per-key Wing–Gong search with Lowe
// memoization over writes, leader reads and strong reads. Passing each
// key separately cannot establish linearizability across keys. Worst-case
// cost grows exponentially with per-key concurrency. SearchBudget caps
// the search. Witnesses are minimal under deletion.
//
// # Clock checks
//
// If successful write A finishes before successful write B starts, A
// must have a smaller timestamp whenever they share a key, group, session
// or gateway. Otherwise a reversal is a causal-reverse note unless the
// wall times differ by more than twice MaxSkew. A note identifies a read
// between the timestamps that saw B without A, if one exists. With
// Options.StrictRealTime every reversal violates timestamp-realtime-order.
// This exact check costs O(n log n + n × scopes).
//
// Within one session, every successful snapshot, stale or strong read
// must reach the timestamps of earlier successful reads and commits.
// The session-timestamp-regression and read-your-writes checks are exact
// and cost O(n log n).
//
// For a stale read invoked at i with bound b, the reported wall time
// must be at least i − b − MaxSkew. This staleness-bound check assumes
// the clock choosing T differs from the recorder by at most MaxSkew.
package histcheck
