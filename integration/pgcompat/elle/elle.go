// Package elle implements a black-box Elle list-append dependency-graph cycle
// checker and concurrent PostgreSQL wire-protocol runners for standalone
// VibeDB, multi-shard RF3 clusters, and optional live PostgreSQL 18.6.
//
// For rw-register histories with commit/read timestamps it also delegates
// directly to internal/histcheck for direct serialization graph verification.
package elle

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/thesyncim/vibedb/internal/histcheck"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// OpKind identifies a single list-append operation within a transaction.
type OpKind uint8

const (
	// OpAppend appends Value to the list stored at Key.
	OpAppend OpKind = iota + 1
	// OpRead reads the ordered list stored at Key into List.
	OpRead
)

// Op is one logical read or append executed inside a transaction.
type Op struct {
	Kind     OpKind
	Key      int
	Value    int   // Used by OpAppend; must be unique per key across the history.
	List     []int // Observed list for OpRead (empty slice = empty list).
	Observed bool  // True if OpRead returned a value (including empty list).
}

// TxnOutcome records whether a transaction committed, definitively aborted, or
// ended with an indeterminate outcome (e.g., transport loss during failover).
type TxnOutcome uint8

const (
	OutcomeOK TxnOutcome = iota + 1
	OutcomeFail
	OutcomeUnknown
)

func (o TxnOutcome) String() string {
	switch o {
	case OutcomeOK:
		return "ok"
	case OutcomeFail:
		return "fail"
	case OutcomeUnknown:
		return "unknown"
	default:
		return "invalid"
	}
}

// Txn is one executed black-box transaction in an Elle list-append history.
// StartNS and EndNS are optional monotonic/Unix timestamps in nanoseconds used
// for SI interference (G-SIa) checks when non-zero.
type Txn struct {
	ID        uint64
	Client    int
	Isolation string
	Outcome   TxnOutcome
	StartNS   int64
	EndNS     int64
	Ops       []Op
	ErrCode   string
}

// EdgeKind labels a direct serialization graph edge between two transactions.
type EdgeKind uint8

const (
	// EdgeWW is a write-write (version order) dependency: T1 wrote a version of
	// key k immediately before T2's version in the recovered list order.
	EdgeWW EdgeKind = iota + 1
	// EdgeWR is a write-read dependency: T2 read a version of key k written by T1.
	EdgeWR
	// EdgeRW is a read-write anti-dependency: T1 read a version of key k before
	// T2 appended the next version.
	EdgeRW
)

func (k EdgeKind) String() string {
	switch k {
	case EdgeWW:
		return "ww"
	case EdgeWR:
		return "wr"
	case EdgeRW:
		return "rw"
	default:
		return "?"
	}
}

// Edge is one directed edge in the transaction dependency graph.
type Edge struct {
	From   uint64
	To     uint64
	Kind   EdgeKind
	Key    int
	Detail string
}

// AnomalyKind classifies an isolation anomaly found in a list-append history.
type AnomalyKind string

const (
	// AnomalyG0: Dirty write — cycle composed exclusively of ww edges.
	AnomalyG0 AnomalyKind = "G0"
	// AnomalyG1a: Aborted read — committed txn reads a value written by a failed txn.
	AnomalyG1a AnomalyKind = "G1a"
	// AnomalyG1b: Intermediate read — committed txn reads a non-final intra-txn state.
	AnomalyG1b AnomalyKind = "G1b"
	// AnomalyG1c: Circular information flow — cycle of ww/wr edges (at least one wr, no rw).
	AnomalyG1c AnomalyKind = "G1c"
	// AnomalyGSingle: Single anti-dependency cycle — cycle with exactly one rw edge.
	AnomalyGSingle AnomalyKind = "G-single"
	// AnomalyGSIa: SI interference — cycle containing an rw edge T1 -rw-> T2 where
	// T2 committed strictly before T1 began (EndNS < StartNS).
	// Concurrent 2-txn pure rw write skew (T1 -rw-> T2 -rw-> T1) is allowed under
	// Snapshot Isolation (REPEATABLE READ) and is classified as AnomalyG2Item.
	AnomalyGSIa AnomalyKind = "G-SIa"
	// AnomalyGSIb: Mixed / read-only anti-dependency cycle (e.g., Fekete's
	// anomaly) — cycle with at least two rw edges and at least one ww/wr edge.
	AnomalyGSIb AnomalyKind = "G-SIb"
	// AnomalyG2Item: Item anti-dependency cycle — cycle with at least two rw edges.
	AnomalyG2Item AnomalyKind = "G2-item"
	// AnomalyLostAppend: Observed lists on a key disagree on prefix order (forked ww).
	AnomalyLostAppend AnomalyKind = "lost-append"
	// AnomalyDuplicateAppend: An appended element appears more than once in a list.
	AnomalyDuplicateAppend AnomalyKind = "duplicate-append"
	// AnomalyInternalRead: A txn failed to read its own prior append(s) consistently.
	AnomalyInternalRead AnomalyKind = "internal-read"
	// AnomalyUnexplainedAppend: A read observed an element no transaction appended.
	AnomalyUnexplainedAppend AnomalyKind = "unexplained-append"
)

// CycleWitness describes a single detected anomaly and, for graph anomalies,
// a minimal witness cycle of transaction IDs and labeled edges.
type CycleWitness struct {
	Anomaly     AnomalyKind
	Cycle       []uint64
	Edges       []Edge
	Description string
}

// String renders a concise single-line summary of the witness.
func (w CycleWitness) String() string {
	if len(w.Edges) == 0 {
		return fmt.Sprintf("%s: %s (txns=%v)", w.Anomaly, w.Description, w.Cycle)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s: ", w.Anomaly)
	for i, e := range w.Edges {
		if i > 0 {
			b.WriteString(" -> ")
		}
		fmt.Fprintf(&b, "T%d -%s(k=%d)-> T%d", e.From, e.Kind, e.Key, e.To)
	}
	if w.Description != "" {
		fmt.Fprintf(&b, " (%s)", w.Description)
	}
	return b.String()
}

// Stats summarizes the checked history.
type Stats struct {
	Txns      int
	Committed int
	Failed    int
	Unknown   int
	Keys      int
	Appends   int
	Reads     int
	Edges     int
}

// CheckResult is the output of CheckListAppend.
type CheckResult struct {
	Valid      bool
	Anomalies  []CycleWitness
	EdgeCounts map[EdgeKind]int
	Stats      Stats
}

// HasAnomaly reports whether at least one witness of kind was detected.
func (r CheckResult) HasAnomaly(kind AnomalyKind) bool {
	for _, a := range r.Anomalies {
		if a.Anomaly == kind {
			return true
		}
	}
	return false
}

// AnomaliesMatching returns all witnesses whose Anomaly is in kinds.
func (r CheckResult) AnomaliesMatching(kinds ...AnomalyKind) []CycleWitness {
	want := make(map[AnomalyKind]bool, len(kinds))
	for _, k := range kinds {
		want[k] = true
	}
	var out []CycleWitness
	for _, a := range r.Anomalies {
		if want[a.Anomaly] {
			out = append(out, a)
		}
	}
	return out
}

// FormatAnomalies renders all detected witnesses as a readable multi-line block.
func (r CheckResult) FormatAnomalies() string {
	if len(r.Anomalies) == 0 {
		return "no anomalies"
	}
	var b strings.Builder
	for i, w := range r.Anomalies {
		if i > 0 {
			b.WriteByte('\n')
		}
		b.WriteString(w.String())
	}
	return b.String()
}

type writeLoc struct {
	txnIdx int
	txnID  uint64
	isLast bool // True if this is the transaction's final append to this key.
}

type edgeKey struct {
	from int
	to   int
	kind EdgeKind
	key  int
}

type graphEdge struct {
	from   int
	to     int
	kind   EdgeKind
	key    int
	detail string
}

// CheckListAppend validates a black-box Elle list-append history, inferring
// version order (ww), write-read (wr), and read-write anti-dependency (rw)
// edges directly from observed lists and extracting minimal witness cycles for
// Adya anomalies G0, G1a, G1b, G1c, G-single, G-SIa, G-SIb, and G2-item.
//
// FinalStates optionally supplies a post-quiescence full-table read (map from
// key to final list). When provided, it acts as a synthetic final read-only
// transaction so even writes never read during the concurrent phase contribute
// their exact ww version order.
func CheckListAppend(txns []Txn, finalStates map[int][]int) CheckResult {
	res := CheckResult{
		Valid:      true,
		EdgeCounts: make(map[EdgeKind]int),
	}

	all := make([]Txn, len(txns), len(txns)+1)
	copy(all, txns)

	// Append final state snapshot as a synthetic read-only txn when present.
	hasFinal := len(finalStates) > 0
	var maxID uint64
	for _, tx := range all {
		if tx.ID > maxID {
			maxID = tx.ID
		}
	}
	if hasFinal {
		keys := make([]int, 0, len(finalStates))
		for k := range finalStates {
			keys = append(keys, k)
		}
		sort.Ints(keys)
		ops := make([]Op, 0, len(keys))
		for _, k := range keys {
			ops = append(ops, Op{
				Kind:     OpRead,
				Key:      k,
				List:     slices.Clone(finalStates[k]),
				Observed: true,
			})
		}
		all = append(all, Txn{
			ID:      maxID + 1,
			Client:  -1,
			Outcome: OutcomeOK,
			Ops:     ops,
		})
	}

	// Count stats and index every appended value: (key, value) -> writeLoc.
	// Also detect duplicate appends within a single history.
	type keyVal struct {
		key int
		val int
	}
	writers := make(map[keyVal]writeLoc)
	keysSeen := make(map[int]struct{})
	// Track each txn's appends per key in order.
	txnAppends := make([]map[int][]int, len(all))
	for i := range all {
		tx := &all[i]
		if !hasFinal || i < len(txns) {
			res.Stats.Txns++
			switch tx.Outcome {
			case OutcomeOK:
				res.Stats.Committed++
			case OutcomeFail:
				res.Stats.Failed++
			case OutcomeUnknown:
				res.Stats.Unknown++
			}
		}
		perKey := make(map[int][]int)
		for _, op := range tx.Ops {
			keysSeen[op.Key] = struct{}{}
			if op.Kind == OpAppend {
				if !hasFinal || i < len(txns) {
					res.Stats.Appends++
				}
				perKey[op.Key] = append(perKey[op.Key], op.Value)
			} else if op.Kind == OpRead {
				if !hasFinal || i < len(txns) {
					res.Stats.Reads++
				}
			}
		}
		txnAppends[i] = perKey
		for k, vals := range perKey {
			for pos, v := range vals {
				kv := keyVal{key: k, val: v}
				if prev, dup := writers[kv]; dup {
					res.Anomalies = append(res.Anomalies, CycleWitness{
						Anomaly:     AnomalyDuplicateAppend,
						Cycle:       []uint64{prev.txnID, tx.ID},
						Description: fmt.Sprintf("key=%d value=%d appended by both T%d and T%d", k, v, prev.txnID, tx.ID),
					})
					continue
				}
				writers[kv] = writeLoc{
					txnIdx: i,
					txnID:  tx.ID,
					isLast: pos == len(vals)-1,
				}
			}
		}
	}
	res.Stats.Keys = len(keysSeen)

	// Per-key observed lists from committed transactions, plus direct checks:
	// G1a (aborted read), G1b (intermediate read), duplicate element,
	// unexplained element, and internal read-your-writes consistency.
	observedLists := make(map[int][][]int)
	type readObs struct {
		txnIdx int
		list   []int
	}
	readsByKey := make(map[int][]readObs)

	for i := range all {
		tx := &all[i]
		if tx.Outcome != OutcomeOK {
			continue
		}
		// Track appends issued so far by this transaction for internal checks.
		seenSoFar := make(map[int][]int)
		for _, op := range tx.Ops {
			switch op.Kind {
			case OpAppend:
				seenSoFar[op.Key] = append(seenSoFar[op.Key], op.Value)
			case OpRead:
				if !op.Observed {
					continue
				}
				// Check duplicate elements within a single observed list.
				elemSeen := make(map[int]bool, len(op.List))
				for _, v := range op.List {
					if elemSeen[v] {
						res.Anomalies = append(res.Anomalies, CycleWitness{
							Anomaly:     AnomalyDuplicateAppend,
							Cycle:       []uint64{tx.ID},
							Description: fmt.Sprintf("T%d read key=%d containing duplicate value %d: %v", tx.ID, op.Key, v, op.List),
						})
					}
					elemSeen[v] = true
					loc, ok := writers[keyVal{key: op.Key, val: v}]
					if !ok {
						res.Anomalies = append(res.Anomalies, CycleWitness{
							Anomaly:     AnomalyUnexplainedAppend,
							Cycle:       []uint64{tx.ID},
							Description: fmt.Sprintf("T%d read key=%d value=%d which no txn appended", tx.ID, op.Key, v),
						})
						continue
					}
					if loc.txnIdx != i && all[loc.txnIdx].Outcome == OutcomeFail {
						res.Anomalies = append(res.Anomalies, CycleWitness{
							Anomaly:     AnomalyG1a,
							Cycle:       []uint64{loc.txnID, tx.ID},
							Description: fmt.Sprintf("committed T%d read aborted T%d's append key=%d value=%d", tx.ID, loc.txnID, op.Key, v),
						})
					}
				}
				// G1b: reading a non-final intra-txn append as the tip of the list
				// (or seeing a prefix of another txn's appends to the same key).
				if n := len(op.List); n > 0 {
					last := op.List[n-1]
					if loc, ok := writers[keyVal{key: op.Key, val: last}]; ok && loc.txnIdx != i && !loc.isLast && all[loc.txnIdx].Outcome == OutcomeOK {
						res.Anomalies = append(res.Anomalies, CycleWitness{
							Anomaly:     AnomalyG1b,
							Cycle:       []uint64{loc.txnID, tx.ID},
							Description: fmt.Sprintf("T%d read intermediate state of T%d on key=%d ending at %d (%v)", tx.ID, loc.txnID, op.Key, last, op.List),
						})
					}
				}
				// Internal read consistency: if this txn already appended values to
				// op.Key, its subsequent read must end with those exact values in order.
				if own := seenSoFar[op.Key]; len(own) > 0 {
					if len(op.List) < len(own) || !slices.Equal(op.List[len(op.List)-len(own):], own) {
						res.Anomalies = append(res.Anomalies, CycleWitness{
							Anomaly:     AnomalyInternalRead,
							Cycle:       []uint64{tx.ID},
							Description: fmt.Sprintf("T%d expected own trailing appends %v on key=%d, got %v", tx.ID, own, op.Key, op.List),
						})
					}
				}
				observedLists[op.Key] = append(observedLists[op.Key], slices.Clone(op.List))
				readsByKey[op.Key] = append(readsByKey[op.Key], readObs{txnIdx: i, list: slices.Clone(op.List)})
			}
		}
	}

	// Build direct serialization graph edges per key.
	n := len(all)
	edgeSet := make(map[edgeKey]struct{})
	adj := make([][]graphEdge, n)
	addEdge := func(from, to int, kind EdgeKind, key int, detail string) {
		if from == to {
			return
		}
		ek := edgeKey{from: from, to: to, kind: kind, key: key}
		if _, dup := edgeSet[ek]; dup {
			return
		}
		edgeSet[ek] = struct{}{}
		adj[from] = append(adj[from], graphEdge{
			from:   from,
			to:     to,
			kind:   kind,
			key:    key,
			detail: detail,
		})
		res.EdgeCounts[kind]++
		res.Stats.Edges++
	}

	// Sort keys for deterministic output.
	keys := make([]int, 0, len(keysSeen))
	for k := range keysSeen {
		keys = append(keys, k)
	}
	sort.Ints(keys)

	for _, k := range keys {
		lists := observedLists[k]
		if len(lists) == 0 {
			continue
		}
		// Sort by length ascending to verify prefix total order.
		slices.SortFunc(lists, func(a, b []int) int {
			return len(a) - len(b)
		})
		// Check pairwise compatibility against the longest list (and adjacent lists).
		longest := lists[len(lists)-1]
		compatible := true
		for _, l := range lists {
			if len(l) <= len(longest) && !slices.Equal(longest[:len(l)], l) {
				compatible = false
				res.Anomalies = append(res.Anomalies, CycleWitness{
					Anomaly:     AnomalyLostAppend,
					Description: fmt.Sprintf("key=%d observed forked/divergent lists %v and %v", k, l, longest),
				})
				break
			}
		}

		// Recover version order (ww) as the sequence of distinct writer txn indices
		// along the longest observed list (or every prefix edge when forked).
		if compatible {
			var versionTxns []int
			posByLen := make(map[int]int) // list length -> index into versionTxns (1-based; 0 = initial empty)
			posByLen[0] = 0
			lastTxn := -1
			for idx, v := range longest {
				loc, ok := writers[keyVal{key: k, val: v}]
				if !ok {
					continue
				}
				if loc.txnIdx != lastTxn {
					if lastTxn >= 0 {
						addEdge(lastTxn, loc.txnIdx, EdgeWW, k, fmt.Sprintf("v=%d", v))
					}
					versionTxns = append(versionTxns, loc.txnIdx)
					lastTxn = loc.txnIdx
				}
				posByLen[idx+1] = len(versionTxns)
			}

			// Infer wr and rw edges for every committed read of key k.
			for _, ro := range readsByKey[k] {
				rlen := len(ro.list)
				if rlen > 0 {
					lastVal := ro.list[rlen-1]
					if loc, ok := writers[keyVal{key: k, val: lastVal}]; ok {
						addEdge(loc.txnIdx, ro.txnIdx, EdgeWR, k, fmt.Sprintf("read v=%d", lastVal))
					}
				}
				// Find the position in versionTxns matching this read's length.
				if p, ok := posByLen[rlen]; ok {
					// Next distinct transaction in ww order after what ro saw.
					nextIdx := p
					if nextIdx < len(versionTxns) && versionTxns[nextIdx] == ro.txnIdx {
						// Self-write happened right after; skip to the next writer after self.
						nextIdx++
					}
					if nextIdx < len(versionTxns) {
						addEdge(ro.txnIdx, versionTxns[nextIdx], EdgeRW, k, fmt.Sprintf("missed after len=%d", rlen))
					}
				}
			}
		} else {
			// Even when forked, still recover local ww and wr edges from each list
			// so G0 cycles surface directly!
			for _, l := range lists {
				lastTxn := -1
				for _, v := range l {
					loc, ok := writers[keyVal{key: k, val: v}]
					if !ok {
						continue
					}
					if loc.txnIdx != lastTxn {
						if lastTxn >= 0 {
							addEdge(lastTxn, loc.txnIdx, EdgeWW, k, fmt.Sprintf("forked v=%d", v))
						}
						lastTxn = loc.txnIdx
					}
				}
			}
			for _, ro := range readsByKey[k] {
				if len(ro.list) > 0 {
					lastVal := ro.list[len(ro.list)-1]
					if loc, ok := writers[keyVal{key: k, val: lastVal}]; ok {
						addEdge(loc.txnIdx, ro.txnIdx, EdgeWR, k, fmt.Sprintf("read v=%d", lastVal))
					}
				}
			}
		}
	}

	// Extract minimal cycles for each Adya anomaly class so that a higher-order
	// cycle (e.g., G2-item) never masks a stricter lower-level cycle (e.g., G0 or G1c).
	//
	// 1. G0: cycle using only ww edges.
	if c := findMinimalCycle(adj, all, func(e graphEdge) bool { return e.kind == EdgeWW }); c != nil {
		res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyG0, all, c, "dirty write cycle (ww only)"))
	}

	// 2. G1c: cycle using only ww and wr edges (containing at least one wr).
	if c := findMinimalCycleWithPredicate(adj, all,
		func(e graphEdge) bool { return e.kind == EdgeWW || e.kind == EdgeWR },
		func(cycle []graphEdge) bool {
			for _, e := range cycle {
				if e.kind == EdgeWR {
					return true
				}
			}
			return false
		},
	); c != nil {
		res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyG1c, all, c, "circular information flow (ww/wr)"))
	}

	// 3. G-single: cycle with exactly 1 rw edge (and remaining edges ww/wr).
	if c := findMinimalSingleRWCycle(adj); c != nil {
		desc := "single anti-dependency cycle"
		res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSingle, all, c, desc))
		// Check if any rw edge in this cycle also exhibits SI interference (EndNS < StartNS).
		if hasSIInterference(all, c) {
			res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
		}
	}

	// 4. General cycle check via SCCs on the full dependency graph.
	sccs := stronglyConnectedComponents(adj)
	for _, scc := range sccs {
		if len(scc) < 2 {
			continue
		}
		// Extract the shortest cycle inside this SCC.
		c := shortestCycleInSCC(adj, scc)
		if len(c) == 0 {
			continue
		}
		ww, wr, rw := countEdgeKinds(c)
		switch {
		case rw == 0 && wr == 0:
			// Already covered by G0 check above; skip duplicate.
		case rw == 0:
			// Already covered by G1c check above; skip duplicate.
		case rw == 1:
			// Already covered by G-single check above; skip duplicate.
		case rw == 2 && ww == 0 && wr == 0 && len(c) == 2:
			// Pure 2-transaction write skew (T1 -rw-> T2 -rw-> T1) is G2-item
			// (allowed under Snapshot Isolation / REPEATABLE READ). Only also
			// report G-SIa if an rw edge violates real-time order (EndNS < StartNS).
			res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyG2Item, all, c, "write skew (2-txn rw cycle)"))
			if hasSIInterference(all, c) {
				res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
			}
		case rw >= 2 && (ww > 0 || wr > 0):
			// Mixed / read-only anti-dependency cycle (e.g., Fekete's read-only anomaly).
			res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSIb, all, c, "mixed/read-only anti-dependency cycle (rw + ww/wr)"))
			res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyG2Item, all, c, "anti-dependency cycle (2+ rw edges)"))
		default:
			res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyG2Item, all, c, "anti-dependency cycle (2+ rw edges)"))
			if hasSIInterference(all, c) {
				res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
			}
		}
	}

	// If no cycle contained G-SIb via the shortest SCC cycle above, search
	// inside each non-trivial SCC for a mixed cycle (>=2 rw and >=1 ww/wr),
	// since a shorter 2-txn write-skew cycle may coexist in the same SCC
	// (as in Fekete's read-only anomaly).
	if !res.HasAnomaly(AnomalyGSIb) {
		for _, scc := range sccs {
			if len(scc) < 3 {
				continue
			}
			in := make(map[int]bool, len(scc))
			for _, v := range scc {
				in[v] = true
			}
			hasRW, hasNonRW := 0, false
			for _, v := range scc {
				for _, e := range adj[v] {
					if !in[e.to] {
						continue
					}
					if e.kind == EdgeRW {
						hasRW++
					} else {
						hasNonRW = true
					}
				}
			}
			if hasRW < 2 || !hasNonRW {
				continue
			}
			if c := findMinimalCycleWithPredicate(adj, all,
				func(e graphEdge) bool { return in[e.from] && in[e.to] },
				func(cycle []graphEdge) bool {
					ww, wr, rw := countEdgeKinds(cycle)
					return rw >= 2 && (ww > 0 || wr > 0)
				},
			); c != nil {
				res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSIb, all, c, "mixed/read-only anti-dependency cycle (rw + ww/wr)"))
				break
			}
		}
	}

	// If no cycle contained G-SIa via the checks above, also look for a direct
	// SI interference cycle (rw edge where target ended strictly before source began).
	if !res.HasAnomaly(AnomalyGSIa) {
		if c := findMinimalCycleWithPredicate(adj, all,
			func(graphEdge) bool { return true },
			func(cycle []graphEdge) bool { return hasSIInterference(all, cycle) },
		); c != nil {
			res.Anomalies = append(res.Anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
		}
	}

	res.Valid = len(res.Anomalies) == 0
	return res
}

func hasSIInterference(all []Txn, cycle []graphEdge) bool {
	for _, e := range cycle {
		if e.kind != EdgeRW {
			continue
		}
		src, dst := all[e.from], all[e.to]
		if src.StartNS > 0 && dst.EndNS > 0 && dst.EndNS < src.StartNS {
			return true
		}
	}
	return false
}

func countEdgeKinds(cycle []graphEdge) (ww, wr, rw int) {
	for _, e := range cycle {
		switch e.kind {
		case EdgeWW:
			ww++
		case EdgeWR:
			wr++
		case EdgeRW:
			rw++
		}
	}
	return ww, wr, rw
}

func buildCycleWitness(kind AnomalyKind, all []Txn, cycle []graphEdge, desc string) CycleWitness {
	ids := make([]uint64, len(cycle))
	edges := make([]Edge, len(cycle))
	for i, e := range cycle {
		ids[i] = all[e.from].ID
		edges[i] = Edge{
			From:   all[e.from].ID,
			To:     all[e.to].ID,
			Kind:   e.kind,
			Key:    e.key,
			Detail: e.detail,
		}
	}
	return CycleWitness{
		Anomaly:     kind,
		Cycle:       ids,
		Edges:       edges,
		Description: desc,
	}
}

// findMinimalCycle finds a globally shortest directed cycle whose edges satisfy allow.
func findMinimalCycle(adj [][]graphEdge, _ []Txn, allow func(graphEdge) bool) []graphEdge {
	n := len(adj)
	var best []graphEdge
	parent := make([]graphEdge, n)
	dist := make([]int, n)
	queue := make([]int, 0, 16)

	for start := 0; start < n; start++ {
		if len(adj[start]) == 0 {
			continue
		}
		for i := range dist {
			dist[i] = -1
		}
		queue = queue[:0]
		found := false
		for _, e := range adj[start] {
			if !allow(e) {
				continue
			}
			if e.to == start {
				return []graphEdge{e}
			}
			if dist[e.to] < 0 {
				dist[e.to] = 1
				parent[e.to] = e
				queue = append(queue, e.to)
			}
		}
		for head := 0; head < len(queue) && !found; head++ {
			v := queue[head]
			if len(best) > 0 && dist[v]+1 >= len(best) {
				continue
			}
			for _, e := range adj[v] {
				if !allow(e) {
					continue
				}
				if e.to == start {
					cand := reconstructCycle(parent, v, start, e)
					if len(best) == 0 || len(cand) < len(best) {
						best = cand
					}
					found = true
					break
				}
				if dist[e.to] < 0 {
					dist[e.to] = dist[v] + 1
					parent[e.to] = e
					queue = append(queue, e.to)
				}
			}
		}
	}
	return best
}

// findMinimalCycleWithPredicate finds a shortest cycle using edges passing allow
// that also satisfies pred.
func findMinimalCycleWithPredicate(
	adj [][]graphEdge,
	_ []Txn,
	allow func(graphEdge) bool,
	pred func([]graphEdge) bool,
) []graphEdge {
	n := len(adj)
	// First check whether any qualifying edge even exists to avoid O(n*(V+E)) work on clean graphs.
	var best []graphEdge
	parent := make([]graphEdge, n)
	dist := make([]int, n)
	queue := make([]int, 0, 16)

	for start := 0; start < n; start++ {
		for _, first := range adj[start] {
			if !allow(first) {
				continue
			}
			if first.to == start {
				cand := []graphEdge{first}
				if pred(cand) && (len(best) == 0 || len(cand) < len(best)) {
					best = cand
				}
				continue
			}
			// BFS from first.to back to start along allowed edges.
			for i := range dist {
				dist[i] = -1
			}
			queue = queue[:0]
			dist[first.to] = 1
			parent[first.to] = first
			queue = append(queue, first.to)
			for head := 0; head < len(queue); head++ {
				v := queue[head]
				if len(best) > 0 && dist[v]+1 >= len(best) {
					continue
				}
				for _, e := range adj[v] {
					if !allow(e) {
						continue
					}
					if e.to == start {
						cand := reconstructCycle(parent, v, start, e)
						if pred(cand) && (len(best) == 0 || len(cand) < len(best)) {
							best = cand
						}
						continue
					}
					if dist[e.to] < 0 {
						dist[e.to] = dist[v] + 1
						parent[e.to] = e
						queue = append(queue, e.to)
					}
				}
			}
		}
	}
	return best
}

// findMinimalSingleRWCycle finds a globally shortest cycle containing EXACTLY
// one rw edge and zero or more ww/wr edges.
func findMinimalSingleRWCycle(adj [][]graphEdge) []graphEdge {
	n := len(adj)
	var best []graphEdge
	parent := make([]graphEdge, n)
	dist := make([]int, n)
	queue := make([]int, 0, 16)

	for u := 0; u < n; u++ {
		for _, rwEdge := range adj[u] {
			if rwEdge.kind != EdgeRW {
				continue
			}
			// Shortest path from rwEdge.to back to u using only ww/wr edges.
			if rwEdge.to == u {
				return []graphEdge{rwEdge}
			}
			for i := range dist {
				dist[i] = -1
			}
			queue = queue[:0]
			dist[rwEdge.to] = 1
			parent[rwEdge.to] = rwEdge
			queue = append(queue, rwEdge.to)
			found := false
			for head := 0; head < len(queue) && !found; head++ {
				v := queue[head]
				if len(best) > 0 && dist[v]+1 >= len(best) {
					continue
				}
				for _, e := range adj[v] {
					if e.kind == EdgeRW {
						continue
					}
					if e.to == u {
						cand := reconstructCycle(parent, v, u, e)
						if len(best) == 0 || len(cand) < len(best) {
							best = cand
						}
						found = true
						break
					}
					if dist[e.to] < 0 {
						dist[e.to] = dist[v] + 1
						parent[e.to] = e
						queue = append(queue, e.to)
					}
				}
			}
		}
	}
	return best
}

func reconstructCycle(parent []graphEdge, v, start int, closing graphEdge) []graphEdge {
	cycle := []graphEdge{closing}
	cur := v
	for cur != start {
		pe := parent[cur]
		cycle = append(cycle, pe)
		cur = pe.from
	}
	slices.Reverse(cycle)
	return cycle
}

// stronglyConnectedComponents implements iterative Tarjan's algorithm.
func stronglyConnectedComponents(adj [][]graphEdge) [][]int {
	n := len(adj)
	index := make([]int, n)
	low := make([]int, n)
	for i := range index {
		index[i] = -1
	}
	onStack := make([]bool, n)
	var stack []int
	var out [][]int
	next := 0
	type frame struct{ v, e int }

	for root := 0; root < n; root++ {
		if index[root] >= 0 {
			continue
		}
		call := []frame{{root, 0}}
		index[root], low[root] = next, next
		next++
		stack = append(stack, root)
		onStack[root] = true
		for len(call) > 0 {
			f := &call[len(call)-1]
			if f.e < len(adj[f.v]) {
				w := adj[f.v][f.e].to
				f.e++
				if index[w] < 0 {
					index[w], low[w] = next, next
					next++
					stack = append(stack, w)
					onStack[w] = true
					call = append(call, frame{w, 0})
				} else if onStack[w] && index[w] < low[f.v] {
					low[f.v] = index[w]
				}
				continue
			}
			v := f.v
			call = call[:len(call)-1]
			if len(call) > 0 && low[v] < low[call[len(call)-1].v] {
				low[call[len(call)-1].v] = low[v]
			}
			if low[v] == index[v] {
				var comp []int
				for {
					w := stack[len(stack)-1]
					stack = stack[:len(stack)-1]
					onStack[w] = false
					comp = append(comp, w)
					if w == v {
						break
					}
				}
				out = append(out, comp)
			}
		}
	}
	return out
}

// shortestCycleInSCC finds the shortest cycle inside one SCC via BFS from every node.
func shortestCycleInSCC(adj [][]graphEdge, scc []int) []graphEdge {
	in := make(map[int]bool, len(scc))
	for _, v := range scc {
		in[v] = true
	}
	var best []graphEdge
	parent := make([]graphEdge, len(adj))
	dist := make(map[int]int, len(scc))
	queue := make([]int, 0, len(scc))

	for _, start := range scc {
		clear(dist)
		queue = queue[:0]
		found := false
		for _, e := range adj[start] {
			if !in[e.to] {
				continue
			}
			if e.to == start {
				return []graphEdge{e}
			}
			if _, seen := dist[e.to]; !seen {
				dist[e.to] = 1
				parent[e.to] = e
				queue = append(queue, e.to)
			}
		}
		for head := 0; head < len(queue) && !found; head++ {
			v := queue[head]
			if len(best) > 0 && dist[v]+1 >= len(best) {
				continue
			}
			for _, e := range adj[v] {
				if !in[e.to] {
					continue
				}
				if e.to == start {
					cand := reconstructCycle(parent, v, start, e)
					if len(best) == 0 || len(cand) < len(best) {
						best = cand
					}
					found = true
					break
				}
				if _, seen := dist[e.to]; !seen {
					dist[e.to] = dist[v] + 1
					parent[e.to] = e
					queue = append(queue, e.to)
				}
			}
		}
	}
	return best
}

// RWRegisterTxn wraps histcheck.TxnOp for rw-register serializability checking.
type RWRegisterTxn = histcheck.TxnOp

// CheckRWRegisterSerializable checks an rw-register transaction history with
// commit timestamps using internal/histcheck.CheckSerializable.
func CheckRWRegisterSerializable(txns []RWRegisterTxn) (histcheck.Result, error) {
	return histcheck.CheckSerializable(&histcheck.TxnHistory{Txns: txns})
}

// CheckRWRegisterHistory checks a client-observed history (linearizability,
// fractured reads, unexplained reads, snapshot consistency, and monotonicity)
// using internal/histcheck.CheckHistory.
func CheckRWRegisterHistory(ops []histcheck.Op, opts histcheck.Options) (histcheck.Result, error) {
	return histcheck.CheckHistory(&histcheck.History{Ops: ops}, opts)
}

// MakeHLCTimestamp constructs an HLC timestamp from wall time and logical counter.
func MakeHLCTimestamp(wallNS int64, logical int32) hlc.Timestamp {
	return hlc.Timestamp{WallTime: wallNS, Logical: logical}
}
