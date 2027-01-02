// Package elle implements a black-box Elle list-append dependency-graph cycle
// checker and concurrent PostgreSQL wire-protocol runners for standalone
// VibeDB, multi-shard RF3 clusters, and optional live PostgreSQL 18.6.
//
// For rw-register histories with commit/read timestamps it also delegates
// directly to vibekit/histcheck for direct serialization graph verification.
package elle

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/thesyncim/vibekit/histcheck"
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

type keyVal struct {
	key int
	val int
}

type readObs struct {
	txnIdx int
	list   []int
}

type depGraph struct {
	adj    [][]graphEdge
	seen   map[edgeKey]struct{}
	counts map[EdgeKind]int
	total  int
}

func newDepGraph(n int) depGraph {
	return depGraph{
		adj:    make([][]graphEdge, n),
		seen:   make(map[edgeKey]struct{}),
		counts: make(map[EdgeKind]int),
	}
}

func (g *depGraph) addEdge(from, to int, kind EdgeKind, key int, detail string) {
	if from == to {
		return
	}
	ek := edgeKey{from: from, to: to, kind: kind, key: key}
	if _, dup := g.seen[ek]; dup {
		return
	}
	g.seen[ek] = struct{}{}
	g.adj[from] = append(g.adj[from], graphEdge{
		from:   from,
		to:     to,
		kind:   kind,
		key:    key,
		detail: detail,
	})
	g.counts[kind]++
	g.total++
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
	all := appendFinalStateTxn(txns, finalStates)
	writers, keys, stats, dupAnomalies := indexAppends(all, len(txns))
	observedLists, readsByKey, readAnomalies := inspectCommittedReads(all, writers)
	graph, forkAnomalies := buildDepGraph(len(all), keys, writers, observedLists, readsByKey)
	cycleAnomalies := detectCycleAnomalies(graph.adj, all)

	anomalies := slices.Concat(dupAnomalies, readAnomalies, forkAnomalies, cycleAnomalies)
	stats.Edges = graph.total
	return CheckResult{
		Valid:      len(anomalies) == 0,
		Anomalies:  anomalies,
		EdgeCounts: graph.counts,
		Stats:      stats,
	}
}

func appendFinalStateTxn(txns []Txn, finalStates map[int][]int) []Txn {
	all := make([]Txn, len(txns), len(txns)+1)
	copy(all, txns)
	if len(finalStates) == 0 {
		return all
	}
	var maxID uint64
	for _, tx := range all {
		if tx.ID > maxID {
			maxID = tx.ID
		}
	}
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
	return append(all, Txn{
		ID:      maxID + 1,
		Client:  -1,
		Outcome: OutcomeOK,
		Ops:     ops,
	})
}

func indexAppends(all []Txn, realCount int) (map[keyVal]writeLoc, []int, Stats, []CycleWitness) {
	writers := make(map[keyVal]writeLoc)
	keysSeen := make(map[int]struct{})
	var stats Stats
	var anomalies []CycleWitness

	for i := range all {
		tx := &all[i]
		isReal := i < realCount
		if isReal {
			stats.Txns++
			switch tx.Outcome {
			case OutcomeOK:
				stats.Committed++
			case OutcomeFail:
				stats.Failed++
			case OutcomeUnknown:
				stats.Unknown++
			}
		}
		perKey := make(map[int][]int)
		for _, op := range tx.Ops {
			keysSeen[op.Key] = struct{}{}
			if op.Kind == OpAppend {
				if isReal {
					stats.Appends++
				}
				perKey[op.Key] = append(perKey[op.Key], op.Value)
			} else if op.Kind == OpRead && isReal {
				stats.Reads++
			}
		}
		for k, vals := range perKey {
			for pos, v := range vals {
				kv := keyVal{key: k, val: v}
				if prev, dup := writers[kv]; dup {
					anomalies = append(anomalies, CycleWitness{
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

	keys := make([]int, 0, len(keysSeen))
	for k := range keysSeen {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	stats.Keys = len(keys)
	return writers, keys, stats, anomalies
}

func inspectCommittedReads(all []Txn, writers map[keyVal]writeLoc) (map[int][][]int, map[int][]readObs, []CycleWitness) {
	observedLists := make(map[int][][]int)
	readsByKey := make(map[int][]readObs)
	var anomalies []CycleWitness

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
				anomalies = append(anomalies, checkObservedRead(all, i, tx.ID, op, seenSoFar[op.Key], writers)...)
				observedLists[op.Key] = append(observedLists[op.Key], slices.Clone(op.List))
				readsByKey[op.Key] = append(readsByKey[op.Key], readObs{txnIdx: i, list: slices.Clone(op.List)})
			}
		}
	}
	return observedLists, readsByKey, anomalies
}

func checkObservedRead(all []Txn, txnIdx int, txnID uint64, op Op, ownAppends []int, writers map[keyVal]writeLoc) []CycleWitness {
	var anomalies []CycleWitness
	// Check duplicate elements, unexplained elements, and G1a (aborted reads).
	elemSeen := make(map[int]bool, len(op.List))
	for _, v := range op.List {
		if elemSeen[v] {
			anomalies = append(anomalies, CycleWitness{
				Anomaly:     AnomalyDuplicateAppend,
				Cycle:       []uint64{txnID},
				Description: fmt.Sprintf("T%d read key=%d containing duplicate value %d: %v", txnID, op.Key, v, op.List),
			})
		}
		elemSeen[v] = true
		loc, ok := writers[keyVal{key: op.Key, val: v}]
		if !ok {
			anomalies = append(anomalies, CycleWitness{
				Anomaly:     AnomalyUnexplainedAppend,
				Cycle:       []uint64{txnID},
				Description: fmt.Sprintf("T%d read key=%d value=%d which no txn appended", txnID, op.Key, v),
			})
			continue
		}
		if loc.txnIdx != txnIdx && all[loc.txnIdx].Outcome == OutcomeFail {
			anomalies = append(anomalies, CycleWitness{
				Anomaly:     AnomalyG1a,
				Cycle:       []uint64{loc.txnID, txnID},
				Description: fmt.Sprintf("committed T%d read aborted T%d's append key=%d value=%d", txnID, loc.txnID, op.Key, v),
			})
		}
	}
	// G1b: reading a non-final intra-txn append as the tip of the list.
	if n := len(op.List); n > 0 {
		last := op.List[n-1]
		if loc, ok := writers[keyVal{key: op.Key, val: last}]; ok && loc.txnIdx != txnIdx && !loc.isLast && all[loc.txnIdx].Outcome == OutcomeOK {
			anomalies = append(anomalies, CycleWitness{
				Anomaly:     AnomalyG1b,
				Cycle:       []uint64{loc.txnID, txnID},
				Description: fmt.Sprintf("T%d read intermediate state of T%d on key=%d ending at %d (%v)", txnID, loc.txnID, op.Key, last, op.List),
			})
		}
	}
	// Internal read consistency: if this txn already appended values to
	// op.Key, its subsequent read must end with those exact values in order.
	if len(ownAppends) > 0 && (len(op.List) < len(ownAppends) || !slices.Equal(op.List[len(op.List)-len(ownAppends):], ownAppends)) {
		anomalies = append(anomalies, CycleWitness{
			Anomaly:     AnomalyInternalRead,
			Cycle:       []uint64{txnID},
			Description: fmt.Sprintf("T%d expected own trailing appends %v on key=%d, got %v", txnID, ownAppends, op.Key, op.List),
		})
	}
	return anomalies
}

func buildDepGraph(n int, keys []int, writers map[keyVal]writeLoc, observedLists map[int][][]int, readsByKey map[int][]readObs) (depGraph, []CycleWitness) {
	graph := newDepGraph(n)
	var anomalies []CycleWitness
	for _, k := range keys {
		lists := observedLists[k]
		if len(lists) == 0 {
			continue
		}
		if witness := addKeyDepEdges(&graph, k, lists, readsByKey[k], writers); witness != nil {
			anomalies = append(anomalies, *witness)
		}
	}
	return graph, anomalies
}

func addKeyDepEdges(g *depGraph, k int, lists [][]int, reads []readObs, writers map[keyVal]writeLoc) *CycleWitness {
	// Sort by length ascending to verify prefix total order.
	slices.SortFunc(lists, func(a, b []int) int {
		return len(a) - len(b)
	})
	longest := lists[len(lists)-1]
	var forkWitness *CycleWitness
	for _, l := range lists {
		if len(l) <= len(longest) && !slices.Equal(longest[:len(l)], l) {
			w := CycleWitness{
				Anomaly:     AnomalyLostAppend,
				Description: fmt.Sprintf("key=%d observed forked/divergent lists %v and %v", k, l, longest),
			}
			forkWitness = &w
			break
		}
	}

	if forkWitness != nil {
		// Even when forked, still recover local ww and wr edges from each list
		// so G0 cycles surface directly.
		for _, l := range lists {
			addWWEdges(g, k, l, writers, "forked ")
		}
		addWREdges(g, k, reads, writers)
		return forkWitness
	}

	// Recover version order (ww) along the longest observed list.
	versionTxns, posByLen := addWWEdges(g, k, longest, writers, "")

	// Infer wr and rw edges for every committed read of key k.
	addWREdges(g, k, reads, writers)
	for _, ro := range reads {
		rlen := len(ro.list)
		p, ok := posByLen[rlen]
		if !ok {
			continue
		}
		// Next distinct transaction in ww order after what ro saw.
		nextIdx := p
		if nextIdx < len(versionTxns) && versionTxns[nextIdx] == ro.txnIdx {
			// Self-write happened right after; skip to the next writer after self.
			nextIdx++
		}
		if nextIdx < len(versionTxns) {
			g.addEdge(ro.txnIdx, versionTxns[nextIdx], EdgeRW, k, fmt.Sprintf("missed after len=%d", rlen))
		}
	}
	return nil
}

func addWWEdges(g *depGraph, k int, list []int, writers map[keyVal]writeLoc, detailPrefix string) ([]int, map[int]int) {
	var versionTxns []int
	posByLen := map[int]int{0: 0} // list length -> index into versionTxns (1-based; 0 = initial empty)
	lastTxn := -1
	for idx, v := range list {
		loc, ok := writers[keyVal{key: k, val: v}]
		if !ok {
			continue
		}
		if loc.txnIdx != lastTxn {
			if lastTxn >= 0 {
				g.addEdge(lastTxn, loc.txnIdx, EdgeWW, k, fmt.Sprintf("%sv=%d", detailPrefix, v))
			}
			versionTxns = append(versionTxns, loc.txnIdx)
			lastTxn = loc.txnIdx
		}
		posByLen[idx+1] = len(versionTxns)
	}
	return versionTxns, posByLen
}

func addWREdges(g *depGraph, k int, reads []readObs, writers map[keyVal]writeLoc) {
	for _, ro := range reads {
		if len(ro.list) == 0 {
			continue
		}
		lastVal := ro.list[len(ro.list)-1]
		if loc, ok := writers[keyVal{key: k, val: lastVal}]; ok {
			g.addEdge(loc.txnIdx, ro.txnIdx, EdgeWR, k, fmt.Sprintf("read v=%d", lastVal))
		}
	}
}

func detectCycleAnomalies(adj [][]graphEdge, all []Txn) []CycleWitness {
	var anomalies []CycleWitness
	hasKind := func(kind AnomalyKind) bool {
		for _, a := range anomalies {
			if a.Anomaly == kind {
				return true
			}
		}
		return false
	}

	// 1. G0: cycle using only ww edges.
	if c := findMinimalCycle(adj, all, func(e graphEdge) bool { return e.kind == EdgeWW }); c != nil {
		anomalies = append(anomalies, buildCycleWitness(AnomalyG0, all, c, "dirty write cycle (ww only)"))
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
		anomalies = append(anomalies, buildCycleWitness(AnomalyG1c, all, c, "circular information flow (ww/wr)"))
	}

	// 3. G-single: cycle with exactly 1 rw edge (and remaining edges ww/wr).
	if c := findMinimalSingleRWCycle(adj); c != nil {
		anomalies = append(anomalies, buildCycleWitness(AnomalyGSingle, all, c, "single anti-dependency cycle"))
		if hasSIInterference(all, c) {
			anomalies = append(anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
		}
	}

	// 4. General cycle check via SCCs on the full dependency graph.
	sccs := stronglyConnectedComponents(adj)
	anomalies = append(anomalies, classifySCCCycles(adj, all, sccs)...)

	// If no cycle contained G-SIb via the shortest SCC cycle above, search
	// inside each non-trivial SCC for a mixed cycle (>=2 rw and >=1 ww/wr),
	// since a shorter 2-txn write-skew cycle may coexist in the same SCC
	// (as in Fekete's read-only anomaly).
	if !hasKind(AnomalyGSIb) {
		if w, ok := findMixedCycleInSCCs(adj, all, sccs); ok {
			anomalies = append(anomalies, w)
		}
	}

	// If no cycle contained G-SIa via the checks above, also look for a direct
	// SI interference cycle (rw edge where target ended strictly before source began).
	if !hasKind(AnomalyGSIa) {
		if c := findMinimalCycleWithPredicate(adj, all,
			func(graphEdge) bool { return true },
			func(cycle []graphEdge) bool { return hasSIInterference(all, cycle) },
		); c != nil {
			anomalies = append(anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
		}
	}

	return anomalies
}

func classifySCCCycles(adj [][]graphEdge, all []Txn, sccs [][]int) []CycleWitness {
	var anomalies []CycleWitness
	for _, scc := range sccs {
		if len(scc) < 2 {
			continue
		}
		c := shortestCycleInSCC(adj, scc)
		if len(c) == 0 {
			continue
		}
		ww, wr, rw := countEdgeKinds(c)
		switch {
		case rw <= 1:
			// Already covered by G0, G1c, or G-single checks above.
		case rw == 2 && ww == 0 && wr == 0 && len(c) == 2:
			// Pure 2-transaction write skew (T1 -rw-> T2 -rw-> T1) is G2-item
			// (allowed under Snapshot Isolation / REPEATABLE READ). Only also
			// report G-SIa if an rw edge violates real-time order (EndNS < StartNS).
			anomalies = append(anomalies, buildCycleWitness(AnomalyG2Item, all, c, "write skew (2-txn rw cycle)"))
			if hasSIInterference(all, c) {
				anomalies = append(anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
			}
		case rw >= 2 && (ww > 0 || wr > 0):
			// Mixed / read-only anti-dependency cycle (e.g., Fekete's read-only anomaly).
			anomalies = append(anomalies, buildCycleWitness(AnomalyGSIb, all, c, "mixed/read-only anti-dependency cycle (rw + ww/wr)"))
			anomalies = append(anomalies, buildCycleWitness(AnomalyG2Item, all, c, "anti-dependency cycle (2+ rw edges)"))
		default:
			anomalies = append(anomalies, buildCycleWitness(AnomalyG2Item, all, c, "anti-dependency cycle (2+ rw edges)"))
			if hasSIInterference(all, c) {
				anomalies = append(anomalies, buildCycleWitness(AnomalyGSIa, all, c, "SI interference (committed before reader started)"))
			}
		}
	}
	return anomalies
}

func findMixedCycleInSCCs(adj [][]graphEdge, all []Txn, sccs [][]int) (CycleWitness, bool) {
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
			return buildCycleWitness(AnomalyGSIb, all, c, "mixed/read-only anti-dependency cycle (rw + ww/wr)"), true
		}
	}
	return CycleWitness{}, false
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
// commit timestamps using vibekit/histcheck.CheckSerializable.
func CheckRWRegisterSerializable(txns []RWRegisterTxn) (histcheck.Result, error) {
	return histcheck.CheckSerializable(&histcheck.TxnHistory{Txns: txns})
}

// CheckRWRegisterHistory checks a client-observed history (linearizability,
// fractured reads, unexplained reads, snapshot consistency, and monotonicity)
// using vibekit/histcheck.CheckHistory.
func CheckRWRegisterHistory(ops []histcheck.Op, opts histcheck.Options) (histcheck.Result, error) {
	return histcheck.CheckHistory(&histcheck.History{Ops: ops}, opts)
}

// MakeHLCTimestamp constructs a histcheck timestamp from wall time and logical counter.
func MakeHLCTimestamp(wallNS int64, logical int32) histcheck.Timestamp {
	return histcheck.Timestamp{WallTime: wallNS, Logical: logical}
}
