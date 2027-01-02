package elle

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
	"github.com/thesyncim/vibekit/histcheck"
)

// RWOpKind identifies a single read-write register operation within a transaction.
type RWOpKind uint8

const (
	RWOpRead RWOpKind = iota + 1
	RWOpWrite
)

// RWOp is one logical read or write executed against a versioned rw-register.
// Every OpWrite executes a SELECT of (val, ver) followed by an UPDATE setting
// (val = Value, ver = PrevVersion + 1), capturing exact version lineage and
// enabling direct detection of lost updates, forks, and anti-dependencies.
type RWOp struct {
	Kind        RWOpKind
	Key         int
	Value       int  // For RWOpWrite: unique written value (>0). For RWOpRead: observed value (0 = initial).
	Version     int  // For RWOpWrite: new version written. For RWOpRead: observed version (0 = initial).
	PrevValue   int  // For RWOpWrite: value observed before updating (0 = initial).
	PrevVersion int  // For RWOpWrite: version observed before updating (0 = initial).
	Observed    bool // True when the read (or pre-write read) returned a value.
}

// RWTxn is one executed black-box rw-register transaction.
type RWTxn struct {
	ID        uint64
	Client    int
	Isolation string
	Outcome   TxnOutcome
	StartNS   int64
	EndNS     int64
	Ops       []RWOp
	ErrCode   string
}

// RWFinalState is the post-quiescence register state for one key.
type RWFinalState struct {
	Value   int
	Version int
}

// RWWorkloadConfig controls a concurrent black-box rw-register run over pgwire.
type RWWorkloadConfig struct {
	Target          isolation.Target
	Table           string
	TableUsing      string
	Tables          []TableSpec
	Isolation       string
	Keys            []int
	Clients         int
	TxnsPerClient   int
	MinOps          int
	MaxOps          int
	MaxRetries      int
	Seed            int64
	ReadOnlyRatio   float64
	CrossKeyForce   bool
	SkipCreateTable bool
	Timeout         time.Duration
	AllowUnknown    bool
}

// RWWorkloadReport bundles the recorded rw-register history, Elle cycle check,
// and vibekit/histcheck serializability cross-check.
type RWWorkloadReport struct {
	Target       string
	Isolation    string
	Stats        RunStats
	History      []RWTxn
	FinalStates  map[int]RWFinalState
	Check        CheckResult
	HistcheckRan bool
	HistcheckErr error
	HistcheckRes histcheck.Result
}

type rwWriteLoc struct {
	txnIdx int
	txnID  uint64
	key    int
	val    int
	ver    int
	isLast bool
}

type rwKeyVer struct {
	key int
	ver int
}

type rwReadObs struct {
	txnIdx int
	val    int
	ver    int
}

// CheckRWRegister validates a black-box versioned rw-register history using the
// same Adya anomaly taxonomy and minimal-cycle extraction as CheckListAppend.
func CheckRWRegister(txns []RWTxn, finalStates map[int]RWFinalState) CheckResult {
	all := appendRWFinalStateTxn(txns, finalStates)
	byVal := make(map[keyVal]rwWriteLoc)
	byVer := make(map[rwKeyVer][]rwWriteLoc)
	keysSeen := make(map[int]struct{})
	var stats Stats
	var anomalies []CycleWitness

	// Index all writes (including aborted writes for G1a checks).
	for i := range all {
		tx := &all[i]
		isReal := i < len(txns)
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
		for opIdx, op := range tx.Ops {
			keysSeen[op.Key] = struct{}{}
			if op.Kind == RWOpWrite {
				if isReal {
					stats.Appends++
				}
				perKey[op.Key] = append(perKey[op.Key], opIdx)
			} else if op.Kind == RWOpRead && isReal {
				stats.Reads++
			}
		}
		for k, idxs := range perKey {
			for pos, opIdx := range idxs {
				op := tx.Ops[opIdx]
				kv := keyVal{key: k, val: op.Value}
				if prev, dup := byVal[kv]; dup {
					anomalies = append(anomalies, CycleWitness{
						Anomaly:     AnomalyDuplicateAppend,
						Cycle:       []uint64{prev.txnID, tx.ID},
						Description: fmt.Sprintf("key=%d value=%d written by both T%d and T%d", k, op.Value, prev.txnID, tx.ID),
					})
					continue
				}
				loc := rwWriteLoc{
					txnIdx: i,
					txnID:  tx.ID,
					key:    k,
					val:    op.Value,
					ver:    op.Version,
					isLast: pos == len(idxs)-1,
				}
				byVal[kv] = loc
				if tx.Outcome == OutcomeOK {
					kver := rwKeyVer{key: k, ver: op.Version}
					byVer[kver] = append(byVer[kver], loc)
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

	// Detect forked version numbers (lost updates: two committed writes got the same version).
	forkedKeys := make(map[int]bool)
	for _, k := range keys {
		for kver, locs := range byVer {
			if kver.key != k || len(locs) <= 1 {
				continue
			}
			forkedKeys[k] = true
			ids := make([]uint64, len(locs))
			for j, l := range locs {
				ids[j] = l.txnID
			}
			anomalies = append(anomalies, CycleWitness{
				Anomaly:     AnomalyLostAppend,
				Cycle:       ids,
				Description: fmt.Sprintf("key=%d version=%d forked across committed writers %v (lost update)", k, kver.ver, ids),
			})
		}
	}

	// Inspect committed reads and pre-write reads.
	readsByKey := make(map[int][]rwReadObs)
	for i := range all {
		tx := &all[i]
		if tx.Outcome != OutcomeOK {
			continue
		}
		lastOwn := make(map[int]struct{ val, ver int })
		for _, op := range tx.Ops {
			switch op.Kind {
			case RWOpRead:
				if !op.Observed {
					continue
				}
				anomalies = append(anomalies, checkRWObserved(all, i, tx.ID, op.Key, op.Value, op.Version, lastOwn, byVal)...)
				readsByKey[op.Key] = append(readsByKey[op.Key], rwReadObs{txnIdx: i, val: op.Value, ver: op.Version})
			case RWOpWrite:
				if op.Observed {
					anomalies = append(anomalies, checkRWObserved(all, i, tx.ID, op.Key, op.PrevValue, op.PrevVersion, lastOwn, byVal)...)
					readsByKey[op.Key] = append(readsByKey[op.Key], rwReadObs{txnIdx: i, val: op.PrevValue, ver: op.PrevVersion})
				}
				lastOwn[op.Key] = struct{ val, ver int }{val: op.Value, ver: op.Version}
			}
		}
	}

	// Build direct serialization graph (ww, wr, rw).
	graph := newDepGraph(len(all))
	for _, k := range keys {
		addRWKeyEdges(&graph, k, all, forkedKeys[k], byVal, byVer, readsByKey[k])
	}

	elleTxns := make([]Txn, len(all))
	for i, tx := range all {
		elleTxns[i] = Txn{
			ID:      tx.ID,
			Client:  tx.Client,
			Outcome: tx.Outcome,
			StartNS: tx.StartNS,
			EndNS:   tx.EndNS,
		}
	}
	anomalies = append(anomalies, detectCycleAnomalies(graph.adj, elleTxns)...)
	stats.Edges = graph.total
	return CheckResult{
		Valid:      len(anomalies) == 0,
		Anomalies:  anomalies,
		EdgeCounts: graph.counts,
		Stats:      stats,
	}
}

func appendRWFinalStateTxn(txns []RWTxn, finalStates map[int]RWFinalState) []RWTxn {
	all := make([]RWTxn, len(txns), len(txns)+1)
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
	ops := make([]RWOp, 0, len(keys))
	for _, k := range keys {
		st := finalStates[k]
		ops = append(ops, RWOp{
			Kind:     RWOpRead,
			Key:      k,
			Value:    st.Value,
			Version:  st.Version,
			Observed: true,
		})
	}
	return append(all, RWTxn{
		ID:      maxID + 1,
		Client:  -1,
		Outcome: OutcomeOK,
		Ops:     ops,
	})
}

func checkRWObserved(
	all []RWTxn,
	txnIdx int,
	txnID uint64,
	key, val, ver int,
	lastOwn map[int]struct{ val, ver int },
	byVal map[keyVal]rwWriteLoc,
) []CycleWitness {
	var anomalies []CycleWitness
	if own, hasOwn := lastOwn[key]; hasOwn {
		if val != own.val || ver != own.ver {
			anomalies = append(anomalies, CycleWitness{
				Anomaly:     AnomalyInternalRead,
				Cycle:       []uint64{txnID},
				Description: fmt.Sprintf("T%d expected own write (val=%d ver=%d) on key=%d, got (val=%d ver=%d)", txnID, own.val, own.ver, key, val, ver),
			})
		}
	}
	if val == 0 && ver == 0 {
		return anomalies
	}
	loc, ok := byVal[keyVal{key: key, val: val}]
	if !ok {
		anomalies = append(anomalies, CycleWitness{
			Anomaly:     AnomalyUnexplainedAppend,
			Cycle:       []uint64{txnID},
			Description: fmt.Sprintf("T%d read key=%d (val=%d ver=%d) which no txn wrote", txnID, key, val, ver),
		})
		return anomalies
	}
	if loc.ver != ver {
		anomalies = append(anomalies, CycleWitness{
			Anomaly:     AnomalyUnexplainedAppend,
			Cycle:       []uint64{loc.txnID, txnID},
			Description: fmt.Sprintf("T%d read key=%d val=%d with version %d, but writer T%d wrote version %d", txnID, key, val, ver, loc.txnID, loc.ver),
		})
	}
	if loc.txnIdx != txnIdx && all[loc.txnIdx].Outcome == OutcomeFail {
		anomalies = append(anomalies, CycleWitness{
			Anomaly:     AnomalyG1a,
			Cycle:       []uint64{loc.txnID, txnID},
			Description: fmt.Sprintf("committed T%d read aborted T%d's write key=%d val=%d ver=%d", txnID, loc.txnID, key, val, ver),
		})
	}
	if loc.txnIdx != txnIdx && !loc.isLast && all[loc.txnIdx].Outcome == OutcomeOK {
		anomalies = append(anomalies, CycleWitness{
			Anomaly:     AnomalyG1b,
			Cycle:       []uint64{loc.txnID, txnID},
			Description: fmt.Sprintf("T%d read intermediate state of T%d on key=%d val=%d ver=%d", txnID, loc.txnID, key, val, ver),
		})
	}
	return anomalies
}

func addRWKeyEdges(
	g *depGraph,
	k int,
	all []RWTxn,
	forked bool,
	byVal map[keyVal]rwWriteLoc,
	byVer map[rwKeyVer][]rwWriteLoc,
	reads []rwReadObs,
) {
	// wr edges work unconditionally from exact value attribution.
	for _, ro := range reads {
		if ro.val == 0 && ro.ver == 0 {
			continue
		}
		if loc, ok := byVal[keyVal{key: k, val: ro.val}]; ok {
			g.addEdge(loc.txnIdx, ro.txnIdx, EdgeWR, k, fmt.Sprintf("read v=%d ver=%d", ro.val, ro.ver))
		}
	}

	if forked {
		// Still recover lineage ww edges from each write's observed PrevValue.
		for i := range all {
			tx := &all[i]
			if tx.Outcome != OutcomeOK {
				continue
			}
			for _, op := range tx.Ops {
				if op.Kind != RWOpWrite || op.Key != k || !op.Observed || op.PrevValue == 0 {
					continue
				}
				if prev, ok := byVal[keyVal{key: k, val: op.PrevValue}]; ok {
					g.addEdge(prev.txnIdx, i, EdgeWW, k, fmt.Sprintf("forked v=%d->%d", op.PrevValue, op.Value))
				}
			}
		}
		return
	}

	// Collect unique committed versions in ascending order.
	var vers []int
	for kver, locs := range byVer {
		if kver.key == k && len(locs) == 1 {
			vers = append(vers, kver.ver)
		}
	}
	sort.Ints(vers)

	var versionTxns []int
	verPos := map[int]int{0: 0}
	lastTxn := -1
	for _, ver := range vers {
		loc := byVer[rwKeyVer{key: k, ver: ver}][0]
		if loc.txnIdx != lastTxn {
			if lastTxn >= 0 {
				g.addEdge(lastTxn, loc.txnIdx, EdgeWW, k, fmt.Sprintf("ver=%d", ver))
			}
			versionTxns = append(versionTxns, loc.txnIdx)
			lastTxn = loc.txnIdx
		}
		verPos[ver] = len(versionTxns)
	}

	for _, ro := range reads {
		p, ok := verPos[ro.ver]
		if !ok {
			continue
		}
		nextIdx := p
		if nextIdx < len(versionTxns) && versionTxns[nextIdx] == ro.txnIdx {
			nextIdx++
		}
		if nextIdx < len(versionTxns) {
			g.addEdge(ro.txnIdx, versionTxns[nextIdx], EdgeRW, k, fmt.Sprintf("missed after ver=%d", ro.ver))
		}
	}
}

// CrossCheckRWHistcheck runs vibekit/histcheck.CheckSerializable over a
// versioned rw-register history whenever per-key version numbers induce an
// acyclic ww order (no lost-update fork or G0 cycle).
func CrossCheckRWHistcheck(txns []RWTxn, finalStates map[int]RWFinalState) (histcheck.Result, bool, error) {
	all := appendRWFinalStateTxn(txns, finalStates)
	byVer := make(map[rwKeyVer][]rwWriteLoc)
	keysSeen := make(map[int]struct{})
	committedWriters := make(map[int]struct{})
	for i := range all {
		tx := &all[i]
		if tx.Outcome != OutcomeOK {
			continue
		}
		for _, op := range tx.Ops {
			keysSeen[op.Key] = struct{}{}
			if op.Kind != RWOpWrite {
				continue
			}
			committedWriters[i] = struct{}{}
			kv := rwKeyVer{key: op.Key, ver: op.Version}
			byVer[kv] = append(byVer[kv], rwWriteLoc{txnIdx: i, txnID: tx.ID, key: op.Key, val: op.Value, ver: op.Version})
			if len(byVer[kv]) > 1 {
				// Forked version order: cannot assign a single valid HLC commit order.
				return histcheck.Result{}, false, nil
			}
		}
	}

	// Build ww DAG over committed writer indices.
	adj := make(map[int][]int, len(committedWriters))
	indeg := make(map[int]int, len(committedWriters))
	for i := range committedWriters {
		indeg[i] = 0
	}
	seenEdge := make(map[[2]int]struct{})
	keys := make([]int, 0, len(keysSeen))
	for k := range keysSeen {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	for _, k := range keys {
		var vers []int
		for kv := range byVer {
			if kv.key == k {
				vers = append(vers, kv.ver)
			}
		}
		sort.Ints(vers)
		prev := -1
		for _, v := range vers {
			cur := byVer[rwKeyVer{key: k, ver: v}][0].txnIdx
			if prev >= 0 && prev != cur {
				ek := [2]int{prev, cur}
				if _, dup := seenEdge[ek]; !dup {
					seenEdge[ek] = struct{}{}
					adj[prev] = append(adj[prev], cur)
					indeg[cur]++
				}
			}
			prev = cur
		}
	}

	// Kahn topological sort.
	queue := make([]int, 0, len(indeg))
	for i, d := range indeg {
		if d == 0 {
			queue = append(queue, i)
		}
	}
	sort.Ints(queue)
	order := make(map[int]int64, len(committedWriters))
	var rank int64 = 2 // Reserve TS=1 for synthetic initial seed txn T0 (0 is empty HLC timestamp).
	for head := 0; head < len(queue); head++ {
		u := queue[head]
		order[u] = rank
		rank++
		for _, v := range adj[u] {
			indeg[v]--
			if indeg[v] == 0 {
				queue = append(queue, v)
			}
		}
	}
	if len(order) != len(committedWriters) {
		// ww cycle (G0): no linear commit timestamp assignment exists.
		return histcheck.Result{}, false, nil
	}

	// Construct histcheck.TxnOp slice including synthetic initial seed txn T0.
	htxns := make([]histcheck.TxnOp, 0, len(all)+1)
	initWrites := make([]histcheck.Mutation, 0, len(keys))
	for _, k := range keys {
		initWrites = append(initWrites, histcheck.Mutation{Key: strconv.Itoa(k), Value: "0"})
	}
	htxns = append(htxns, histcheck.TxnOp{
		ID:      0,
		Outcome: histcheck.OK,
		TS:      MakeHLCTimestamp(1, 0),
		Writes:  initWrites,
	})

	for i := range all {
		tx := &all[i]
		if tx.Outcome != OutcomeOK {
			continue
		}
		written := make(map[int]int) // key -> last value written by this txn
		wroteBefore := make(map[int]bool)
		var reads []histcheck.Observation
		readKeySeen := make(map[int]bool)
		for _, op := range tx.Ops {
			switch op.Kind {
			case RWOpRead:
				if op.Observed && !wroteBefore[op.Key] && !readKeySeen[op.Key] {
					reads = append(reads, histcheck.Observation{Key: strconv.Itoa(op.Key), Value: strconv.Itoa(op.Value)})
					readKeySeen[op.Key] = true
				}
			case RWOpWrite:
				if op.Observed && !wroteBefore[op.Key] && !readKeySeen[op.Key] {
					reads = append(reads, histcheck.Observation{Key: strconv.Itoa(op.Key), Value: strconv.Itoa(op.PrevValue)})
					readKeySeen[op.Key] = true
				}
				wroteBefore[op.Key] = true
				written[op.Key] = op.Value
			}
		}
		var writes []histcheck.Mutation
		if len(written) > 0 {
			wkeys := make([]int, 0, len(written))
			for k := range written {
				wkeys = append(wkeys, k)
			}
			sort.Ints(wkeys)
			writes = make([]histcheck.Mutation, 0, len(wkeys))
			for _, k := range wkeys {
				writes = append(writes, histcheck.Mutation{Key: strconv.Itoa(k), Value: strconv.Itoa(written[k])})
			}
		}
		var ts histcheck.Timestamp
		if r, ok := order[i]; ok {
			ts = MakeHLCTimestamp(r, 0)
		}
		htxns = append(htxns, histcheck.TxnOp{
			ID:      tx.ID,
			Outcome: histcheck.OK,
			TS:      ts,
			Reads:   reads,
			Writes:  writes,
		})
	}

	res, err := CheckRWRegisterSerializable(htxns)
	return res, true, err
}

// RunRWRegister executes a concurrent multi-client versioned rw-register
// workload over real PostgreSQL v3 wire connections, checks Adya anomalies via
// CheckRWRegister, and cross-checks with vibekit/histcheck.CheckSerializable.
func RunRWRegister(ctx context.Context, cfg RWWorkloadConfig) (RWWorkloadReport, error) {
	if cfg.Clients <= 0 {
		cfg.Clients = 4
	}
	if cfg.TxnsPerClient <= 0 {
		cfg.TxnsPerClient = 15
	}
	if cfg.MinOps <= 0 {
		cfg.MinOps = 2
	}
	if cfg.MaxOps < cfg.MinOps {
		cfg.MaxOps = cfg.MinOps + 2
	}
	if cfg.MaxRetries <= 0 {
		cfg.MaxRetries = 16
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 15 * time.Second
	}

	tables, allKeys, keyTable, err := resolveTables(cfg.Table, cfg.TableUsing, cfg.Keys, cfg.Tables)
	if err != nil {
		return RWWorkloadReport{}, err
	}
	cfg.Keys = allKeys

	admin, err := dialWithRetry(ctx, cfg.Target.DSN, cfg.Timeout)
	if err != nil {
		return RWWorkloadReport{}, fmt.Errorf("dial admin (%s): %w", cfg.Target.Name, err)
	}
	defer admin.Close()

	if !cfg.SkipCreateTable {
		for _, ts := range tables {
			ddl := fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, val BIGINT NOT NULL, ver BIGINT NOT NULL)", ts.Name)
			if ts.Using != "" {
				ddl += " USING " + ts.Using
			}
			if err := execMustOK(ctx, admin, cfg.Timeout, ddl); err != nil {
				return RWWorkloadReport{}, fmt.Errorf("create table %s: %w", ts.Name, err)
			}
		}
	}
	for _, ts := range tables {
		for _, k := range ts.Keys {
			if cfg.SkipCreateTable {
				_, _ = execTimeout(ctx, admin, cfg.Timeout, fmt.Sprintf("DELETE FROM %s WHERE id = %d", ts.Name, k))
			}
			if err := execMustOK(ctx, admin, cfg.Timeout, fmt.Sprintf("INSERT INTO %s (id, val, ver) VALUES (%d, 0, 0)", ts.Name, k)); err != nil {
				return RWWorkloadReport{}, fmt.Errorf("seed key %d in %s: %w", k, ts.Name, err)
			}
		}
	}

	var (
		txnIDSeq   atomic.Uint64
		valSeq     atomic.Int64
		mu         sync.Mutex
		history    []RWTxn
		stats      RunStats
		startClock = time.Now()
	)

	var wg sync.WaitGroup
	workerErrs := make([]error, cfg.Clients)

	for c := 0; c < cfg.Clients; c++ {
		wg.Add(1)
		go func(clientID int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.Seed + int64(clientID+1)*7919))
			conn, err := dialWithRetry(ctx, cfg.Target.DSN, cfg.Timeout)
			if err != nil {
				workerErrs[clientID] = fmt.Errorf("client %d dial: %w", clientID, err)
				return
			}
			defer conn.Close()

			reconnect := func() error {
				_ = conn.Close()
				nc, derr := dialWithRetry(ctx, cfg.Target.DSN, cfg.Timeout)
				if derr != nil {
					return derr
				}
				conn = nc
				return nil
			}

			for i := 0; i < cfg.TxnsPerClient; i++ {
				if ctx.Err() != nil {
					return
				}
				nOps := cfg.MinOps + rng.Intn(cfg.MaxOps-cfg.MinOps+1)
				readOnly := rng.Float64() < cfg.ReadOnlyRatio
				plan := makeRWOpPlan(rng, tables, cfg.Keys, nOps, readOnly, cfg.CrossKeyForce)

				committed := false
				for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
					if attempt > 0 {
						mu.Lock()
						stats.Retries++
						mu.Unlock()
					}
					attemptOps := make([]RWOp, len(plan))
					for j, p := range plan {
						if p.Kind == RWOpWrite {
							attemptOps[j] = RWOp{Kind: RWOpWrite, Key: p.Key, Value: int(valSeq.Add(1))}
						} else {
							attemptOps[j] = RWOp{Kind: RWOpRead, Key: p.Key}
						}
					}

					tx := RWTxn{
						ID:        txnIDSeq.Add(1),
						Client:    clientID,
						Isolation: cfg.Isolation,
						StartNS:   time.Now().UnixNano(),
						Ops:       attemptOps,
					}

					errCode, transportErr := runOneRWTxn(ctx, conn, keyTable, cfg.Isolation, &tx, cfg.Timeout)
					tx.EndNS = time.Now().UnixNano()
					tx.ErrCode = errCode

					if transportErr != nil {
						if cfg.AllowUnknown {
							tx.Outcome = OutcomeUnknown
							mu.Lock()
							stats.Unknown++
							history = append(history, tx)
							mu.Unlock()
							if rerr := reconnect(); rerr != nil {
								workerErrs[clientID] = rerr
								return
							}
							continue
						}
						workerErrs[clientID] = fmt.Errorf("client %d transport error: %w", clientID, transportErr)
						return
					}

					if errCode == "" {
						tx.Outcome = OutcomeOK
						mu.Lock()
						stats.Committed++
						history = append(history, tx)
						mu.Unlock()
						committed = true
						break
					}

					tx.Outcome = OutcomeFail
					mu.Lock()
					switch errCode {
					case "40001":
						stats.Aborted40001++
					case "40P01":
						stats.Aborted40P01++
					default:
						stats.AbortedOther++
					}
					history = append(history, tx)
					mu.Unlock()

					_, _ = execTimeout(ctx, conn, cfg.Timeout, "ROLLBACK")

					if errCode == "40001" || errCode == "40P01" {
						sleep := time.Duration(2+rng.Intn(10*(attempt+1))) * time.Millisecond
						if sleep > 50*time.Millisecond {
							sleep = 50 * time.Millisecond
						}
						time.Sleep(sleep)
						continue
					}
					break
				}
				if !committed {
					mu.Lock()
					stats.MaxRetriesExceeded++
					mu.Unlock()
				}
			}
		}(c)
	}

	wg.Wait()
	stats.Duration = time.Since(startClock)

	for _, werr := range workerErrs {
		if werr != nil {
			return RWWorkloadReport{Target: cfg.Target.Name, Isolation: cfg.Isolation, Stats: stats}, werr
		}
	}

	finalStates, err := readRWFinalStatesTables(ctx, admin, tables, cfg.Keys, cfg.Timeout)
	if err != nil {
		return RWWorkloadReport{Target: cfg.Target.Name, Isolation: cfg.Isolation, Stats: stats}, fmt.Errorf("read final rw states: %w", err)
	}

	check := CheckRWRegister(history, finalStates)
	hres, hran, herr := CrossCheckRWHistcheck(history, finalStates)
	return RWWorkloadReport{
		Target:       cfg.Target.Name,
		Isolation:    cfg.Isolation,
		Stats:        stats,
		History:      history,
		FinalStates:  finalStates,
		Check:        check,
		HistcheckRan: hran,
		HistcheckErr: herr,
		HistcheckRes: hres,
	}, nil
}

func makeRWOpPlan(rng *rand.Rand, tables []TableSpec, keys []int, nOps int, readOnly bool, crossKeyForce bool) []RWOp {
	plan := make([]RWOp, 0, nOps)
	if crossKeyForce && !readOnly {
		var k1, k2 int
		hasPair := false
		if len(tables) >= 2 {
			t1 := tables[0]
			t2 := tables[len(tables)-1]
			k1 = t1.Keys[rng.Intn(len(t1.Keys))]
			k2 = t2.Keys[rng.Intn(len(t2.Keys))]
			hasPair = true
		} else if len(keys) >= 2 {
			k1, k2 = keys[0], keys[len(keys)-1]
			hasPair = true
		}
		if hasPair {
			if rng.Intn(2) == 0 {
				k1, k2 = k2, k1
			}
			if rng.Intn(2) == 0 {
				plan = append(plan, RWOp{Kind: RWOpRead, Key: k1}, RWOp{Kind: RWOpWrite, Key: k2})
			} else {
				plan = append(plan, RWOp{Kind: RWOpWrite, Key: k1}, RWOp{Kind: RWOpWrite, Key: k2})
			}
		}
	}
	for len(plan) < nOps {
		k := keys[rng.Intn(len(keys))]
		if readOnly || rng.Intn(2) == 0 {
			plan = append(plan, RWOp{Kind: RWOpRead, Key: k})
		} else {
			plan = append(plan, RWOp{Kind: RWOpWrite, Key: k})
		}
	}
	return plan
}

func runOneRWTxn(
	ctx context.Context,
	conn *pgdiff.Client,
	keyTable map[int]string,
	iso string,
	tx *RWTxn,
	timeout time.Duration,
) (sqlState string, transportErr error) {
	beginSQL := "BEGIN"
	if iso != "" {
		beginSQL = "BEGIN ISOLATION LEVEL " + iso
	}
	res, err := execTimeout(ctx, conn, timeout, beginSQL)
	if err != nil {
		return "", err
	}
	if res.Err != nil {
		return res.Err.Code, nil
	}

	for i := range tx.Ops {
		op := &tx.Ops[i]
		table := keyTable[op.Key]
		switch op.Kind {
		case RWOpRead:
			q := fmt.Sprintf("SELECT val, ver FROM %s WHERE id = %d", table, op.Key)
			res, err := execTimeout(ctx, conn, timeout, q)
			if err != nil {
				return "", err
			}
			if res.Err != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return codeOrMsg(res.Err), nil
			}
			if len(res.Rows) == 0 {
				op.Value, op.Version, op.Observed = 0, 0, true
				continue
			}
			v, ver, perr := parseRWRow(res)
			if perr != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return "", fmt.Errorf("parse rw row on key %d: %w", op.Key, perr)
			}
			op.Value, op.Version, op.Observed = v, ver, true

		case RWOpWrite:
			qSel := fmt.Sprintf("SELECT val, ver FROM %s WHERE id = %d", table, op.Key)
			res, err := execTimeout(ctx, conn, timeout, qSel)
			if err != nil {
				return "", err
			}
			if res.Err != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return codeOrMsg(res.Err), nil
			}
			var prevVal, prevVer int
			if len(res.Rows) > 0 {
				var perr error
				prevVal, prevVer, perr = parseRWRow(res)
				if perr != nil {
					_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
					return "", fmt.Errorf("parse rw pre-read on key %d: %w", op.Key, perr)
				}
			}
			op.PrevValue = prevVal
			op.PrevVersion = prevVer
			op.Version = prevVer + 1
			op.Observed = true

			qUpd := fmt.Sprintf("UPDATE %s SET val = %d, ver = %d WHERE id = %d", table, op.Value, op.Version, op.Key)
			ures, err := execTimeout(ctx, conn, timeout, qUpd)
			if err != nil {
				return "", err
			}
			if ures.Err != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return codeOrMsg(ures.Err), nil
			}
		}
	}

	cres, err := execTimeout(ctx, conn, timeout, "COMMIT")
	if err != nil {
		return "", err
	}
	if cres.Err != nil {
		_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
		return codeOrMsg(cres.Err), nil
	}
	return "", nil
}

func parseRWRow(res pgdiff.QueryResult) (val, ver int, err error) {
	valStr := isolation.CellText(res, 0, 0)
	verStr := isolation.CellText(res, 0, 1)
	val, err = strconv.Atoi(valStr)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid val %q: %w", valStr, err)
	}
	ver, err = strconv.Atoi(verStr)
	if err != nil {
		return 0, 0, fmt.Errorf("invalid ver %q: %w", verStr, err)
	}
	return val, ver, nil
}

func readRWFinalStatesTables(ctx context.Context, admin *pgdiff.Client, tables []TableSpec, keys []int, timeout time.Duration) (map[int]RWFinalState, error) {
	out := make(map[int]RWFinalState, len(keys))
	for _, ts := range tables {
		var lastErr error
		ok := false
		for attempt := 0; attempt < 10; attempt++ {
			res, err := execTimeout(ctx, admin, timeout, fmt.Sprintf("SELECT id, val, ver FROM %s ORDER BY id", ts.Name))
			if err != nil {
				lastErr = err
				time.Sleep(50 * time.Millisecond)
				continue
			}
			if res.Err != nil {
				lastErr = res.Err
				time.Sleep(50 * time.Millisecond)
				continue
			}
			for _, row := range res.Rows {
				id, err := strconv.Atoi(string(row[0].Raw))
				if err != nil {
					return nil, fmt.Errorf("table %s parse id: %w", ts.Name, err)
				}
				val, err := strconv.Atoi(string(row[1].Raw))
				if err != nil {
					return nil, fmt.Errorf("table %s parse val for key %d: %w", ts.Name, id, err)
				}
				ver, err := strconv.Atoi(string(row[2].Raw))
				if err != nil {
					return nil, fmt.Errorf("table %s parse ver for key %d: %w", ts.Name, id, err)
				}
				out[id] = RWFinalState{Value: val, Version: ver}
			}
			ok = true
			break
		}
		if !ok {
			return nil, fmt.Errorf("table %s: %w", ts.Name, lastErr)
		}
	}
	return out, nil
}
