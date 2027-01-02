package elle

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/integration/pgcompat/isolation"
	"github.com/thesyncim/vibedb/integration/pgcompat/pgdiff"
)

// TableSpec describes a physical table backing a subset of logical keys.
type TableSpec struct {
	Name  string
	Using string // Empty for default document/heap table, or e.g. "columnar".
	Keys  []int
}

// WorkloadConfig controls a concurrent black-box Elle list-append run over pgwire.
type WorkloadConfig struct {
	Target          isolation.Target
	Table           string
	TableUsing      string      // Optional storage access method for Table (e.g. "columnar").
	Tables          []TableSpec // Optional multi-table layout (e.g. mixed document + columnar).
	Isolation       string      // "READ COMMITTED", "REPEATABLE READ", or "SERIALIZABLE"
	Keys            []int
	Clients         int
	TxnsPerClient   int
	MinOps          int
	MaxOps          int
	MaxRetries      int
	Seed            int64
	ReadOnlyRatio   float64
	CrossKeyForce   bool // When true and len(Keys)>=2, every read-write txn touches at least Keys[0] and Keys[len-1] (or first and last table).
	SkipCreateTable bool // When true, assumes table(s) already exist (e.g., pre-created RF3 shard table).
	Timeout         time.Duration
	FaultInjectHook func(ctx context.Context, committedSoFar *atomic.Int64) error
	AllowUnknown    bool // When true (e.g., during leader failover), transport errors record OutcomeUnknown.
}

func resolveTables(table, using string, keys []int, tables []TableSpec) ([]TableSpec, []int, map[int]string, error) {
	if len(tables) == 0 {
		if len(keys) == 0 {
			keys = []int{1, 2, 3, 4}
		}
		tables = []TableSpec{{Name: table, Using: using, Keys: keys}}
	}
	keyTable := make(map[int]string)
	var allKeys []int
	for _, ts := range tables {
		if ts.Name == "" {
			return nil, nil, nil, fmt.Errorf("table spec has empty name")
		}
		if len(ts.Keys) == 0 {
			return nil, nil, nil, fmt.Errorf("table %s has no keys", ts.Name)
		}
		for _, k := range ts.Keys {
			if prev, dup := keyTable[k]; dup {
				return nil, nil, nil, fmt.Errorf("key %d assigned to both %s and %s", k, prev, ts.Name)
			}
			keyTable[k] = ts.Name
			allKeys = append(allKeys, k)
		}
	}
	return tables, allKeys, keyTable, nil
}

// RunStats records exact retry and abort accounting for a workload run.
type RunStats struct {
	Committed          int
	Aborted40001       int
	Aborted40P01       int
	AbortedOther       int
	Unknown            int
	Retries            int
	MaxRetriesExceeded int
	Duration           time.Duration
}

// WorkloadReport bundles the recorded history, retry statistics, and Elle analysis.
type WorkloadReport struct {
	Target      string
	Isolation   string
	Stats       RunStats
	History     []Txn
	FinalStates map[int][]int
	Check       CheckResult
}

// RunListAppend executes a deterministic multi-client Elle list-append workload
// against cfg.Target over real PostgreSQL v3 wire connections, collects the
// complete transaction history (including aborted transactions for G1a checks)
// plus a post-quiescence final snapshot, and runs CheckListAppend.
func RunListAppend(ctx context.Context, cfg WorkloadConfig) (WorkloadReport, error) {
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
		cfg.MaxRetries = 12
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	if len(cfg.Keys) == 0 {
		cfg.Keys = []int{1, 2, 3, 4}
	}

	tables, allKeys, keyTable, err := resolveTables(cfg.Table, cfg.TableUsing, cfg.Keys, cfg.Tables)
	if err != nil {
		return WorkloadReport{}, err
	}
	cfg.Keys = allKeys

	admin, err := dialWithRetry(ctx, cfg.Target.DSN, cfg.Timeout)
	if err != nil {
		return WorkloadReport{}, fmt.Errorf("dial admin (%s): %w", cfg.Target.Name, err)
	}
	defer admin.Close()

	// Create and seed the list-append table(s) using TEXT comma-separated encoding,
	// which executes identically on VibeDB (document, columnar, RF3) and PostgreSQL 18.6.
	if !cfg.SkipCreateTable {
		for _, ts := range tables {
			ddl := fmt.Sprintf("CREATE TABLE %s (id INTEGER PRIMARY KEY, vals TEXT NOT NULL)", ts.Name)
			if ts.Using != "" {
				ddl += " USING " + ts.Using
			}
			if err := execMustOK(ctx, admin, cfg.Timeout, ddl); err != nil {
				return WorkloadReport{}, fmt.Errorf("create table %s: %w", ts.Name, err)
			}
		}
	}
	for _, ts := range tables {
		for _, k := range ts.Keys {
			if cfg.SkipCreateTable {
				_, _ = execTimeout(ctx, admin, cfg.Timeout, fmt.Sprintf("DELETE FROM %s WHERE id = %d", ts.Name, k))
			}
			if err := execMustOK(ctx, admin, cfg.Timeout, fmt.Sprintf("INSERT INTO %s (id, vals) VALUES (%d, '')", ts.Name, k)); err != nil {
				return WorkloadReport{}, fmt.Errorf("seed key %d in %s: %w", k, ts.Name, err)
			}
		}
	}

	var (
		txnIDSeq   atomic.Uint64
		appendSeq  atomic.Int64
		commitCnt  atomic.Int64
		mu         sync.Mutex
		history    []Txn
		stats      RunStats
		startClock = time.Now()
	)

	faultDone := make(chan error, 1)
	faultCtx, cancelFault := context.WithCancel(ctx)
	if cfg.FaultInjectHook != nil {
		go func() {
			faultDone <- cfg.FaultInjectHook(faultCtx, &commitCnt)
		}()
	} else {
		faultDone <- nil
	}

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
				plan := makeOpPlanTables(rng, tables, cfg.Keys, nOps, readOnly, cfg.CrossKeyForce)

				committed := false
				for attempt := 0; attempt <= cfg.MaxRetries; attempt++ {
					if attempt > 0 {
						mu.Lock()
						stats.Retries++
						mu.Unlock()
					}
					// Assign fresh unique values on every attempt so G1a detects
					// any leaked write from a failed earlier attempt.
					attemptOps := make([]Op, len(plan))
					for j, p := range plan {
						if p.Kind == OpAppend {
							attemptOps[j] = Op{Kind: OpAppend, Key: p.Key, Value: int(appendSeq.Add(1))}
						} else {
							attemptOps[j] = Op{Kind: OpRead, Key: p.Key}
						}
					}

					tx := Txn{
						ID:        txnIDSeq.Add(1),
						Client:    clientID,
						Isolation: cfg.Isolation,
						StartNS:   time.Now().UnixNano(),
						Ops:       attemptOps,
					}

					errCode, transportErr := runOneListTxn(ctx, conn, keyTable, cfg.Isolation, &tx, cfg.Timeout)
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
						commitCnt.Add(1)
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

					// Best-effort rollback in case server left connection in aborted txn state.
					_, _ = execTimeout(ctx, conn, cfg.Timeout, "ROLLBACK")

					if errCode == "40001" || errCode == "40P01" || (cfg.AllowUnknown && (errCode == "57P01" || errCode == "08006" || errCode == "40003")) {
						// Small jittered backoff to avoid livelock.
						sleep := time.Duration(2+rng.Intn(10*(attempt+1))) * time.Millisecond
						if sleep > 50*time.Millisecond {
							sleep = 50 * time.Millisecond
						}
						time.Sleep(sleep)
						continue
					}
					// Non-retryable SQL error; stop retrying this logical txn.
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
	cancelFault()
	faultErr := <-faultDone
	stats.Duration = time.Since(startClock)

	for _, werr := range workerErrs {
		if werr != nil {
			return WorkloadReport{Target: cfg.Target.Name, Isolation: cfg.Isolation, Stats: stats}, werr
		}
	}
	if faultErr != nil {
		return WorkloadReport{Target: cfg.Target.Name, Isolation: cfg.Isolation, Stats: stats}, fmt.Errorf("fault hook: %w", faultErr)
	}

	finalStates, err := readFinalStatesTables(ctx, admin, tables, cfg.Keys, cfg.Timeout)
	if err != nil {
		return WorkloadReport{Target: cfg.Target.Name, Isolation: cfg.Isolation, Stats: stats}, fmt.Errorf("read final states: %w", err)
	}

	check := CheckListAppend(history, finalStates)
	return WorkloadReport{
		Target:      cfg.Target.Name,
		Isolation:   cfg.Isolation,
		Stats:       stats,
		History:     history,
		FinalStates: finalStates,
		Check:       check,
	}, nil
}

func makeOpPlanTables(rng *rand.Rand, tables []TableSpec, keys []int, nOps int, readOnly bool, crossKeyForce bool) []Op {
	plan := make([]Op, 0, nOps)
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
				plan = append(plan, Op{Kind: OpRead, Key: k1}, Op{Kind: OpAppend, Key: k2})
			} else {
				plan = append(plan, Op{Kind: OpAppend, Key: k1}, Op{Kind: OpAppend, Key: k2})
			}
		}
	}
	for len(plan) < nOps {
		k := keys[rng.Intn(len(keys))]
		if readOnly || rng.Intn(2) == 0 {
			plan = append(plan, Op{Kind: OpRead, Key: k})
		} else {
			plan = append(plan, Op{Kind: OpAppend, Key: k})
		}
	}
	return plan
}

func runOneListTxn(
	ctx context.Context,
	conn *pgdiff.Client,
	keyTable map[int]string,
	iso string,
	tx *Txn,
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
		case OpRead:
			q := fmt.Sprintf("SELECT vals FROM %s WHERE id = %d", table, op.Key)
			res, err := execTimeout(ctx, conn, timeout, q)
			if err != nil {
				return "", err
			}
			if res.Err != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return codeOrMsg(res.Err), nil
			}
			if len(res.Rows) == 0 {
				op.List = nil
				op.Observed = true
				continue
			}
			parsed, perr := parseList(isolation.CellText(res, 0, 0))
			if perr != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return "", fmt.Errorf("parse list on key %d: %w", op.Key, perr)
			}
			op.List = parsed
			op.Observed = true

		case OpAppend:
			// Read current value then update (exercising both read and write conflict sets).
			// Use a single conditional UPDATE when possible? No: explicit SELECT + UPDATE
			// catches both missing rw tracking and lost updates cleanly across RC/RR/SSI.
			qSel := fmt.Sprintf("SELECT vals FROM %s WHERE id = %d", table, op.Key)
			res, err := execTimeout(ctx, conn, timeout, qSel)
			if err != nil {
				return "", err
			}
			if res.Err != nil {
				_, _ = execTimeout(ctx, conn, timeout, "ROLLBACK")
				return codeOrMsg(res.Err), nil
			}
			cur := ""
			if len(res.Rows) > 0 {
				cur = decodeTextCell(isolation.CellText(res, 0, 0))
			}
			next := strconv.Itoa(op.Value)
			if cur != "" && cur != "NULL" {
				next = cur + "," + next
			}
			qUpd := fmt.Sprintf("UPDATE %s SET vals = '%s' WHERE id = %d", table, next, op.Key)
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

func readFinalStatesTables(ctx context.Context, admin *pgdiff.Client, tables []TableSpec, keys []int, timeout time.Duration) (map[int][]int, error) {
	out := make(map[int][]int, len(keys))
	for _, ts := range tables {
		part, err := readFinalStates(ctx, admin, ts.Name, ts.Keys, timeout)
		if err != nil {
			return nil, fmt.Errorf("table %s: %w", ts.Name, err)
		}
		for k, v := range part {
			out[k] = v
		}
	}
	return out, nil
}

func readFinalStates(ctx context.Context, admin *pgdiff.Client, table string, keys []int, timeout time.Duration) (map[int][]int, error) {
	out := make(map[int][]int, len(keys))
	var lastErr error
	for attempt := 0; attempt < 10; attempt++ {
		res, err := execTimeout(ctx, admin, timeout, fmt.Sprintf("SELECT id, vals FROM %s ORDER BY id", table))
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
			idStr := string(row[0].Raw)
			id, err := strconv.Atoi(idStr)
			if err != nil {
				return nil, fmt.Errorf("parse id %q: %w", idStr, err)
			}
			vals := ""
			if !row[1].Null {
				vals = string(row[1].Raw)
			}
			parsed, err := parseList(vals)
			if err != nil {
				return nil, fmt.Errorf("parse final list for key %d: %w", id, err)
			}
			out[id] = parsed
		}
		return out, nil
	}
	return nil, lastErr
}

func decodeTextCell(s string) string {
	if s == "NULL" {
		return ""
	}
	return s
}

func parseList(s string) ([]int, error) {
	s = strings.TrimSpace(decodeTextCell(strings.TrimSpace(s)))
	if s == "" || s == "NULL" {
		return nil, nil
	}
	parts := strings.Split(s, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("invalid list element %q in %q: %w", p, s, err)
		}
		out = append(out, v)
	}
	return out, nil
}

func dialWithRetry(ctx context.Context, dsn string, timeout time.Duration) (*pgdiff.Client, error) {
	var lastErr error
	for attempt := 0; attempt < 5; attempt++ {
		dctx, cancel := context.WithTimeout(ctx, timeout)
		c, err := pgdiff.Dial(dctx, dsn)
		cancel()
		if err == nil {
			return c, nil
		}
		lastErr = err
		time.Sleep(25 * time.Millisecond)
	}
	return nil, lastErr
}

func execTimeout(ctx context.Context, c *pgdiff.Client, timeout time.Duration, sql string) (pgdiff.QueryResult, error) {
	ectx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return c.Exec(ectx, sql)
}

func execMustOK(ctx context.Context, c *pgdiff.Client, timeout time.Duration, sql string) error {
	res, err := execTimeout(ctx, c, timeout, sql)
	if err != nil {
		return err
	}
	if res.Err != nil {
		return res.Err
	}
	return nil
}

func codeOrMsg(e *pgdiff.PGError) string {
	if e == nil {
		return ""
	}
	if e.Code != "" {
		return e.Code
	}
	return e.Message
}
