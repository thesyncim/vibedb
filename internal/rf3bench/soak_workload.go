package rf3bench

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	soakRecentTransferRingSize = 2048
	soakRecentAbortedRingSize  = 512
	soakHistBucketCount        = 96
)

var customerTiers = [...]string{"bronze", "silver", "gold", "platinum"}

// CustomerRecord is one row in the `customers` relation (indexed by `tier`).
type CustomerRecord struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Tier    string `json:"tier"`
	Version int64  `json:"version"`
}

// AccountRecord is one row in the `accounts` relation (indexed by `customer_id`).
type AccountRecord struct {
	ID         string `json:"id"`
	CustomerID string `json:"customer_id"`
	Balance    int64  `json:"balance"`
	Version    int64  `json:"version"`
}

// LedgerRecord is one immutable append-only row in the `ledger_entries` relation.
type LedgerRecord struct {
	ID          string `json:"id"`
	FromAccount string `json:"from_account"`
	ToAccount   string `json:"to_account"`
	Amount      int64  `json:"amount"`
	Seq         int64  `json:"seq"`
}

// TransferOp describes a bank-transfer transaction debiting FromAccount,
// crediting ToAccount, and appending an immutable LedgerRecord with TransferID.
type TransferOp struct {
	TransferID  string
	FromAccount string
	ToAccount   string
	Amount      int64
	Seq         int64
}

// TransferOutcome classifies the exact terminal status of ExecuteTransfer.
type TransferOutcome uint8

const (
	// TransferOutcomeUnknown means the RPC failed ambiguously (timeout/disconnect/failover);
	// the caller must reconcile against ledger_entries before counting commit vs abort.
	TransferOutcomeUnknown TransferOutcome = iota
	// TransferOutcomeCommitted means the transfer durably committed across all ranges.
	TransferOutcomeCommitted
	// TransferOutcomeAbortedConflict means a clean retriable conflict (e.g. SQLSTATE 40001 / intent conflict).
	TransferOutcomeAbortedConflict
	// TransferOutcomeAbortedInsufficientFunds means the source balance was below Amount.
	TransferOutcomeAbortedInsufficientFunds
	// TransferOutcomeAbortedTransient means a definite pre-commit abort due to fault/unavailable.
	TransferOutcomeAbortedTransient
)

// ConsistencySnapshot is a globally consistent snapshot of accounts, ledger rows,
// and pending intent counts returned by SoakCluster.SnapshotTotals.
type ConsistencySnapshot struct {
	Accounts       []AccountRecord
	LedgerEntries  []LedgerRecord
	PendingIntents int
	ActiveRanges   int
}

// InvariantResult records one conservation-of-money and data integrity audit.
type InvariantResult struct {
	Phase              string `json:"phase"`
	ElapsedMS          int64  `json:"elapsed_ms"`
	ActiveRanges       int    `json:"active_ranges"`
	AccountCount       int    `json:"account_count"`
	LedgerCount        int    `json:"ledger_count"`
	TotalBalance       int64  `json:"total_balance"`
	ExpectedBalance    int64  `json:"expected_balance"`
	MinBalance         int64  `json:"min_balance"`
	PendingIntents     int    `json:"pending_intents"`
	LedgerReconciled   bool   `json:"ledger_reconciled"`
	ZeroLostCommits    bool   `json:"zero_lost_commits"`
	ZeroPhantomCommits bool   `json:"zero_phantom_commits"`
	Passed             bool   `json:"passed"`
	Summary            string `json:"summary"`
}

// EvaluateConsistencySnapshot runs the complete zero-tolerance conservation-of-money
// and ledger-reconciliation check against snap. Exported for direct unit testing.
func EvaluateConsistencySnapshot(
	phase string,
	elapsedMS int64,
	snap ConsistencySnapshot,
	expectedAccounts int,
	initialBalance int64,
	recentCommitted []string,
	recentAborted []string,
) InvariantResult {
	expectedTotal := int64(expectedAccounts) * initialBalance
	res := InvariantResult{
		Phase:              phase,
		ElapsedMS:          elapsedMS,
		ActiveRanges:       snap.ActiveRanges,
		AccountCount:       len(snap.Accounts),
		LedgerCount:        len(snap.LedgerEntries),
		ExpectedBalance:    expectedTotal,
		PendingIntents:     snap.PendingIntents,
		LedgerReconciled:   true,
		ZeroLostCommits:    true,
		ZeroPhantomCommits: true,
	}

	var violations []string
	if len(snap.Accounts) != expectedAccounts {
		violations = append(violations, fmt.Sprintf("account count=%d want=%d", len(snap.Accounts), expectedAccounts))
	}

	seenAccounts := make(map[string]AccountRecord, len(snap.Accounts))
	var sum int64
	minBal := int64(math.MaxInt64)
	for _, acct := range snap.Accounts {
		if _, dup := seenAccounts[acct.ID]; dup {
			violations = append(violations, fmt.Sprintf("duplicate account %q across ranges", acct.ID))
		}
		seenAccounts[acct.ID] = acct
		sum += acct.Balance
		if acct.Balance < minBal {
			minBal = acct.Balance
		}
	}
	if len(snap.Accounts) == 0 {
		minBal = 0
	}
	res.TotalBalance = sum
	res.MinBalance = minBal

	if sum != expectedTotal {
		violations = append(violations, fmt.Sprintf("conservation violation: total_balance=%d want=%d (delta=%d)",
			sum, expectedTotal, sum-expectedTotal))
	}
	if minBal < 0 {
		violations = append(violations, fmt.Sprintf("negative balance detected: min_balance=%d", minBal))
	}
	if snap.PendingIntents != 0 {
		violations = append(violations, fmt.Sprintf("orphaned pending intents=%d", snap.PendingIntents))
	}

	// Reconcile immutable ledger entries against account balances.
	ledgerDeltas := make(map[string]int64, len(snap.Accounts))
	seenLedger := make(map[string]struct{}, len(snap.LedgerEntries))
	for _, entry := range snap.LedgerEntries {
		if _, dup := seenLedger[entry.ID]; dup {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("duplicate ledger entry %q", entry.ID))
			continue
		}
		seenLedger[entry.ID] = struct{}{}
		if entry.Amount <= 0 || entry.FromAccount == entry.ToAccount {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("corrupt ledger entry %q: from=%q to=%q amount=%d",
				entry.ID, entry.FromAccount, entry.ToAccount, entry.Amount))
			continue
		}
		ledgerDeltas[entry.FromAccount] -= entry.Amount
		ledgerDeltas[entry.ToAccount] += entry.Amount
	}

	for id, acct := range seenAccounts {
		wantBalance := initialBalance + ledgerDeltas[id]
		if acct.Balance != wantBalance {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("account %q balance=%d != initial(%d)+ledger_delta(%d)=%d",
				id, acct.Balance, initialBalance, ledgerDeltas[id], wantBalance))
			break // cap violation text length while preserving failure signal
		}
	}
	for id := range ledgerDeltas {
		if _, ok := seenAccounts[id]; !ok {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("ledger references missing account %q", id))
			break
		}
	}

	for _, id := range recentCommitted {
		if id == "" {
			continue
		}
		if _, ok := seenLedger[id]; !ok {
			res.ZeroLostCommits = false
			violations = append(violations, fmt.Sprintf("lost committed transfer %q missing from ledger", id))
			break
		}
	}
	for _, id := range recentAborted {
		if id == "" {
			continue
		}
		if _, ok := seenLedger[id]; ok {
			res.ZeroPhantomCommits = false
			violations = append(violations, fmt.Sprintf("phantom aborted transfer %q appeared in ledger", id))
			break
		}
	}

	if len(violations) == 0 {
		res.Passed = true
		res.Summary = fmt.Sprintf("OK accounts=%d total=%d ledger=%d min=%d ranges=%d",
			res.AccountCount, res.TotalBalance, res.LedgerCount, res.MinBalance, res.ActiveRanges)
	} else {
		res.Passed = false
		res.Summary = strings.Join(violations, "; ")
	}
	return res
}

// boundedLatencyHistogram records latencies in O(1) memory using logarithmic
// buckets from 10µs to >60s so multi-hour soaks never leak memory on samples.
type boundedLatencyHistogram struct {
	mu      sync.Mutex
	buckets [soakHistBucketCount]uint64
	count   uint64
	sumNS   uint64
	maxNS   uint64
}

var latencyBucketUpperNS [soakHistBucketCount]uint64

func init() {
	// Bucket 0: <= 10µs; each subsequent bucket grows by ~1.18x up to > 60s.
	val := float64(10_000) // 10 microseconds in ns
	for i := 0; i < soakHistBucketCount-1; i++ {
		latencyBucketUpperNS[i] = uint64(val)
		val *= 1.18
	}
	latencyBucketUpperNS[soakHistBucketCount-1] = math.MaxUint64
}

func (h *boundedLatencyHistogram) observe(d time.Duration) {
	ns := uint64(max(d.Nanoseconds(), 1))
	idx := sort.Search(soakHistBucketCount, func(i int) bool {
		return latencyBucketUpperNS[i] >= ns
	})
	if idx >= soakHistBucketCount {
		idx = soakHistBucketCount - 1
	}
	h.mu.Lock()
	h.buckets[idx]++
	h.count++
	h.sumNS += ns
	if ns > h.maxNS {
		h.maxNS = ns
	}
	h.mu.Unlock()
}

func (h *boundedLatencyHistogram) percentilesMS() (p50, p95, p99, maxMS float64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.count == 0 {
		return 0, 0, 0, 0
	}
	quantile := func(q float64) float64 {
		target := uint64(math.Ceil(float64(h.count) * q))
		if target == 0 {
			target = 1
		}
		var cum uint64
		for i := 0; i < soakHistBucketCount; i++ {
			cum += h.buckets[i]
			if cum >= target {
				upper := latencyBucketUpperNS[i]
				if upper == math.MaxUint64 {
					upper = h.maxNS
				}
				return float64(upper) / float64(time.Millisecond)
			}
		}
		return float64(h.maxNS) / float64(time.Millisecond)
	}
	return quantile(0.50), quantile(0.95), quantile(0.99), float64(h.maxNS) / float64(time.Millisecond)
}

type workloadTracker struct {
	config    SoakConfig
	customers []CustomerRecord
	accounts  []AccountRecord
	nextSeq   atomic.Int64

	totalOpsCount    atomic.Uint64
	committedTxCount atomic.Uint64
	abortedConflicts atomic.Uint64
	abortedTransient atomic.Uint64
	ambiguousChecked atomic.Uint64
	ambiguousCommit  atomic.Uint64
	ambiguousAbort   atomic.Uint64
	readYourWritesOK atomic.Uint64

	hist boundedLatencyHistogram

	mu              sync.Mutex
	opCounts        map[string]uint64
	errorCounts     map[string]uint64
	committedRing   [soakRecentTransferRingSize]string
	committedCursor int
	abortedRing     [soakRecentAbortedRingSize]string
	abortedCursor   int
}

func newWorkloadTracker(cfg SoakConfig, customers []CustomerRecord, accounts []AccountRecord) *workloadTracker {
	return &workloadTracker{
		config:      cfg,
		customers:   customers,
		accounts:    accounts,
		opCounts:    make(map[string]uint64, 8),
		errorCounts: make(map[string]uint64, 16),
	}
}

func (t *workloadTracker) totalOps() uint64 {
	return t.totalOpsCount.Load()
}

func (t *workloadTracker) recordOp(kind string, latency time.Duration) {
	t.totalOpsCount.Add(1)
	t.hist.observe(latency)
	t.mu.Lock()
	t.opCounts[kind]++
	t.mu.Unlock()
}

func (t *workloadTracker) recordError(category string) {
	t.mu.Lock()
	t.errorCounts[category]++
	t.mu.Unlock()
}

func (t *workloadTracker) recordCommittedTransfer(transferID string) {
	t.committedTxCount.Add(1)
	t.mu.Lock()
	t.committedRing[t.committedCursor%soakRecentTransferRingSize] = transferID
	t.committedCursor++
	t.mu.Unlock()
}

func (t *workloadTracker) recordAbortedTransfer(transferID string) {
	t.mu.Lock()
	t.abortedRing[t.abortedCursor%soakRecentAbortedRingSize] = transferID
	t.abortedCursor++
	t.mu.Unlock()
}

func (t *workloadTracker) snapshotRecentTransferIDs() (committed, aborted []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	cLen := min(t.committedCursor, soakRecentTransferRingSize)
	committed = make([]string, 0, cLen)
	for i := 0; i < cLen; i++ {
		if id := t.committedRing[i]; id != "" {
			committed = append(committed, id)
		}
	}
	aLen := min(t.abortedCursor, soakRecentAbortedRingSize)
	aborted = make([]string, 0, aLen)
	for i := 0; i < aLen; i++ {
		if id := t.abortedRing[i]; id != "" {
			aborted = append(aborted, id)
		}
	}
	return committed, aborted
}

func (t *workloadTracker) populateReport(report *SoakReport, elapsed time.Duration) {
	p50, p95, p99, maxMS := t.hist.percentilesMS()
	totalOps := t.totalOpsCount.Load()
	secs := elapsed.Seconds()
	if secs <= 0 {
		secs = 1e-6
	}
	report.TotalOps = totalOps
	report.CommittedTransfers = t.committedTxCount.Load()
	report.AbortedConflicts = t.abortedConflicts.Load()
	report.AbortedTransient = t.abortedTransient.Load()
	report.AmbiguousVerified = t.ambiguousChecked.Load()
	report.AmbiguousCommitted = t.ambiguousCommit.Load()
	report.AmbiguousAborted = t.ambiguousAbort.Load()
	report.ReadYourWritesChecks = t.readYourWritesOK.Load()
	report.ThroughputOpsPerSec = float64(totalOps) / secs
	report.LatencyP50MS = p50
	report.LatencyP95MS = p95
	report.LatencyP99MS = p99
	report.LatencyMaxMS = maxMS

	t.mu.Lock()
	for k, v := range t.opCounts {
		report.OpBreakdown[k] = v
	}
	for k, v := range t.errorCounts {
		report.ErrorBreakdown[k] = v
	}
	t.mu.Unlock()
}

func generateInitialDataset(rng *rand.Rand, cfg SoakConfig) ([]CustomerRecord, []AccountRecord) {
	customers := make([]CustomerRecord, cfg.Customers)
	for i := range customers {
		customers[i] = CustomerRecord{
			ID:      fmt.Sprintf("cust-%05d", i),
			Name:    fmt.Sprintf("Customer %05d", i),
			Tier:    customerTiers[rng.IntN(len(customerTiers))],
			Version: 1,
		}
	}
	accounts := make([]AccountRecord, cfg.Accounts)
	for i := range accounts {
		custIdx := i % len(customers)
		accounts[i] = AccountRecord{
			ID:         fmt.Sprintf("acct-%05d", i),
			CustomerID: customers[custIdx].ID,
			Balance:    cfg.InitialBalance,
			Version:    1,
		}
	}
	return customers, accounts
}

func (r *SoakRunner) runInvariantCheck(ctx context.Context, tracker *workloadTracker, phase string, started time.Time) InvariantResult {
	snap, err := r.cluster.SnapshotTotals(ctx)
	if err != nil {
		return InvariantResult{
			Phase:           phase,
			ElapsedMS:       time.Since(started).Milliseconds(),
			ActiveRanges:    r.cluster.RangeCount(),
			ExpectedBalance: r.config.ExpectedTotalBalance(),
			Passed:          false,
			Summary:         fmt.Sprintf("snapshot totals failed: %v", err),
		}
	}
	committed, aborted := tracker.snapshotRecentTransferIDs()
	return EvaluateConsistencySnapshot(
		phase,
		time.Since(started).Milliseconds(),
		snap,
		r.config.Accounts,
		r.config.InitialBalance,
		committed,
		aborted,
	)
}

func (r *SoakRunner) runWorker(ctx context.Context, workerID int, tracker *workloadTracker) {
	rng := newDeterministicRNG(r.config.Seed, uint64(workerID+1))
	numAccounts := len(tracker.accounts)
	numCustomers := len(tracker.customers)

	for ctx.Err() == nil {
		roll := rng.IntN(100)
		switch {
		case roll < 45:
			r.execWorkerTransfer(ctx, workerID, rng, numAccounts, tracker)
		case roll < 65:
			r.execWorkerPointRead(ctx, rng, numAccounts, tracker)
		case roll < 80:
			r.execWorkerSecondaryIndexRead(ctx, rng, numCustomers, tracker)
		case roll < 90:
			r.execWorkerRangeScan(ctx, rng, tracker)
		default:
			r.execWorkerBatchCustomerUpdate(ctx, rng, numCustomers, tracker)
		}
	}
}

func (r *SoakRunner) execWorkerTransfer(
	ctx context.Context,
	workerID int,
	rng *rand.Rand,
	numAccounts int,
	tracker *workloadTracker,
) {
	fromIdx := rng.IntN(numAccounts)
	toIdx := rng.IntN(numAccounts - 1)
	if toIdx >= fromIdx {
		toIdx++
	}
	seq := tracker.nextSeq.Add(1)
	op := TransferOp{
		TransferID:  fmt.Sprintf("tx-w%02d-%09d", workerID, seq),
		FromAccount: tracker.accounts[fromIdx].ID,
		ToAccount:   tracker.accounts[toIdx].ID,
		Amount:      int64(1 + rng.IntN(250)),
		Seq:         seq,
	}

	opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	started := time.Now()
	outcome, err := r.cluster.ExecuteTransfer(opCtx, op)
	latency := time.Since(started)
	cancel()

	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	tracker.recordOp("transfer", latency)

	switch outcome {
	case TransferOutcomeCommitted:
		tracker.recordCommittedTransfer(op.TransferID)
		// Immediately perform a linearizable read-your-writes check on the receiver account.
		if rng.IntN(4) == 0 && ctx.Err() == nil {
			ryCtx, ryCancel := context.WithTimeout(ctx, 3*time.Second)
			acct, found, ryErr := r.cluster.PointReadAccount(ryCtx, op.ToAccount)
			ryCancel()
			if ryErr == nil && found && acct.Balance >= 0 {
				tracker.readYourWritesOK.Add(1)
			}
		}
	case TransferOutcomeAbortedConflict:
		tracker.abortedConflicts.Add(1)
		tracker.recordError("conflict_40001")
		tracker.recordAbortedTransfer(op.TransferID)
	case TransferOutcomeAbortedInsufficientFunds:
		tracker.recordError("insufficient_funds")
		tracker.recordAbortedTransfer(op.TransferID)
	case TransferOutcomeAbortedTransient:
		tracker.abortedTransient.Add(1)
		tracker.recordError(classifySoakError(err))
		tracker.recordAbortedTransfer(op.TransferID)
	default:
		// Ambiguous outcome during failover/crash/timeout: reconcile via immutable ledger_entries.
		tracker.ambiguousChecked.Add(1)
		tracker.recordError("ambiguous_" + classifySoakError(err))
		r.reconcileAmbiguousTransfer(ctx, op.TransferID, tracker)
	}
}

func (r *SoakRunner) reconcileAmbiguousTransfer(ctx context.Context, transferID string, tracker *workloadTracker) {
	// Use a bounded background reconciliation budget even if soakCtx just expired
	// so recently ambiguous writes are cleanly classified before final audit.
	checkCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(r.config.RecoveryTimeout, 5*time.Second))
	defer cancel()
	for attempt := 0; attempt < 5; attempt++ {
		committed, err := r.cluster.CheckLedgerCommitted(checkCtx, transferID)
		if err == nil {
			if committed {
				tracker.ambiguousCommit.Add(1)
				tracker.recordCommittedTransfer(transferID)
			} else {
				tracker.ambiguousAbort.Add(1)
				tracker.recordAbortedTransfer(transferID)
			}
			return
		}
		select {
		case <-checkCtx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (r *SoakRunner) execWorkerPointRead(ctx context.Context, rng *rand.Rand, numAccounts int, tracker *workloadTracker) {
	acctID := tracker.accounts[rng.IntN(numAccounts)].ID
	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	started := time.Now()
	acct, found, err := r.cluster.PointReadAccount(opCtx, acctID)
	latency := time.Since(started)
	cancel()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	tracker.recordOp("point_read", latency)
	if err != nil {
		tracker.recordError("point_read_" + classifySoakError(err))
		return
	}
	if !found || acct.Balance < 0 {
		tracker.recordError("point_read_anomaly")
	}
}

func (r *SoakRunner) execWorkerSecondaryIndexRead(ctx context.Context, rng *rand.Rand, numCustomers int, tracker *workloadTracker) {
	opCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	started := time.Now()
	var err error
	if rng.IntN(2) == 0 {
		custID := tracker.customers[rng.IntN(numCustomers)].ID
		_, err = r.cluster.SecondaryIndexReadAccountsByCustomer(opCtx, custID)
	} else {
		tier := customerTiers[rng.IntN(len(customerTiers))]
		_, err = r.cluster.SecondaryIndexReadCustomersByTier(opCtx, tier)
	}
	latency := time.Since(started)
	cancel()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	tracker.recordOp("secondary_index_read", latency)
	if err != nil {
		tracker.recordError("secondary_index_" + classifySoakError(err))
	}
}

func (r *SoakRunner) execWorkerRangeScan(ctx context.Context, rng *rand.Rand, tracker *workloadTracker) {
	limit := 8 + rng.IntN(24)
	opCtx, cancel := context.WithTimeout(ctx, 4*time.Second)
	started := time.Now()
	_, err := r.cluster.RangeScanAccounts(opCtx, limit)
	latency := time.Since(started)
	cancel()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	tracker.recordOp("range_scan", latency)
	if err != nil {
		tracker.recordError("range_scan_" + classifySoakError(err))
	}
}

func (r *SoakRunner) execWorkerBatchCustomerUpdate(ctx context.Context, rng *rand.Rand, numCustomers int, tracker *workloadTracker) {
	batchSize := min(2+rng.IntN(3), numCustomers)
	seen := make(map[int]struct{}, batchSize)
	batch := make([]CustomerRecord, 0, batchSize)
	for len(batch) < batchSize {
		idx := rng.IntN(numCustomers)
		if _, dup := seen[idx]; dup {
			continue
		}
		seen[idx] = struct{}{}
		base := tracker.customers[idx]
		batch = append(batch, CustomerRecord{
			ID:      base.ID,
			Name:    base.Name,
			Tier:    customerTiers[rng.IntN(len(customerTiers))],
			Version: tracker.nextSeq.Add(1),
		})
	}
	opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	started := time.Now()
	err := r.cluster.BatchUpsertCustomers(opCtx, batch)
	latency := time.Since(started)
	cancel()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	tracker.recordOp("batch_customer_update", latency)
	if err != nil {
		tracker.recordError("batch_update_" + classifySoakError(err))
	}
}

func classifySoakError(err error) string {
	if err == nil {
		return "none"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	if errors.Is(err, context.Canceled) {
		return "canceled"
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "40001") || strings.Contains(msg, "conflict") || strings.Contains(msg, "intent"):
		return "conflict"
	case strings.Contains(msg, "not leader") || strings.Contains(msg, "leader") || strings.Contains(msg, "fence"):
		return "leader_change"
	case strings.Contains(msg, "eof") || strings.Contains(msg, "closed") || strings.Contains(msg, "refused") || strings.Contains(msg, "isolated"):
		return "transport"
	case strings.Contains(msg, "stale") || strings.Contains(msg, "generation"):
		return "topology_refresh"
	default:
		return "other"
	}
}
