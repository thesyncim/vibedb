package rf3bench

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thesyncim/vibedb/internal/resourceguard"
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
	// TransferOutcomeAbortedDiskFull means a clean retryable SQLSTATE 53100 (ErrDiskHardReserve)
	// pre-commit rejection under ENOSPC disk pressure.
	TransferOutcomeAbortedDiskFull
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
	// Unobserved marks a check that could not read the cluster within its
	// recovery budget. It fails the soak as a liveness failure, never as a
	// data or conservation violation, which only an observed snapshot can show.
	Unobserved bool   `json:"unobserved"`
	Summary    string `json:"summary"`
}

// invariantCheckScratch retains bounded reusable maps and slices across periodic
// conservation-of-money checks so the soak harness itself does not generate GC
// noise that distorts heap measurements.
type invariantCheckScratch struct {
	seenAccounts map[string]AccountRecord
	ledgerDeltas map[string]int64
	seenLedger   map[string]struct{}
	committedIDs []string
	abortedIDs   []string
	violations   []string
}

func newInvariantCheckScratch(expectedAccounts int) invariantCheckScratch {
	n := max(expectedAccounts, 16)
	return invariantCheckScratch{
		seenAccounts: make(map[string]AccountRecord, n),
		ledgerDeltas: make(map[string]int64, n),
		seenLedger:   make(map[string]struct{}, n*4),
		committedIDs: make([]string, 0, soakRecentTransferRingSize),
		abortedIDs:   make([]string, 0, soakRecentAbortedRingSize),
		violations:   make([]string, 0, 8),
	}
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
	scratch := newInvariantCheckScratch(max(len(snap.Accounts), expectedAccounts))
	res, _ := evaluateConsistencySnapshotWithScratch(
		phase,
		elapsedMS,
		snap,
		expectedAccounts,
		initialBalance,
		recentCommitted,
		recentAborted,
		&scratch,
	)
	return res
}

func evaluateConsistencySnapshotWithScratch(
	phase string,
	elapsedMS int64,
	snap ConsistencySnapshot,
	expectedAccounts int,
	initialBalance int64,
	recentCommitted []string,
	recentAborted []string,
	scratch *invariantCheckScratch,
) (InvariantResult, uint64) {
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

	clear(scratch.seenAccounts)
	clear(scratch.ledgerDeltas)
	clear(scratch.seenLedger)
	violations := scratch.violations[:0]

	if len(snap.Accounts) != expectedAccounts {
		violations = append(violations, fmt.Sprintf("account count=%d want=%d", len(snap.Accounts), expectedAccounts))
	}

	var sum int64
	var logicalBytes uint64
	minBal := int64(math.MaxInt64)
	for _, acct := range snap.Accounts {
		if _, dup := scratch.seenAccounts[acct.ID]; dup {
			violations = append(violations, fmt.Sprintf("duplicate account %q across ranges", acct.ID))
		}
		scratch.seenAccounts[acct.ID] = acct
		sum += acct.Balance
		if acct.Balance < minBal {
			minBal = acct.Balance
		}
		logicalBytes += estimateAccountLogicalBytes(acct)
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
	for _, entry := range snap.LedgerEntries {
		if _, dup := scratch.seenLedger[entry.ID]; dup {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("duplicate ledger entry %q", entry.ID))
			continue
		}
		scratch.seenLedger[entry.ID] = struct{}{}
		logicalBytes += estimateLedgerLogicalBytes(entry)
		if entry.Amount <= 0 || entry.FromAccount == entry.ToAccount {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("corrupt ledger entry %q: from=%q to=%q amount=%d",
				entry.ID, entry.FromAccount, entry.ToAccount, entry.Amount))
			continue
		}
		scratch.ledgerDeltas[entry.FromAccount] -= entry.Amount
		scratch.ledgerDeltas[entry.ToAccount] += entry.Amount
	}

	for id, acct := range scratch.seenAccounts {
		wantBalance := initialBalance + scratch.ledgerDeltas[id]
		if acct.Balance != wantBalance {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("account %q balance=%d != initial(%d)+ledger_delta(%d)=%d",
				id, acct.Balance, initialBalance, scratch.ledgerDeltas[id], wantBalance))
			break // cap violation text length while preserving failure signal
		}
	}
	for id := range scratch.ledgerDeltas {
		if _, ok := scratch.seenAccounts[id]; !ok {
			res.LedgerReconciled = false
			violations = append(violations, fmt.Sprintf("ledger references missing account %q", id))
			break
		}
	}

	for _, id := range recentCommitted {
		if id == "" {
			continue
		}
		if _, ok := scratch.seenLedger[id]; !ok {
			res.ZeroLostCommits = false
			violations = append(violations, fmt.Sprintf("lost committed transfer %q missing from ledger", id))
			break
		}
	}
	for _, id := range recentAborted {
		if id == "" {
			continue
		}
		if _, ok := scratch.seenLedger[id]; ok {
			res.ZeroPhantomCommits = false
			violations = append(violations, fmt.Sprintf("phantom aborted transfer %q appeared in ledger", id))
			break
		}
	}

	scratch.violations = violations
	if len(violations) == 0 {
		res.Passed = true
		res.Summary = fmt.Sprintf("OK accounts=%d total=%d ledger=%d min=%d ranges=%d",
			res.AccountCount, res.TotalBalance, res.LedgerCount, res.MinBalance, res.ActiveRanges)
	} else {
		res.Passed = false
		res.Summary = strings.Join(violations, "; ")
	}
	return res, logicalBytes
}

func estimateCustomerLogicalBytes(c CustomerRecord) uint64 {
	// {"id":"...","name":"...","tier":"...","version":123}
	return uint64(len(c.ID) + len(c.Name) + len(c.Tier) + 48)
}

func estimateAccountLogicalBytes(a AccountRecord) uint64 {
	// {"id":"...","customer_id":"...","balance":10000,"version":1}
	return uint64(len(a.ID) + len(a.CustomerID) + 56)
}

func estimateLedgerLogicalBytes(l LedgerRecord) uint64 {
	// {"id":"...","from_account":"...","to_account":"...","amount":100,"seq":1}
	return uint64(len(l.ID) + len(l.FromAccount) + len(l.ToAccount) + 64)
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
	lo, hi := 0, soakHistBucketCount-1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if latencyBucketUpperNS[mid] < ns {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	idx := lo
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

type soakOpKind uint8

const (
	soakOpTransfer soakOpKind = iota
	soakOpPointRead
	soakOpSecondaryIndexRead
	soakOpRangeScan
	soakOpBatchCustomerUpdate
	soakOpKindCount
)

var soakOpNames = [soakOpKindCount]string{
	soakOpTransfer:            "transfer",
	soakOpPointRead:           "point_read",
	soakOpSecondaryIndexRead:  "secondary_index_read",
	soakOpRangeScan:           "range_scan",
	soakOpBatchCustomerUpdate: "batch_customer_update",
}

type workloadTracker struct {
	config                SoakConfig
	customers             []CustomerRecord
	accounts              []AccountRecord
	customerLogicalBytes  uint64
	nextSeq               atomic.Int64
	totalOpsCount         atomic.Uint64
	opCounts              [soakOpKindCount]atomic.Uint64
	committedTxCount      atomic.Uint64
	abortedConflicts      atomic.Uint64
	abortedTransient      atomic.Uint64
	diskFullRejections    atomic.Uint64
	ambiguousChecked      atomic.Uint64
	ambiguousCommit       atomic.Uint64
	ambiguousAbort        atomic.Uint64
	readYourWritesOK      atomic.Uint64
	logicalDataBytesCount atomic.Uint64

	hist boundedLatencyHistogram

	mu              sync.Mutex
	errorCounts     map[string]uint64
	unknownErrors   map[string]string // first text of each category no fault explains
	committedRing   [soakRecentTransferRingSize]string
	committedCursor int
	abortedRing     [soakRecentAbortedRingSize]string
	abortedCursor   int
}

func newWorkloadTracker(cfg SoakConfig, customers []CustomerRecord, accounts []AccountRecord) *workloadTracker {
	var custBytes, acctBytes uint64
	for _, c := range customers {
		custBytes += estimateCustomerLogicalBytes(c)
	}
	for _, a := range accounts {
		acctBytes += estimateAccountLogicalBytes(a)
	}
	t := &workloadTracker{
		config:               cfg,
		customers:            customers,
		accounts:             accounts,
		customerLogicalBytes: custBytes,
		errorCounts:          make(map[string]uint64, 24),
		unknownErrors:        make(map[string]string),
	}
	t.logicalDataBytesCount.Store(custBytes + acctBytes)
	return t
}

func (t *workloadTracker) totalOps() uint64 {
	return t.totalOpsCount.Load()
}

func (t *workloadTracker) logicalDataBytes() uint64 {
	return t.logicalDataBytesCount.Load()
}

func (t *workloadTracker) setSnapshotLogicalBytes(accountsAndLedgerBytes uint64) {
	total := t.customerLogicalBytes + accountsAndLedgerBytes
	if total > 0 {
		t.logicalDataBytesCount.Store(total)
	}
}

func (t *workloadTracker) recordOp(kind soakOpKind, latency time.Duration) {
	t.totalOpsCount.Add(1)
	if kind < soakOpKindCount {
		t.opCounts[kind].Add(1)
	}
	t.hist.observe(latency)
}

func (t *workloadTracker) recordError(category string) {
	t.mu.Lock()
	t.errorCounts[category]++
	t.mu.Unlock()
}

// recordFailure counts err and keeps the first text of every category that the
// injected faults and write conflicts do not explain. Those fail the soak.
func (t *workloadTracker) recordFailure(category string, err error) {
	t.recordError(category)
	if classifySoakErrorKind(err) == errClassOther {
		t.recordUnknown(category, err.Error())
	}
}

func (t *workloadTracker) recordUnknown(category, text string) {
	t.mu.Lock()
	if _, ok := t.unknownErrors[category]; !ok {
		t.unknownErrors[category] = text
	}
	t.mu.Unlock()
}

// unknownFailures describes every unexplained category, in name order.
func (t *workloadTracker) unknownFailures() []string {
	t.mu.Lock()
	defer t.mu.Unlock()
	out := make([]string, 0, len(t.unknownErrors))
	for category, text := range t.unknownErrors {
		out = append(out, fmt.Sprintf("%d operations failed as %s, first: %s", t.errorCounts[category], category, text))
	}
	slices.Sort(out)
	return out
}

func (t *workloadTracker) recordCommittedTransfer(transferID string) {
	t.committedTxCount.Add(1)
	// Account balances update in-place; each committed transfer appends one
	// immutable ledger row (~100 bytes logical payload).
	t.logicalDataBytesCount.Add(uint64(len(transferID) + 84))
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

func (t *workloadTracker) snapshotRecentTransferIDsInto(committedDst, abortedDst []string) (committed, aborted []string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	cLen := min(t.committedCursor, soakRecentTransferRingSize)
	committed = committedDst[:0]
	for i := 0; i < cLen; i++ {
		if id := t.committedRing[i]; id != "" {
			committed = append(committed, id)
		}
	}
	aLen := min(t.abortedCursor, soakRecentAbortedRingSize)
	aborted = abortedDst[:0]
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
	report.AbortedDiskFull = t.diskFullRejections.Load()
	report.AmbiguousVerified = t.ambiguousChecked.Load()
	report.AmbiguousCommitted = t.ambiguousCommit.Load()
	report.AmbiguousAborted = t.ambiguousAbort.Load()
	report.ReadYourWritesChecks = t.readYourWritesOK.Load()
	report.ThroughputOpsPerSec = float64(totalOps) / secs
	report.LatencyP50MS = p50
	report.LatencyP95MS = p95
	report.LatencyP99MS = p99
	report.LatencyMaxMS = maxMS

	for kind := soakOpKind(0); kind < soakOpKindCount; kind++ {
		if count := t.opCounts[kind].Load(); count > 0 {
			report.OpBreakdown[soakOpNames[kind]] = count
		}
	}
	t.mu.Lock()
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

func (r *SoakRunner) runInvariantCheck(
	ctx context.Context,
	tracker *workloadTracker,
	scratch *invariantCheckScratch,
	phase string,
	started time.Time,
) InvariantResult {
	snap, err := r.cluster.SnapshotTotals(ctx)
	if err != nil {
		return InvariantResult{
			Phase:           phase,
			ElapsedMS:       time.Since(started).Milliseconds(),
			ActiveRanges:    r.cluster.RangeCount(),
			ExpectedBalance: r.config.ExpectedTotalBalance(),
			Passed:          false,
			Unobserved:      true,
			Summary:         fmt.Sprintf("snapshot totals unobservable: %v", err),
		}
	}
	committed, aborted := tracker.snapshotRecentTransferIDsInto(scratch.committedIDs, scratch.abortedIDs)
	scratch.committedIDs = committed
	scratch.abortedIDs = aborted
	res, accountsAndLedgerBytes := evaluateConsistencySnapshotWithScratch(
		phase,
		time.Since(started).Milliseconds(),
		snap,
		r.config.Accounts,
		r.config.InitialBalance,
		committed,
		aborted,
		scratch,
	)
	tracker.setSnapshotLogicalBytes(accountsAndLedgerBytes)
	return res
}

// workerScratch holds bounded per-worker scratch buffers so OLTP workload loops
// avoid unnecessary per-op heap allocations and GC noise.
type workerScratch struct {
	idBuf  [32]byte
	batch  []CustomerRecord
	picked [8]int
}

func (ws *workerScratch) formatTransferID(workerID int, seq int64) string {
	buf := ws.idBuf[:0]
	buf = append(buf, "tx-w"...)
	if workerID < 10 {
		buf = append(buf, '0')
	}
	buf = strconv.AppendInt(buf, int64(workerID), 10)
	buf = append(buf, '-')
	var numBuf [20]byte
	digits := strconv.AppendInt(numBuf[:0], seq, 10)
	for pad := 9 - len(digits); pad > 0; pad-- {
		buf = append(buf, '0')
	}
	buf = append(buf, digits...)
	return string(buf)
}

func (r *SoakRunner) runWorker(ctx context.Context, workerID int, tracker *workloadTracker) {
	rng := newDeterministicRNG(r.config.Seed, uint64(workerID+1))
	numAccounts := len(tracker.accounts)
	numCustomers := len(tracker.customers)
	scratch := workerScratch{
		batch: make([]CustomerRecord, 0, 8),
	}

	for ctx.Err() == nil {
		roll := rng.IntN(100)
		switch {
		case roll < 45:
			r.execWorkerTransfer(ctx, workerID, rng, numAccounts, tracker, &scratch)
		case roll < 65:
			r.execWorkerPointRead(ctx, rng, numAccounts, tracker)
		case roll < 80:
			r.execWorkerSecondaryIndexRead(ctx, rng, numCustomers, tracker)
		case roll < 90:
			r.execWorkerRangeScan(ctx, rng, tracker)
		default:
			r.execWorkerBatchCustomerUpdate(ctx, rng, numCustomers, tracker, &scratch)
		}
	}
}

func (r *SoakRunner) execWorkerTransfer(
	ctx context.Context,
	workerID int,
	rng *rand.Rand,
	numAccounts int,
	tracker *workloadTracker,
	scratch *workerScratch,
) {
	fromIdx := rng.IntN(numAccounts)
	toIdx := rng.IntN(numAccounts - 1)
	if toIdx >= fromIdx {
		toIdx++
	}
	seq := tracker.nextSeq.Add(1)
	op := TransferOp{
		TransferID:  scratch.formatTransferID(workerID, seq),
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
	tracker.recordOp(soakOpTransfer, latency)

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
	case TransferOutcomeAbortedDiskFull:
		tracker.diskFullRejections.Add(1)
		tracker.recordError("disk_full_53100")
		tracker.recordAbortedTransfer(op.TransferID)
	case TransferOutcomeAbortedTransient:
		if isDiskFullSoakError(err) {
			tracker.diskFullRejections.Add(1)
			tracker.recordError("disk_full_53100")
		} else {
			tracker.abortedTransient.Add(1)
			tracker.recordFailure(classifySoakError(err), err)
		}
		tracker.recordAbortedTransfer(op.TransferID)
	default:
		// Ambiguous outcome during failover/crash/timeout: reconcile via immutable ledger_entries.
		tracker.ambiguousChecked.Add(1)
		tracker.recordFailure(scopedSoakErrorKey(errScopeAmbiguous, err), err)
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
	tracker.recordOp(soakOpPointRead, latency)
	if err != nil {
		tracker.recordFailure(scopedSoakErrorKey(errScopePointRead, err), err)
		return
	}
	if !found || acct.Balance < 0 {
		tracker.recordError("point_read_anomaly")
		tracker.recordUnknown("point_read_anomaly", fmt.Sprintf("account %s: found=%t balance=%d", acctID, found, acct.Balance))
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
	tracker.recordOp(soakOpSecondaryIndexRead, latency)
	if err != nil {
		tracker.recordFailure(scopedSoakErrorKey(errScopeSecondaryIndex, err), err)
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
	tracker.recordOp(soakOpRangeScan, latency)
	if err != nil {
		tracker.recordFailure(scopedSoakErrorKey(errScopeRangeScan, err), err)
	}
}

func (r *SoakRunner) execWorkerBatchCustomerUpdate(
	ctx context.Context,
	rng *rand.Rand,
	numCustomers int,
	tracker *workloadTracker,
	scratch *workerScratch,
) {
	batchSize := min(2+rng.IntN(3), min(numCustomers, len(scratch.picked)))
	batch := scratch.batch[:0]
	pickedCount := 0
	for len(batch) < batchSize {
		idx := rng.IntN(numCustomers)
		dup := false
		for i := 0; i < pickedCount; i++ {
			if scratch.picked[i] == idx {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		scratch.picked[pickedCount] = idx
		pickedCount++
		base := tracker.customers[idx]
		batch = append(batch, CustomerRecord{
			ID:      base.ID,
			Name:    base.Name,
			Tier:    customerTiers[rng.IntN(len(customerTiers))],
			Version: tracker.nextSeq.Add(1),
		})
	}
	scratch.batch = batch

	opCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	started := time.Now()
	err := r.cluster.BatchUpsertCustomers(opCtx, batch)
	latency := time.Since(started)
	cancel()
	if ctx.Err() != nil && errors.Is(err, context.Canceled) {
		return
	}
	tracker.recordOp(soakOpBatchCustomerUpdate, latency)
	if err != nil {
		if isDiskFullSoakError(err) {
			tracker.diskFullRejections.Add(1)
			tracker.recordError("batch_update_disk_full_53100")
			return
		}
		tracker.recordFailure(scopedSoakErrorKey(errScopeBatchUpdate, err), err)
	}
}

type soakErrScope uint8

const (
	errScopeAmbiguous soakErrScope = iota
	errScopePointRead
	errScopeSecondaryIndex
	errScopeRangeScan
	errScopeBatchUpdate
	errScopeCount
)

type soakErrClass uint8

const (
	errClassNone soakErrClass = iota
	errClassTimeout
	errClassCanceled
	errClassDiskFull
	errClassConflict
	errClassLeaderChange
	errClassTransport
	errClassTopologyRefresh
	errClassOther
	errClassCount
)

var soakErrClassNames = [errClassCount]string{
	errClassNone:            "none",
	errClassTimeout:         "timeout",
	errClassCanceled:        "canceled",
	errClassDiskFull:        "disk_full_53100",
	errClassConflict:        "conflict",
	errClassLeaderChange:    "leader_change",
	errClassTransport:       "transport",
	errClassTopologyRefresh: "topology_refresh",
	errClassOther:           "other",
}

var soakScopedErrKeys = [errScopeCount][errClassCount]string{
	errScopeAmbiguous: {
		errClassNone:            "ambiguous_none",
		errClassTimeout:         "ambiguous_timeout",
		errClassCanceled:        "ambiguous_canceled",
		errClassDiskFull:        "ambiguous_disk_full_53100",
		errClassConflict:        "ambiguous_conflict",
		errClassLeaderChange:    "ambiguous_leader_change",
		errClassTransport:       "ambiguous_transport",
		errClassTopologyRefresh: "ambiguous_topology_refresh",
		errClassOther:           "ambiguous_other",
	},
	errScopePointRead: {
		errClassNone:            "point_read_none",
		errClassTimeout:         "point_read_timeout",
		errClassCanceled:        "point_read_canceled",
		errClassDiskFull:        "point_read_disk_full_53100",
		errClassConflict:        "point_read_conflict",
		errClassLeaderChange:    "point_read_leader_change",
		errClassTransport:       "point_read_transport",
		errClassTopologyRefresh: "point_read_topology_refresh",
		errClassOther:           "point_read_other",
	},
	errScopeSecondaryIndex: {
		errClassNone:            "secondary_index_none",
		errClassTimeout:         "secondary_index_timeout",
		errClassCanceled:        "secondary_index_canceled",
		errClassDiskFull:        "secondary_index_disk_full_53100",
		errClassConflict:        "secondary_index_conflict",
		errClassLeaderChange:    "secondary_index_leader_change",
		errClassTransport:       "secondary_index_transport",
		errClassTopologyRefresh: "secondary_index_topology_refresh",
		errClassOther:           "secondary_index_other",
	},
	errScopeRangeScan: {
		errClassNone:            "range_scan_none",
		errClassTimeout:         "range_scan_timeout",
		errClassCanceled:        "range_scan_canceled",
		errClassDiskFull:        "range_scan_disk_full_53100",
		errClassConflict:        "range_scan_conflict",
		errClassLeaderChange:    "range_scan_leader_change",
		errClassTransport:       "range_scan_transport",
		errClassTopologyRefresh: "range_scan_topology_refresh",
		errClassOther:           "range_scan_other",
	},
	errScopeBatchUpdate: {
		errClassNone:            "batch_update_none",
		errClassTimeout:         "batch_update_timeout",
		errClassCanceled:        "batch_update_canceled",
		errClassDiskFull:        "batch_update_disk_full_53100",
		errClassConflict:        "batch_update_conflict",
		errClassLeaderChange:    "batch_update_leader_change",
		errClassTransport:       "batch_update_transport",
		errClassTopologyRefresh: "batch_update_topology_refresh",
		errClassOther:           "batch_update_other",
	},
}

func isDiskFullSoakError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, resourceguard.ErrDiskHardReserve) ||
		errors.Is(err, resourceguard.ErrDiskSoftPressure) ||
		errors.Is(err, resourceguard.ErrDiskWatermarkExceeded) {
		return true
	}
	var sqlStater interface{ SQLState() string }
	if errors.As(err, &sqlStater) && sqlStater.SQLState() == resourceguard.SQLStateDiskFull {
		return true
	}
	msg := err.Error()
	return strings.Contains(msg, resourceguard.SQLStateDiskFull) || strings.Contains(msg, "hard reserve")
}

func classifySoakErrorKind(err error) soakErrClass {
	if err == nil {
		return errClassNone
	}
	if isDiskFullSoakError(err) {
		return errClassDiskFull
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errClassTimeout
	}
	if errors.Is(err, context.Canceled) {
		return errClassCanceled
	}
	msg := strings.ToLower(err.Error())
	switch {
	case strings.Contains(msg, "40001") || strings.Contains(msg, "conflict") || strings.Contains(msg, "intent"):
		return errClassConflict
	case strings.Contains(msg, "not leader") || strings.Contains(msg, "leader") || strings.Contains(msg, "fence"):
		return errClassLeaderChange
	case strings.Contains(msg, "eof") || strings.Contains(msg, "closed") || strings.Contains(msg, "refused") || strings.Contains(msg, "isolated"):
		return errClassTransport
	case strings.Contains(msg, "stale") || strings.Contains(msg, "generation"):
		return errClassTopologyRefresh
	default:
		return errClassOther
	}
}

func classifySoakError(err error) string {
	return soakErrClassNames[classifySoakErrorKind(err)]
}

func scopedSoakErrorKey(scope soakErrScope, err error) string {
	return soakScopedErrKeys[scope][classifySoakErrorKind(err)]
}
