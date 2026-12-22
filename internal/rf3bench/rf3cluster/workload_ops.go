package rf3cluster

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rf3bench"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// SeedData populates customers and accounts across all initial ranges via real
// RF3 distributed transactions.
func (c *Cluster) SeedData(ctx context.Context, customers []rf3bench.CustomerRecord, accounts []rf3bench.AccountRecord) error {
	authCtx, err := c.authContext(ctx)
	if err != nil {
		return err
	}
	gw := c.currentGateway()
	if gw == nil {
		return errors.New("rf3cluster: gateway unavailable")
	}

	const batchSize = 16
	for start := 0; start < len(customers); start += batchSize {
		end := min(start+batchSize, len(customers))
		dtx, err := c.executor.BeginDistributedTx(authCtx, gw.coord, sqldriver.TxOptions{})
		if err != nil {
			return fmt.Errorf("seed customers begin: %w", err)
		}
		for _, cust := range customers[start:end] {
			if _, err := dtx.ExecSQL(
				authCtx,
				`INSERT INTO customers (id, name, tier, version) VALUES (?, ?, ?, ?)`,
				[]any{cust.ID, cust.Name, cust.Tier, cust.Version},
			); err != nil {
				_ = dtx.Rollback(authCtx)
				return fmt.Errorf("seed customer %s: %w", cust.ID, err)
			}
		}
		if _, err := dtx.Commit(authCtx); err != nil {
			_ = dtx.Rollback(authCtx)
			return fmt.Errorf("seed customers commit [%d:%d]: %w", start, end, err)
		}
	}

	for start := 0; start < len(accounts); start += batchSize {
		end := min(start+batchSize, len(accounts))
		dtx, err := c.executor.BeginDistributedTx(authCtx, gw.coord, sqldriver.TxOptions{})
		if err != nil {
			return fmt.Errorf("seed accounts begin: %w", err)
		}
		for _, acct := range accounts[start:end] {
			if _, err := dtx.ExecSQL(
				authCtx,
				`INSERT INTO accounts (id, customer_id, balance, version) VALUES (?, ?, ?, ?)`,
				[]any{acct.ID, acct.CustomerID, acct.Balance, acct.Version},
			); err != nil {
				_ = dtx.Rollback(authCtx)
				return fmt.Errorf("seed account %s: %w", acct.ID, err)
			}
		}
		if _, err := dtx.Commit(authCtx); err != nil {
			_ = dtx.Rollback(authCtx)
			return fmt.Errorf("seed accounts commit [%d:%d]: %w", start, end, err)
		}
	}
	return nil
}

// ExecuteTransfer executes one ACID multi-range bank transfer (debit FromAccount,
// credit ToAccount, append immutable ledger_entries row) under Serializable 2PC.
func (c *Cluster) ExecuteTransfer(ctx context.Context, transfer rf3bench.TransferOp) (rf3bench.TransferOutcome, error) {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	if c.diskGuard != nil {
		if err := c.diskGuard.AdmitUserWrite(); err != nil {
			return rf3bench.TransferOutcomeAbortedDiskFull, err
		}
	}

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return rf3bench.TransferOutcomeAbortedTransient, err
	}
	gw := c.currentGateway()
	if gw == nil {
		return rf3bench.TransferOutcomeAbortedTransient, errors.New("rf3cluster: gateway unavailable")
	}

	dtx, err := c.executor.BeginDistributedTx(authCtx, gw.coord, sqldriver.TxOptions{})
	if err != nil {
		return rf3bench.TransferOutcomeAbortedTransient, err
	}
	rollback := func() {
		_ = dtx.Rollback(authCtx)
	}

	snap := c.holder.Current()
	fromGroup, err := routeTableStringPK(snap, "accounts", transfer.FromAccount)
	if err != nil {
		rollback()
		return rf3bench.TransferOutcomeAbortedTransient, err
	}
	toGroup, err := routeTableStringPK(snap, "accounts", transfer.ToAccount)
	if err != nil {
		rollback()
		return rf3bench.TransferOutcomeAbortedTransient, err
	}

	// Read both accounts in canonical PK order inside the Serializable transaction.
	firstID, secondID := transfer.FromAccount, transfer.ToAccount
	firstGroup, secondGroup := fromGroup, toGroup
	swapped := false
	if secondID < firstID {
		firstID, secondID = secondID, firstID
		firstGroup, secondGroup = secondGroup, firstGroup
		swapped = true
	}

	doc1, found1, err := dtx.Txn().Read(authCtx, firstGroup, gateway.EncodeDistributedKey("accounts", firstID))
	if err != nil {
		rollback()
		return classifyPreCommitError(err), err
	}
	doc2, found2, err := dtx.Txn().Read(authCtx, secondGroup, gateway.EncodeDistributedKey("accounts", secondID))
	if err != nil {
		rollback()
		return classifyPreCommitError(err), err
	}
	if !found1 || !found2 {
		rollback()
		return rf3bench.TransferOutcomeAbortedTransient, fmt.Errorf("account missing during transfer (%s=%t, %s=%t)", firstID, found1, secondID, found2)
	}

	var firstAcct, secondAcct rf3bench.AccountRecord
	if err := json.Unmarshal(doc1, &firstAcct); err != nil {
		rollback()
		return rf3bench.TransferOutcomeAbortedTransient, err
	}
	if err := json.Unmarshal(doc2, &secondAcct); err != nil {
		rollback()
		return rf3bench.TransferOutcomeAbortedTransient, err
	}
	fromAcct, toAcct := firstAcct, secondAcct
	if swapped {
		fromAcct, toAcct = secondAcct, firstAcct
	}

	if fromAcct.Balance < transfer.Amount {
		rollback()
		return rf3bench.TransferOutcomeAbortedInsufficientFunds, nil
	}

	if _, err := dtx.ExecSQL(
		authCtx,
		`UPDATE accounts SET balance = ?, version = ? WHERE id = ?`,
		[]any{fromAcct.Balance - transfer.Amount, fromAcct.Version + 1, fromAcct.ID},
	); err != nil {
		rollback()
		return classifyPreCommitError(err), err
	}
	if _, err := dtx.ExecSQL(
		authCtx,
		`UPDATE accounts SET balance = ?, version = ? WHERE id = ?`,
		[]any{toAcct.Balance + transfer.Amount, toAcct.Version + 1, toAcct.ID},
	); err != nil {
		rollback()
		return classifyPreCommitError(err), err
	}
	if _, err := dtx.ExecSQL(
		authCtx,
		`INSERT INTO ledger_entries (id, from_account, to_account, amount, seq) VALUES (?, ?, ?, ?, ?)`,
		[]any{transfer.TransferID, transfer.FromAccount, transfer.ToAccount, transfer.Amount, transfer.Seq},
	); err != nil {
		rollback()
		return classifyPreCommitError(err), err
	}

	if _, err := dtx.Commit(authCtx); err != nil {
		if isConflictError(err) {
			rollback()
			return rf3bench.TransferOutcomeAbortedConflict, err
		}
		if errors.Is(err, distributedtxn.ErrCommitOutcomeUnknown) ||
			errors.Is(err, context.DeadlineExceeded) ||
			errors.Is(err, context.Canceled) {
			return rf3bench.TransferOutcomeUnknown, err
		}
		rollback()
		return rf3bench.TransferOutcomeUnknown, err
	}
	return rf3bench.TransferOutcomeCommitted, nil
}

// CheckLedgerCommitted performs a linearizable point lookup on ledger_entries
// to definitively resolve an ambiguous transfer outcome.
func (c *Cluster) CheckLedgerCommitted(ctx context.Context, transferID string) (bool, error) {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return false, err
	}
	res, err := c.executor.Query(authCtx, gateway.Query{
		SQL:    `SELECT id FROM ledger_entries WHERE id = ?`,
		Params: []shardservice.Param{shardservice.StringParam(transferID)},
	})
	if err != nil {
		return false, err
	}
	return res.Rows.Len() > 0, nil
}

// PointReadAccount executes a linearizable primary-key point read through the gateway.
func (c *Cluster) PointReadAccount(ctx context.Context, accountID string) (rf3bench.AccountRecord, bool, error) {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return rf3bench.AccountRecord{}, false, err
	}
	res, err := c.executor.Query(authCtx, gateway.Query{
		SQL:    `SELECT id, customer_id, balance, version FROM accounts WHERE id = ?`,
		Params: []shardservice.Param{shardservice.StringParam(accountID)},
	})
	if err != nil {
		return rf3bench.AccountRecord{}, false, err
	}
	if res.Rows.Len() == 0 {
		return rf3bench.AccountRecord{}, false, nil
	}
	acct, err := decodeAccountRow(&res.Rows, 0)
	if err != nil {
		return rf3bench.AccountRecord{}, false, err
	}
	return acct, true, nil
}

// RangeScanAccounts runs a cross-range ordered scan across all active accounts shards.
func (c *Cluster) RangeScanAccounts(ctx context.Context, limit int) ([]rf3bench.AccountRecord, error) {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return nil, err
	}
	var sqlBuf [96]byte
	q := append(sqlBuf[:0], "SELECT id, customer_id, balance, version FROM accounts ORDER BY id LIMIT "...)
	q = strconv.AppendInt(q, int64(max(limit, 1)), 10)
	res, err := c.executor.Query(authCtx, gateway.Query{
		SQL:   string(q),
		Class: gateway.ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	out := make([]rf3bench.AccountRecord, 0, res.Rows.Len())
	for row := range res.Rows.Len() {
		acct, err := decodeAccountRow(&res.Rows, row)
		if err != nil {
			return nil, err
		}
		out = append(out, acct)
	}
	return out, nil
}

// SecondaryIndexReadAccountsByCustomer exercises the local secondary index idx_accounts_customer.
func (c *Cluster) SecondaryIndexReadAccountsByCustomer(ctx context.Context, customerID string) ([]rf3bench.AccountRecord, error) {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return nil, err
	}
	res, err := c.executor.Query(authCtx, gateway.Query{
		SQL:    `SELECT id, customer_id, balance, version FROM accounts WHERE customer_id = ?`,
		Params: []shardservice.Param{shardservice.StringParam(customerID)},
		Class:  gateway.ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	out := make([]rf3bench.AccountRecord, 0, res.Rows.Len())
	for row := range res.Rows.Len() {
		acct, err := decodeAccountRow(&res.Rows, row)
		if err != nil {
			return nil, err
		}
		out = append(out, acct)
	}
	return out, nil
}

// SecondaryIndexReadCustomersByTier exercises the local secondary index idx_customers_tier.
func (c *Cluster) SecondaryIndexReadCustomersByTier(ctx context.Context, tier string) ([]rf3bench.CustomerRecord, error) {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return nil, err
	}
	res, err := c.executor.Query(authCtx, gateway.Query{
		SQL:    `SELECT id, name, tier, version FROM customers WHERE tier = ?`,
		Params: []shardservice.Param{shardservice.StringParam(tier)},
		Class:  gateway.ClassBatch,
	})
	if err != nil {
		return nil, err
	}
	out := make([]rf3bench.CustomerRecord, 0, res.Rows.Len())
	for row := range res.Rows.Len() {
		cust, err := decodeCustomerRow(&res.Rows, row)
		if err != nil {
			return nil, err
		}
		out = append(out, cust)
	}
	return out, nil
}

// BatchUpsertCustomers updates multiple customer records across ranges in one
// cross-range distributed transaction, stressing secondary index maintenance.
func (c *Cluster) BatchUpsertCustomers(ctx context.Context, customers []rf3bench.CustomerRecord) error {
	c.cutoverMu.RLock()
	defer c.cutoverMu.RUnlock()

	if c.diskGuard != nil {
		if err := c.diskGuard.AdmitUserWrite(); err != nil {
			return err
		}
	}

	authCtx, err := c.authContext(ctx)
	if err != nil {
		return err
	}
	gw := c.currentGateway()
	if gw == nil {
		return errors.New("rf3cluster: gateway unavailable")
	}

	dtx, err := c.executor.BeginDistributedTx(authCtx, gw.coord, sqldriver.TxOptions{})
	if err != nil {
		return err
	}
	for _, cust := range customers {
		if _, err := dtx.ExecSQL(
			authCtx,
			`UPDATE customers SET tier = ?, version = ? WHERE id = ?`,
			[]any{cust.Tier, cust.Version, cust.ID},
		); err != nil {
			_ = dtx.Rollback(authCtx)
			return err
		}
	}
	if _, err := dtx.Commit(authCtx); err != nil {
		_ = dtx.Rollback(authCtx)
		return err
	}
	return nil
}

// SnapshotTotals takes a brief cutover barrier and reads every durable row
// directly from linearizable RF3 shard leader snapshots (bypassing client
// caches) to verify exact conservation of money, ledger reconciliation, and
// zero leaked pending intents.
func (c *Cluster) SnapshotTotals(ctx context.Context) (rf3bench.ConsistencySnapshot, error) {
	c.cutoverMu.Lock()
	defer c.cutoverMu.Unlock()

	ranges := c.activeRangesSnapshot()
	gw := c.currentGateway()
	pendingIntents := 0
	if gw != nil {
		for _, r := range ranges {
			gid := gateway.DistributedShardGroupID(r.distribution, r.shardID)
			pendingIntents += gw.participants.PendingIntentCount(gid)
		}
	}

	var (
		accounts []rf3bench.AccountRecord
		ledgers  []rf3bench.LedgerRecord
	)
	for _, r := range ranges {
		if r.table != "accounts" && r.table != "ledger_entries" {
			continue
		}
		cut, _, err := c.openRangeLeaderSnapshot(ctx, r)
		if err != nil {
			return rf3bench.ConsistencySnapshot{}, fmt.Errorf("snapshot range %s: %w", r.shardID, err)
		}
		rel, ok := cut.Snapshot().Relation(1)
		if !ok {
			_ = cut.Close()
			return rf3bench.ConsistencySnapshot{}, fmt.Errorf("range %s missing base relation 1", r.shardID)
		}
		walkErr := rel.RangeRaw(func(_, value []byte) error {
			switch r.table {
			case "accounts":
				var acct rf3bench.AccountRecord
				if err := json.Unmarshal(value, &acct); err != nil {
					return err
				}
				accounts = append(accounts, acct)
			case "ledger_entries":
				var entry rf3bench.LedgerRecord
				if err := json.Unmarshal(value, &entry); err != nil {
					return err
				}
				ledgers = append(ledgers, entry)
			}
			return nil
		})
		closeErr := cut.Close()
		if walkErr != nil || closeErr != nil {
			return rf3bench.ConsistencySnapshot{}, errors.Join(walkErr, closeErr)
		}
	}

	return rf3bench.ConsistencySnapshot{
		Accounts:       accounts,
		LedgerEntries:  ledgers,
		PendingIntents: pendingIntents,
		ActiveRanges:   len(ranges),
	}, nil
}

// openRangeLeaderSnapshot pins one linearizable snapshot of r from its current
// leader. Leadership can move between resolving the leader and serving the
// ReadIndex barrier (chaos transfers and crashes run concurrently). A definite
// leadership refusal means the barrier was never served and nothing was
// observed, so the snapshot is re-addressed to the successor leadership: a
// leader confirmed in term T that refuses can only be succeeded in a term
// greater than T, which is the barrier waited on before reissuing. ctx bounds
// the whole observation; expiry is returned to the caller.
func (c *Cluster) openRangeLeaderSnapshot(ctx context.Context, r *rangeInfo) (*raftservice.LinearizableSnapshotCut, uint64, error) {
	var minTerm uint64
	for {
		leaderIdx, err := c.waitRangeLeader(ctx, r.groupKey, minTerm)
		if err != nil {
			return nil, 0, err
		}
		owners := c.nodeOwners(leaderIdx)
		if owners == nil {
			// Crashed after waitRangeLeader confirmed it; that wait only
			// confirms a leader on a live node.
			continue
		}
		state, err := owners.Probe(ctx, r.groupKey)
		if err != nil {
			if errors.Is(err, raftservice.ErrOwnerClosed) {
				continue
			}
			return nil, 0, err
		}
		if state.Status.LeaderID != state.Status.MemberID {
			// Leadership already moved; the successor is known to this
			// member's term, so wait for a confirmed leader there.
			minTerm = max(minTerm, state.Status.Term)
			continue
		}
		cut, err := owners.ReadLinearizableSnapshot(ctx, raftservice.LinearizableSnapshotRequest{
			Fence:      state.Fence(),
			Capability: serviceauthz.CapabilityBackup,
		})
		if err == nil {
			return cut, uint64(leaderIdx + 1), nil
		}
		if !isSnapshotLeadershipRefusal(err) {
			return nil, 0, err
		}
		minTerm = max(minTerm, state.Status.Term+1)
	}
}

// isSnapshotLeadershipRefusal reports a linearizable snapshot read refused
// because the fenced leadership (term and incarnation) is no longer current.
// Snapshot reads run under cutoverMu, so no split can change the allocation
// behind the fence.
func isSnapshotLeadershipRefusal(err error) bool {
	return errors.Is(err, raftmodel.ErrNotLeader) ||
		errors.Is(err, raftmodel.ErrReadLeadershipLost) ||
		errors.Is(err, raftservice.ErrServingFence) ||
		errors.Is(err, raftservice.ErrOwnerClosed)
}

func routeTableStringPK(snap *gateway.Snapshot, table, pk string) (uint64, error) {
	if snap == nil {
		return 0, gateway.ErrNoCatalog
	}
	placement, ok := snap.Placement(table)
	if !ok {
		return 0, fmt.Errorf("table %q missing placement", table)
	}
	spec, ok := snap.Spec(placement.Distribution)
	if !ok {
		return 0, fmt.Errorf("distribution %q missing spec", placement.Distribution)
	}
	manifest, ok := snap.Manifest(placement.Distribution)
	if !ok {
		return 0, fmt.Errorf("distribution %q missing manifest", placement.Distribution)
	}
	mapper := distribution.NewNativeMapperWithBucketBits(spec.Arity, spec.EffectiveBucketBits())
	var keyTuple [1]distribution.Scalar
	keyTuple[0] = distribution.NewString(pk)
	pt, err := mapper.PointFor(keyTuple[:])
	if err != nil {
		return 0, err
	}
	target, ok := manifest.ResolvePointTarget(pt)
	if !ok {
		return 0, fmt.Errorf("key %q did not resolve in %q", pk, table)
	}
	return gateway.DistributedShardGroupID(placement.Distribution, target.Shard), nil
}

func isConflictError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, distributedtxn.ErrWriteConflict) ||
		errors.Is(err, distributedtxn.ErrSerializationFailure) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "40001") || strings.Contains(msg, "conflict") || strings.Contains(msg, "intent")
}

func classifyPreCommitError(err error) rf3bench.TransferOutcome {
	if isConflictError(err) {
		return rf3bench.TransferOutcomeAbortedConflict
	}
	return rf3bench.TransferOutcomeAbortedTransient
}

func decodeAccountRow(rows *colwire.Rows, row int) (rf3bench.AccountRecord, error) {
	if rows.Columns() < 4 {
		return rf3bench.AccountRecord{}, fmt.Errorf("account row has %d cols, want 4", rows.Columns())
	}
	id, err := decodeCellString(&rows.Column(0)[row])
	if err != nil {
		return rf3bench.AccountRecord{}, err
	}
	custID, err := decodeCellString(&rows.Column(1)[row])
	if err != nil {
		return rf3bench.AccountRecord{}, err
	}
	bal, err := decodeCellInt64(&rows.Column(2)[row])
	if err != nil {
		return rf3bench.AccountRecord{}, err
	}
	ver, err := decodeCellInt64(&rows.Column(3)[row])
	if err != nil {
		return rf3bench.AccountRecord{}, err
	}
	return rf3bench.AccountRecord{
		ID:         id,
		CustomerID: custID,
		Balance:    bal,
		Version:    ver,
	}, nil
}

func decodeCustomerRow(rows *colwire.Rows, row int) (rf3bench.CustomerRecord, error) {
	if rows.Columns() < 4 {
		return rf3bench.CustomerRecord{}, fmt.Errorf("customer row has %d cols, want 4", rows.Columns())
	}
	id, err := decodeCellString(&rows.Column(0)[row])
	if err != nil {
		return rf3bench.CustomerRecord{}, err
	}
	name, err := decodeCellString(&rows.Column(1)[row])
	if err != nil {
		return rf3bench.CustomerRecord{}, err
	}
	tier, err := decodeCellString(&rows.Column(2)[row])
	if err != nil {
		return rf3bench.CustomerRecord{}, err
	}
	ver, err := decodeCellInt64(&rows.Column(3)[row])
	if err != nil {
		return rf3bench.CustomerRecord{}, err
	}
	return rf3bench.CustomerRecord{
		ID:      id,
		Name:    name,
		Tier:    tier,
		Version: ver,
	}, nil
}

func decodeCellString(cell *query.Cell) (string, error) {
	if cell.IsNull() {
		return "", nil
	}
	if text, ok := cell.Text(); ok {
		return strings.Clone(text), nil
	}
	return string(cell.JSON()), nil
}

func decodeCellInt64(cell *query.Cell) (int64, error) {
	if cell.IsNull() {
		return 0, nil
	}
	if n, ok := cell.Int64(); ok {
		return n, nil
	}
	if f, ok := cell.Float64(); ok {
		return int64(f), nil
	}
	return 0, fmt.Errorf("cannot decode int64 from %q", cell.JSON())
}
