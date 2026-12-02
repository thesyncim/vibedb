package gateway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// recoveryListScanner pages a caller-supplied open set exactly as the ledger
// index does: (home, request key) order, exclusive cursor, bounded page.
type recoveryListScanner struct {
	mu      sync.Mutex
	list    func(requestledger.Digest) []requestledger.OpenRequest
	applied func() uint64
	scans   int
	maxPage int
	afters  []requestledger.RequestKey
	fail    error
}

func (scanner *recoveryListScanner) ScanOpenRequests(
	_ context.Context,
	_ ReplicatedRoute,
	scan ReplicatedOpenRequestScan,
) (ReplicatedOpenRequestScanResult, error) {
	scanner.mu.Lock()
	defer scanner.mu.Unlock()
	scanner.scans++
	scanner.afters = append(scanner.afters, scan.After)
	if scanner.fail != nil {
		err := scanner.fail
		scanner.fail = nil
		return ReplicatedOpenRequestScanResult{}, err
	}
	entries := scanner.list(scan.RangeIdentity)
	slices.SortFunc(entries, func(left, right requestledger.OpenRequest) int {
		order, _ := requestledger.CompareOpenRequestKeys(left.Key, right.Key)
		return order
	})
	if scan.After != (requestledger.RequestKey{}) {
		entries = slices.DeleteFunc(entries, func(entry requestledger.OpenRequest) bool {
			order, _ := requestledger.CompareOpenRequestKeys(entry.Key, scan.After)
			return order <= 0
		})
	}
	var next requestledger.RequestKey
	if len(entries) > int(scan.Limit) {
		entries = entries[:scan.Limit]
		next = entries[len(entries)-1].Key
	}
	scanner.maxPage = max(scanner.maxPage, len(entries))
	applied := uint64(1)
	if scanner.applied != nil {
		applied = scanner.applied()
	}
	return ReplicatedOpenRequestScanResult{Applied: applied, Requests: entries, Next: next}, nil
}

func (scanner *recoveryListScanner) scanCount() int {
	scanner.mu.Lock()
	defer scanner.mu.Unlock()
	return scanner.scans
}

// recoveryTypedLedger is a multi-request typed ledger for the transitions the
// recovery driver issues on unplanned heads: Create (capacity counted from the
// open heads), ExpirePlanning, RetireExpiredPlanning and ACK collection.
type recoveryTypedLedger struct {
	mu       sync.Mutex
	heads    map[requestledger.Digest]requestledger.HeadRecord
	acks     map[requestledger.Digest]requestledger.AckRecord
	terminal map[requestledger.Digest]requestledger.TerminalRecord
	homes    map[requestledger.Digest]DurableRequestLedgerHome
	applied  uint64
	capacity int
	failOnce map[requestledger.Operation]int
	applies  map[requestledger.Operation]int
}

func newRecoveryTypedLedger(capacity int) *recoveryTypedLedger {
	return &recoveryTypedLedger{
		heads:    make(map[requestledger.Digest]requestledger.HeadRecord),
		acks:     make(map[requestledger.Digest]requestledger.AckRecord),
		terminal: make(map[requestledger.Digest]requestledger.TerminalRecord),
		homes:    make(map[requestledger.Digest]DurableRequestLedgerHome),
		applied:  1, capacity: capacity,
		failOnce: make(map[requestledger.Operation]int),
		applies:  make(map[requestledger.Operation]int),
	}
}

var errRecoveryLedgerFault = errors.New("recovery ledger fault")

func (ledger *recoveryTypedLedger) open() int {
	return len(ledger.heads)
}

func (ledger *recoveryTypedLedger) advance(applies uint64) {
	ledger.mu.Lock()
	ledger.applied += applies
	ledger.mu.Unlock()
}

func (ledger *recoveryTypedLedger) openCount() int {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return ledger.open()
}

func (ledger *recoveryTypedLedger) appliedIndex() uint64 {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	return ledger.applied
}

func (ledger *recoveryTypedLedger) list(identity requestledger.Digest) []requestledger.OpenRequest {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	var entries []requestledger.OpenRequest
	for digest, head := range ledger.heads {
		if requestledger.Digest(ledger.homes[digest].Identity) != identity {
			continue
		}
		entry, err := requestledger.NewOpenRequest(head)
		if err == nil {
			entries = append(entries, entry)
		}
	}
	return entries
}

func (ledger *recoveryTypedLedger) result(
	operation requestledger.Operation,
	code uint32,
	phase requestledger.Phase,
	revision uint64,
	expiry uint64,
) DurableRequestLifecycleCASResult {
	return DurableRequestLifecycleCASResult{
		Ledger: replicatedstate.RequestLedgerCompletionResult{
			Operation: operation, ResultCode: code, Phase: phase, Revision: revision,
			PlanningLeaseExpiryIndex: expiry,
		},
		Applied: ledger.applied,
	}
}

func (ledger *recoveryTypedLedger) ApplyCAS(
	_ context.Context,
	home DurableRequestLedgerHome,
	key requestledger.RequestKey,
	cas DurableRequestLifecycleCAS,
) (DurableRequestLifecycleCASResult, error) {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	if ledger.failOnce[cas.Operation] > 0 {
		ledger.failOnce[cas.Operation]--
		return DurableRequestLifecycleCASResult{}, errRecoveryLedgerFault
	}
	digest, err := requestledger.KeyDigest(key)
	if err != nil {
		return DurableRequestLifecycleCASResult{}, err
	}
	conflict := func() (DurableRequestLifecycleCASResult, error) {
		if ack, ok := ledger.acks[digest]; ok {
			return ledger.result(cas.Operation, replicatedstate.ResultRequestLedgerConflict,
				requestledger.PhaseAcked, ack.Revision, 0), nil
		}
		head := ledger.heads[digest]
		return ledger.result(cas.Operation, replicatedstate.ResultRequestLedgerConflict,
			head.Phase, max(head.Revision, 1), 0), nil
	}
	ledger.applied++
	head, found := ledger.heads[digest]
	ack, acked := ledger.acks[digest]
	switch cas.Operation {
	case requestledger.OperationCreate:
		if found || acked {
			return conflict()
		}
		if ledger.open() >= ledger.capacity {
			return ledger.result(cas.Operation, replicatedstate.ResultRequestLedgerCapacity,
				requestledger.PhaseInvalid, 0, 0), nil
		}
		materialized, err := requestledger.MaterializeCreate(cas.Head, ledger.applied)
		if err != nil {
			return DurableRequestLifecycleCASResult{}, err
		}
		ledger.heads[digest] = materialized
		ledger.homes[digest] = home
		ledger.applies[cas.Operation]++
		return ledger.result(cas.Operation, replicatedstate.ResultApplied, materialized.Phase,
			materialized.Revision, materialized.PlanningLeaseExpiryIndex), nil
	case requestledger.OperationExpirePlanning:
		if !found || head.Revision != cas.ExpectedRevision || ledger.applied < head.PlanningLeaseExpiryIndex {
			return conflict()
		}
		next, err := requestledger.MarkPlanningExpired(head, cas.PlanningExpiry, cas.Revision)
		if err != nil {
			return conflict()
		}
		ledger.heads[digest] = next
		ledger.applies[cas.Operation]++
		return ledger.result(cas.Operation, replicatedstate.ResultApplied, next.Phase, next.Revision, 0), nil
	case requestledger.OperationAppendPages:
		if !found || head.Revision != cas.ExpectedRevision {
			return conflict()
		}
		raw, err := requestledger.AppendPlanPageBatch(nil, cas.PlanPages)
		if err != nil {
			return conflict()
		}
		batch, err := requestledger.OpenPlanPageBatch(raw)
		if err != nil {
			return conflict()
		}
		next, err := requestledger.AdvanceHeadPageBatch(head, batch, cas.Revision, cas.Seal)
		if err != nil {
			return conflict()
		}
		ledger.heads[digest] = next
		ledger.applies[cas.Operation]++
		return ledger.result(cas.Operation, replicatedstate.ResultApplied, next.Phase, next.Revision, 0), nil
	case requestledger.OperationCleanupPlanning:
		if found && head.Revision == cas.Revision && head.Phase == requestledger.PhaseExpired {
			return ledger.result(cas.Operation, replicatedstate.ResultApplied, head.Phase, head.Revision, 0), nil
		}
		if !found || head.Revision != cas.ExpectedRevision {
			return conflict()
		}
		chunk, err := requestledger.PlanPlanningCleanup(head, cas.PlanningCleanup)
		if err != nil {
			return conflict()
		}
		next, err := requestledger.AdvancePlanningCleanup(head, cas.PlanningCleanup, chunk, cas.Revision)
		if err != nil {
			return conflict()
		}
		ledger.heads[digest] = next
		ledger.applies[cas.Operation]++
		return ledger.result(cas.Operation, replicatedstate.ResultApplied, next.Phase, next.Revision, 0), nil
	case requestledger.OperationRetireExpiredPlanning:
		// The ledger's retire: only a cleaned Expired head, and it leaves
		// nothing behind but the collected tombstone.
		if acked && requestledger.ValidNotExecutedTombstone(ack) && ack.TerminalRevision == cas.ExpectedRevision {
			return ledger.result(cas.Operation, replicatedstate.ResultApplied, requestledger.PhaseAcked, ack.Revision, 0), nil
		}
		if !found || head.Revision != cas.ExpectedRevision {
			return conflict()
		}
		raw, err := requestledger.AppendHead(nil, head)
		if err != nil {
			return conflict()
		}
		tombstone, err := requestledger.NewNotExecutedTombstone(head, cas.Revision,
			uint64(requestledger.FixedStorageKeyBytes+len(raw)))
		if err != nil {
			return conflict()
		}
		delete(ledger.heads, digest)
		ledger.acks[digest] = tombstone
		ledger.applies[cas.Operation]++
		return ledger.result(cas.Operation, replicatedstate.ResultApplied, requestledger.PhaseAcked, tombstone.Revision, 0), nil
	default:
		return conflict()
	}
}

func (ledger *recoveryTypedLedger) ReadRow(
	_ context.Context,
	_ DurableRequestLedgerHome,
	read DurableRequestLifecycleRead,
) (DurableRequestLifecycleRow, error) {
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	digest, err := requestledger.KeyDigest(read.Key)
	if err != nil {
		return DurableRequestLifecycleRow{}, err
	}
	if read.Kind == replicatedstate.RequestLedgerReadTerminal {
		terminal, ok := ledger.terminal[digest]
		return DurableRequestLifecycleRow{Applied: ledger.applied, Found: ok,
			Kind: replicatedstate.RequestLedgerReadTerminal, Terminal: terminal}, nil
	}
	if read.Kind != replicatedstate.RequestLedgerReadHead {
		return DurableRequestLifecycleRow{}, ErrDurableRequestUnresolved
	}
	if ack, ok := ledger.acks[digest]; ok {
		return DurableRequestLifecycleRow{Applied: ledger.applied, Found: true,
			Kind: replicatedstate.RequestLedgerReadAck, Ack: ack}, nil
	}
	if head, ok := ledger.heads[digest]; ok {
		return DurableRequestLifecycleRow{Applied: ledger.applied, Found: true,
			Kind: replicatedstate.RequestLedgerReadHead, Head: head}, nil
	}
	return DurableRequestLifecycleRow{Applied: ledger.applied}, nil
}

// complete settles a Sealed request as committed, as whichever controller
// holds its execution pin would: the head turns Terminal and the terminal
// record carries the one result, result digest and ACK token every reader of
// the request gets.
func (ledger *recoveryTypedLedger) complete(t testing.TB, key requestledger.RequestKey) requestledger.TerminalRecord {
	t.Helper()
	ledger.mu.Lock()
	defer ledger.mu.Unlock()
	digest, err := requestledger.KeyDigest(key)
	if err != nil {
		t.Error(err)
		return requestledger.TerminalRecord{}
	}
	head, ok := ledger.heads[digest]
	if !ok || head.Phase != requestledger.PhaseSealed {
		t.Errorf("complete on head %+v", head)
		return requestledger.TerminalRecord{}
	}
	contract := head.TerminalContractDigest
	if contract == (requestledger.Digest{}) {
		contract = requestledger.Digest{0x7d}
	}
	generation := max(head.CatalogGeneration, 1)
	result, err := AppendDurableRequestResult(nil, DurableRequestResult{
		Committed: true, AffectedRows: 2, Transaction: [16]byte{0x7a}, CatalogGeneration: generation,
		CommitTimestamp: testTransactionTimestamp,
		ShardsFanned:    2, TransitionTag: 1, TerminalStateDigest: replication.Digest{0x7e},
		TerminalContractDigest: replication.Digest(contract), RetirementWitnessDigest: replication.Digest{0x7f},
		Payload: []byte("committed"),
	})
	if err != nil {
		t.Error(err)
		return requestledger.TerminalRecord{}
	}
	ledger.applied++
	head.Phase, head.Revision = requestledger.PhaseTerminal, head.Revision+1
	head.SchemaPinReleaseCertificateDigest = requestledger.Digest{0x7b}
	terminal := requestledger.TerminalRecord{
		KeyDigest: head.KeyDigest, RequestDigest: head.RequestDigest, PlanRoot: head.PlanRoot,
		TerminalContractDigest: contract, CatalogGeneration: generation,
		Revision: head.Revision, Result: result, ResultDigest: requestledger.ResultDigest(result),
		AckToken: requestledger.AckToken{0x7c},
	}
	ledger.heads[digest] = head
	ledger.terminal[digest] = terminal
	return terminal
}
