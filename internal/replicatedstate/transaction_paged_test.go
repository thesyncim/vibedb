package replicatedstate

import (
	"bytes"
	"errors"
	"fmt"
	"hash/maphash"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// pagedTarget drives one paged participant through a machine.
type pagedTarget struct {
	remoteCoordinator bool
	t                 testing.TB
	fixture           relationBundleFixture
	machine           *Machine
	id                distributedtxn.ID
	pages             [][]replication.RelationMutationBatch
	root              distributedtxn.Digest
	index             uint64
}

func newPagedTarget(
	t testing.TB,
	fixture relationBundleFixture,
	id distributedtxn.ID,
	pages [][]replication.RelationMutationBatch,
) *pagedTarget {
	t.Helper()
	chain := distributedtxn.TargetPageChainSeed(id)
	for i, page := range pages {
		digest, err := replication.TransactionMutationDigest(page)
		if err != nil {
			t.Fatal(err)
		}
		chain = distributedtxn.AdvanceTargetPageChain(chain, uint64(i), digest)
	}
	return &pagedTarget{
		t: t, fixture: fixture, machine: fixture.machine, id: id, pages: pages,
		root:  distributedtxn.FinishTargetPageChain(chain, uint64(len(pages))),
		index: 3,
	}
}

func (p *pagedTarget) stage() distributedtxn.TransactionTargetStage {
	group := distributedtxn.ID(p.fixture.binding.GroupID)
	if p.remoteCoordinator {
		group[0] ^= 1
	}
	return distributedtxn.TransactionTargetStage{
		CoordinatorGroup:            group,
		CoordinatorShardIncarnation: distributedtxn.ID(p.fixture.binding.ShardIncarnation),
		CoordinatorAllocation:       p.fixture.binding.AllocationGeneration,
		BucketBits:                  8,
		IntentScopes:                []distributedtxn.IntentScope{{Start: 0, End: 256}},
		MutationDigest:              p.root,
	}
}

// stageCommand stages page; the last page is the final, voting prepare.
func (p *pagedTarget) stageCommand(page uint64, expected uint64) []byte {
	operation := distributedtxn.ReplicatedStagePrepareTargetPage
	if page+1 == uint64(len(p.pages)) {
		operation = distributedtxn.ReplicatedStagePrepareTarget
	}
	return transactionCompletionCommand(p.t, p.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: operation, ID: p.id,
		ExpectedRevision: expected, PayloadKind: distributedtxn.ReplicatedPayloadTargetStage,
		Target: p.stage(), Page: distributedtxn.TargetPage{Index: page, Paged: true},
	}, p.pages[page])
}

func (p *pagedTarget) releaseCommand(apply bool, page, pages, expected uint64) []byte {
	operation := distributedtxn.ReplicatedAbortReleaseTargetPage
	switch {
	case apply && page+1 == pages:
		operation = distributedtxn.ReplicatedApplyReleaseTarget
	case apply:
		operation = distributedtxn.ReplicatedApplyReleaseTargetPage
	case page+1 == pages:
		operation = distributedtxn.ReplicatedAbortReleaseTarget
	}
	return transactionCompletionCommand(p.t, p.fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleTarget, Operation: operation, ID: p.id,
		ExpectedRevision: expected, PayloadKind: distributedtxn.ReplicatedPayloadNone,
		Page: distributedtxn.TargetPage{Index: page, Paged: true},
	}, nil)
}

func (p *pagedTarget) apply(command []byte) (replication.CompletionView, TransactionCompletionResult) {
	p.t.Helper()
	if err := p.machine.AdmitCommand(command); err != nil {
		p.t.Fatalf("admit at %d: %v", p.index, err)
	}
	if _, err := p.machine.ApplyNormal(normalMeta(p.index), command); err != nil {
		p.t.Fatalf("apply at %d: %v", p.index, err)
	}
	p.index++
	return openTransactionCompletion(p.t, p.machine, command)
}

// applyOnly applies a command that must change nothing.
func (p *pagedTarget) applyOnly(command []byte) {
	p.t.Helper()
	if _, err := p.machine.ApplyNormal(normalMeta(p.index), command); err != nil {
		p.t.Fatalf("apply at %d: %v", p.index, err)
	}
	p.index++
}

func (p *pagedTarget) mustApply(command []byte) TransactionCompletionResult {
	p.t.Helper()
	completion, result := p.apply(command)
	if completion.ResultCode != ResultApplied {
		p.t.Fatalf("result at %d = %d, want applied", p.index-1, completion.ResultCode)
	}
	return result
}

func (p *pagedTarget) control() TransactionControl {
	p.t.Helper()
	key, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, p.id)
	raw, found, err := p.fixture.system.Table.AppendRaw(nil, key[:])
	if err != nil || !found {
		p.t.Fatalf("read paged control: found=%v err=%v", found, err)
	}
	control, err := OpenTransactionControl(raw)
	if err != nil {
		p.t.Fatal(err)
	}
	return control.TransactionControl
}

// stageAll stages every page and returns the prepared revision.
func (p *pagedTarget) stageAll() uint64 {
	p.t.Helper()
	for page := range uint64(len(p.pages)) {
		result := p.mustApply(p.stageCommand(page, page))
		if page+1 < uint64(len(p.pages)) && result.Revision != page+1 {
			p.t.Fatalf("stage page %d revision = %d", page, result.Revision)
		}
	}
	return uint64(len(p.pages)) + 1
}

func pagedTestFixture(t testing.TB) relationBundleFixture {
	t.Helper()
	wide := durable.Options{MaxBatchDocuments: MaxDistinctMutations}
	return newRelationBundleFixtureWithSystemOptions(
		t, true, false, wide, wide, RelationGlobalIndex,
		durable.Options{OpaqueValues: true, MaxBatchDocuments: 2*MaxDistinctMutations + 8},
	)
}

// pagedRows returns pages of rows rows each in relation 1, every key distinct
// across the transaction.
func pagedRows(prefix string, pages, rows int) [][]replication.RelationMutationBatch {
	out := make([][]replication.RelationMutationBatch, pages)
	for page := range out {
		mutations := make([]replication.Mutation, rows)
		for row := range mutations {
			n := page*rows + row
			mutations[row] = replication.Mutation{
				Kind:  replication.MutationPutAbsentOrEqual,
				Key:   []byte(fmt.Sprintf("%s-%07d", prefix, n)),
				Value: []byte(fmt.Sprintf(`{"email":"%s%d@example.com","n":%d}`, prefix, n, n)),
			}
		}
		out[page] = []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}}
	}
	return out
}

func requireNoTransactionResidue(t testing.TB, machine *Machine) {
	t.Helper()
	if machine.state.ActiveTransactionCount != 0 || machine.state.TransactionPayloadRows != 0 ||
		machine.state.TransactionIntentRows != 0 {
		t.Fatalf("transaction residue = %+v", machine.state)
	}
}

func requireRows(t testing.TB, fixture relationBundleFixture, pages [][]replication.RelationMutationBatch, present bool) {
	t.Helper()
	for _, page := range pages {
		for _, mutation := range page[0].Mutations {
			got, found, err := fixture.base.Table.AppendRaw(nil, mutation.Key)
			if err != nil || found != present || present && !bytes.Equal(got, mutation.Value) {
				t.Fatalf("row %q found=%v err=%v, want present=%v", mutation.Key, found, err, present)
			}
		}
	}
}

func TestPagedTargetPrepareAndApplyReleasePublishesEveryPage(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("paged", 3, MaxDistinctMutations)
	target := newPagedTarget(t, fixture, transactionCodecID(91), pages)
	prepared := target.stageAll()
	control := target.control()
	if !control.Paged || control.State != uint8(distributedtxn.TargetPrepared) ||
		control.Revision != prepared || control.PagesStaged != 3 || control.PagesReleased != 0 ||
		control.PayloadCount != 3*MaxDistinctMutations || control.PrepareTimestamp.IsEmpty() {
		t.Fatalf("prepared paged control = %+v", control)
	}
	if fixture.machine.state.TransactionIntentRows != 3*MaxDistinctMutations ||
		fixture.machine.state.TransactionPayloadRows != 3 {
		t.Fatalf("prepared accounting = %+v", fixture.machine.state)
	}
	if _, err := fixture.machine.PointReadInto(
		1, pages[2][0].Mutations[0].Key, 3, fixture.base.Limits.MaxDocumentBytes, nil,
	); !errors.Is(err, ErrTransactionIntentActive) {
		t.Fatalf("prepared point read error = %v", err)
	}
	requireRows(t, fixture, pages, false)

	expected := prepared
	for page := range uint64(3) {
		result := target.mustApply(target.releaseCommand(true, page, 3, expected))
		if page < 2 {
			if result.Revision != expected+1 {
				t.Fatalf("release page %d revision = %d", page, result.Revision)
			}
			expected++
			continue
		}
		if !result.AffectedRowsValid || result.AffectedRows != 3*MaxDistinctMutations ||
			result.Revision != expected+2 {
			t.Fatalf("final release = %+v", result)
		}
	}
	requireRows(t, fixture, pages, true)
	requireNoTransactionResidue(t, fixture.machine)
	if control := target.control(); control.State != uint8(distributedtxn.TargetReleased) ||
		control.PagesReleased != 3 || control.ResidentMutationBytes != 0 ||
		control.ResidentIntentBytes != 0 {
		t.Fatalf("released paged control = %+v", control)
	}
	// Every page command settles exactly on retry after the release.
	for page := range uint64(3) {
		if completion, _ := openTransactionCompletion(t, fixture.machine, target.stageCommand(page, page)); completion.ResultCode != ResultApplied {
			t.Fatalf("historical stage page %d = %d", page, completion.ResultCode)
		}
	}
	reopened := reopenRelationBundleFixture(t, fixture)
	requireNoTransactionResidue(t, reopened)
}

func TestPagedTargetReleaseResumesAcrossReopen(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("resume", 4, 100)
	target := newPagedTarget(t, fixture, transactionCodecID(92), pages)
	// Restart mid-stage: the reopen scan proves the staged pages from their
	// rows alone.
	target.mustApply(target.stageCommand(0, 0))
	target.mustApply(target.stageCommand(1, 1))
	target.machine = reopenRelationBundleFixture(t, fixture)
	target.mustApply(target.stageCommand(2, 2))
	target.mustApply(target.stageCommand(3, 3))
	expected := uint64(5)
	target.mustApply(target.releaseCommand(true, 0, 4, expected))
	expected++
	// Restart mid-release: pages 1-3 remain, the hold still covers them.
	target.machine = reopenRelationBundleFixture(t, fixture)
	control := target.control()
	if control.State != uint8(distributedtxn.TargetReleasing) || control.PagesReleased != 1 {
		t.Fatalf("releasing control after reopen = %+v", control)
	}
	if target.machine.preparedHolds.min().IsEmpty() {
		t.Fatal("reopen dropped the releasing target's closure hold")
	}
	// An abort cannot overtake a decided apply: it changes nothing.
	target.applyOnly(target.releaseCommand(false, 1, 4, expected))
	if after := target.control(); after.Revision != control.Revision ||
		after.PagesReleased != 1 || after.LastOperation != distributedtxn.ReplicatedApplyReleaseTargetPage {
		t.Fatalf("abort page during apply release moved control to %+v", after)
	}
	for page := uint64(1); page < 4; page++ {
		result := target.mustApply(target.releaseCommand(true, page, 4, expected))
		expected = result.Revision
	}
	requireRows(t, fixture, pages, true)
	requireNoTransactionResidue(t, target.machine)
	if !target.machine.preparedHolds.min().IsEmpty() {
		t.Fatal("released target still holds closure")
	}
	reopened := reopenRelationBundleFixture(t, fixture)
	requireNoTransactionResidue(t, reopened)
}

func TestPagedTargetAbortAfterPrepareRemovesEveryPage(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("abort", 3, 50)
	target := newPagedTarget(t, fixture, transactionCodecID(93), pages)
	expected := target.stageAll()
	for page := range uint64(3) {
		result := target.mustApply(target.releaseCommand(false, page, 3, expected))
		if result.AffectedRowsValid {
			t.Fatalf("abort page %d result = %+v", page, result)
		}
		expected = result.Revision
	}
	requireRows(t, fixture, pages, false)
	requireNoTransactionResidue(t, fixture.machine)
}

func TestPagedTargetCrossPageDuplicateKeyVotesNo(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("dup", 3, 20)
	// Page 1 repeats a key page 0 staged: the split broke a key group.
	pages[1][0].Mutations[7].Key = pages[0][0].Mutations[3].Key
	target := newPagedTarget(t, fixture, transactionCodecID(94), pages)
	target.mustApply(target.stageCommand(0, 0))
	completion, _ := target.apply(target.stageCommand(1, 1))
	if completion.ResultCode != ResultIndexConflict {
		t.Fatalf("cross-page duplicate result = %d, want %d", completion.ResultCode, ResultIndexConflict)
	}
	control := target.control()
	if control.State != uint8(distributedtxn.TargetStaged) || control.PagesStaged != 1 ||
		control.PrepareResultCode != ResultIndexConflict {
		t.Fatalf("refused paged control = %+v", control)
	}
	// The refusal is durable: a retry answers the same vote.
	if completion, _ := openTransactionCompletion(t, fixture.machine, target.stageCommand(1, 1)); completion.ResultCode != ResultIndexConflict {
		t.Fatalf("refusal retry = %d", completion.ResultCode)
	}
	// A refused target can only abort; page 0's rows and intents go.
	target.applyOnly(target.releaseCommand(true, 0, 2, control.Revision))
	if after := target.control(); after.Revision != control.Revision || after.PagesReleased != 0 {
		t.Fatalf("apply release of a refused target moved control to %+v", after)
	}
	target.mustApply(target.releaseCommand(false, 0, 1, control.Revision))
	requireRows(t, fixture, pages[:1], false)
	requireNoTransactionResidue(t, fixture.machine)
	reopened := reopenRelationBundleFixture(t, fixture)
	requireNoTransactionResidue(t, reopened)
}

func TestPagedTargetPageZeroRefusalLeavesOnlyTheVote(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("zero", 2, 4)
	foreign := pagedRows("zero", 1, 1)
	holder := newPagedTarget(t, fixture, transactionCodecID(95), [][]replication.RelationMutationBatch{foreign[0], pagedRows("zz", 1, 1)[0]})
	holder.mustApply(holder.stageCommand(0, 0))
	target := newPagedTarget(t, fixture, transactionCodecID(96), pages)
	target.index = holder.index
	completion, _ := target.apply(target.stageCommand(0, 0))
	if completion.ResultCode != ResultIndexConflict {
		t.Fatalf("page 0 over a foreign intent = %d", completion.ResultCode)
	}
	control := target.control()
	if control.State != uint8(distributedtxn.TargetReleased) || control.PagesStaged != 0 ||
		control.ResidentMutationBytes != 0 || control.ResidentIntentBytes != 0 {
		t.Fatalf("page 0 refusal control = %+v", control)
	}
	if fixture.machine.state.ActiveTransactionCount != 1 {
		t.Fatalf("active after page 0 refusal = %d", fixture.machine.state.ActiveTransactionCount)
	}
}

func TestPagedTargetFinalPrepareProvesThePageChain(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("chain", 3, 8)
	target := newPagedTarget(t, fixture, transactionCodecID(97), pages)
	target.mustApply(target.stageCommand(0, 0))
	target.mustApply(target.stageCommand(1, 1))
	// The final page's bytes differ from the page the root covers.
	honest := target.pages[2]
	target.pages[2] = pagedRows("other", 3, 8)[2]
	completion, _ := target.apply(target.stageCommand(2, 2))
	target.pages[2] = honest
	if completion.ResultCode != ResultIndexConflict {
		t.Fatalf("substituted final page = %d", completion.ResultCode)
	}
	if control := target.control(); control.State != uint8(distributedtxn.TargetStaged) ||
		control.PrepareResultCode != ResultIndexConflict {
		t.Fatalf("chain refusal control = %+v", control)
	}
}

func TestPagedTargetRefusesOutOfOrderPages(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("order", 3, 8)
	target := newPagedTarget(t, fixture, transactionCodecID(98), pages)
	// Page 1 cannot create the target.
	target.applyOnly(target.stageCommand(1, 1))
	key, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleTarget, target.id)
	if _, found, err := fixture.system.Table.AppendRaw(nil, key[:]); err != nil || found {
		t.Fatalf("page 1 created a control: found=%v err=%v", found, err)
	}
	target.mustApply(target.stageCommand(0, 0))
	// Index 2 at the revision page 1 expects skips a page.
	target.applyOnly(target.stageCommand(2, 1))
	if control := target.control(); control.PagesStaged != 1 || control.PrepareResultCode != 0 {
		t.Fatalf("control after refused order = %+v", control)
	}
}

func TestPagedTargetAbortBeforeVoteRemovesStagedPages(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("unvoted", 3, 30)
	target := newPagedTarget(t, fixture, transactionCodecID(99), pages)
	target.mustApply(target.stageCommand(0, 0))
	target.mustApply(target.stageCommand(1, 1))
	// The statement dies mid-stream: two of three pages staged, no vote.
	target.mustApply(target.releaseCommand(false, 0, 2, 2))
	target.machine = reopenRelationBundleFixture(t, fixture)
	if control := target.control(); control.State != uint8(distributedtxn.TargetReleasing) ||
		control.PrepareResultCode != 0 || control.PagesReleased != 1 {
		t.Fatalf("unvoted releasing control = %+v", control)
	}
	target.mustApply(target.releaseCommand(false, 1, 2, 3))
	requireRows(t, fixture, pages, false)
	requireNoTransactionResidue(t, target.machine)
	requireNoTransactionResidue(t, reopenRelationBundleFixture(t, fixture))

	// One staged page goes straight from staged to released.
	single := newPagedTarget(t, fixture, transactionCodecID(100), pagedRows("single", 2, 5))
	single.machine, single.index = target.machine, target.index
	single.fixture.machine = target.machine
	single.mustApply(single.stageCommand(0, 0))
	single.mustApply(single.releaseCommand(false, 0, 1, 1))
	if control := single.control(); control.State != uint8(distributedtxn.TargetReleased) ||
		control.PagesReleased != 1 || control.PrepareResultCode != 0 {
		t.Fatalf("single unvoted abort control = %+v", control)
	}
	requireNoTransactionResidue(t, single.machine)
}

func TestPagedTargetReleasePageRetrySettlesAfterLaterPages(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("retry", 3, 10)
	target := newPagedTarget(t, fixture, transactionCodecID(101), pages)
	expected := target.stageAll()
	page0 := target.releaseCommand(true, 0, 3, expected)
	target.mustApply(page0)
	target.mustApply(target.releaseCommand(true, 1, 3, expected+1))
	completion, result := openTransactionCompletion(t, target.machine, page0)
	if completion.ResultCode != ResultApplied || result.Operation != distributedtxn.ReplicatedApplyReleaseTargetPage {
		t.Fatalf("release page 0 retry = %d %+v", completion.ResultCode, result)
	}
	// An abort of the same page is not the release that applied.
	abort := target.releaseCommand(false, 0, 3, expected)
	if completion, _ := openTransactionCompletion(t, target.machine, abort); completion.ResultCode == ResultApplied {
		t.Fatal("abort page settled as applied after an apply release")
	}
}

// Between release pages a decided commit is partly published. A latest
// point read of an unreleased key meets its intent and must retry; it never
// sees the key's value from before the commit. Latest scans refuse while any
// intent is resident.
func TestPagedTargetReleasingReadsNeverSeePreCommitValues(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("visible", 2, 4)
	target := newPagedTarget(t, fixture, transactionCodecID(102), pages)
	expected := target.stageAll()
	target.mustApply(target.releaseCommand(true, 0, 2, expected))
	released := pages[0][0].Mutations[0]
	got, err := target.machine.PointReadInto(1, released.Key, 3, fixture.base.Limits.MaxDocumentBytes, nil)
	if err != nil || !got.Found || !bytes.Equal(got.Value, released.Value) {
		t.Fatalf("released key read = %+v err=%v", got, err)
	}
	if _, err := target.machine.PointReadInto(
		1, pages[1][0].Mutations[0].Key, 3, fixture.base.Limits.MaxDocumentBytes, nil,
	); !errors.Is(err, ErrTransactionIntentActive) {
		t.Fatalf("unreleased key read error = %v", err)
	}
}

func TestPagedTargetCrossPageUniqueEntryVotesUniqueViolation(t *testing.T) {
	fixture := pagedTestFixture(t)
	entry := []byte{0x91, 0x02, 'u'}
	pages := [][]replication.RelationMutationBatch{
		{{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: entry, Value: []byte(`["row-a"]`),
		}}}},
		{{Relation: 2, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: entry, Value: []byte(`["row-b"]`),
		}}}},
		pagedRows("tail", 1, 1)[0],
	}
	target := newPagedTarget(t, fixture, transactionCodecID(103), pages)
	target.mustApply(target.stageCommand(0, 0))
	completion, _ := target.apply(target.stageCommand(1, 1))
	if want := target.machine.pagedDuplicateKeyResult(2); completion.ResultCode != want {
		t.Fatalf("cross-page unique entry = %d, want %d", completion.ResultCode, want)
	}
}

// The page budget is the group's frozen transaction profile: a page whose
// atomic release (its user writes, intent and row deletes, control and state)
// fits the profile stages and releases, and one more row is refused at
// admission while nothing of it is durable.
func TestPagedTargetPageBudgetIsTheFrozenProfile(t *testing.T) {
	fixture := pagedTestFixture(t)
	budget := fixture.machine.options.TxnLimits.MaxDocuments
	rows := min((budget-3)/2, MaxDistinctMutations)
	t.Logf("profile budget %d documents, page rows %d", budget, rows)
	pages := pagedRows("budget", 3, rows)
	target := newPagedTarget(t, fixture, transactionCodecID(104), pages)
	expected := target.stageAll()
	for page := range uint64(3) {
		expected = target.mustApply(target.releaseCommand(true, page, 3, expected)).Revision
	}
	requireNoTransactionResidue(t, target.machine)
	if rows == MaxDistinctMutations {
		return
	}
	over := newPagedTarget(t, fixture, transactionCodecID(106), pagedRows("over", 2, rows+1))
	if err := fixture.machine.AdmitCommand(over.stageCommand(0, 0)); !errors.Is(err, ErrAdmissionBound) {
		t.Fatalf("page past the profile admission error = %v", err)
	}
	requireNoTransactionResidue(t, fixture.machine)
}

func TestPagedTargetRecoveryReadReportsProgress(t *testing.T) {
	fixture := pagedTestFixture(t)
	target := newPagedTarget(t, fixture, transactionCodecID(105), pagedRows("recover", 3, 3))
	expected := target.stageAll()
	target.mustApply(target.releaseCommand(true, 0, 3, expected))
	records := make([]TransactionRecoveryRecord, 0, 1)
	recovery, err := target.machine.TransactionRecoveryReadInto(TransactionRecoveryReadRequest{
		Kind: TransactionRecoveryLookupTarget, ID: target.id, MinimumApplied: 1,
		MaxRows: 1, MaxBytes: TransactionRecoverySummaryBytes,
	}, records, nil)
	if err != nil || len(recovery.Records) != 1 {
		t.Fatalf("recovery read = %+v err=%v", recovery, err)
	}
	record := recovery.Records[0]
	if !record.Paged || record.PagesStaged != 3 || record.PagesReleased != 1 ||
		record.State != uint8(distributedtxn.TargetReleasing) {
		t.Fatalf("paged recovery record = %+v", record)
	}
}

func (target *pagedTarget) beginCommand() []byte {
	t, fixture, id, pages := target.t, target.fixture, target.id, target.pages
	payload, err := distributedtxn.AppendCoordinator(nil, distributedtxn.CoordinatorRecord{
		ID: id, State: distributedtxn.CoordinatorStaging, Revision: 1,
		CatalogGeneration: fixture.binding.SchemaGeneration, RecoveryLease: 1,
		Targets: []distributedtxn.TransactionTargetRef{{
			Distribution:         []byte(fixture.binding.Distribution),
			Shard:                []byte(fixture.binding.Shard),
			RoutingVersion:       fixture.binding.RoutingVersion,
			AllocationGeneration: fixture.binding.AllocationGeneration,
			OwnershipEpoch:       fixture.binding.OwnershipEpoch,
			AuthorityWitness:     transactionRouteAuthorityWitness(fixture.binding, fixture.machine.manifestDigest),
			MutationDigest:       target.root, State: distributedtxn.TargetStaged,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	beginControl := distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedBeginPrepareCoordinator,
		ID: id, PayloadKind: distributedtxn.ReplicatedPayloadCoordinator, Payload: payload,
		Target: target.stage(), Page: distributedtxn.TargetPage{Paged: true},
	}
	return transactionCompletionCommand(t, fixture.binding, beginControl, pages[0])
}

// A coordinator begin stages its own paged target's page 0 in the same
// entry. The coordinator cannot commit until the final page votes yes.
func TestPagedCoordinatorBeginStagesPageZeroAndCommitsAfterVote(t *testing.T) {
	fixture := pagedTestFixture(t)
	id := transactionCodecID(107)
	pages := pagedRows("begin", 3, 20)
	target := newPagedTarget(t, fixture, id, pages)
	begin := target.beginCommand()
	if result := target.mustApply(begin); result.Revision != 1 {
		t.Fatalf("paged begin result = %+v", result)
	}
	if control := target.control(); !control.Paged || control.PagesStaged != 1 ||
		control.State != uint8(distributedtxn.TargetStaged) {
		t.Fatalf("begin-staged target = %+v", control)
	}
	commit := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedCommitCoordinator,
		ID: id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}, nil)
	// No commit before the own target votes.
	target.applyOnly(commit)
	coordinatorKey, _ := TransactionControlStorageKey(distributedtxn.ReplicatedRoleCoordinator, id)
	raw, _, err := fixture.system.Table.AppendRaw(nil, coordinatorKey[:])
	if err != nil {
		t.Fatal(err)
	}
	if coordinator, err := OpenTransactionControl(raw); err != nil ||
		distributedtxn.CoordinatorState(coordinator.State) != distributedtxn.CoordinatorStaging {
		t.Fatalf("coordinator committed before the vote: %+v err=%v", coordinator.TransactionControl, err)
	}
	target.machine = reopenRelationBundleFixture(t, fixture)
	target.mustApply(target.stageCommand(1, 1))
	target.mustApply(target.stageCommand(2, 2))
	commit = transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedCommitCoordinator,
		ID: id, ExpectedRevision: 1, PayloadKind: distributedtxn.ReplicatedPayloadNone,
	}, nil)
	target.mustApply(commit)
	expected := uint64(4)
	for page := range uint64(3) {
		expected = target.mustApply(target.releaseCommand(true, page, 3, expected)).Revision
	}
	retire := transactionCompletionCommand(t, fixture.binding, distributedtxn.ReplicatedCommand{
		Role: distributedtxn.ReplicatedRoleCoordinator, Operation: distributedtxn.ReplicatedRetireCoordinator,
		ID: id, ExpectedRevision: 2, PayloadKind: distributedtxn.ReplicatedPayloadRetirement,
		Payload: transactionRetirementPayload(t, distributedtxn.ReplicatedRetirementSummary{
			AffectedRows: 60, AffectedRowsValid: true,
		}),
	}, nil)
	target.mustApply(retire)
	requireRows(t, fixture, pages, true)
	requireNoTransactionResidue(t, target.machine)
	if completion, _ := openTransactionCompletion(t, target.machine, begin); completion.ResultCode != ResultApplied {
		t.Fatalf("retired paged begin retry = %d", completion.ResultCode)
	}
	requireNoTransactionResidue(t, reopenRelationBundleFixture(t, fixture))
}

// Reopen authenticates every resident page against the page chain: a
// substituted row of the same size and keys is corruption.
func TestPagedTargetReopenRejectsSubstitutedPage(t *testing.T) {
	wide := durable.Options{MaxBatchDocuments: MaxDistinctMutations}
	fixture := newRelationBundleFixtureWithSystemOptions(
		t, false, false, wide, wide, RelationGlobalIndex,
		durable.Options{OpaqueValues: true, MaxBatchDocuments: 2*MaxDistinctMutations + 8},
	)
	pages := pagedRows("tamper", 3, 6)
	target := newPagedTarget(t, fixture, transactionCodecID(108), pages)
	target.mustApply(target.stageCommand(0, 0))
	target.mustApply(target.stageCommand(1, 1))
	forged := pages[1][0]
	forged.Mutations = append([]replication.Mutation(nil), forged.Mutations...)
	value := bytes.Clone(forged.Mutations[0].Value)
	value[len(value)-2] ^= 1
	forged.Mutations[0].Value = value
	honest := target.pages[1]
	target.pages[1] = []replication.RelationMutationBatch{forged}
	opened, err := replication.OpenCommand(target.stageCommand(1, 1))
	target.pages[1] = honest
	if err != nil {
		t.Fatal(err)
	}
	relations := opened.RelationBatches()
	if !relations.Next() {
		t.Fatal("forged command has no relation batch")
	}
	row, err := AppendTransactionPagedRelationPayload(nil, target.id, 1, relations.Batch())
	if err != nil {
		t.Fatal(err)
	}
	key, _ := TransactionPagedRelationPayloadStorageKey(target.id, 1, 1)
	if err := fixture.system.Table.Update(func(batch *durable.WriteBatch) error {
		return batch.Put(key[:], row)
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenBundle(
		fixture.binding, testBootstrap(), fixture.system,
		relationBundleTables(fixture.base, fixture.global, fixture.index, fixture.second),
		fixture.log, fixture.options,
	); !errors.Is(err, ErrTransactionStateCorrupt) || !strings.Contains(err.Error(), "page chain") {
		t.Fatalf("reopen over a substituted page error = %v", err)
	}
}

// The open precondition of paging: a key under any live intent, staged by
// any page of any target, is refused by every write lane until it releases.
func TestPagedIntentBlocksEveryWriteLane(t *testing.T) {
	fixture := pagedTestFixture(t)
	pages := pagedRows("lane", 2, 4)
	holder := newPagedTarget(t, fixture, transactionCodecID(109), pages)
	holder.mustApply(holder.stageCommand(0, 0))
	key := pages[0][0].Mutations[2].Key
	write := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
		Kind: replication.MutationPut, Key: key, Value: []byte(`{"email":"lane@example.com"}`),
	}}}}
	index := holder.index

	// Ordinary replicated mutation batch.
	normal := fixture.command(t, 1, write...)
	if _, err := fixture.machine.ApplyNormal(normalMeta(index), normal); err != nil {
		t.Fatal(err)
	}
	index++
	if completion, _, _ := openMutationCompletion(t, fixture.machine, normal); completion.ResultCode != ResultIntentBusy {
		t.Fatalf("mutation lane over a paged intent = %d", completion.ResultCode)
	}
	// One-round single-target transaction.
	direct := transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, transactionCodecID(110), distributedtxn.ReplicatedApplySingleTarget, 1, write,
	), write)
	if _, err := fixture.machine.ApplyNormal(normalMeta(index), direct); err != nil {
		t.Fatal(err)
	}
	index++
	if completion, _ := openTransactionCompletion(t, fixture.machine, direct); completion.ResultCode != ResultIntentBusy {
		t.Fatalf("single-target lane over a paged intent = %d", completion.ResultCode)
	}
	// Unpaged two-phase prepare.
	prepare := transactionCompletionCommand(t, fixture.binding, fusedTargetControl(
		t, fixture, transactionCodecID(111), distributedtxn.ReplicatedStagePrepareTarget, 0, write,
	), write)
	if _, err := fixture.machine.ApplyNormal(normalMeta(index), prepare); err != nil {
		t.Fatal(err)
	}
	if completion, _ := openTransactionCompletion(t, fixture.machine, prepare); completion.ResultCode != ResultIndexConflict {
		t.Fatalf("two-phase prepare over a paged intent = %d", completion.ResultCode)
	}
	if got, found, err := fixture.base.Table.AppendRaw(nil, key); err != nil || found {
		t.Fatalf("blocked key written: %q found=%v err=%v", got, found, err)
	}
}

func TestPageIntentIndexCollisionAndWrap(t *testing.T) {
	index := newPageIntentIndex(4)
	var rows []transactionRowMutation
	for i := 0; len(rows) < 8; i++ {
		key := []byte(fmt.Sprintf("intent-%d", i))
		if maphash.Bytes(index.seed, key)%8 != 7 {
			continue
		}
		// Interleave unrelated payload rows, just as a multi-table page does.
		rows = append(rows, transactionRowMutation{key: []byte("payload")})
		if index.findOrReserve(rows, key) != nil {
			t.Fatalf("false duplicate for %q", key)
		}
		rows = append(rows, transactionRowMutation{key: key})
	}
	for i := 1; i < len(rows); i += 2 {
		if index.findOrReserve(rows, bytes.Clone(rows[i].key)) != &rows[i] {
			t.Fatalf("missed duplicate at row %d", i)
		}
	}
}
