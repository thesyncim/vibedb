package gateway

import (
	"errors"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

func pagedTestBatch(relation replication.RelationID, rows, valueBytes int) replication.RelationMutationBatch {
	mutations := make([]replication.Mutation, rows)
	value := make([]byte, valueBytes)
	for i := range mutations {
		mutations[i] = replication.Mutation{
			Kind:  replication.MutationPut,
			Key:   []byte(fmt.Sprintf("k%09d", i)),
			Value: value,
		}
	}
	return replication.RelationMutationBatch{Relation: relation, Mutations: mutations}
}

func checkTargetPages(t *testing.T, batches []replication.RelationMutationBatch, pages [][]replication.RelationMutationBatch) {
	t.Helper()
	// Every mutation appears exactly once, in order, and each page fits one
	// command.
	type cursor struct{ batch, row int }
	at := cursor{}
	for p, page := range pages {
		bytes := 0
		for i, batch := range page {
			if i > 0 && page[i-1].Relation >= batch.Relation {
				t.Fatalf("page %d relations out of order", p)
			}
			if len(batch.Mutations) == 0 || len(batch.Mutations) > replicatedstate.MaxDistinctMutations {
				t.Fatalf("page %d relation %d has %d mutations", p, batch.Relation, len(batch.Mutations))
			}
			for _, mutation := range batch.Mutations {
				for at.row == len(batches[at.batch].Mutations) {
					at = cursor{batch: at.batch + 1}
				}
				want := batches[at.batch]
				if want.Relation != batch.Relation || string(want.Mutations[at.row].Key) != string(mutation.Key) {
					t.Fatalf("page %d: got %d/%s, want %d/%s", p, batch.Relation, mutation.Key, want.Relation, want.Mutations[at.row].Key)
				}
				at.row++
				bytes += estimatedMutationWireBytes(mutation)
			}
		}
		if len(pages) > 1 && bytes > pagedTargetPageBytes {
			t.Fatalf("page %d holds %d bytes, bound %d", p, bytes, pagedTargetPageBytes)
		}
	}
	for at.batch < len(batches) && at.row == len(batches[at.batch].Mutations) {
		at = cursor{batch: at.batch + 1}
	}
	if at.batch != len(batches) {
		t.Fatalf("pages dropped mutations from batch %d row %d", at.batch, at.row)
	}
}

func TestSplitTargetPagesKeepsSingleCommandTarget(t *testing.T) {
	batches := []replication.RelationMutationBatch{
		pagedTestBatch(1, replicatedstate.MaxDistinctMutations, 16),
		pagedTestBatch(2, 3, 16),
	}
	pages, err := splitTargetPages(batches)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) != 1 || len(pages[0]) != 2 || &pages[0][0] != &batches[0] {
		t.Fatalf("a target that fits one command must be returned unchanged, got %d pages", len(pages))
	}
}

func TestSplitTargetPagesByRowCount(t *testing.T) {
	batches := []replication.RelationMutationBatch{
		pagedTestBatch(1, 1000, 8),
		pagedTestBatch(4, 10, 8),
	}
	pages, err := splitTargetPages(batches)
	if err != nil {
		t.Fatal(err)
	}
	checkTargetPages(t, batches, pages)
	// 1000 = 3*256 + 232; the last relation-1 chunk shares a page with
	// relation 4.
	if len(pages) != 4 || len(pages[3]) != 2 || len(pages[3][0].Mutations) != 232 {
		t.Fatalf("unexpected page shape: %d pages", len(pages))
	}
	again, err := splitTargetPages(batches)
	if err != nil {
		t.Fatal(err)
	}
	id := distributedtxn.ID{7}
	first, err := targetPageRoot(id, pages)
	if err != nil {
		t.Fatal(err)
	}
	second, err := targetPageRoot(id, again)
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Fatal("a retry must rebuild the same page chain")
	}
	if other, _ := targetPageRoot(distributedtxn.ID{8}, pages); other == first {
		t.Fatal("the page root must bind the transaction id")
	}
}

func TestSplitTargetPagesByBytes(t *testing.T) {
	// 64 rows of 1 MiB exceed one command and are cut by size, not count.
	batches := []replication.RelationMutationBatch{pagedTestBatch(3, 64, 1<<20)}
	pages, err := splitTargetPages(batches)
	if err != nil {
		t.Fatal(err)
	}
	if len(pages) < 2 {
		t.Fatalf("got %d pages", len(pages))
	}
	checkTargetPages(t, batches, pages)
}

func TestSplitTargetPagesRejectsMutationLargerThanPage(t *testing.T) {
	batches := []replication.RelationMutationBatch{pagedTestBatch(3, 2, pagedTargetPageBytes)}
	if _, err := splitTargetPages(batches); !errors.Is(err, ErrTransactionMutationLimit) {
		t.Fatalf("got %v", err)
	}
}

func TestSplitTargetPagesMillionRows(t *testing.T) {
	if testing.Short() {
		t.Skip("large split")
	}
	batches := []replication.RelationMutationBatch{pagedTestBatch(1, 1_000_000, 32)}
	pages, err := splitTargetPages(batches)
	if err != nil {
		t.Fatal(err)
	}
	if want := (1_000_000 + replicatedstate.MaxDistinctMutations - 1) / replicatedstate.MaxDistinctMutations; len(pages) != want {
		t.Fatalf("got %d pages, want %d", len(pages), want)
	}
	checkTargetPages(t, batches, pages)
}

func TestPagedDecisionRequiresMatchingRelease(t *testing.T) {
	r := replicatedstate.TransactionRecoveryRecord{Paged: true, PagesStaged: 2, PagesReleased: 2, State: uint8(distributedtxn.TargetReleased)}
	for _, commit := range []bool{false, true} {
		r.AffectedRowsValid = commit
		if err := checkPagedDecision(r, commit); err != nil {
			t.Fatal(err)
		}
		if err := checkPagedDecision(r, !commit); !errors.Is(err, ErrReplicatedTransaction) {
			t.Fatal(err)
		}
		r.PagesReleased--
		if err := checkPagedDecision(r, commit); !errors.Is(err, ErrReplicatedTransaction) {
			t.Fatal(err)
		}
		r.PagesReleased++
	}
}
