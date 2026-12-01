package gateway

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// The per-statement tracker only certifies that a block fits; whenever it
// does, the exact COMMIT lowering of the same entries must accept them, and
// whenever a statement fails for size the exact lowering of the block with
// that statement must refuse it. Random blocks of writes, validated reads,
// savepoint rollbacks and failed statements around the 64-key bound.
func TestInteractiveLimitTrackerAgreesWithTheExactLowering(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	committer, _ := newMemoryInteractiveCommitter(t, executor)
	snapshot := executor.catalog.Current()
	left := shardKeys(t, snapshot, "messages", "left", "lim", 72)
	right := shardKeys(t, snapshot, "messages", "right", "lim", 8)
	pool := append(append([]string{}, left...), right...)
	ctx := t.Context()
	random := rand.New(rand.NewPCG(7, 11))
	statements, refused := 0, 0
	for block := range 24 {
		dtx, err := executor.BeginDistributedTx(ctx, committer, driver.TxOptions{Isolation: driver.IsolationSerializable})
		if err != nil {
			t.Fatal(err)
		}
		savepoints := 0
		for step := range 240 {
			key := pool[random.IntN(len(pool))]
			var text string
			switch op := random.IntN(20); {
			case op < 12:
				text = fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', %d)`, key, step)
			case op < 14:
				text = fmt.Sprintf(`UPDATE messages SET n = %d WHERE id = '%s'`, step, key)
			case op < 17:
				// A delete of an absent row is a validated read.
				text = fmt.Sprintf(`DELETE FROM messages WHERE id = '%s'`, key)
			case op < 19:
				name := fmt.Sprintf("s%d", savepoints%3)
				savepoints++
				if err := dtx.Savepoint(name); err != nil {
					t.Fatal(err)
				}
				continue
			default:
				name := fmt.Sprintf("s%d", random.IntN(3))
				if err := dtx.RollbackTo(name); err != nil && !errors.Is(err, distributedtxn.ErrSavepointNotFound) {
					t.Fatalf("block %d: rollback to %s: %v", block, name, err)
				}
			}
			if text == "" {
				goto check
			}
			_, err = dtx.ExecSQL(ctx, text, nil)
			statements++
			if errors.Is(err, distributedtxn.ErrTxnLimitExceeded) {
				refused++
				// The statement was rolled back; re-applying it must be
				// what the exact lowering refuses. Check the block without
				// it fits, then stop the block (it is failed).
				entries, entriesErr := dtx.txn.Entries()
				if entriesErr != nil {
					t.Fatal(entriesErr)
				}
				if exact := committer.CheckLimits(entries); exact != nil {
					t.Fatalf("block %d step %d: the block before a refused statement does not fit: %v", block, step, exact)
				}
				break
			}
		check:
			entries, entriesErr := dtx.txn.Entries()
			if entriesErr != nil {
				t.Fatal(entriesErr)
			}
			if exact := committer.CheckLimits(entries); exact != nil {
				t.Fatalf("block %d step %d: the tracker accepted a block the exact lowering refuses: %v", block, step, exact)
			}
		}
		_ = dtx.Rollback(ctx)
	}
	if refused == 0 || statements < 1000 {
		t.Fatalf("statements=%d refused=%d: the blocks never reached the bound", statements, refused)
	}
}

// The same agreement on a table with a unique global index across two data
// groups: random inserts, updates and deletes with colliding, moving and
// oversized indexed values. A statement the tracker accepts never leaves a
// block the exact lowering refuses, and an oversized index entry is refused
// at its statement.
func TestInteractiveLimitTrackerAgreesWithGlobalIndexes(t *testing.T) {
	cluster, _ := newRF3DMLCluster(t)
	executor := cluster.planner
	committer, _ := newMemoryInteractiveCommitter(t, executor)
	left := cluster.findKeysOnShard("left", "glim-", 40)
	right := cluster.findKeysOnShard("right", "glim-", 40)
	pool := append(append([]string{}, left...), right...)
	ctx := t.Context()
	random := rand.New(rand.NewPCG(3, 5))
	oversized, refusedAtStatement := 0, 0
	for block := range 16 {
		dtx, err := executor.BeginDistributedTx(ctx, committer, driver.TxOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for step := range 160 {
			key := pool[random.IntN(len(pool))]
			email := fmt.Sprintf("u%d@x", random.IntN(48))
			if random.IntN(25) == 0 {
				email = strings.Repeat("e", 300) + "@x"
				oversized++
			}
			var text string
			switch op := random.IntN(10); {
			case op < 6:
				text = fmt.Sprintf(`INSERT INTO accounts (id, tier, email, n) VALUES ('%s', 'gold', '%s', %d)`, key, email, step)
			case op < 8:
				text = fmt.Sprintf(`UPDATE accounts SET email = '%s' WHERE id = '%s'`, email, key)
			default:
				text = fmt.Sprintf(`DELETE FROM accounts WHERE id = '%s'`, key)
			}
			_, err := dtx.ExecSQL(ctx, text, nil)
			if errors.Is(err, distributedtxn.ErrTxnLimitExceeded) {
				refusedAtStatement++
				break
			}
			entries, entriesErr := dtx.txn.Entries()
			if entriesErr != nil {
				t.Fatal(entriesErr)
			}
			if exact := committer.CheckLimits(entries); exact != nil {
				t.Fatalf("block %d step %d after %q (err=%v): the tracker accepted a block the exact lowering refuses: %v",
					block, step, text, err, exact)
			}
		}
		_ = dtx.Rollback(ctx)
	}
	if oversized == 0 || refusedAtStatement == 0 {
		t.Fatalf("oversized=%d refusedAtStatement=%d: the bound was never exercised", oversized, refusedAtStatement)
	}
}
