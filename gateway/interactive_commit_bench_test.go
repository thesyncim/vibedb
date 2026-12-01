package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// BenchmarkInteractiveBlockStatements runs a block of n single-row INSERT
// statements through the session, every statement's size check included,
// and rolls it back. ns/op divided by n is the per-statement cost; it must
// not grow with n.
func BenchmarkInteractiveBlockStatements(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	committer, _ := newMemoryInteractiveCommitter(b, executor)
	snapshot := executor.catalog.Current()
	ctx := b.Context()
	for _, n := range []int{16, 64} {
		keys := shardKeys(b, snapshot, "messages", "left", "stmt", n)
		statements := make([]string, n)
		for i, id := range keys {
			statements[i] = fmt.Sprintf(`INSERT INTO messages (id, n) VALUES ('%s', %d)`, id, i)
		}
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				dtx, err := executor.BeginDistributedTx(ctx, committer, driver.TxOptions{})
				if err != nil {
					b.Fatal(err)
				}
				for _, statement := range statements {
					if _, err := dtx.ExecSQL(ctx, statement, nil); err != nil {
						b.Fatal(err)
					}
				}
				if err := dtx.Rollback(ctx); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/stmt")
		})
	}
}

// BenchmarkInteractiveCommitLowering measures lowering a buffered block of n
// inserts on one group to its durable request targets, plus the payload
// bound check: the exact check COMMIT runs, and a statement runs when a
// tracked bound reaches its limit.
func BenchmarkInteractiveCommitLowering(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	committer, _ := newMemoryInteractiveCommitter(b, executor)
	snapshot := executor.catalog.Current()
	for _, n := range []int{1, 16, 64} {
		keys := shardKeys(b, snapshot, "messages", "left", "bench", n)
		entries := make([]distributedtxn.CommitEntry, n)
		for i, id := range keys {
			key, err := interactiveScalarKey("messages", distribution.NewString(id))
			if err != nil {
				b.Fatal(err)
			}
			entries[i] = distributedtxn.CommitEntry{
				Key: key, Op: distributedtxn.WriteOpPut,
				Value: []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, id, i)),
			}
		}
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := committer.CheckLimits(entries); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
