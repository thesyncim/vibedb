package gateway

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

// BenchmarkInteractiveCommitLowering measures lowering a buffered block of n
// inserts on one group to its durable request targets, plus the payload
// bound check. CheckLimits runs this once per statement, so a block of n
// single-row statements costs n lowerings.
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
