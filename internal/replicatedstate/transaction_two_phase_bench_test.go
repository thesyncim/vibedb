package replicatedstate

import (
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// BenchmarkTransactionFusedPrepareApplyRelease measures one participant's
// share of a two-phase commit: the fused prepare entry and the apply-release
// entry that publishes its row. Every iteration is a fresh transaction on a
// fresh key, so no iteration takes a duplicate fast path.
func BenchmarkTransactionFusedPrepareApplyRelease(b *testing.B) {
	benchmarkTransactionFusedPrepareApplyRelease(b, false)
}

// BenchmarkTransactionFusedPrepareApplyReleaseArmed is the same pair with
// the group's as-of window armed.
func BenchmarkTransactionFusedPrepareApplyReleaseArmed(b *testing.B) {
	benchmarkTransactionFusedPrepareApplyRelease(b, true)
}

func benchmarkTransactionFusedPrepareApplyRelease(b *testing.B, armed bool) {
	fixture := newRelationBundleFixture(b, true)
	if armed {
		armBenchmarkWindow(b, fixture.machine)
	}
	type pair struct{ prepare, finish []byte }
	pairs := make([]pair, b.N)
	for i := range pairs {
		var id distributedtxn.ID
		binary.BigEndian.PutUint64(id[0:8], uint64(i)+1)
		id[15] = 0xa5
		key := []byte(fmt.Sprintf("bench-%09d", i))
		batches := []replication.RelationMutationBatch{{Relation: 1, Mutations: []replication.Mutation{{
			Kind: replication.MutationPutAbsentOrEqual, Key: key,
			Value: []byte(fmt.Sprintf(`{"email":"b%d@example.com","n":1}`, i)),
		}}}}
		prepare := fusedTargetControl(b, fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches)
		finish := fusedTargetControl(b, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil)
		// Each commit publishes above the previous one, as decisions over a
		// growing clock do, so every iteration raises the commit clock.
		finish.CommitTimestamp = hlc.Timestamp{WallTime: 1<<40 + 2*int64(i)}
		pairs[i] = pair{
			prepare: transactionCompletionCommand(b, fixture.binding, prepare, batches),
			finish:  transactionCompletionCommand(b, fixture.binding, finish, nil),
		}
	}
	index := uint64(3)
	b.ReportAllocs()
	b.ResetTimer()
	for i := range pairs {
		if _, err := fixture.machine.ApplyNormal(normalMeta(index), pairs[i].prepare); err != nil {
			b.Fatalf("prepare %d: %v", i, err)
		}
		if _, err := fixture.machine.ApplyNormal(normalMeta(index+1), pairs[i].finish); err != nil {
			b.Fatalf("apply-release %d: %v", i, err)
		}
		index += 2
	}
}

// BenchmarkTransactionPagedStageRelease measures one paged participant end to
// end: rows/page rows per page staged, voted and released, reported per row.
func BenchmarkTransactionPagedStageRelease(b *testing.B) {
	for _, shape := range []struct{ pages, rows int }{{2, 256}, {8, 256}} {
		b.Run(fmt.Sprintf("pages=%d/rows=%d", shape.pages, shape.rows), func(b *testing.B) {
			fixture := pagedTestFixture(b)
			commands := make([][]byte, 0, b.N*2*shape.pages)
			for i := range b.N {
				var id distributedtxn.ID
				binary.BigEndian.PutUint64(id[0:8], uint64(i)+1)
				id[15] = 0x5a
				target := newPagedTarget(b, fixture, id, pagedRows(fmt.Sprintf("b%d", i), shape.pages, shape.rows))
				pages := uint64(shape.pages)
				for page := range pages {
					commands = append(commands, target.stageCommand(page, page))
				}
				expected := pages + 1
				for page := range pages {
					commands = append(commands, target.releaseCommand(true, page, pages, expected))
					expected++
				}
			}
			index := uint64(3)
			b.ReportAllocs()
			b.ResetTimer()
			for _, command := range commands {
				if _, err := fixture.machine.ApplyNormal(normalMeta(index), command); err != nil {
					b.Fatal(err)
				}
				index++
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*shape.pages*shape.rows), "ns/row")
			requireNoTransactionResidue(b, fixture.machine)
		})
	}
}

// BenchmarkTransactionUnpagedPrepareRelease256 is the unpaged baseline at the
// per-relation bound, for comparison with the paged path per row.
func BenchmarkTransactionUnpagedPrepareRelease256(b *testing.B) {
	fixture := pagedTestFixture(b)
	commands := make([][]byte, 0, 2*b.N)
	for i := range b.N {
		var id distributedtxn.ID
		binary.BigEndian.PutUint64(id[0:8], uint64(i)+1)
		id[15] = 0x6b
		batches := pagedRows(fmt.Sprintf("u%d", i), 1, 256)[0]
		commands = append(commands,
			transactionCompletionCommand(b, fixture.binding, fusedTargetControl(b, fixture, id, distributedtxn.ReplicatedStagePrepareTarget, 0, batches), batches),
			transactionCompletionCommand(b, fixture.binding, fusedTargetControl(b, fixture, id, distributedtxn.ReplicatedApplyReleaseTarget, 2, nil), nil))
	}
	index := uint64(3)
	b.ReportAllocs()
	b.ResetTimer()
	for _, command := range commands {
		if _, err := fixture.machine.ApplyNormal(normalMeta(index), command); err != nil {
			b.Fatal(err)
		}
		index++
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*256), "ns/row")
	requireNoTransactionResidue(b, fixture.machine)
}
