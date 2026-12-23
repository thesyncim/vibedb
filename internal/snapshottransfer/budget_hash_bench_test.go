package snapshottransfer

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
)

func BenchmarkBudgetedHashChunk(b *testing.B) {
	budget, err := migrationbudget.New(transferBudgetConfig(4, 1<<30, 1<<20))
	if err != nil {
		b.Fatal(err)
	}
	chunk := make([]byte, 64<<10)
	for i := range chunk {
		chunk[i] = byte(i)
	}
	ctx := context.Background()
	b.SetBytes(int64(len(chunk)))
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := budgetedHashChunk(ctx, budget, chunk); err != nil {
			b.Fatal(err)
		}
	}
}
