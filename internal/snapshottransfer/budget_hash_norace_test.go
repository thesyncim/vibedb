//go:build !race

package snapshottransfer

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/migrationbudget"
)

func TestBudgetedHashChunkZeroAllocs(t *testing.T) {
	budget, err := migrationbudget.New(transferBudgetConfig(4, 1<<30, 1<<20))
	if err != nil {
		t.Fatal(err)
	}
	chunk := make([]byte, 64<<10)
	ctx := context.Background()
	if _, err := budgetedHashChunk(ctx, budget, chunk); err != nil {
		t.Fatal(err)
	}
	if n := testing.AllocsPerRun(50, func() {
		if _, err := budgetedHashChunk(ctx, budget, chunk); err != nil {
			t.Fatal(err)
		}
	}); n != 0 {
		t.Fatalf("budgetedHashChunk allocated %.2f times per run, want 0", n)
	}
}
