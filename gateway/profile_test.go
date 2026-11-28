package gateway

import "testing"

func TestDefaultProfilesBoundedConcurrency(t *testing.T) {
	profiles := DefaultProfiles()
	interactive, ok := profiles[ClassInteractive]
	if !ok {
		t.Fatal("missing ClassInteractive profile")
	}
	if interactive.MaxConcurrency != 32 {
		t.Fatalf("ClassInteractive.MaxConcurrency = %d, want 32", interactive.MaxConcurrency)
	}
	for _, class := range []OperationClass{ClassInteractive, ClassBatch, ClassAdmin} {
		p, exists := profiles[class]
		if !exists {
			t.Fatalf("missing profile for %s", class)
		}
		if p.MaxConcurrency <= 0 || p.MaxAggregateRows == 0 || p.MaxAggregateBytes == 0 ||
			p.PerShardRows == 0 || p.PerShardBytes == 0 ||
			p.MaxTransactionMutations == 0 || p.MaxTransactionBytes == 0 ||
			p.GlobalDeadline <= 0 || p.PerShardDeadline <= 0 {
			t.Fatalf("profile %s has unbounded/zero cap: %+v", class, p)
		}
	}
}
