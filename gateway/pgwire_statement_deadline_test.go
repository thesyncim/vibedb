package gateway

import (
	"context"
	"testing"
	"time"
)

// A routed read's budget is what remains of statement_timeout, or none:
// never the operation profile's fixed deadline.
func TestStatementDeadlineFollowsStatementTimeout(t *testing.T) {
	global, perShard := statementDeadline(context.Background())
	if global != unboundedStatementDeadline || perShard != unboundedStatementDeadline {
		t.Fatalf("no statement_timeout gave %v / %v, want unbounded", global, perShard)
	}
	if time.Now().Add(global).Before(time.Now()) {
		t.Fatal("unbounded deadline overflowed")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	global, perShard = statementDeadline(ctx)
	if global <= 80*time.Second || global > 90*time.Second || perShard != global {
		t.Fatalf("statement_timeout 90s gave %v / %v", global, perShard)
	}
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	if global, _ = statementDeadline(expired); global <= 0 {
		t.Fatalf("expired statement gave %v, want a positive budget that expires at once", global)
	}
	p := Profile{GlobalDeadline: unboundedStatementDeadline, PerShardDeadline: unboundedStatementDeadline}.withDefaults()
	if p.GlobalDeadline != unboundedStatementDeadline || p.PerShardDeadline != unboundedStatementDeadline {
		t.Fatal("profile defaults replaced the unbounded deadline")
	}
}
