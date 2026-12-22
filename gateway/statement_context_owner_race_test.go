//go:build race

package gateway

import (
	"context"
	"testing"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestStatementContextRejectsUnmarkedParallelUse(t *testing.T) {
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	c := &statementContext{}
	if _, err := c.arm(context.Background(), authority, nil); err != nil {
		t.Fatal(err)
	}
	c.owner.claim()
	c.owner.claim()
	recovered := make(chan any)
	go func() {
		defer func() { recovered <- recover() }()
		c.owner.claim()
	}()
	if <-recovered == nil {
		t.Fatal("a second goroutine used the statement's workspace")
	}
	next := c.disarm()
	if _, err := next.arm(context.Background(), authority, nil); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer func() { recovered <- recover() }()
		next.owner.claim()
	}()
	if r := <-recovered; r != nil {
		t.Fatalf("the next statement: %v", r)
	}
	next.disarm()
}
