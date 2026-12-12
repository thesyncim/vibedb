package pgclient_test

import "testing"

// TestORMCompatibilityScorecard emits the consolidated side-by-side
// compatibility scorecard comparing Embedded vs RF3 Cluster endpoints across
// GORM, SQLAlchemy, and Prisma. When run standalone without the ORM test
// suites, it skips cleanly.
func TestORMCompatibilityScorecard(t *testing.T) {
	entries := globalORMScorecard.snapshot("")
	if len(entries) == 0 {
		t.Skip("run with -run 'TestORM' to populate the full ORM compatibility scorecard")
	}
	t.Log(globalORMScorecard.formatReport(""))
}
