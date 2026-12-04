package sql

import "testing"

func TestParseSelectAsOfSystemTime(t *testing.T) {
	cases := []struct {
		name         string
		query        string
		wantRaw      string
		wantFollower bool
		wantAlias    string
	}{
		{
			name:      "relative duration without alias",
			query:     `SELECT id, name FROM users AS OF SYSTEM TIME '-5s' WHERE id = 1`,
			wantRaw:   "-5s",
			wantAlias: "users",
		},
		{
			name:      "rfc3339 timestamp with explicit AS alias",
			query:     `SELECT u.id FROM users AS u AS OF SYSTEM TIME '2026-05-01T12:00:00Z' ORDER BY u.id`,
			wantRaw:   "2026-05-01T12:00:00Z",
			wantAlias: "u",
		},
		{
			name:         "follower_read_timestamp",
			query:        `SELECT count(*) FROM orders o AS OF SYSTEM TIME follower_read_timestamp()`,
			wantFollower: true,
			wantAlias:    "o",
		},
		{
			name:      "nanosecond integer",
			query:     `SELECT id FROM events AS OF SYSTEM TIME 1700000000000000000`,
			wantRaw:   "1700000000000000000",
			wantAlias: "events",
		},
		{
			name:      "join with AS OF SYSTEM TIME",
			query:     `SELECT a.id FROM accounts a JOIN orders o ON a.id = o.account_id AS OF SYSTEM TIME '-250ms' WHERE a.id = 7`,
			wantRaw:   "-250ms",
			wantAlias: "a",
		},
	}

	var p Parser
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var stmt SelectStmt
			if err := p.Parse(&stmt, tc.query); err != nil {
				t.Fatalf("Parse(%q): %v", tc.query, err)
			}
			asOf := stmt.AsOfSystemTimeClause()
			if asOf == nil {
				t.Fatalf("AsOfSystemTimeClause() = nil for %q", tc.query)
			}
			if asOf.Raw != tc.wantRaw || asOf.FollowerRead != tc.wantFollower {
				t.Fatalf("AsOf = %+v, want raw=%q follower=%v", *asOf, tc.wantRaw, tc.wantFollower)
			}
			if len(stmt.From) == 0 || stmt.From[0].Alias != tc.wantAlias {
				t.Fatalf("From[0].Alias = %q, want %q", stmt.From[0].Alias, tc.wantAlias)
			}
		})
	}

	// Ensure subsequent parse resets Extensions.AsOf cleanly.
	var plain SelectStmt
	if err := p.Parse(&plain, `SELECT id FROM users AS u WHERE u.id = 1`); err != nil {
		t.Fatalf("plain Parse: %v", err)
	}
	if plain.AsOfSystemTimeClause() != nil {
		t.Fatalf("plain query leaked AsOf = %+v", plain.AsOfSystemTimeClause())
	}
	if plain.From[0].Alias != "u" {
		t.Fatalf("plain query alias = %q, want u", plain.From[0].Alias)
	}
}
