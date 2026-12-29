package driver

import (
	"errors"
	"strings"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// Each replica of a cluster rewrites the rows of an ALTER TABLE itself, so a
// value that differs between replicas must be refused before any of them does.
func TestClusterAlterRefusesValuesThatDifferBetweenReplicas(t *testing.T) {
	validate := func(t *testing.T, text string) error {
		t.Helper()
		statement, err := sqlast.ParseStatement(text)
		if err != nil {
			t.Fatalf("%s: %v", text, err)
		}
		return ValidateClusterSchemaStatement(text, statement, ClusterSchemaOnline)
	}
	for _, column := range []string{
		`c TIMESTAMPTZ DEFAULT now()`, `c TIMESTAMPTZ NOT NULL DEFAULT now()`, `c UUID DEFAULT gen_random_uuid()`,
		`c DATE DEFAULT CURRENT_DATE`, `c TIMESTAMP DEFAULT LOCALTIMESTAMP`, `c TIMESTAMPTZ DEFAULT clock_timestamp()`,
		`c DATE DEFAULT 'today'`, `c TIMESTAMPTZ DEFAULT 'now'`, `c TIME DEFAULT 'now'`, `c TIMESTAMP DEFAULT 'tomorrow'`,
		`c DATE DEFAULT 'today'::date`, `c TEXT DEFAULT 'yesterday'::date::text`, `c TEXT DEFAULT current_user`,
		`c INTEGER DEFAULT nextval('s')`, `c SERIAL`, `c BIGSERIAL`, `c TEXT DEFAULT lower('X')`,
		`c TEXT DEFAULT (gen_random_uuid())::text`,
	} {
		err := validate(t, `ALTER TABLE t ADD COLUMN `+column)
		var unsupported *sqlast.FeatureNotSupportedError
		if !errors.As(err, &unsupported) || !strings.Contains(err.Error(), "UPDATE the rows, then ALTER COLUMN SET DEFAULT") {
			t.Errorf("ADD COLUMN %s: %v, want a refusal that names the workaround", column, err)
		}
	}
	for _, column := range []string{
		`c TEXT DEFAULT 'x'`, `c TEXT DEFAULT 'today'`, `c TEXT DEFAULT 'it''s now'`, `c INTEGER DEFAULT 7`, `c INTEGER DEFAULT (1 + 2)`,
		`c DATE DEFAULT '2024-01-01'`, `c TIMESTAMPTZ DEFAULT '2024-01-01'::timestamptz`,
		`c BOOLEAN NOT NULL DEFAULT true`, `c JSONB DEFAULT '{"a": 1}'`, `c TEXT DEFAULT NULL`,
	} {
		if err := validate(t, `ALTER TABLE t ADD COLUMN `+column); err != nil {
			t.Errorf("ADD COLUMN %s: %v", column, err)
		}
	}
	for using, refused := range map[string]bool{
		`now()::text`: true, `c || gen_random_uuid()::text`: true, `COALESCE(c::date, CURRENT_DATE)::text`: true, `nextval('s')::text`: true,
		`CASE WHEN c IS NULL THEN 'now'::timestamptz::text ELSE c END`: true,
		`upper(c)`: false, `c::date::text`: false, `CASE WHEN c = 'x' THEN 'y' ELSE c END`: false,
	} {
		err := validate(t, `ALTER TABLE t ALTER COLUMN c TYPE TEXT USING `+using)
		var unsupported *sqlast.FeatureNotSupportedError
		if errors.As(err, &unsupported) != refused || !refused && err != nil {
			t.Errorf("USING %s: %v, refused should be %v", using, err, refused)
		}
	}
	// The steps the refusal recommends.
	for _, text := range []string{
		`ALTER TABLE t ADD COLUMN c TIMESTAMPTZ`, `ALTER TABLE t ALTER COLUMN c SET DEFAULT now()`, `ALTER TABLE t ALTER COLUMN c SET NOT NULL`,
		`ALTER TABLE t ADD COLUMN u UUID`, `ALTER TABLE t ALTER COLUMN u SET DEFAULT gen_random_uuid()`, `ALTER TABLE t ALTER COLUMN n SET DEFAULT nextval('s')`,
	} {
		if err := validate(t, text); err != nil {
			t.Errorf("%s: %v", text, err)
		}
	}
}
