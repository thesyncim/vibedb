package sql

import (
	"errors"
	"testing"
)

func TestDoStatement(t *testing.T) {
	var p Parser
	var stmt Statement
	for _, tt := range []struct{ text, source string }{
		{`DO $$ BEGIN NULL; END $$;`, " BEGIN NULL; END "},
		{`do language PLPGSQL $block$BEGIN PERFORM 'a;b'; END;$block$`, "BEGIN PERFORM 'a;b'; END;"},
		{`DO 'BEGIN PERFORM ''ok''; END' LANGUAGE "plpgsql";`, "BEGIN PERFORM 'ok'; END"},
		{`DO LANGUAGE 'plpgsql' $$ BEGIN PERFORM '$1?'; END; $$`, " BEGIN PERFORM '$1?'; END; "},
	} {
		if err := p.ParseStatement(&stmt, tt.text); err != nil {
			t.Fatalf("parse %q: %v", tt.text, err)
		}
		if KindOf(tt.text) != KindDo || stmt.Kind != KindDo || stmt.Kind.String() != "DO" ||
			stmt.Do == nil || stmt.Do.Source != tt.source || stmt.ReturnsRows() || stmt.Params() != 0 || stmt.Table() != "" {
			t.Fatalf("%q parsed as %+v, block=%+v", tt.text, stmt, stmt.Do)
		}
	}
	for _, q := range []string{
		"DO", "DO LANGUAGE plpgsql", "DO BEGIN NULL; END", "DO $1", "DO $$ BEGIN",
		"DO LANGUAGE plpgsql $$ BEGIN END $$ LANGUAGE plpgsql",
		"DO $$ BEGIN END $$ $$ BEGIN END $$", "DO $$ BEGIN END $$; SELECT 1",
	} {
		if err := p.ParseStatement(&stmt, q); err == nil || stmt.Do != nil {
			t.Fatalf("%q should fail cleanly, statement=%+v err=%v", q, stmt, err)
		}
	}
	var unsupported *FeatureNotSupportedError
	if err := p.ParseStatement(&stmt, "DO $$ SELECT 1 $$ LANGUAGE sql"); !errors.As(err, &unsupported) {
		t.Fatalf("unsupported language: %v", err)
	}
	var missing interface{ SQLState() string }
	if err := p.ParseStatement(&stmt, `DO $$ BEGIN END $$ LANGUAGE "PLPGSQL"`); !errors.As(err, &missing) || missing.SQLState() != "42704" {
		t.Fatalf("quoted language was folded: %v", err)
	}
}
