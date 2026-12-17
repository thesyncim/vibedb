package sqlfunc

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

const sampleTrigger = `BEGIN
  IF NEW.balance < 0 OR NEW.age IS NULL THEN
     RAISE EXCEPTION 'invalid row';
  END IF;
  RETURN NEW;
END;`

func TestCompileTrigger(t *testing.T) {
	for _, tc := range []struct {
		body, predicate, message string
		cols                     []string
	}{
		{sampleTrigger, `"balance" < 0 OR "age" IS NULL`, "invalid row", []string{"balance", "age"}},
		{`begin if (new.Low < -1.5 or NEW.Low >= NEW."High") AND NOT NEW.note IS NOT NULL then raise exception 'That''s 100%%';end if;return new;end`, `("low" < -1.5 OR "low" >= "High") AND NOT "note" IS NOT NULL`, "That's 100%", []string{"low", "low", "High", "note"}},
		{`BEGIN /* IF */ IF NEW /* .x */ . "a""b" = 'END IF; '' THEN' THEN RAISE EXCEPTION 'no'; END IF; RETURN NEW; END;`, `"a""b" = 'END IF; '' THEN'`, "no", []string{`a"b`}},
	} {
		tr, err := CompileTrigger(tc.body)
		if err != nil {
			t.Fatal(tc.body, err)
		}
		if cols, err := ValidateTriggerPredicate(tr.Predicate); err != nil || !slices.Equal(cols, tc.cols) {
			t.Fatalf("validate %q: %v, %v", tr.Predicate, cols, err)
		}
		if tr.Predicate != tc.predicate || tr.Message != tc.message || !slices.Equal(tr.Columns, tc.cols) {
			t.Fatalf("compiled %+v", tr)
		}
	}
}

func TestCompileTriggerRejectsIncompletePrograms(t *testing.T) {
	for _, tc := range []struct{ from, to string }{
		{"NEW.balance", "OLD.balance"},
		{"NEW.balance", "balance"},
		{"NEW.balance", "NEW.x;DELETE FROM t"},
		{"NEW.balance", "NEW.x::int"},
		{"NEW.balance", "(SELECT 1)"},
		{"NEW.balance", "NEW."},
		{"NEW.balance", "NEW.\"\""},
		{"NEW.balance", "NEW.fn()"},
		{"NEW.balance < 0", "NEW.balance < $1"},
		{"NEW.balance < 0", "NEW.balance < -'0'"},
		{"NEW.age IS NULL", "NEW.age IS"},
		{"NEW.balance < 0", strings.Repeat("(", 66) + "NEW.balance < 0" + strings.Repeat(")", 66)},
		{"RAISE EXCEPTION", "RAISE NOTICE"},
		{"'invalid row'", "'invalid %'"},
		{"RETURN NEW", "RETURN OLD"},
		{"RETURN NEW;", ""},
		{"END IF;", ""},
		{"END;", "END; SELECT 1"},
		{"END;", "END; /*"},
	} {
		body := strings.Replace(sampleTrigger, tc.from, tc.to, 1)
		if _, err := CompileTrigger(body); !errors.Is(err, ErrCompile) {
			t.Fatalf("compiled %s: %v", body, err)
		}
	}
}

func BenchmarkCompileTrigger(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := CompileTrigger(sampleTrigger); err != nil {
			b.Fatal(err)
		}
	}
}

func TestInvalidTriggerPredicate(t *testing.T) {
	for _, text := range []string{"", "true", "NEW.x > 0", "x = 0", `"x" = y`, `"x" > 0; DROP TABLE users`, `"x" = (SELECT 1)`, `"x" < 1--`, `"x"/**/ < 1`, `"x"=1`} {
		if _, err := ValidateTriggerPredicate(text); !errors.Is(err, ErrCompile) {
			t.Fatalf("accepted %q: %v", text, err)
		}
	}
}
