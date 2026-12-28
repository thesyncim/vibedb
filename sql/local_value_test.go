package sql

import "testing"

func TestLocalValue(t *testing.T) {
	for _, c := range []struct{ expr, want string }{
		{`'x'`, ""}, {`1 + 2 * 3`, ""}, {`'2024-01-01'::date`, ""}, {`'today is a good day'`, ""},
		{`"now"`, ""}, {`t.current_date`, ""}, {`now + 1`, ""}, {`'epoch'::timestamptz`, ""}, {`/* now() */ 1`, ""},
		{`now()`, "now"}, {`NOW ()`, "now"}, {`(1 + (random()))`, "random"}, {`"gen_random_uuid"()`, "gen_random_uuid"},
		{`CURRENT_DATE`, "current_date"}, {`CASE WHEN a THEN Current_Timestamp END`, "current_timestamp"},
		{`current_user`, "current_user"}, {`nextval('s')`, "nextval"}, {`a::text || clock_timestamp()::text`, "clock_timestamp"},
		{`'today'`, "'today'"}, {`'now'::timestamptz`, "'now'"}, {`date 'tomorrow'`, "'tomorrow'"},
		{`CAST('yesterday 10:00' AS timestamp)`, "'yesterday 10:00'"}, {`age(ts)`, "age"},
	} {
		if got := LocalValue(c.expr); got != c.want {
			t.Errorf("LocalValue(%s) = %q, want %q", c.expr, got, c.want)
		}
	}
}

func TestCallsFunction(t *testing.T) {
	for _, c := range []struct{ expr, want string }{
		{`'5'::numeric(5, 2)`, ""}, {`CAST('5' AS numeric(5,2))`, ""}, {`'a'::character varying(5)`, ""}, {`(1 + (2))`, ""},
		{`lower('X')`, "lower"}, {`1 + abs(-2)`, "abs"}, {`"f"(1)`, "f"},
	} {
		if got := CallsFunction(c.expr); got != c.want {
			t.Errorf("CallsFunction(%s) = %q, want %q", c.expr, got, c.want)
		}
	}
}

func TestMixedCaseFunctionNamesZeroAlloc(t *testing.T) {
	if n := testing.AllocsPerRun(100, func() {
		if CallsFunction("LoWeR('text')") != "lower" || LocalValue("ClOcK_TiMeStAmP()") != "clock_timestamp" {
			t.Fatal("mixed-case function recognition failed")
		}
	}); n != 0 {
		t.Fatalf("function recognition allocated %v times", n)
	}
	if got := CallsFunction(`"ÄÖİ"(1)`); got != "äöi" {
		t.Fatalf("Unicode function spelling = %q", got)
	}
}
