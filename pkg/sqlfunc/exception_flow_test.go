package sqlfunc

import (
	"context"
	"errors"
	"testing"
)

func TestExceptionRethrow(t *testing.T) {
	for _, tc := range []struct{ name, body, state string }{
		{"outside", "BEGIN RAISE; END", "0Z002"},
		{"catch outside", "BEGIN RAISE; EXCEPTION WHEN SQLSTATE '0Z002' THEN NULL; END", ""},
		{"original", "BEGIN PERFORM 1/0; EXCEPTION WHEN OTHERS THEN RAISE; END", "22012"},
		{"nested", `BEGIN
  BEGIN RAISE EXCEPTION 'original';
  EXCEPTION WHEN OTHERS THEN
   BEGIN
    BEGIN PERFORM 1/0; EXCEPTION WHEN division_by_zero THEN RAISE; END;
   EXCEPTION WHEN division_by_zero THEN NULL; END;
   RAISE;
  END;
 EXCEPTION WHEN raise_exception THEN ASSERT SQLERRM='original'; END`, ""},
		{"caught inside handler", `BEGIN PERFORM 1/0;
   EXCEPTION WHEN division_by_zero THEN
   BEGIN RAISE; EXCEPTION WHEN division_by_zero THEN NULL; END;
 END`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fn, err := CompileBlock(tc.body, nil)
			if err != nil {
				t.Fatal(err)
			}
			sc := NewEvalScratch()
			for range 2 {
				err = fn.EvalBlock(t.Context(), sc)
				var e interface{ SQLState() string }
				if tc.state == "" && err != nil || tc.state != "" && (!errors.As(err, &e) || e.SQLState() != tc.state) {
					t.Fatalf("got %v, want %s", err, tc.state)
				}
				if sc.depth != 0 || len(sc.locals) != 0 || len(sc.stack) != 0 {
					t.Fatal("unbalanced scratch")
				}
			}
		})
	}
}

const jumpBody = `DECLARE n INTEGER:=0;
BEGIN
 FOR i IN 1..5 LOOP
  BEGIN
   BEGIN
    n:=n+1;
    CONTINUE WHEN i=1;
    EXIT WHEN i=3;
   EXCEPTION WHEN OTHERS THEN RAISE; END;
   n:=n+10;
  EXCEPTION WHEN OTHERS THEN RAISE; END;
  n:=n+100;
 END LOOP;
 ASSERT n=113;
EXCEPTION WHEN OTHERS THEN RAISE;
END`

type jumpProbe struct {
	depth, opens, closes, undos int
	fail                        error
}

func (p *jumpProbe) BeginException(context.Context) error { p.depth++; p.opens++; return nil }
func (p *jumpProbe) EndException(_ context.Context, rollback bool) error {
	p.closes++
	if rollback {
		p.undos++
	}
	if p.fail != nil {
		return p.fail
	}
	p.depth--
	if p.depth < 0 {
		return errors.New("unmatched savepoint")
	}
	return nil
}
func (*jumpProbe) ExceptionState(error) string { return "23505" }
func (p *jumpProbe) ExecMutation(context.Context, int, []Value) error {
	return errors.New("unexpected mutation")
}

func TestExceptionJumpCleanup(t *testing.T) {
	fn, err := CompileBlock(jumpBody, nil)
	if err != nil {
		t.Fatal(err)
	}
	sc := NewEvalScratch()
	var probe jumpProbe
	if err = fn.EvalProcedure(t.Context(), nil, sc, &probe); err != nil || probe.depth != 0 || probe.opens != 7 || probe.closes != 7 || probe.undos != 0 {
		t.Fatal(err, probe)
	}
	probe = jumpProbe{fail: errors.New("release failed")}
	if err = fn.EvalProcedure(t.Context(), nil, sc, &probe); !errors.Is(err, probe.fail) || probe.closes != 1 {
		t.Fatal(err, probe)
	}
}

func BenchmarkExceptionFlow(b *testing.B) {
	for _, tc := range []struct{ name, body string }{
		{"cross", jumpBody},
		{"rethrow", `BEGIN BEGIN PERFORM 1/0; EXCEPTION WHEN division_by_zero THEN RAISE; END; EXCEPTION WHEN division_by_zero THEN NULL; END`},
	} {
		b.Run(tc.name, func(b *testing.B) {
			fn, err := CompileBlock(tc.body, nil)
			if err != nil {
				b.Fatal(err)
			}
			ctx := b.Context()
			sc := NewEvalScratch()
			b.ReportAllocs()
			for b.Loop() {
				if err = fn.EvalBlock(ctx, sc); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
