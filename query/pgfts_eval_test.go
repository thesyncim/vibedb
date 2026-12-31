package query

import (
	"errors"
	"strings"
	"testing"
)

func TestPGFTSEvalR2Validation(t *testing.T) {
	var r statementScalar
	r.ensureState()
	r.state.Values = make([]statementScalarValue, 4)
	var arena []byte

	eval := func(name string, vals ...scalar) (string, error) {
		arena = arena[:0]
		argIdx := make([]int32, len(vals))
		for i, v := range vals {
			r.state.Values[i] = statementScalarValue{Value: toSScalar(v)}
			argIdx[i] = int32(i)
		}
		out, err := r.evalPGFTSFunc(name, argIdx, &arena)
		if err != nil {
			return "", err
		}
		return out.Value.SVal, nil
	}

	// setweight requires exactly 1-byte weight label.
	for _, bad := range []string{"", "AB", "AA"} {
		_, err := eval("setweight", scalar{kind: kindString, sval: "'fox':1"}, scalar{kind: kindString, sval: bad})
		if !errors.Is(err, ErrScalarType) {
			t.Fatalf("setweight(%q) err = %v, want ErrScalarType", bad, err)
		}
	}
	if _, err := eval("setweight", scalar{kind: kindString, sval: "'fox':1"}, scalar{kind: kindString, sval: "A"}); err != nil {
		t.Fatalf("setweight('A') unexpected err: %v", err)
	}

	// ts_rank / ts_rank_cd with argc == 4 require valid weights array in arg0.
	for _, fn := range []string{"ts_rank", "ts_rank_cd"} {
		_, err := eval(fn,
			scalar{kind: kindString, sval: "not_weights"},
			scalar{kind: kindString, sval: "'fox':1"},
			scalar{kind: kindString, sval: "fox"},
			scalar{kind: kindNumber, isInt: true, ival: 0},
		)
		if !errors.Is(err, ErrScalarType) {
			t.Fatalf("%s 4-arg invalid weights err = %v, want ErrScalarType", fn, err)
		}
	}

	// ts_headline 3-arg disambiguation when arg0 matches a config name.
	gotDocOpts, err := eval("ts_headline",
		scalar{kind: kindString, sval: "english"},
		scalar{kind: kindString, sval: "english"},
		scalar{kind: kindString, sval: "StartSel=[, StopSel=]"},
	)
	if err != nil {
		t.Fatalf("ts_headline(doc='english', tsq, opts) err: %v", err)
	}
	if !strings.Contains(gotDocOpts, "[english]") {
		t.Fatalf("ts_headline(doc='english', tsq, opts) = %q, want containing [english]", gotDocOpts)
	}

	gotCfg, err := eval("ts_headline",
		scalar{kind: kindString, sval: "english"},
		scalar{kind: kindString, sval: "the quick brown fox"},
		scalar{kind: kindString, sval: "fox"},
	)
	if err != nil {
		t.Fatalf("ts_headline(cfg, doc, tsq) err: %v", err)
	}
	if !strings.Contains(gotCfg, "<b>fox</b>") {
		t.Fatalf("ts_headline(cfg, doc, tsq) = %q, want containing <b>fox</b>", gotCfg)
	}

	gotEmpty, err := eval("ts_headline",
		scalar{kind: kindString, sval: "english"},
		scalar{kind: kindString, sval: "hello"},
		scalar{kind: kindString, sval: ""},
	)
	if err != nil {
		t.Fatalf("ts_headline(cfg, doc, '') err: %v", err)
	}
	if strings.Contains(gotEmpty, "<b>english</b>") {
		t.Fatalf("ts_headline(cfg, doc, '') misclassified as (doc, tsq, opts): %q", gotEmpty)
	}
}
