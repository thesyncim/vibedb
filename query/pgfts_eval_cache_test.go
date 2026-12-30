package query

import (
	"testing"

	"github.com/thesyncim/vibedb-ext/alloctest"
	"github.com/thesyncim/vibetin/pgfts"
)

func TestPGFTSFuncCacheParityAndZeroAllocs(t *testing.T) {
	var r statementScalar
	r.ensureState()
	r.state.Values = make([]statementScalarValue, 4)
	var arena []byte

	// Helper to evaluate a 1- or 2-arg PG FTS query builder function.
	evalFn := func(name string, args ...string) (string, error) {
		arena = arena[:0]
		argIdx := make([]int32, len(args))
		for i, a := range args {
			r.state.Values[i] = statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: a})}
			argIdx[i] = int32(i)
		}
		v, err := r.evalPGFTSFunc(name, argIdx, &arena)
		if err != nil {
			return "", err
		}
		return v.Value.SVal, nil
	}

	// 1. Verify miss + hit return identical output and keep sc.tsq valid.
	out1, err := evalFn("to_tsquery", "english", "consensus & raft")
	if err != nil {
		t.Fatalf("to_tsquery miss: %v", err)
	}
	sc := r.ensurePGFTSScratch()
	if !sc.fnValid || !sc.tsqValid || string(sc.tsqRaw) != out1 {
		t.Fatalf("expected valid caches after miss: fnValid=%v tsqValid=%v tsqRaw=%q out=%q", sc.fnValid, sc.tsqValid, sc.tsqRaw, out1)
	}
	out2, err := evalFn("to_tsquery", "english", "consensus & raft")
	if err != nil || out2 != out1 {
		t.Fatalf("to_tsquery hit: got=%q want=%q err=%v", out2, out1, err)
	}

	// 2. Verify switching function name / config / argc invalidates cleanly.
	outPlain, err := evalFn("plainto_tsquery", "english", "consensus & raft")
	if err != nil {
		t.Fatalf("plainto_tsquery: %v", err)
	}
	outPhrase, err := evalFn("phraseto_tsquery", "english", "consensus raft")
	if err != nil {
		t.Fatalf("phraseto_tsquery: %v", err)
	}
	outWeb, err := evalFn("websearch_to_tsquery", "english", `"consensus raft" -paxos`)
	if err != nil {
		t.Fatalf("websearch_to_tsquery: %v", err)
	}
	out1Arg, err := evalFn("to_tsquery", "consensus & raft")
	if err != nil {
		t.Fatalf("to_tsquery 1-arg: %v", err)
	}
	outSimple, err := evalFn("to_tsquery", "simple", "consensus & raft")
	if err != nil {
		t.Fatalf("to_tsquery simple: %v", err)
	}
	if out1 == "" || outPlain == "" || outPhrase == "" || outWeb == "" || out1Arg == "" || outSimple == "" {
		t.Fatalf("unexpected empty output: %q %q %q %q %q %q", out1, outPlain, outPhrase, outWeb, out1Arg, outSimple)
	}
	if outPhrase == outPlain {
		t.Fatalf("phraseto_tsquery should differ from plainto_tsquery: %q", outPhrase)
	}
	if outSimple == out1 {
		// Verify simple config doesn't stem "running" the way english does.
		sEng, err := evalFn("to_tsquery", "english", "running")
		if err != nil {
			t.Fatal(err)
		}
		sSimp, err := evalFn("to_tsquery", "simple", "running")
		if err != nil {
			t.Fatal(err)
		}
		if sEng == sSimp {
			t.Fatalf("expected english vs simple stemming to differ: %q vs %q", sEng, sSimp)
		}
	}

	// 3. Invalid config / syntax errors must not poison the cache.
	validBefore, err := evalFn("to_tsquery", "english", "consensus & raft")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := evalFn("to_tsquery", "no_such_cfg", "consensus"); err == nil {
		t.Fatalf("expected error for unknown config")
	}
	if _, err := evalFn("to_tsquery", "english", "consensus &"); err == nil {
		t.Fatalf("expected syntax error for trailing &")
	}
	afterErr, err := evalFn("to_tsquery", "english", "consensus & raft")
	if err != nil || afterErr != validBefore {
		t.Fatalf("cache after error: got=%q want=%q err=%v", afterErr, validBefore, err)
	}

	// 4. Empty query string caches cleanly and evaluates Match -> false.
	emptyOut, err := evalFn("plainto_tsquery", "english", "the and of")
	if err != nil || emptyOut != "" {
		t.Fatalf("empty plainto_tsquery: got=%q err=%v", emptyOut, err)
	}
	var tsv pgfts.TSVector
	pgfts.ToTSVectorBytesInto(&tsv, pgfts.ConfigEnglish, []byte("the consensus and raft of systems"))
	tsvFormatted := string(pgfts.FormatTSVectorAppend(nil, &tsv))
	if m, err := r.evalTSMatch(
		statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: tsvFormatted})},
		statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: emptyOut})},
	); err != nil || m.Value.BVal {
		t.Fatalf("empty query match: %+v err=%v", m, err)
	}

	// 5. Warm zero-alloc gate for hoisted evalPGFTSFunc + evalTSMatch.
	r.state.Values[0] = statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: "english"})}
	r.state.Values[1] = statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: "consensus & raft"})}
	r.state.Values[2] = statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: tsvFormatted})}
	argIdx := []int32{0, 1}
	run := func() {
		arena = arena[:0]
		qVal, qErr := r.evalPGFTSFunc("to_tsquery", argIdx, &arena)
		if qErr != nil {
			t.Fatalf("evalPGFTSFunc: %v", qErr)
		}
		mVal, mErr := r.evalTSMatch(r.state.Values[2], qVal)
		if mErr != nil || !mVal.Value.BVal {
			t.Fatalf("evalTSMatch: %+v err=%v", mVal, mErr)
		}
	}
	for range 4 {
		run()
	}
	if allocs := alloctest.PerRun(100, run); allocs != 0 {
		t.Fatalf("warm evalPGFTSFunc+evalTSMatch allocs=%.2f, want 0", allocs)
	}
}
