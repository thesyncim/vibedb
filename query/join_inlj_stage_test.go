package query

import "testing"

func TestJoinScalarsEqualSemanticR2(t *testing.T) {
	eq, err := joinScalarsEqual(semanticInterval, 0, false,
		scalar{kind: kindString, sval: "1 day"},
		scalar{kind: kindString, sval: "24:00:00"},
	)
	if err != nil || !eq {
		t.Fatalf("semanticInterval: eq=%v err=%v, want true, nil", eq, err)
	}

	eq, err = joinScalarsEqual(semanticTimeTZ, 0, false,
		scalar{kind: kindString, sval: "10:00:00+02"},
		scalar{kind: kindString, sval: "10:00:00+02:00"},
	)
	if err != nil || !eq {
		t.Fatalf("semanticTimeTZ: eq=%v err=%v, want true, nil", eq, err)
	}

	eq, err = joinScalarsEqual(semanticJSONB, 0, false,
		scalar{kind: kindContainer, raw: []byte(`{"a":1,"b":2}`)},
		scalar{kind: kindContainer, raw: []byte(`{"b": 2, "a": 1}`)},
	)
	if err != nil || !eq {
		t.Fatalf("semanticJSONB: eq=%v err=%v, want true, nil", eq, err)
	}

	eq, err = joinScalarsEqual(semanticDefault, 0, false,
		scalar{kind: kindString, sval: "1 day"},
		scalar{kind: kindString, sval: "24:00:00"},
	)
	if err != nil || eq {
		t.Fatalf("semanticDefault: eq=%v err=%v, want false, nil", eq, err)
	}
}
