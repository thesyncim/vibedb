package query

import (
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestTransitionRawJoinKeys(t *testing.T) {
	var k RawJoinKeys
	for _, tc := range []struct {
		a, b  string
		equal bool
	}{
		{"null", "null", false},
		{"42", "42.000e0", true},
		{"1.25", "125e-2", true},
		{"9007199254740992", "9007199254740993", false},
		{`"a"`, `"\u0061"`, true},
		{`"\u0061"`, `"\u0062"`, false},
		{`"42"`, "42", false},
		{"true", "false", false},
	} {
		left, right := vibejson.RawValue{Src: []byte(tc.a)}, vibejson.RawValue{Src: []byte(tc.b)}
		if k.Equal(left, right) != tc.equal {
			t.Fatal(tc)
		}
		x, a := k.Hash(left)
		y, b := k.Hash(right)
		if tc.equal && (!a || !b || x != y) || tc.a == "null" && (a || b) {
			t.Fatal(tc, x, y)
		}
	}
}
