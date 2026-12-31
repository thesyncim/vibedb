package pgwire

import "testing"

func TestDirectPipelineKeysConflictCrossKind(t *testing.T) {
	nullKey := directPipelineKey{kind: directPipelineKeyKindNull}
	noneKey := directPipelineKey{kind: directPipelineKeyKindNone}
	int42 := directPipelineKey{kind: directPipelineKeyKindInt64, i64: 42}
	int43 := directPipelineKey{kind: directPipelineKeyKindInt64, i64: 43}
	uint42 := directPipelineKey{kind: directPipelineKeyKindUint64, u64: 42}
	str42 := directPipelineKey{kind: directPipelineKeyKindString, str: "42"}
	bytes42 := directPipelineKey{kind: directPipelineKeyKindBytes, str: "42"}
	num42 := directPipelineKey{kind: directPipelineKeyKindNumber, str: "42"}
	numExp := directPipelineKey{kind: directPipelineKeyKindNumber, str: "4.2e1"}
	numNeg0 := directPipelineKey{kind: directPipelineKeyKindNumber, str: "-01"}
	boolT := directPipelineKey{kind: directPipelineKeyKindBool, i64: 1}

	cases := []struct {
		name string
		a, b directPipelineKey
		want bool
	}{
		{"same_int", int42, int42, true},
		{"diff_int", int42, int43, false},
		{"string_vs_int", str42, int42, true},
		{"int_vs_uint", int42, uint42, true},
		{"bytes_vs_string", bytes42, str42, true},
		{"number_vs_int", num42, int42, true},
		{"bool_vs_int", boolT, int42, true},
		{"none_vs_int", noneKey, int42, true},
		{"null_vs_int", nullKey, int42, false},
		{"null_vs_string", nullKey, str42, false},
		{"null_vs_null", nullKey, nullKey, true},
		{"number_exp", num42, numExp, true},
		{"number_neg_leading_zero", num42, numNeg0, true},
		{"number_distinct_plain", num42, directPipelineKey{kind: directPipelineKeyKindNumber, str: "43"}, false},
	}
	for _, tc := range cases {
		if got := directPipelineKeysConflict(tc.a, tc.b); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
		if got := directPipelineKeysConflict(tc.b, tc.a); got != tc.want {
			t.Errorf("%s (reversed): got %v, want %v", tc.name, got, tc.want)
		}
	}
}
