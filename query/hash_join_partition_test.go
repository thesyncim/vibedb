package query

import (
	"hash/maphash"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestHashJoinPartitionSemanticR2(t *testing.T) {
	cases := []struct {
		name string
		sem  semanticOrder
		docA string
		docB string
	}{
		{
			name: "interval",
			sem:  semanticInterval,
			docA: `{"k":"1 day"}`,
			docB: `{"k":"24:00:00"}`,
		},
		{
			name: "timetz",
			sem:  semanticTimeTZ,
			docA: `{"k":"10:00:00+02"}`,
			docB: `{"k":"10:00:00+02:00"}`,
		},
		{
			name: "jsonb",
			sem:  semanticJSONB,
			docA: `{"k":{"a":1,"b":2}}`,
			docB: `{"k":{"b": 2, "a": 1}}`,
		},
	}
	ptr, err := vibejson.CompilePointer("/k")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var h hashJoin
			h.seeds[0] = maphash.MakeSeed()
			h.keys[0] = []vibejson.CompiledPointer{ptr}
			h.kinds[0] = []uint8{0}
			h.plan = &Statement{
				nested: &nestedStatements{
					relationJoin: &statementRelationJoin{
						stages: []relationJoinStage{{keySem: []semanticOrder{tc.sem}}},
					},
				},
			}
			ha, okA, errA := h.hash(0, []byte(tc.docA))
			hb, okB, errB := h.hash(0, []byte(tc.docB))
			if errA != nil || errB != nil || !okA || !okB {
				t.Fatalf("hash failed: okA=%v errA=%v okB=%v errB=%v", okA, errA, okB, errB)
			}
			if ha != hb {
				t.Fatalf("hash mismatch for %s: %x (%s) != %x (%s)", tc.name, ha, tc.docA, hb, tc.docB)
			}
		})
	}
}
