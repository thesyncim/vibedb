package query

import (
	"fmt"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb-ext/qcell"
)

func buildBenchJSONObject(n int, prefix string) string {
	var b strings.Builder
	b.WriteByte('{')
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"%s%d":%d`, prefix, i, i)
	}
	b.WriteByte('}')
	return b.String()
}

func BenchmarkJSONBOpsConcat(b *testing.B) {
	cases := []struct {
		name  string
		left  string
		right string
	}{
		{"SmallObj", buildBenchJSONObject(4, "a"), buildBenchJSONObject(4, "b")},
		{"SmallObjOverlap", buildBenchJSONObject(6, "k"), buildBenchJSONObject(4, "k")},
		{"LargeObj", buildBenchJSONObject(32, "a"), buildBenchJSONObject(32, "b")},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			left := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: []byte(tc.left)}), Cell: qcell.RawCell(qcell.KindContainer, []byte(tc.left)), Direct: true}
			right := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: []byte(tc.right)}), Cell: qcell.RawCell(qcell.KindContainer, []byte(tc.right)), Direct: true}
			var arena []byte
			var charge int64
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				arena = arena[:0]
				charge = 0
				if _, err := evalJSONBConcat(left, right, &arena, nil, &charge); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkJSONBOpsDelete(b *testing.B) {
	objSmallRaw := []byte(buildBenchJSONObject(8, "k"))
	objLargeRaw := []byte(buildBenchJSONObject(32, "k"))
	keysSmallRaw := []byte(`["k1","k3","k5"]`)
	keysLargeRaw := []byte(`["k1","k3","k5","k7","k9","k11","k13","k15","k17","k19","k21","k23"]`)
	objSmall := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: objSmallRaw}), Cell: qcell.RawCell(qcell.KindContainer, objSmallRaw), Direct: true}
	objLarge := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: objLargeRaw}), Cell: qcell.RawCell(qcell.KindContainer, objLargeRaw), Direct: true}
	singleKey := statementScalarValue{Value: toSScalar(scalar{kind: kindString, sval: "k3"})}
	keysSmall := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: keysSmallRaw}), Cell: qcell.RawCell(qcell.KindContainer, keysSmallRaw), Direct: true}
	keysLarge := statementScalarValue{Value: toSScalar(scalar{kind: kindContainer, raw: keysLargeRaw}), Cell: qcell.RawCell(qcell.KindContainer, keysLargeRaw), Direct: true}
	cases := []struct {
		name  string
		left  statementScalarValue
		right statementScalarValue
	}{
		{"SingleKeySmallObj", objSmall, singleKey},
		{"KeyArraySmallObj", objSmall, keysSmall},
		{"KeyArrayLargeObj", objLarge, keysLarge},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			var arena []byte
			var charge int64
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				arena = arena[:0]
				charge = 0
				if _, err := evalJSONBDelete(0, tc.left, tc.right, &arena, nil, &charge); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
