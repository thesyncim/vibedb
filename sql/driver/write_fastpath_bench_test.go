package driver

import (
	"fmt"
	"testing"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

func BenchmarkSOTA7(b *testing.B) {
	doc := []byte(`{"id":1,"name":"alice","a":10,"score":42,"team":"core","active":true,"region":"us-east"}`)
	dst := make([]byte, 0, 256)
	p1 := []jsonObjectPatch{{column: "score", value: []byte(`99`)}}
	p4 := []jsonObjectPatch{
		{column: "name", value: []byte(`"bob"`)},
		{column: "score", value: []byte(`99`)},
		{column: "active", value: []byte(`false`)},
		{column: "region", value: []byte(`"eu-west"`)},
	}
	doc12 := []byte(`{"c0":0,"c1":1,"c2":2,"c3":3,"c4":4,"c5":5,"c6":6,"c7":7,"c8":8,"c9":9,"c10":10,"c11":11}`)
	p12 := make([]jsonObjectPatch, 12)
	for i := range p12 {
		p12[i] = jsonObjectPatch{column: fmt.Sprintf("c%d", i), value: []byte(`99`)}
	}
	cols := []sqlast.ColumnDef{
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "id"}}}},
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "name"}}}},
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "score"}}}},
		{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: "team"}}}},
	}

	b.Run("patch_json_1", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = patchJSONObjectInto(dst, doc, p1, 1024)
		}
	})
	b.Run("patch_json_4", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = patchJSONObjectInto(dst, doc, p4, 1024)
		}
	})
	b.Run("patch_json_12", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_, _ = patchJSONObjectInto(dst, doc12, p12, 1024)
		}
	})
	b.Run("validate_gen_none", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = validateGeneratedColumnDefsWithResolver(cols, nil)
		}
	})
	b.Run("validate_pg_name", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			_ = validatePropertyGraphName("orders_graph")
		}
	})
}
