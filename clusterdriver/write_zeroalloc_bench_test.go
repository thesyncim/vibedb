package clusterdriver

import (
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	vibejson "github.com/thesyncim/vibejson"
)

func BenchmarkDriverDocumentShardKeyNumeric(b *testing.B) {
	ptr, err := vibejson.CompilePointer("/tenant_id")
	if err != nil {
		b.Fatal(err)
	}
	binding := sqldriver.NewPlacementBinding(&repldriver.PlacementBinding{
		Placement: distribution.TablePlacement{Columns: []string{"/tenant_id"}},
		Pointers:  []vibejson.CompiledPointer{ptr},
	})
	doc := []byte(`{"tenant_id":123456,"id":7,"name":"alice"}`)
	var scratch [distribution.KeyspaceWidth]distribution.Scalar
	var text []byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		rb := binding.Raw().(*repldriver.PlacementBinding)
		_, text, err = repldriver.DocumentShardKey(doc, rb, scratch[:0], text)
		if err != nil {
			b.Fatal(err)
		}
	}
}
