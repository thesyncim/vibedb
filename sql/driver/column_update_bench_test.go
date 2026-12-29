package driver

import (
	"testing"

	"github.com/thesyncim/vibejson"
)

func BenchmarkRewriteJSONObjectWithGeneratedSlots(b *testing.B) {
	parsed, err := vibejson.ParseOptions(
		[]byte(`{"id":"a","f1":1,"f2":2,"f3":3,"f4":4,"f5":5,"f6":6,"total":0}`),
		vibejson.Options{ZeroCopy: true},
	)
	if err != nil {
		b.Fatal(err)
	}
	root := parsed.Node()
	slots := []genColSlot{
		{key: "total", value: []byte("21"), present: true},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := rewriteJSONObjectWithGeneratedSlots(root, slots, 1<<20)
		if err != nil || len(out) == 0 {
			b.Fatal(err)
		}
	}
}
