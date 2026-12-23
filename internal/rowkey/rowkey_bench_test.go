package rowkey

import (
	"testing"
)

func BenchmarkRowKey(b *testing.B) {
	docSmall := []byte(`{"id":123456,"name":"alice","active":true,"score":99.5}`)
	docWide := []byte(`{"id":987654321,"tenant":"acme-corp","email":"alice@example.com","role":"admin","created_at":"2026-01-02T03:04:05Z","meta":{"plan":"pro","seats":42,"region":"eu-west-1"},"flags":[1,2,3,4,5],"note":"hello world benchmark payload"}`)

	for _, tc := range []struct {
		name  string
		paths []string
		doc   []byte
	}{
		{"single_int_small", []string{"/id"}, docSmall},
		{"single_int_wide", []string{"/id"}, docWide},
		{"composite_2_wide", []string{"/tenant", "/id"}, docWide},
		{"single_str_wide", []string{"/email"}, docWide},
	} {
		enc, err := New(tc.paths)
		if err != nil {
			b.Fatal(err)
		}
		var dst []byte
		dst, err = enc.Append(dst[:0], tc.doc, 1024)
		if err != nil {
			b.Fatal(err)
		}
		b.Run("encoder_"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(tc.doc)))
			b.ResetTimer()
			for range b.N {
				var err error
				if dst, err = enc.Append(dst[:0], tc.doc, 1024); err != nil {
					b.Fatal(err)
				}
			}
		})
		if len(tc.paths) == 1 {
			ptr := enc.pointers[0]
			path := enc.paths[0]
			b.Run("appendcol_"+tc.name, func(b *testing.B) {
				b.ReportAllocs()
				b.SetBytes(int64(len(tc.doc)))
				b.ResetTimer()
				for range b.N {
					var err error
					if dst, err = AppendColumn(dst[:0], tc.doc, path, ptr, 1024); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
