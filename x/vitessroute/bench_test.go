package vitessroute

import (
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
)

var (
	benchPointSink distribution.KeyspacePoint
	benchRangeSink distribution.KeyRange
	benchDestSink  distribution.DestinationSet
)

func typeHasPointers(t reflect.Type) bool {
	switch t.Kind() {
	case reflect.Pointer, reflect.Slice, reflect.Map, reflect.Chan, reflect.Func, reflect.Interface, reflect.String, reflect.UnsafePointer:
		return true
	case reflect.Array:
		return typeHasPointers(t.Elem())
	case reflect.Struct:
		for i := range t.NumField() {
			if typeHasPointers(t.Field(i).Type) {
				return true
			}
		}
	}
	return false
}

func TestVitessRouteZeroAllocs(t *testing.T) {
	if typeHasPointers(reflect.TypeFor[MultiColMapper]()) {
		t.Fatal("MultiColMapper must be pointer-free")
	}

	xx := NewXXHashMapper()
	mc, err := NewMultiColMapper([]int{4, 4})
	if err != nil {
		t.Fatal(err)
	}
	intVal, err := distribution.NewNumber("18446744073709551615")
	if err != nil {
		t.Fatal(err)
	}
	negVal, err := distribution.NewNumber("-9223372036854775808")
	if err != nil {
		t.Fatal(err)
	}
	sciVal, err := distribution.NewNumber("1.2300e+5")
	if err != nil {
		t.Fatal(err)
	}
	strVal := distribution.NewString("tenant-alpha-42")
	prefix := []byte{0x12, 0xff, 0xff, 0xff}
	overflowPrefix := []byte{0xff, 0xff, 0xff, 0xff}

	singleInt := []distribution.Scalar{intVal}
	singleStr := []distribution.Scalar{strVal}
	pair := []distribution.Scalar{strVal, negVal}

	tests := []struct {
		name string
		fn   func()
	}{
		{"xxhash_admit_int", func() {
			if err := xx.Admits(1, singleInt); err != nil {
				t.Fatal(err)
			}
		}},
		{"xxhash_admit_str", func() {
			if err := xx.Admits(1, singleStr); err != nil {
				t.Fatal(err)
			}
		}},
		{"multicol_admit_pair", func() {
			if err := mc.Admits(2, pair); err != nil {
				t.Fatal(err)
			}
		}},
		{"xxhash_point_int", func() {
			p, err := xxhashPoint(intVal)
			if err != nil {
				t.Fatal(err)
			}
			benchPointSink = p
		}},
		{"xxhash_point_neg", func() {
			p, err := xxhashPoint(negVal)
			if err != nil {
				t.Fatal(err)
			}
			benchPointSink = p
		}},
		{"xxhash_point_sci", func() {
			p, err := xxhashPoint(sciVal)
			if err != nil {
				t.Fatal(err)
			}
			benchPointSink = p
		}},
		{"xxhash_point_str", func() {
			p, err := xxhashPoint(strVal)
			if err != nil {
				t.Fatal(err)
			}
			benchPointSink = p
		}},
		{"prefix_range", func() {
			benchRangeSink = prefixRange(prefix)
		}},
		{"prefix_range_overflow", func() {
			benchRangeSink = prefixRange(overflowPrefix)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(500, tc.fn)
			if allocs != 0 {
				t.Fatalf("%s allocs = %.2f, want 0", tc.name, allocs)
			}
		})
	}
}

func BenchmarkVitessRoute(b *testing.B) {
	xx := NewXXHashMapper()
	mc, err := NewMultiColMapper([]int{4, 4})
	if err != nil {
		b.Fatal(err)
	}
	intVal, err := distribution.NewNumber("9223372036854775807")
	if err != nil {
		b.Fatal(err)
	}
	negVal, err := distribution.NewNumber("-420012345")
	if err != nil {
		b.Fatal(err)
	}
	strVal := distribution.NewString("tenant-alpha-42")
	singleInt := []distribution.Scalar{intVal}
	singleStr := []distribution.Scalar{strVal}
	pair := []distribution.Scalar{strVal, negVal}
	prefix := []byte{0x12, 0xff, 0xff, 0xff}

	b.Run("xxhash_point_int", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p, err := xxhashPoint(intVal)
			if err != nil {
				b.Fatal(err)
			}
			benchPointSink = p
		}
	})
	b.Run("xxhash_point_str", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			p, err := xxhashPoint(strVal)
			if err != nil {
				b.Fatal(err)
			}
			benchPointSink = p
		}
	})
	b.Run("xxhash_map_int", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			d, err := xx.MapPrefix(singleInt)
			if err != nil {
				b.Fatal(err)
			}
			benchDestSink = d
		}
	})
	b.Run("xxhash_map_str", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			d, err := xx.MapPrefix(singleStr)
			if err != nil {
				b.Fatal(err)
			}
			benchDestSink = d
		}
	})
	b.Run("multicol_map_full", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			d, err := mc.MapPrefix(pair)
			if err != nil {
				b.Fatal(err)
			}
			benchDestSink = d
		}
	})
	b.Run("multicol_map_prefix", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			d, err := mc.MapPrefix(singleStr)
			if err != nil {
				b.Fatal(err)
			}
			benchDestSink = d
		}
	})
	b.Run("prefix_range", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			benchRangeSink = prefixRange(prefix)
		}
	})
}
