package flatmap

import (
	"fmt"
	"testing"
)

func makeBenchKeys(n int) ([]uint64, []uint64) {
	keys := make([]uint64, n)
	miss := make([]uint64, n)
	for i := range n {
		keys[i] = uint64(i)*2654435761 + 17
		miss[i] = uint64(i+n)*2654435761 + 101
	}
	return keys, miss
}

func BenchmarkFlatmapVsGoMap(b *testing.B) {
	for _, n := range []int{16, 256, 4096, 16384} {
		keys, miss := makeBenchKeys(n)
		mask := n - 1
		prefix := fmt.Sprintf("N%d/", n)

		// GetHit
		b.Run(prefix+"GetHit/flatmap", func(b *testing.B) {
			t := NewTable[uint64, uint64](n)
			for i := range n {
				t.Set(keys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := t.Get(keys[i&mask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"GetHit/gomap", func(b *testing.B) {
			m := make(map[uint64]uint64, n)
			for i := range n {
				m[keys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[keys[i&mask]]
			}
			_ = sink
		})

		// GetMiss
		b.Run(prefix+"GetMiss/flatmap", func(b *testing.B) {
			t := NewTable[uint64, uint64](n)
			for i := range n {
				t.Set(keys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := t.Get(miss[i&mask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"GetMiss/gomap", func(b *testing.B) {
			m := make(map[uint64]uint64, n)
			for i := range n {
				m[keys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[miss[i&mask]]
			}
			_ = sink
		})

		// Set (insert after Reset/clear)
		b.Run(prefix+"SetInsert/flatmap", func(b *testing.B) {
			t := NewTable[uint64, uint64](n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				t.Reset()
				for i := range n {
					t.Set(keys[i], uint64(i))
				}
			}
		})
		b.Run(prefix+"SetInsert/gomap", func(b *testing.B) {
			m := make(map[uint64]uint64, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[keys[i]] = uint64(i)
				}
			}
		})

		// SetDelete churn (delete + reinsert same key)
		b.Run(prefix+"SetDelete/flatmap", func(b *testing.B) {
			t := NewTable[uint64, uint64](n)
			for i := range n {
				t.Set(keys[i], uint64(i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				k := keys[i&mask]
				t.Delete(k)
				t.Set(k, uint64(i))
			}
		})
		b.Run(prefix+"SetDelete/gomap", func(b *testing.B) {
			m := make(map[uint64]uint64, n)
			for i := range n {
				m[keys[i]] = uint64(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				k := keys[i&mask]
				delete(m, k)
				m[k] = uint64(i)
			}
		})

		// Range
		b.Run(prefix+"Range/flatmap", func(b *testing.B) {
			t := NewTable[uint64, uint64](n)
			for i := range n {
				t.Set(keys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				t.Range(func(k, v uint64) bool {
					sink += k ^ v
					return true
				})
			}
			_ = sink
		})
		b.Run(prefix+"Range/gomap", func(b *testing.B) {
			m := make(map[uint64]uint64, n)
			for i := range n {
				m[keys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for k, v := range m {
					sink += k ^ v
				}
			}
			_ = sink
		})
	}

	b.Run("SmallSet6/AddReset/flatmap", func(b *testing.B) {
		var ss SmallSet[uint64]
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			ss.Reset()
			ss.Add(1)
			ss.Add(7)
			ss.Add(13)
			ss.Add(42)
			ss.Add(99)
			ss.Add(1234)
		}
	})
	b.Run("SmallSet6/AddReset/gomap", func(b *testing.B) {
		m := make(map[uint64]struct{}, 6)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			clear(m)
			m[1] = struct{}{}
			m[7] = struct{}{}
			m[13] = struct{}{}
			m[42] = struct{}{}
			m[99] = struct{}{}
			m[1234] = struct{}{}
		}
	})
}
