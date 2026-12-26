package bytemap

import (
	"fmt"
	"testing"
)

func makeBenchKeySets(n int) ([][]byte, []string, [][]byte, []string, [][]byte, []string) {
	keys := make([][]byte, n)
	strKeys := make([]string, n)
	missKeys := make([][]byte, n)
	missStrKeys := make([]string, n)
	vals := make([][]byte, n)
	strVals := make([]string, n)
	for i := range n {
		k := fmt.Sprintf("acct:%04d:k:%06d", i%16, i)
		mk := fmt.Sprintf("miss:%04d:k:%06d", i%16, i)
		v := fmt.Sprintf("val-%06d-data", i)
		keys[i] = []byte(k)
		strKeys[i] = k
		missKeys[i] = []byte(mk)
		missStrKeys[i] = mk
		vals[i] = []byte(v)
		strVals[i] = v
	}
	return keys, strKeys, missKeys, missStrKeys, vals, strVals
}

// BenchmarkBytemapVsGoMap compares Table[uint64], Table[*int], Set, and BytesTable
// head-to-head against Go built-in map[string]... with both []byte and string keys.
func BenchmarkBytemapVsGoMap(b *testing.B) {
	for _, n := range []int{16, 256, 4096, 16384} {
		keys, strKeys, missKeys, missStrKeys, vals, strVals := makeBenchKeySets(n)
		mask := n - 1
		ptrs := make([]*int, n)
		for i := range n {
			v := i
			ptrs[i] = &v
		}

		prefix := fmt.Sprintf("N%d/", n)

		// --- Table[uint64] vs map[string]uint64 ---
		b.Run(prefix+"TableU64/GetHit/bytemap", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.Put(keys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := tbl.Get(keys[i&mask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetHit/gomapBytes", func(b *testing.B) {
			m := make(map[string]uint64, n)
			for i := range n {
				m[strKeys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[string(keys[i&mask])]
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetHit/bytemapStr", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.PutString(strKeys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := tbl.GetString(strKeys[i&mask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetHit/gomapStr", func(b *testing.B) {
			m := make(map[string]uint64, n)
			for i := range n {
				m[strKeys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[strKeys[i&mask]]
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetMiss/bytemap", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.Put(keys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := tbl.Get(missKeys[i&mask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetMiss/bytemapStr", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.PutString(strKeys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := tbl.GetString(missStrKeys[i&mask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetMiss/gomapStr", func(b *testing.B) {
			m := make(map[string]uint64, n)
			for i := range n {
				m[strKeys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[missStrKeys[i&mask]]
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/PutUpdate/bytemap", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.Put(keys[i], uint64(i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				tbl.Put(keys[i&mask], uint64(i))
			}
		})
		b.Run(prefix+"TableU64/PutUpdate/bytemapStr", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.PutString(strKeys[i], uint64(i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				tbl.PutString(strKeys[i&mask], uint64(i))
			}
		})
		b.Run(prefix+"TableU64/PutUpdate/gomapStr", func(b *testing.B) {
			m := make(map[string]uint64, n)
			for i := range n {
				m[strKeys[i]] = uint64(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				m[strKeys[i&mask]] = uint64(i)
			}
		})
		b.Run(prefix+"TableU64/PutUpdate/gomapBytes", func(b *testing.B) {
			m := make(map[string]uint64, n)
			for i := range n {
				m[strKeys[i]] = uint64(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				m[string(keys[i&mask])] = uint64(i)
			}
		})
		b.Run(prefix+"TableU64/ResetAndRefill/bytemap", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.Put(keys[i], uint64(i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Reset()
				for i := range n {
					tbl.Put(keys[i], uint64(i))
				}
			}
		})
		b.Run(prefix+"TableU64/ResetAndRefill/bytemapStr", func(b *testing.B) {
			tbl := NewTable[uint64](n)
			defer tbl.Close()
			for i := range n {
				tbl.PutString(strKeys[i], uint64(i))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Reset()
				for i := range n {
					tbl.PutString(strKeys[i], uint64(i))
				}
			}
		})
		b.Run(prefix+"TableU64/ResetAndRefill/gomapStr", func(b *testing.B) {
			m := make(map[string]uint64, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[strKeys[i]] = uint64(i)
				}
			}
		})
		b.Run(prefix+"TableU64/ResetAndRefill/gomapBytes", func(b *testing.B) {
			m := make(map[string]uint64, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[string(keys[i])] = uint64(i)
				}
			}
		})

		// --- Table[*int] vs map[string]*int ---
		b.Run(prefix+"TablePtr/GetHit/bytemap", func(b *testing.B) {
			tbl := NewTable[*int](n)
			defer tbl.Close()
			for i := range n {
				tbl.Put(keys[i], ptrs[i])
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if p, ok := tbl.Get(keys[i&mask]); ok {
					sink += *p
				}
			}
			_ = sink
		})
		b.Run(prefix+"TablePtr/GetHit/bytemapStr", func(b *testing.B) {
			tbl := NewTable[*int](n)
			defer tbl.Close()
			for i := range n {
				tbl.PutString(strKeys[i], ptrs[i])
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if p, ok := tbl.GetString(strKeys[i&mask]); ok {
					sink += *p
				}
			}
			_ = sink
		})
		b.Run(prefix+"TablePtr/GetHit/gomapStr", func(b *testing.B) {
			m := make(map[string]*int, n)
			for i := range n {
				m[strKeys[i]] = ptrs[i]
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if p, ok := m[strKeys[i&mask]]; ok {
					sink += *p
				}
			}
			_ = sink
		})
		b.Run(prefix+"TablePtr/ResetAndRefill/bytemap", func(b *testing.B) {
			tbl := NewTable[*int](n)
			defer tbl.Close()
			for i := range n {
				tbl.Put(keys[i], ptrs[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				tbl.Reset()
				for i := range n {
					tbl.Put(keys[i], ptrs[i])
				}
			}
		})
		b.Run(prefix+"TablePtr/ResetAndRefill/gomapBytes", func(b *testing.B) {
			m := make(map[string]*int, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[string(keys[i])] = ptrs[i]
				}
			}
		})

		// --- Set vs map[string]struct{} ---
		b.Run(prefix+"Set/GetHit/bytemap", func(b *testing.B) {
			s := NewSet(n)
			defer s.Close()
			for i := range n {
				s.Add(keys[i])
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if s.Has(keys[i&mask]) {
					sink++
				}
			}
			_ = sink
		})
		b.Run(prefix+"Set/GetHit/bytemapStr", func(b *testing.B) {
			s := NewSet(n)
			defer s.Close()
			for i := range n {
				s.AddString(strKeys[i])
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if s.HasString(strKeys[i&mask]) {
					sink++
				}
			}
			_ = sink
		})
		b.Run(prefix+"Set/GetHit/gomapStr", func(b *testing.B) {
			m := make(map[string]struct{}, n)
			for i := range n {
				m[strKeys[i]] = struct{}{}
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if _, ok := m[strKeys[i&mask]]; ok {
					sink++
				}
			}
			_ = sink
		})
		b.Run(prefix+"Set/ResetAndRefill/bytemap", func(b *testing.B) {
			s := NewSet(n)
			defer s.Close()
			for i := range n {
				s.Add(keys[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				s.Reset()
				for i := range n {
					s.Add(keys[i])
				}
			}
		})
		b.Run(prefix+"Set/ResetAndRefill/gomapBytes", func(b *testing.B) {
			m := make(map[string]struct{}, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[string(keys[i])] = struct{}{}
				}
			}
		})

		// --- BytesTable vs map[string]string ---
		b.Run(prefix+"BytesTable/GetHit/bytemap", func(b *testing.B) {
			bt := NewBytesTable(n)
			defer bt.Close()
			for i := range n {
				bt.Put(keys[i], vals[i])
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if v, ok := bt.Get(keys[i&mask]); ok {
					sink += len(v)
				}
			}
			_ = sink
		})
		b.Run(prefix+"BytesTable/GetHit/bytemapStr", func(b *testing.B) {
			bt := NewBytesTable(n)
			defer bt.Close()
			for i := range n {
				bt.PutString(strKeys[i], strVals[i])
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				if v, ok := bt.GetString(strKeys[i&mask]); ok {
					sink += len(v)
				}
			}
			_ = sink
		})
		b.Run(prefix+"BytesTable/GetHit/gomapStr", func(b *testing.B) {
			m := make(map[string]string, n)
			for i := range n {
				m[strKeys[i]] = strVals[i]
			}
			var sink int
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += len(m[strKeys[i&mask]])
			}
			_ = sink
		})
		b.Run(prefix+"BytesTable/PutInsert/bytemap", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				bt := NewBytesTable(n)
				for i := range n {
					bt.Put(keys[i], vals[i])
				}
				_ = bt.Close()
			}
		})
		b.Run(prefix+"BytesTable/PutInsert/gomapBytes", func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				m := make(map[string]string, n)
				for i := range n {
					m[string(keys[i])] = string(vals[i])
				}
				_ = m
			}
		})
		b.Run(prefix+"BytesTable/ResetAndRefill/bytemap", func(b *testing.B) {
			bt := NewBytesTable(n)
			defer bt.Close()
			for i := range n {
				bt.Put(keys[i], vals[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				bt.Reset()
				for i := range n {
					bt.Put(keys[i], vals[i])
				}
			}
		})
		b.Run(prefix+"BytesTable/ResetAndRefill/bytemapStr", func(b *testing.B) {
			bt := NewBytesTable(n)
			defer bt.Close()
			for i := range n {
				bt.PutString(strKeys[i], strVals[i])
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				bt.Reset()
				for i := range n {
					bt.PutString(strKeys[i], strVals[i])
				}
			}
		})
		b.Run(prefix+"BytesTable/ResetAndRefill/gomapStr", func(b *testing.B) {
			m := make(map[string]string, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[strKeys[i]] = strVals[i]
				}
			}
		})
		b.Run(prefix+"BytesTable/ResetAndRefill/gomapBytes", func(b *testing.B) {
			m := make(map[string]string, n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				clear(m)
				for i := range n {
					m[string(keys[i])] = string(vals[i])
				}
			}
		})
	}

	// Long-key benchmarks (48B, 128B, 512B) comparing bytemap []byte and
	// *String against Go's built-in map[string] (ARM64 aeshash).
	const longN = 4096
	longMask := longN - 1
	for _, keyLen := range []int{48, 128, 512} {
		keys := make([][]byte, longN)
		strKeys := make([]string, longN)
		pad := make([]byte, keyLen)
		for i := range pad {
			pad[i] = byte('a' + (i % 26))
		}
		for i := range longN {
			buf := append([]byte(nil), pad...)
			copy(buf, fmt.Sprintf("k:%04d:%06d:", i%16, i))
			copy(buf[keyLen-8:], fmt.Sprintf("%08x", i))
			keys[i] = buf
			strKeys[i] = string(buf)
		}
		prefix := fmt.Sprintf("LongKey%dB/N%d/", keyLen, longN)

		b.Run(prefix+"TableU64/GetHit/bytemap", func(b *testing.B) {
			tbl := NewTable[uint64](longN)
			defer tbl.Close()
			for i := range longN {
				tbl.Put(keys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := tbl.Get(keys[i&longMask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetHit/gomapBytes", func(b *testing.B) {
			m := make(map[string]uint64, longN)
			for i := range longN {
				m[strKeys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[string(keys[i&longMask])]
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetHit/bytemapStr", func(b *testing.B) {
			tbl := NewTable[uint64](longN)
			defer tbl.Close()
			for i := range longN {
				tbl.PutString(strKeys[i], uint64(i))
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v, _ := tbl.GetString(strKeys[i&longMask])
				sink += v
			}
			_ = sink
		})
		b.Run(prefix+"TableU64/GetHit/gomapStr", func(b *testing.B) {
			m := make(map[string]uint64, longN)
			for i := range longN {
				m[strKeys[i]] = uint64(i)
			}
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += m[strKeys[i&longMask]]
			}
			_ = sink
		})
		b.Run(prefix+"Hash/bytes", func(b *testing.B) {
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += hashBytes(keys[i&longMask])
			}
			_ = sink
		})
		b.Run(prefix+"Hash/string", func(b *testing.B) {
			var sink uint64
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				sink += hashString(strKeys[i&longMask])
			}
			_ = sink
		})
	}
}
