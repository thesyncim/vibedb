package storeio

import (
	"bytes"
	"encoding/binary"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/thesyncim/vibecodec/bp128"
	"github.com/thesyncim/vibecodec/vli1"
)

var (
	lane31fHashSink  uint64
	lane31fIntSink   int
	lane31fU32Sink   uint32
	lane31fLocSink   []GlobalTabletCatalogLocatorEntry
	lane31fBP128Sink uint32
)

func BenchmarkLane31FKeyHash(b *testing.B) {
	storeID := [16]byte{0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0x01}
	for _, tc := range []struct {
		name string
		key  []byte
	}{
		{"len4", []byte("abcd")},
		{"len13", []byte("doc/000012345")},
		{"len29", []byte("tenant/0042/document/00054321")},
		{"len64", bytes.Repeat([]byte("k"), 64)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sum uint64
			for b.Loop() {
				sum += KeyHashBytes(storeID, tc.key)
			}
			lane31fHashSink = sum
		})
	}
}

func BenchmarkLane31FVLI2Predict(b *testing.B) {
	const n = 1_000_000
	rng := rand.New(rand.NewPCG(19, 31))
	keys := make([]uint64, n)
	for i := range n {
		keys[i] = rng.Uint64()
	}
	slices.Sort(keys)
	probes := make([]uint64, 4096)
	for i := range probes {
		probes[i] = keys[rng.IntN(n)]
	}
	for _, eps := range []uint32{16, 64} {
		_, view, err := BuildVLI2Uint64Into(nil, keys, eps)
		if err != nil {
			b.Fatal(err)
		}
		name := "random/eps16"
		if eps == 64 {
			name = "random/eps64"
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			var sum int
			for i := 0; b.Loop(); i++ {
				lo, hi := view.PredictUint64(probes[i&4095])
				sum += hi - lo
			}
			lane31fIntSink = sum
		})
	}
}

func BenchmarkLane31FBP128Unpack(b *testing.B) {
	var src [512]byte
	var dst [128]uint32
	for i := range src {
		src[i] = byte(i*37 + 13)
	}
	for _, tc := range []struct {
		name  string
		bw    uint8
		start int
		n     int
	}{
		{"bw3_odd1_n128", 3, 1, 128},
		{"bw4_odd1_n128", 4, 1, 128},
		{"bw4_even0_n128", 4, 0, 128},
		{"bw8_n128", 8, 0, 128},
		{"bw8_n15", 8, 0, 15},
		{"bw16_n128", 16, 0, 128},
		{"bw32_n128", 32, 0, 128},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var sum uint32
			for b.Loop() {
				bp128.UnpackSlice(src[:], dst[:tc.n], tc.start, tc.n, tc.bw)
				sum += dst[0] + dst[tc.n-1]
			}
			lane31fBP128Sink = sum
		})
	}
}

func lane31fPut14(dst []byte, localID, code uint16) {
	bit := int(localID) * 14
	at, shift := bit>>3, uint(bit&7)
	val := uint32(code & 0x3fff)
	mask := ^(uint32(0x3fff) << shift)
	if at+4 <= len(dst) {
		binary.LittleEndian.PutUint32(dst[at:], binary.LittleEndian.Uint32(dst[at:])&mask|val<<shift)
		return
	}
	binary.LittleEndian.PutUint16(dst[at:], uint16(uint32(binary.LittleEndian.Uint16(dst[at:]))&mask|val<<shift))
}

func lane31fGet14(src []byte, localID uint16) uint16 {
	bit := int(localID) * 14
	at, shift := bit>>3, uint(bit&7)
	if at+4 <= len(src) {
		return uint16(binary.LittleEndian.Uint32(src[at:])>>shift) & 0x3fff
	}
	return (binary.LittleEndian.Uint16(src[at:]) >> shift) & 0x3fff
}

func BenchmarkLane31FLocatorPacked14(b *testing.B) {
	var packed [globalTabletCatalogPackedBytes]byte
	for id := range uint16(TabletLocalIdentityLocalCount) {
		code := uint16(GlobalTabletCatalogLocatorLive)<<12 | (id & 0x0fff)
		lane31fPut14(packed[:], id, code)
	}
	b.Run("get14_rotating", func(b *testing.B) {
		b.ReportAllocs()
		var sum uint32
		for i := 0; b.Loop(); i++ {
			sum += uint32(lane31fGet14(packed[:], uint16(i&4095)))
		}
		lane31fU32Sink = sum
	})
	b.Run("put14_rotating", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; b.Loop(); i++ {
			id := uint16(i & 4095)
			lane31fPut14(packed[:], id, uint16(GlobalTabletCatalogLocatorLive)<<12|(id&0x0fff))
		}
	})
}

func BenchmarkLane31FBuildLocatorEntriesInto(b *testing.B) {
	var locator [SegmentedTabletRouterLocatorBytes]byte
	for i := range locator {
		locator[i] = 0xff
	}
	leaves := make([]SegmentedTabletRouterLeaf, 3072)
	for i := range leaves {
		// Guarantee uniqueness for modular stride.
		localID := uint16(i)
		leaves[i] = SegmentedTabletRouterLeaf{LocalID: localID}
		binary.LittleEndian.PutUint16(locator[int(localID)*2:], uint16(i/256)<<8|uint16(i&255))
	}
	// Shuffle leaves to match non-trivial LocalID order.
	rng := rand.New(rand.NewPCG(42, 7))
	rng.Shuffle(len(leaves), func(i, j int) {
		leaves[i], leaves[j] = leaves[j], leaves[i]
	})
	dst := make([]GlobalTabletCatalogLocatorEntry, 0, len(leaves))
	b.ReportAllocs()
	for b.Loop() {
		var err error
		dst, err = BuildGlobalTabletCatalogLocatorEntriesInto(dst[:0], locator[:], leaves)
		if err != nil {
			b.Fatal(err)
		}
	}
	lane31fLocSink = dst
}

func BenchmarkLane31FVLI1UpperBound(b *testing.B) {
	keys := make([]uint64, 18)
	for i := range keys {
		keys[i] = uint64(i * 100)
	}
	probes := make([]uint64, 1024)
	rng := rand.New(rand.NewPCG(101, 202))
	for i := range probes {
		probes[i] = uint64(rng.IntN(1900))
	}
	b.Run("window18_random", func(b *testing.B) {
		b.ReportAllocs()
		var sum int
		for i := 0; b.Loop(); i++ {
			idx, _ := vli1.SearchFloor(keys, nil, probes[i&1023])
			sum += idx
		}
		lane31fIntSink = sum
	})
}
