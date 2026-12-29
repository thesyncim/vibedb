package storeio

import (
	"fmt"
	"hash/crc32"
	"math/rand/v2"
	"testing"

	"github.com/thesyncim/vibekit/crc32c"
)

func BenchmarkLane31EVRP1BSIDict(b *testing.B) {
	rng := rand.New(rand.NewPCG(11, 29))
	const rows = 32768
	vals := make([]string, rows)
	valid := make([]bool, rows)
	aggVals := make([]int64, rows)
	prefixes := make([]string, 32)
	for i := range prefixes {
		prefixes[i] = fmt.Sprintf("/api/v%d/service-%02d/resource", (i%3)+1, i)
	}
	for i := range rows {
		if i%19 == 0 {
			continue
		}
		vals[i] = prefixes[rng.IntN(len(prefixes))]
		valid[i] = true
		aggVals[i] = int64(rng.IntN(1000))
	}
	var sc DictBSIScratch
	raw, err := BuildDictBSIFromStringsInto(nil, vals, valid, 0, &sc)
	if err != nil {
		b.Fatal(err)
	}
	aggRaw, err := BuildBSIInto(nil, aggVals, valid, &sc.BSI)
	if err != nil {
		b.Fatal(err)
	}
	var v DictBSIView
	if err := OpenVBD1Into(raw, &v); err != nil {
		b.Fatal(err)
	}
	var aggV BSIView
	if err := OpenBSIInto(aggRaw, &aggV); err != nil {
		b.Fatal(err)
	}
	dst := make([]byte, 0, 16384)
	inKeys := [][]byte{
		[]byte(prefixes[1]),
		[]byte(prefixes[5]),
		[]byte(prefixes[11]),
		[]byte(prefixes[17]),
		[]byte(prefixes[23]),
	}
	// Ensure sorted order for InStringsInto.
	for i := 1; i < len(inKeys); i++ {
		for j := i; j > 0 && string(inKeys[j]) < string(inKeys[j-1]); j-- {
			inKeys[j], inKeys[j-1] = inKeys[j-1], inKeys[j]
		}
	}
	noop := func([]byte, uint64, int64, bool, bool) bool { return true }
	dst, _ = v.InStringsInto(dst[:0], inKeys, nil, &sc)
	_ = v.GroupByStringCountSum(nil, &aggV, &sc, noop)

	b.Run("InStrings5_32k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			var err error
			dst, err = v.InStringsInto(dst[:0], inKeys, nil, &sc)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("GroupByCountSum_32k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := v.GroupByStringCountSum(nil, &aggV, &sc, noop); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("GroupByCount_32k", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := v.GroupByStringCountSum(nil, nil, &sc, noop); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkLane31EChecksumCompare(b *testing.B) {
	for _, size := range []int{256, 512, 1024, 2048, 4096, 8192, 16384, 65536} {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i*131 + i>>4 + 17)
		}
		b.Run(fmt.Sprintf("stdlib_%dB", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			var sink uint32
			for b.Loop() {
				sink ^= crc32.Checksum(data, crc32c.Table)
			}
			_ = sink
		})
		b.Run(fmt.Sprintf("pageChecksum_%dB", size), func(b *testing.B) {
			b.SetBytes(int64(size))
			var sink uint32
			for b.Loop() {
				sink ^= PageChecksum(data)
			}
			_ = sink
		})
	}
}

func BenchmarkLane31EVSK1Bytes(b *testing.B) {
	const numLeaves = 256
	const ndv = 128
	keys := make([][][]byte, numLeaves)
	for l := range numLeaves {
		keys[l] = make([][]byte, ndv)
		for i := range ndv {
			keys[l][i] = []byte(fmt.Sprintf("tenant-%04d-region-us-east-%03d", l, i))
		}
	}
	bld, err := NewVSK1Builder(VSK1Config{NumCols: 1, BBoxDims: 0})
	if err != nil {
		b.Fatal(err)
	}
	for l := range numLeaves {
		if err := bld.AddLeaf(VSK1LeafInput{
			RowCount: 65536,
			Cols:     []VSK1ColInput{{FilterBits: 8, IsString: true, Strings: keys[l]}},
		}); err != nil {
			b.Fatal(err)
		}
	}
	raw, err := bld.MarshalAppend(nil)
	if err != nil {
		b.Fatal(err)
	}
	v, err := OpenVSK1ZeroCopy(raw)
	if err != nil {
		b.Fatal(err)
	}
	probe := keys[0][42]
	b.Run("MayContainBytes_32B", func(b *testing.B) {
		b.ReportAllocs()
		var hit bool
		for b.Loop() {
			hit = v.MayContainBytes(0, 0, probe)
		}
		_ = hit
	})
}
