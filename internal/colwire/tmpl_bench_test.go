package colwire

import (
	"math/rand/v2"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/query"
)

func BenchmarkTemplateColumn(b *testing.B) {
	r := rand.New(rand.NewPCG(1, 1))
	var bld Builder
	bld.Reset(1)
	for i := 0; i < benchRows; i++ {
		c, _ := query.ParseJSONCell([]byte(strconv.Quote(benchTS(i, r))))
		bld.Append(0, c)
	}
	for _, f := range []uint8{0, encPlain} {
		buf, _ := bld.AppendBatch(nil, Options{Compression: CompressNone, forceBytesEnc: f})
		b.Run(strconv.Itoa(int(f)), func(b *testing.B) {
			var ws Workspace
			for b.Loop() {
				ParseBatch(buf, &ws)
			}
			reportPerRow(b, len(buf))
		})
	}
}
