package vibedb

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
)

func BenchmarkRemoteScratchOverlapping(b *testing.B) {
	var clients [8]Remote
	benchalloc.Run(b, true, func() {
		for i := range clients {
			c := &clients[i]
			c.initReadScratch()
			c.initPortalScratch()
			c.readScratch.data[0] = byte(i + 1)
		}
		for i := range clients {
			c := &clients[i]
			if c.readScratch.data[0] != byte(i+1) || c.portalScratch.next.owner != c {
				b.Fatal(i)
			}
			c.releaseScratch()
		}
	})
}
