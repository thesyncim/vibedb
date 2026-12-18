package vibedb

import (
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchalloc"
)

func BenchmarkRemoteScratchOverlapping(b *testing.B) {
	for _, n := range []int{8, 16, 32, 64} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			clients := make([]Remote, n)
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
		})
	}
}

func BenchmarkRemoteScratchConcurrent(b *testing.B) {
	for _, n := range []int{8, 16, 32, 64} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			clients := make([]Remote, n)
			// Prime the actual high water mark before racing checkouts.
			for i := range clients {
				clients[i].initReadScratch()
				clients[i].initPortalScratch()
			}
			for i := range clients {
				clients[i].releaseScratch()
			}
			benchalloc.Concurrent(b, n, func(i int) error {
				c := &clients[i]
				c.initReadScratch()
				c.initPortalScratch()
				c.releaseScratch()
				return nil
			})
		})
	}
}
