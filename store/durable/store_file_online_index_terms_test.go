package durable

import (
	"bytes"
	"fmt"
	"math/bits"
	"math/rand"
	"reflect"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store"
)

// The order of an index's postings, found in ranges by several workers, must be
// that of a plain sort, with every row once.
func TestOnlineIndexOrderMatchesSort(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for _, terms := range []int{0, 1, 3, 700, 1 << 30} {
		type row struct {
			key  string
			tile uint32
			bit  uint64
		}
		var rows []row
		buckets := make(map[storeio.BucketID]onlineIndexBucket)
		var scratch onlineIndexScratch
		for bucket := range 300 {
			id := storeio.BucketID(r.Intn(1 << 20))
			if _, ok := buckets[id]; ok {
				continue
			}
			scratch.reset()
			for slot := range 256 {
				if terms == 0 || bucket%7 == 0 || r.Intn(4) == 0 {
					continue
				}
				key := fmt.Sprintf("shared%.*d", 1+r.Intn(3), r.Intn(terms))
				scratch.add([]byte(key), uint8(slot))
				rows = append(rows, row{key, uint32(id)<<2 | uint32(slot>>6), 1 << (slot & 63)})
			}
			var b onlineIndexBucket
			b.postings, b.keys = scratch.postings()
			if cap(b.keys) != len(b.keys) {
				t.Fatalf("%d bytes for %d of keys", cap(b.keys), len(b.keys))
			}
			buckets[id] = b
		}
		slices.SortFunc(rows, func(a, b row) int {
			if n := bytes.Compare([]byte(a.key), []byte(b.key)); n != 0 {
				return n
			}
			if a.tile != b.tile {
				return int(a.tile) - int(b.tile)
			}
			return 0
		})
		order, err := orderOnlineIndex(buckets)
		if err != nil {
			t.Fatal(err)
		}
		if terms > 700 && len(order.Ranges) < 2 {
			t.Fatalf("%d ranges", len(order.Ranges))
		}
		at, last := 0, ""
		for i := range order.Ranges {
			part := &order.Ranges[i]
			for i := 0; i < len(part.Items); {
				end, key := part.TermEnd(i), string(part.Key(&part.Items[i]))
				if key == last {
					t.Fatalf("term %q is in two runs", key)
				}
				last = key
				for ; i < end; i++ {
					item := &part.Items[i]
					var bits uint64
					for ; at < len(rows) && rows[at].key == key && rows[at].tile == item.Tile; at++ {
						bits |= rows[at].bit
					}
					if bits == 0 || bits != item.Bits {
						t.Fatalf("term %q tile %d: %x, want %x", key, item.Tile, item.Bits, bits)
					}
				}
			}
		}
		if at != len(rows) {
			t.Fatalf("%d of %d rows", at, len(rows))
		}
	}
}

// The terms read from a leaf's columns, and the owners of unique ones, must be
// those of its documents, before and after its rows are cut into leaves of the
// size that an index needs.
func TestOnlineIndexColumnsMatchDocuments(t *testing.T) {
	const rows = 3000
	for name, tc := range map[string]struct {
		format  string
		columns bool
	}{
		"scalars":   {`{"a":%d,"n":{"b":"t\u00e9 %[1]d","c":-%[1]d.50},"d":null,"e":true}`, true},
		"missing":   {`{"a":%d,"d":7}`, true},
		"container": {`{"a":%d,"n":{"b":[%[1]d],"c":{}},"d":{},"e":[]}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			builder, err := store.NewBuilder(store.Options{})
			if err != nil {
				t.Fatal(err)
			}
			for i := range rows {
				if err := builder.Append([]byte(fmt.Sprintf("key-%06d", i)), fmt.Appendf(nil, tc.format, i*7%rows)); err != nil {
					t.Fatal(err)
				}
			}
			built, err := builder.Build()
			if err != nil {
				t.Fatal(err)
			}
			options := Options{Backend: BackendPortable, ResidentBytes: 64 << 20}
			c, err := Open(createPrimaryPointFile(t, built, options, "columns.vjc"), options)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			c.writer.Lock()
			defer c.writer.Unlock()

			widest := func() (rank, rows int) {
				router := c.primaryRouter.Load()
				for at := range router.Len() {
					route, _ := router.RouteAtRank(at)
					lease, err := router.AcquireLeaf(c.cache, route)
					if err != nil {
						t.Fatal(err)
					}
					stripe, ok := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
					if !ok {
						t.Fatal("not a stripe")
					}
					if stripe.Len() > rows {
						rank, rows = at, stripe.Len()
					}
					lease.Release()
				}
				return rank, rows
			}
			if _, n := widest(); n <= storeio.CommonPrimaryLeafWideSlots {
				t.Fatalf("the widest leaf has %d rows", n)
			}
			handled, err := c.partitionPrimaryTabletForIndex([]byte("key-000000"))
			if err != nil || !handled {
				t.Fatalf("partition: %v, %v", handled, err)
			}
			if _, n := widest(); n > storeio.CommonPrimaryLeafWideSlots {
				t.Fatalf("a leaf still has %d rows", n)
			}

			for _, paths := range [][]string{
				{"/a"}, {"/n/b"}, {"/n/c", "/a"}, {"/d"}, {"/e", "/n/b"}, {"/a", "/d", "/none"}, {"/none", "/a"},
			} {
				exact, err := store.CompileExactIndex(store.IndexDefinition{Name: "i", Paths: paths})
				if err != nil {
					t.Fatal(err)
				}
				build := &onlineIndexBuild{exact: exact, buckets: make(map[storeio.BucketID]onlineIndexBucket)}
				state, router := c.state.Load(), c.primaryRouter.Load()
				var fromColumns, fromDocuments onlineIndexScratch
				live, used := 0, false
				for rank := range router.Len() {
					route, _ := router.RouteAtRank(rank)
					lease, err := router.AcquireLeaf(c.cache, route)
					if err != nil {
						t.Fatal(err)
					}
					stripe, _ := lease.CompactPrimaryStripe(c.storeID, route.Bucket)
					var mask [4]uint64
					fromColumns.reset()
					done, err := build.scanColumns(&stripe, &mask, &fromColumns)
					if err != nil {
						t.Fatal(err)
					}
					used = used || done
					got, err := build.scanLeaf(c, state, &lease, route, nil, &fromColumns)
					if err != nil {
						t.Fatal(err)
					}
					// With an overlay, even an empty one, it reads the documents.
					want, err := build.scanLeaf(c, state, &lease, route, new(primaryUnifiedOverlay), &fromDocuments)
					if err != nil {
						t.Fatal(err)
					}
					want.overlayVersion = got.overlayVersion
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("%v: leaf %d has other terms than its documents", paths, rank)
					}
					for _, word := range got.live {
						live += bits.OnesCount64(word)
					}
					build.buckets[route.Bucket] = got
					lease.Release()
				}
				if live != rows {
					t.Fatalf("%v: %d rows", paths, live)
				}
				if tc.columns && !used {
					t.Fatalf("%v: no leaf's columns were read", paths)
				}
				if len(paths) != 1 || paths[0] != "/a" {
					continue
				}
				build.unique = true
				if err := build.validateUnique(); err != nil {
					t.Fatal(err)
				}
				for id, bucket := range build.buckets {
					for walk := bucket.walk(); walk.Next(); {
						if owner, ok := build.owners.get(walk.Key()); !ok || owner != id {
							t.Fatalf("term %x is in bucket %d, not %d (%v)", walk.Key(), id, owner, ok)
						}
						build.owners.set(walk.Key(), id+1)
						if owner, ok := build.owners.get(walk.Key()); !ok || owner != id+1 {
							t.Fatalf("term %x did not move", walk.Key())
						}
						build.owners.set(walk.Key(), onlineUniqueNoOwner)
						if _, ok := build.owners.get(walk.Key()); ok {
							t.Fatalf("term %x was not removed", walk.Key())
						}
					}
				}
				if _, ok := build.owners.get([]byte("no such term")); ok {
					t.Fatal("a term that no row has")
				}
			}
		})
	}
}
