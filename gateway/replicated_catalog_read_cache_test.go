package gateway

import (
	"bytes"
	"crypto/sha256"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/internal/replication"
)

func TestReplicatedCatalogReadCacheHitsAndInvalidates(t *testing.T) {
	authority, client, current := newCatalogAuthorityFixture(t)
	genesis := testCatalogAuthoritySnapshot(t, 1)

	first, err := authority.Read(t.Context())
	if err != nil {
		t.Fatalf("first Read: %v", err)
	}
	cached := authority.readCache.Load()
	if cached == nil || cached.snapshot != first {
		t.Fatal("Read did not populate readCache")
	}

	second, err := authority.Read(t.Context())
	if err != nil {
		t.Fatalf("second Read: %v", err)
	}
	if second != first || authority.readCache.Load() != cached {
		t.Fatal("unchanged Read did not reuse cached entry")
	}

	headSnap, headDigest, err := authority.ReadReplicatedCatalogHead(t.Context())
	if err != nil {
		t.Fatalf("ReadReplicatedCatalogHead: %v", err)
	}
	wantDigest, err := ReplicatedCatalogHeadDigest(current)
	if err != nil {
		t.Fatal(err)
	}
	if headSnap != first || headDigest != wantDigest {
		t.Fatalf("head mismatch: snapSame=%v got=%x want=%x", headSnap == first, headDigest, wantDigest)
	}

	// Attested read upgrades the cache entry with a receipt when head/genesis/witness match.
	receipt1, err := authority.ReadAttested(t.Context(), genesis)
	if err != nil {
		t.Fatalf("first ReadAttested: %v", err)
	}
	cachedAttested := authority.readCache.Load()
	if cachedAttested == nil || !cachedAttested.hasReceipt {
		t.Fatal("ReadAttested did not cache receipt")
	}
	receipt2, err := authority.ReadAttested(t.Context(), genesis)
	if err != nil {
		t.Fatalf("second ReadAttested: %v", err)
	}
	if receipt2.snapshot != receipt1.snapshot || receipt2.headDigest != receipt1.headDigest {
		t.Fatal("unchanged ReadAttested did not reuse cached receipt")
	}
	if authority.readCache.Load() != cachedAttested {
		t.Fatal("unchanged ReadAttested replaced cached entry")
	}

	// Any single-byte corruption of head, genesis, or witness must bypass cache and fail closed.
	for _, key := range []struct {
		name string
		row  []byte
	}{
		{"head", replicatedCatalogHeadKey},
		{"genesis", replicatedCatalogGenesisKey},
		{"witness", replicatedCatalogHeadWitnessKey},
	} {
		t.Run("corrupt-"+key.name, func(t *testing.T) {
			orig := bytes.Clone(client.rows[string(key.row)])
			mut := bytes.Clone(orig)
			mut[len(mut)-1] ^= 0x01
			client.rows[string(key.row)] = mut
			defer func() { client.rows[string(key.row)] = orig }()

			if _, err := authority.Read(t.Context()); err == nil {
				t.Fatalf("Read accepted corrupted %s", key.name)
			}
			if _, err := authority.ReadAttested(t.Context(), genesis); err == nil {
				t.Fatalf("ReadAttested accepted corrupted %s", key.name)
			}
		})
	}

	// Advancing the durable head must invalidate the cache and publish the new generation.
	next, err := NewSnapshotWithReplicatedMetadata(
		current.config, current.endpoints, current.Generation()+1, nil, nil,
		current.ReplicatedShardDescriptors(),
	)
	if err != nil {
		t.Fatal(err)
	}
	nextHead, err := appendReplicatedCatalogDocument(nil, next, maxReplicatedCatalogBytes)
	if err != nil {
		t.Fatal(err)
	}
	nextWitness, err := appendReplicatedCatalogHeadWitness(nil, next.Generation(), nextHead)
	if err != nil {
		t.Fatal(err)
	}
	client.rows[string(replicatedCatalogHeadKey)] = nextHead
	client.rows[string(replicatedCatalogHeadWitnessKey)] = nextWitness

	advanced, advancedDigest, err := authority.ReadReplicatedCatalogHead(t.Context())
	if err != nil {
		t.Fatalf("ReadReplicatedCatalogHead after advance: %v", err)
	}
	if advanced.Generation() != next.Generation() {
		t.Fatalf("got generation %d, want %d", advanced.Generation(), next.Generation())
	}
	if advancedDigest != replication.Digest(sha256.Sum256(nextHead)) {
		t.Fatal("advanced head digest mismatch")
	}
}

func TestReplicatedCatalogReadCacheConcurrent(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	genesis := testCatalogAuthoritySnapshot(t, 1)

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				if _, err := authority.Read(t.Context()); err != nil {
					errs <- err
					return
				}
				if _, _, err := authority.ReadReplicatedCatalogHead(t.Context()); err != nil {
					errs <- err
					return
				}
				if _, err := authority.ReadAttested(t.Context(), genesis); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestReplicatedCatalogReadCacheAllocsAndSpeed(t *testing.T) {
	authority, _, _ := newCatalogAuthorityFixture(t)
	ctx := t.Context()

	// Warm holder & cache.
	if _, err := authority.Read(ctx); err != nil {
		t.Fatal(err)
	}
	cachedAllocs := testing.AllocsPerRun(50, func() {
		if _, err := authority.Read(ctx); err != nil {
			t.Fatal(err)
		}
	})
	uncachedAllocs := testing.AllocsPerRun(50, func() {
		authority.readCache.Store(nil)
		if _, err := authority.Read(ctx); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("Read allocs/op: uncached=%.1f cached=%.1f", uncachedAllocs, cachedAllocs)

	genesis := testCatalogAuthoritySnapshot(t, 1)
	if _, err := authority.ReadAttested(ctx, genesis); err != nil {
		t.Fatal(err)
	}
	cachedAttestedAllocs := testing.AllocsPerRun(50, func() {
		if _, err := authority.ReadAttested(ctx, genesis); err != nil {
			t.Fatal(err)
		}
	})
	uncachedAttestedAllocs := testing.AllocsPerRun(50, func() {
		authority.readCache.Store(nil)
		if _, err := authority.ReadAttested(ctx, genesis); err != nil {
			t.Fatal(err)
		}
	})
	t.Logf("ReadAttested allocs/op: uncached=%.1f cached=%.1f", uncachedAttestedAllocs, cachedAttestedAllocs)
}
