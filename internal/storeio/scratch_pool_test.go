package storeio

import "testing"

func TestStoreScratchRetention(t *testing.T) {
	t.Run("term builder", func(t *testing.T) {
		const limit = indexTermLeafMaxRetainedPostings
		var b IndexTermLeafBuilder
		key := []byte("borrowed")
		derived := make([]indexTermLeafDerivedTerm, 3)
		derived[2].key = key
		derived[2].postings = make([]indexTermLeafDerivedPosting, 1)
		dict := []indexTermLeafDictionary{{payload: key}}
		b.derived, b.dictionaries = derived[:1], dict
		b.postings = make([]indexTermLeafDerivedPosting, limit+1)
		b.useTable = make([]int32, 2*limit+1)
		b.uses = make([]indexTermLeafPayloadUse, limit+1)
		b.reset(limit)
		if len(b.derived) != 0 || derived[2].key != nil || derived[2].postings != nil || dict[0].payload != nil {
			t.Fatal("borrowed references survived builder reset")
		}
		if b.postings != nil || b.useTable != nil || b.uses != nil {
			t.Fatal("oversized scalar storage survived builder reset")
		}
		b.derived = make([]indexTermLeafDerivedTerm, limit+1)
		b.dictionaries = make([]indexTermLeafDictionary, limit+1)
		b.reset(limit)
		if b.derived != nil || b.dictionaries != nil {
			t.Fatal("oversized pointer storage survived builder reset")
		}
	})
	t.Run("in-place patches", func(t *testing.T) {
		var s inplaceDupScratch
		s.reset(2*CompactPrimaryStripeMaxRows + 1)
		s.writes = make([]inplaceColumnWrite, inplaceMaxRetainedWrites+1)
		s.resetForPool()
		if s.epochs != nil || s.slots != nil || s.writes != nil {
			t.Fatal("oversized patch storage survived reset")
		}
		s.reset(128)
		s.epochs[1] = s.epoch
		s.resetForPool()
		s.reset(128)
		if s.epochs[1] == s.epoch {
			t.Fatal("previous epoch remained active")
		}
	})
	t.Run("BP128", func(t *testing.T) {
		s := bp128PackScratch{deltas: make([]uint32, bp128MaxPooledCap+1), rows: make([]uint32, 32)}
		s.reset()
		if s.deltas != nil || len(s.rows) != 0 || cap(s.rows) != 32 {
			t.Fatal("unexpected BP128 scratch retention")
		}
	})
	t.Run("rANS", func(t *testing.T) {
		sc := RANSScratch{
			revStream: make([]uint16, ransPoolMaxScratch+1),
			work:      make([]byte, 128),
			trial:     make([]byte, ransPoolMaxScratch+1),
			cand:      make([]byte, ransPoolMaxScratch+1),
		}
		sc.resetForPool()
		if sc.revStream != nil || sc.cand != nil || sc.trial != nil || len(sc.work) != 0 || cap(sc.work) != 128 {
			t.Fatal("unexpected rANS scratch retention")
		}
	})
}

func TestRawStreamViewReleasesStructuralTail(t *testing.T) {
	raw := []byte("borrowed")
	var dst RawStreamView
	dst.kind = RawStreamStructural
	dst.st.raw = raw
	dst.st.vrt.tailData = raw
	dst.st.vrt.fsst.data = raw
	if err := OpenRawColumnStreamInto(&dst, RawStreamFOR, 0, 1, nil); err != ErrRawStreamInvalid {
		t.Fatalf("invalid raw stream: %v", err)
	}
	if dst.kind != RawStreamNone || dst.st.raw != nil || dst.st.vrt.tailData != nil || dst.st.vrt.fsst.data != nil {
		t.Fatal("invalid reopen retained structural data")
	}
}
