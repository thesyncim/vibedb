package query

import "github.com/thesyncim/vibekit/joinbloom"

// joinBloomBlock is one 32-byte blocked Bloom filter block (8x uint32).
type joinBloomBlock [8]uint32

const (
	joinBloomBits     = 16
	joinBloomMaxBytes = 1 << 20
)

// joinBloom wraps vibekit/joinbloom.Filter with query-package helpers and
// joinProbe tally forwarding.
type joinBloom struct {
	filter joinbloom.Filter
}

func joinBloomBlocks(keys int) int           { return joinbloom.BlocksForKeys(keys) }
func hashJoinKey(key string) uint64          { return joinbloom.HashKey(key) }
func (b *joinBloom) reset(keys int)          { b.filter.Reset(keys) }
func (b *joinBloom) disable()                { b.filter.Disable() }
func (b *joinBloom) clearStorage()           { b.filter = joinbloom.Filter{} }
func (b *joinBloom) active() bool            { return b.filter.Active() }
func (b *joinBloom) inserted() uint64        { return b.filter.Inserted() }
func (b *joinBloom) insert(hash uint64)      { b.filter.Insert(hash) }
func (b *joinBloom) insertBatch(hs []uint64) { b.filter.InsertBatch(hs) }

func (b *joinBloom) admits(hash uint64, pr *joinProbe) bool {
	var t joinbloom.ProbeTallies
	ok := b.filter.Admits(hash, &t)
	if pr != nil {
		pr.tested += t.Tested
		pr.admitted += t.Admitted
	}
	return ok
}

func (b *joinBloom) admitsBatch(hashes []uint64, admitted []bool, pr *joinProbe) int {
	var t joinbloom.ProbeTallies
	hits := b.filter.AdmitsBatch(hashes, admitted, &t)
	if pr != nil {
		pr.tested += t.Tested
		pr.admitted += t.Admitted
	}
	return hits
}

func (b *joinBloom) selectAdmitted(hashes []uint64, dst []uint32, pr *joinProbe) []uint32 {
	var t joinbloom.ProbeTallies
	out := b.filter.SelectAdmitted(hashes, dst, &t)
	if pr != nil {
		pr.tested += t.Tested
		pr.admitted += t.Admitted
	}
	return out
}
