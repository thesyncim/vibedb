package storeio

import "github.com/thesyncim/vibecodec/primaryleaf"

// CommonPrimaryUnifiedInsertedTrivialBytes reports the exact increase to a
// leaf's no-compression content total for one new inline row.
func CommonPrimaryUnifiedInsertedTrivialBytes(key []byte, valueBytes int) int {
	return primaryleaf.CommonPrimaryUnifiedInsertedTrivialBytes(key, valueBytes)
}

// planLeaf delegates to primaryleaf.UnifiedLeafPlanner.PlanLeaf.
func (b *UnifiedPrimaryLeafBuilder) planLeaf(
	seed [16]byte, window []CommonPrimaryLeafRecord,
) (int, int, error) {
	p := b.ensurePlanner()
	converted := b.syncPlannerRecords(window)
	count, extent, err := p.PlanLeaf(seed, converted)
	if err != nil {
		return 0, 0, mapPrimaryLeafErr(err)
	}
	for i := range window {
		window[i].Slot = converted[i].Slot
	}
	return count, extent, nil
}
