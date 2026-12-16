package graphwalk

// Probe reads one relation at a strong replicated read cut. Field ordinals
// are one-based in the canonical schema order, fenced by SchemaHash. Zero
// selects vertex membership or, without IDs, the vertex count. Nonzero
// Source projects Target for every exact match. IDs and results are packed
// little-endian uint32s.
type Probe struct {
	SchemaHash               uint64
	Relation, Source, Target uint16
	IDs                      []byte
}

func (p Probe) Present() bool {
	return p.Relation != 0 || p.Source != 0 || p.Target != 0 || p.SchemaHash != 0 || len(p.IDs) != 0
}

func (p Probe) Valid() bool {
	if p.Relation == 0 || p.SchemaHash == 0 || len(p.IDs)%4 != 0 {
		return false
	}
	if p.Source == 0 {
		return p.Target == 0 && len(p.IDs) <= 8
	}
	return p.Target != 0 && len(p.IDs) > 0 && len(p.IDs) <= 4*Batch
}
