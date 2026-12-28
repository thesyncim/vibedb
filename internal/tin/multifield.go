package tin

import (
	"fmt"
	"math"
	"math/bits"
	"sync"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// FieldSpec configures one named text field inside a MultiFieldIndex.
type FieldSpec struct {
	Name   string
	Weight float64
}

// MultiFieldIndex indexes documents across multiple weighted text fields
// (e.g., title^3.0, body^1.0, tags^2.0) and combines per-field BM25 scores into
// a unified top-K ranking.
type MultiFieldIndex struct {
	mu      sync.RWMutex
	specs   []FieldSpec
	byName  bytemap.Table[uint32]
	indexes []*Index
}

// NewMultiFieldIndex constructs a MultiFieldIndex for the given fields.
// Non-positive weights default to 1.0.
func NewMultiFieldIndex(fields ...FieldSpec) (*MultiFieldIndex, error) {
	if len(fields) == 0 {
		return nil, fmt.Errorf("tin: MultiFieldIndex requires at least one field")
	}
	m := &MultiFieldIndex{
		specs:   make([]FieldSpec, len(fields)),
		indexes: make([]*Index, len(fields)),
	}
	m.byName.Reserve(len(fields))
	for i, f := range fields {
		if f.Name == "" {
			return nil, fmt.Errorf("tin: MultiFieldIndex field %d has empty name", i)
		}
		if m.byName.HasString(f.Name) {
			return nil, fmt.Errorf("tin: duplicate field %q", f.Name)
		}
		if f.Weight <= 0 || math.IsNaN(f.Weight) || math.IsInf(f.Weight, 0) {
			f.Weight = 1.0
		}
		m.specs[i] = f
		m.byName.PutString(f.Name, uint32(i))
		m.indexes[i] = NewIndex()
	}
	return m, nil
}

// Add indexes (or replaces) a document's field texts under docID.
func (m *MultiFieldIndex) Add(docID DocID, fields map[string]string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, spec := range m.specs {
		if text, ok := fields[spec.Name]; ok {
			m.indexes[i].Add(docID, text)
		} else {
			m.indexes[i].Remove(docID)
		}
	}
}

// Remove deletes docID from every field index.
func (m *MultiFieldIndex) Remove(docID DocID) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ix := range m.indexes {
		ix.Remove(docID)
	}
}

// FieldIndex returns the underlying Index for name, or nil if unknown.
func (m *MultiFieldIndex) FieldIndex(name string) *Index {
	m.mu.RLock()
	defer m.mu.RUnlock()
	idx, ok := m.byName.GetString(name)
	if !ok {
		return nil
	}
	return m.indexes[idx]
}

// ScoreTINQL parses tinql against each field index, evaluates weighted BM25
// scores across all fields (applying optional per-query fieldWeights overrides),
// and returns the combined top-K hits sorted by descending Score (ties by DocID).
func (m *MultiFieldIndex) ScoreTINQL(tinql string, topK int, fieldWeights map[string]float64) ([]Scored, error) {
	if topK <= 0 {
		return nil, nil
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	var combined u64Map[float64]
	combined.Reserve(topK * 2)
	var scratch []Scored
	for i, spec := range m.specs {
		weight := spec.Weight
		if fieldWeights != nil {
			if override, ok := fieldWeights[spec.Name]; ok {
				weight = override
			}
		}
		if weight <= 0 || math.IsNaN(weight) || math.IsInf(weight, 0) {
			continue
		}
		q, err := m.indexes[i].ParseTINQL(tinql)
		if err != nil {
			return nil, err
		}
		hits := m.indexes[i].Score(q, 0, scratch[:0])
		scratch = hits[:0]
		for _, h := range hits {
			k := uint64(h.Doc)
			if ptr := combined.GetPtr(k); ptr != nil {
				*ptr += h.Score * weight
			} else {
				combined.Set(k, h.Score*weight)
			}
		}
	}
	if combined.Len() == 0 {
		return nil, nil
	}
	out := make([]Scored, 0, combined.Len())
	for gi := range combined.groups {
		gr := &combined.groups[gi]
		occ := u64MatchOccupied(gr.ctrl)
		for occ != 0 {
			slot := bits.TrailingZeros64(occ) >> 3
			occ &= occ - 1
			out = append(out, Scored{Doc: DocID(gr.keys[slot]), Score: gr.vals[slot]})
		}
	}
	return topKScored(out, topK), nil
}
