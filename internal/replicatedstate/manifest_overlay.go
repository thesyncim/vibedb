package replicatedstate

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/systemkey"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const (
	manifestOverlayFormat      uint16 = 1
	manifestOverlayHeaderBytes        = 64
)

var (
	manifestOverlayChecksumDomain = []byte("vibedb/replicated-state/manifest-overlay/format-0\x00")
	manifestOverlayKey            = [...]byte{systemkey.ManifestFirst}
)

// manifestOverlay is the durable, self-describing relation manifest a
// metadata-only step published. It is one hidden system row, rewritten only
// by manifest steps, so reopen and snapshot restore derive the live bundle
// (its relations, their slots and their local indexes) without consulting
// any external catalog.
type manifestOverlay struct {
	base       uint64
	floor      uint64
	generation uint64
	manifest   [sha256.Size]byte
	relations  []overlayRelation
}

type overlayRelation struct {
	ManifestRelation
	indexes []store.IndexDefinition
}

func validOverlayHeader(base, floor, generation uint64, count int) bool {
	return base != 0 && base < generation && floor != 0 && floor <= generation &&
		count > 0 && count <= replication.MaxRelationsPerBundle
}

// Encode from the candidate itself. Only readers need a separate overlay
// with owned descriptors while they bind newly opened tables.
func (c *manifestCandidate) appendOverlay(dst []byte, base, generation uint64) ([]byte, error) {
	if !validOverlayHeader(base, c.floor, generation, len(c.relations)) {
		return dst, ErrManifestTransition
	}
	start := len(dst)
	size := c.overlaySize()
	dst = slices.Grow(dst, size)
	dst = appendZeroBytes(dst, manifestOverlayHeaderBytes)
	frame := dst[start:]
	binary.LittleEndian.PutUint16(frame[0:2], manifestOverlayFormat)
	binary.LittleEndian.PutUint16(frame[2:4], uint16(len(c.relations)))
	binary.LittleEndian.PutUint64(frame[8:16], c.floor)
	binary.LittleEndian.PutUint64(frame[16:24], generation)
	copy(frame[24:56], c.manifest[:])
	binary.LittleEndian.PutUint64(frame[56:64], base)
	for i := range c.relations {
		relation := &c.relations[i]
		if !validManifestRelationName(relation.name) || len(relation.localIndexes) > math.MaxUint16 {
			return dst[:start], ErrManifestTransition
		}
		dst = append(dst, byte(relation.kind))
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(relation.name)))
		dst = append(dst, relation.name...)
		at := len(dst)
		dst = appendZeroBytes(dst, manifestRelationBlockBytes)
		putManifestRelationBlock(dst[at:], ManifestRelation{
			GlobalIndex: relation.globalIndex, ValidationDigest: relation.target.ValidationDigest,
			Limits: relation.target.Limits,
		})
		dst = binary.LittleEndian.AppendUint16(dst, uint16(len(relation.localIndexes)))
		for _, index := range relation.localIndexes {
			if len(index.Name) > math.MaxUint16 || len(index.Paths) > math.MaxUint16 {
				return dst[:start], ErrManifestTransition
			}
			dst = append(dst, byte(index.Kind))
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(index.Name)))
			dst = append(dst, index.Name...)
			dst = binary.LittleEndian.AppendUint16(dst, uint16(len(index.Paths)))
			encoded := appendManifestPaths(dst, index.Paths)
			if encoded == nil {
				return dst[:start], ErrManifestTransition
			}
			dst = encoded
		}
	}
	dst = appendZeroBytes(dst, recordChecksumLen)
	if len(dst)-start != size {
		panic("replicatedstate: manifest overlay size diverged")
	}
	sealRecord(dst[start:], manifestOverlayChecksumDomain)
	return dst, nil
}

func openManifestOverlay(data []byte) (manifestOverlay, error) {
	if len(data) < manifestOverlayHeaderBytes+recordChecksumLen ||
		binary.LittleEndian.Uint16(data[0:2]) != manifestOverlayFormat ||
		!allZero(data[4:8]) || !verifyRecord(data, manifestOverlayChecksumDomain) {
		return manifestOverlay{}, fmt.Errorf("%w: overlay envelope", ErrManifestTransition)
	}
	overlay := manifestOverlay{
		floor:      binary.LittleEndian.Uint64(data[8:16]),
		generation: binary.LittleEndian.Uint64(data[16:24]),
	}
	copy(overlay.manifest[:], data[24:56])
	overlay.base = binary.LittleEndian.Uint64(data[56:64])
	count := int(binary.LittleEndian.Uint16(data[2:4]))
	if !validOverlayHeader(overlay.base, overlay.floor, overlay.generation, count) {
		return manifestOverlay{}, fmt.Errorf("%w: overlay header", ErrManifestTransition)
	}
	body := data[manifestOverlayHeaderBytes : len(data)-recordChecksumLen]
	overlay.relations = make([]overlayRelation, count)
	for ordinal := range overlay.relations {
		entry, rest, ok := readOverlayEntry(body, manifestRelationBlockBytes)
		if !ok {
			return manifestOverlay{}, fmt.Errorf("%w: overlay relation", ErrManifestTransition)
		}
		relation := &overlay.relations[ordinal]
		relation.Kind, relation.Name = RelationKind(entry.kind), string(entry.name)
		readManifestRelationBlock(entry.block, &relation.ManifestRelation)
		body = rest
		var declared []store.IndexDefinition
		for range entry.count {
			index, rest, ok := readOverlayEntry(body, 0)
			if !ok {
				return manifestOverlay{}, fmt.Errorf("%w: overlay index", ErrManifestTransition)
			}
			var paths []string
			paths, body, ok = readManifestPaths(rest, index.count)
			if !ok {
				return manifestOverlay{}, fmt.Errorf("%w: overlay path", ErrManifestTransition)
			}
			declared = append(declared, store.IndexDefinition{
				Name: string(index.name), Kind: store.IndexKind(index.kind), Paths: paths,
			})
		}
		canonical, err := canonicalLocalIndexes(declared)
		if err != nil || len(canonical) != len(declared) {
			return manifestOverlay{}, errors.Join(ErrManifestTransition, err)
		}
		for i := range canonical {
			if !sameManifestIndex(canonical[i], declared[i]) {
				return manifestOverlay{}, fmt.Errorf("%w: overlay is not canonical", ErrManifestTransition)
			}
		}
		relation.indexes = canonical
		spec := relation.relationTable(replication.RelationID(ordinal + 1))
		spec.LocalIndexes = canonical
		if !validManifestRelationName(relation.Name) || validateRelationSchema(spec) != nil {
			return manifestOverlay{}, fmt.Errorf("%w: overlay relation", ErrManifestTransition)
		}
		for prior := range ordinal {
			if overlay.relations[prior].Name == relation.Name {
				return manifestOverlay{}, fmt.Errorf("%w: overlay relation", ErrManifestTransition)
			}
		}
	}
	if len(body) != 0 {
		return manifestOverlay{}, fmt.Errorf("%w: overlay trailing bytes", ErrManifestTransition)
	}
	return overlay, nil
}

// Relations and indexes both start with a kind and a name and end with
// a child count. Only relations have a fixed descriptor between them.
type overlayEntry struct {
	kind        byte
	name, block []byte
	count       int
}

func readOverlayEntry(body []byte, blockBytes int) (overlayEntry, []byte, bool) {
	if len(body) < 5+blockBytes {
		return overlayEntry{}, nil, false
	}
	end := 3 + int(binary.LittleEndian.Uint16(body[1:3]))
	tail := end + blockBytes
	if tail > len(body)-2 {
		return overlayEntry{}, nil, false
	}
	return overlayEntry{
		kind: body[0], name: body[3:end], block: body[end:tail],
		count: int(binary.LittleEndian.Uint16(body[tail:])),
	}, body[tail+2:], true
}

func (c *manifestCandidate) overlaySize() int {
	size := manifestOverlayHeaderBytes + recordChecksumLen
	for i := range c.relations {
		r := &c.relations[i]
		size += 1 + 2 + len(r.name) + manifestRelationBlockBytes + 2
		for _, index := range r.localIndexes {
			size += 1 + 2 + manifestIndexBytes(index) + 2
		}
	}
	return size
}

// validateDeclaredIndexCatalog is the index-catalog rule for a relation whose
// manifest a metadata-only step published. The store builds and retires
// physical local indexes after the step, so it may lag the declaration in
// either direction: a declared index may be absent or still building, and a
// retired one may still be present. Logical row images, and therefore every
// apply outcome, are independent of either. An index present under a declared
// name must be that declaration.
func validateDeclaredIndexCatalog(got []store.IndexInfo, want []store.IndexDefinition) error {
	for i := range got {
		at := slices.IndexFunc(want, func(index store.IndexDefinition) bool { return index.Name == got[i].Name })
		if at < 0 {
			continue
		}
		declared := &want[at]
		if got[i].Kind != declared.Kind || got[i].Unique ||
			int(got[i].ColumnCount) != len(declared.Paths) {
			return ErrSchemaProfile
		}
		for column := range declared.Paths {
			if got[i].Columns[column] != declared.Paths[column] {
				return ErrSchemaProfile
			}
		}
	}
	return nil
}

// adoptManifestOverlay makes reopen self-describing after a metadata-only
// step. When the hidden overlay row describes the persisted state's schema
// generation, it replaces the caller's local index declarations, the caller's
// binding may name any admissible generation of the run, and the published
// manifest is recomputed and authenticated against the row. An overlay older
// than the state was superseded by a later full schema image (which rebuilds
// the bundle from the complete catalog) and is ignored.
func (m *Machine) adoptManifestOverlay(system *durable.Snapshot, binding *Binding) (bool, error) {
	if system == nil {
		return false, ErrInconsistentSnapshot
	}
	raw, found, err := system.AppendRaw(nil, manifestOverlayKey[:])
	if err != nil || !found {
		return false, err
	}
	stateRaw, statePresent, err := system.AppendRaw(nil, stateKey)
	if err != nil {
		return false, err
	}
	if !statePresent {
		return false, fmt.Errorf("%w: manifest overlay without state", ErrStateCorrupt)
	}
	state, err := OpenState(stateRaw)
	if err != nil {
		return false, err
	}
	overlay, err := openManifestOverlay(raw)
	if err != nil {
		return false, errors.Join(err, ErrStateCorrupt)
	}
	generation := state.Binding.SchemaGeneration
	switch {
	case overlay.generation < generation:
		return false, nil
	case overlay.generation > generation || len(overlay.relations) != len(m.relations) ||
		binding.SchemaGeneration < overlay.base || binding.SchemaGeneration > generation:
		return false, fmt.Errorf("%w: manifest overlay generation", ErrStateCorrupt)
	}
	relations, err := overlayBundle(m.relations, overlay)
	if err != nil {
		return false, err
	}
	if relations[0].name != m.userName {
		return false, fmt.Errorf("%w: manifest overlay user relation", ErrStateCorrupt)
	}
	candidate, err := m.sealManifestCandidate(generation, relations)
	if err != nil {
		return false, err
	}
	if candidate.manifest != overlay.manifest {
		return false, fmt.Errorf("%w: manifest overlay digest", ErrStateCorrupt)
	}
	m.relations, m.manifestDigest, m.applyContract = candidate.relations, candidate.manifest, candidate.contract
	m.manifestFloor, m.manifestFloorSet, m.manifestBase = overlay.floor, true, overlay.base
	binding.SchemaGeneration = generation
	return true, nil
}

// overlayBundle binds the overlay's relations, in the overlay's slots, to the
// caller's opened relations. The caller names its relations in any slot
// order, but must open exactly the overlay's set: the relations a recovery at
// this cut has (a WAL-backed group's root vector names exactly their
// members), each with the descriptor the overlay records.
func overlayBundle(opened []relationTable, overlay manifestOverlay) ([]relationTable, error) {
	relations := make([]relationTable, len(overlay.relations))
	for i := range overlay.relations {
		want := &overlay.relations[i]
		at := slices.IndexFunc(opened, func(r relationTable) bool { return r.name == want.Name })
		if at < 0 {
			return nil, fmt.Errorf("%w: manifest overlay relation %q is not open", ErrStateCorrupt, want.Name)
		}
		got := opened[at]
		if got.kind != want.Kind || got.globalIndex != want.GlobalIndex ||
			got.target.Validation != ValidationDeterministicMutation ||
			got.target.ValidationDigest != want.ValidationDigest || got.target.Limits != want.Limits {
			return nil, fmt.Errorf("%w: manifest overlay relation %q descriptor", ErrStateCorrupt, want.Name)
		}
		got.id = replication.RelationID(i + 1)
		got.localIndexes = want.indexes
		relations[i] = got
	}
	return relations, nil
}
