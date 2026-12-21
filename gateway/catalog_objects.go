package gateway

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson"
)

// Views and ANALYZE statistics are cluster catalog objects. Each object is
// its own control-plane document, so there is no limit on how many a
// cluster holds and a change rewrites only the objects it touches. The
// catalog head lists every object by kind and name with the length and
// SHA-256 of its document. A change replaces or deletes the documents and
// publishes the head that lists them in one replicated batch; the head is
// the arbiter of what exists.
//
// Gateways follow the head they already refresh: when the listed digest of
// an object differs from the one a gateway loaded, it reads that document
// once. Statements compare one pointer while nothing changed.

type catalogObjectKind uint8

const (
	catalogObjectView catalogObjectKind = iota + 1
	catalogObjectStatistics
)

func (k catalogObjectKind) String() string {
	switch k {
	case catalogObjectView:
		return "view"
	case catalogObjectStatistics:
		return "statistics"
	}
	return ""
}

func parseCatalogObjectKind(s string) (catalogObjectKind, bool) {
	switch s {
	case "view":
		return catalogObjectView, true
	case "statistics":
		return catalogObjectStatistics, true
	}
	return 0, false
}

// ErrCatalogObjectConflict reports that a catalog object moved past the
// version a change was computed from.
var ErrCatalogObjectConflict = sqlStateError{"40001", "concurrent catalog object change"}

// errCatalogObjectStale reports a document that does not match the head the
// reader holds: a newer head replaced it.
var errCatalogObjectStale = errors.New("gateway: catalog object changed after the head that lists it")

// maxCatalogObjectNameBytes bounds an object name (a relation name).
const maxCatalogObjectNameBytes = 1 << 10

// catalogObjectRef is one listed object. digest covers the complete stored
// document; the zero digest never names a document.
type catalogObjectRef struct {
	kind   catalogObjectKind
	name   string
	bytes  uint64
	digest [sha256.Size]byte
}

func compareCatalogObjectRef(a, b catalogObjectRef) int {
	if c := cmp.Compare(a.kind, b.kind); c != 0 {
		return c
	}
	return cmp.Compare(a.name, b.name)
}

// catalogObjects is the immutable object list one catalog generation
// publishes, sorted by kind and name.
type catalogObjects struct {
	refs []catalogObjectRef
}

// noCatalogObjects is the explicit empty list a decoded catalog document
// without objects carries. A nil *catalogObjects on a Snapshot means the
// snapshot was assembled from parts and inherits its predecessor's list.
var noCatalogObjects = &catalogObjects{}

func (o *catalogObjects) empty() bool { return o == nil || len(o.refs) == 0 }

func (o *catalogObjects) of(kind catalogObjectKind) []catalogObjectRef {
	if o == nil {
		return nil
	}
	lo, _ := slices.BinarySearchFunc(o.refs, kind, func(r catalogObjectRef, k catalogObjectKind) int { return cmp.Compare(r.kind, k) })
	hi, _ := slices.BinarySearchFunc(o.refs, kind+1, func(r catalogObjectRef, k catalogObjectKind) int { return cmp.Compare(r.kind, k) })
	return o.refs[lo:hi]
}

func (o *catalogObjects) lookup(kind catalogObjectKind, name string) (catalogObjectRef, bool) {
	if o == nil {
		return catalogObjectRef{}, false
	}
	i, ok := slices.BinarySearchFunc(o.refs, catalogObjectRef{kind: kind, name: name}, compareCatalogObjectRef)
	if !ok {
		return catalogObjectRef{}, false
	}
	return o.refs[i], true
}

func newCatalogObjects(persisted []persistedCatalogObject) (*catalogObjects, error) {
	if len(persisted) == 0 {
		return noCatalogObjects, nil
	}
	out := &catalogObjects{refs: make([]catalogObjectRef, len(persisted))}
	for i, p := range persisted {
		kind, ok := parseCatalogObjectKind(p.Kind)
		ref := catalogObjectRef{kind: kind, name: p.Name, bytes: p.Bytes}
		if n, err := hex.Decode(ref.digest[:], []byte(p.Digest)); !ok || err != nil || n != sha256.Size ||
			hex.EncodeToString(ref.digest[:]) != p.Digest || ref.digest == ([sha256.Size]byte{}) ||
			p.Name == "" || len(p.Name) > maxCatalogObjectNameBytes || p.Bytes == 0 ||
			p.Bytes > maxReplicatedCatalogBytes || (i > 0 && compareCatalogObjectRef(out.refs[i-1], ref) >= 0) {
			return nil, &CatalogError{Reason: "catalog objects are not canonical"}
		}
		out.refs[i] = ref
	}
	return out, nil
}

func (s *Snapshot) persistedObjects() []persistedCatalogObject {
	if s == nil || s.objects.empty() {
		return nil
	}
	out := make([]persistedCatalogObject, len(s.objects.refs))
	for i, r := range s.objects.refs {
		out[i] = persistedCatalogObject{Kind: r.kind.String(), Name: r.name, Bytes: r.bytes, Digest: hex.EncodeToString(r.digest[:])}
	}
	return out
}

// withCatalogObjects returns a shallow copy of s publishing objects at
// generation.
func (s *Snapshot) withCatalogObjects(objects *catalogObjects, generation uint64) *Snapshot {
	return s.withCatalogState(s.extensions, s.rbac, objects, generation)
}

// catalogObjectDocumentID is "obj/v/" or "obj/s/" and the hex SHA-256 of
// the name, within the control-plane identifier bound.
func catalogObjectDocumentID(kind catalogObjectKind, name string) []byte {
	digest := sha256.Sum256([]byte(name))
	id := []byte("obj/v/")
	if kind == catalogObjectStatistics {
		id[4] = 's'
	}
	return hex.AppendEncode(id, digest[:])
}

// CatalogObjectChange replaces one object's document, or deletes the object
// when Payload is nil. Expected is the digest of the document the change was
// computed from; the zero digest means the object must not exist.
type CatalogObjectChange struct {
	Name     string
	Expected [sha256.Size]byte
	Payload  []byte
}

// catalogObjectDocument frames payload as the stored document.
func catalogObjectDocument(kind catalogObjectKind, name string, payload []byte) ([]byte, error) {
	id := catalogObjectDocumentID(kind, name)
	return appendControlPlaneDocument(nil, id, payload, maxReplicatedCatalogBytes)
}

// catalogObjectDigest is the digest a stored document for payload has.
func catalogObjectDigest(kind catalogObjectKind, name string, payload []byte) ([sha256.Size]byte, error) {
	doc, err := catalogObjectDocument(kind, name, payload)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	return sha256.Sum256(doc), nil
}

// loadCatalogObject reads the document ref lists. A document that does not
// match ref was replaced after the head the caller holds.
func (authority *ReplicatedCatalogAuthority) loadCatalogObject(ctx context.Context, ref catalogObjectRef) ([]byte, error) {
	id := catalogObjectDocumentID(ref.kind, ref.name)
	result, err := authority.readRaw(ctx, fixedControlPlaneKey(id), uint32(maxReplicatedCatalogBytes))
	if err != nil {
		return nil, err
	}
	if !result.Found || uint64(len(result.Value)) != ref.bytes || sha256.Sum256(result.Value) != ref.digest {
		return nil, errCatalogObjectStale
	}
	return openTypedControlPlaneDocument(result.Value, id, maxReplicatedCatalogBytes)
}

// ApplyCatalogObjectChanges applies changes to objects of kind as one
// catalog publication: every document change and the head that lists the
// result commit in one replicated batch. A change whose Expected digest no
// longer matches the head fails the whole publication with
// ErrCatalogObjectConflict. The DDL owner runs it.
func ApplyCatalogObjectChanges(ctx context.Context, authority *ReplicatedCatalogAuthority, kindName string, changes []CatalogObjectChange) error {
	kind, ok := parseCatalogObjectKind(kindName)
	if authority == nil || ctx == nil || !ok || len(changes) == 0 {
		return fmt.Errorf("%w: invalid catalog object change", ErrReplicatedCatalog)
	}
	docs := make([][]byte, len(changes))
	for i, change := range changes {
		if change.Name == "" || len(change.Name) > maxCatalogObjectNameBytes {
			return fmt.Errorf("%w: invalid catalog object name", ErrReplicatedCatalog)
		}
		for _, earlier := range changes[:i] {
			if earlier.Name == change.Name {
				return fmt.Errorf("%w: duplicate catalog object %q", ErrReplicatedCatalog, change.Name)
			}
		}
		if change.Payload == nil {
			continue
		}
		canonical, err := vibejson.AppendCanonicalize(nil, change.Payload)
		if err != nil || !bytes.Equal(canonical, change.Payload) {
			return fmt.Errorf("%w: catalog object %q is not canonical JSON", ErrReplicatedCatalog, change.Name)
		}
		if docs[i], err = catalogObjectDocument(kind, change.Name, change.Payload); err != nil {
			return sqlStateError{"54000", fmt.Sprintf("%s %q exceeds the %d bytes one replicated catalog value holds",
				kind, change.Name, maxReplicatedCatalogBytes)}
		}
	}
	for {
		head, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		var refs []catalogObjectRef
		if head.objects != nil {
			refs = slices.Clone(head.objects.refs)
		}
		mutations := make([]NativeMutation, 0, len(changes))
		for i, change := range changes {
			probe := catalogObjectRef{kind: kind, name: change.Name}
			at, found := slices.BinarySearchFunc(refs, probe, compareCatalogObjectRef)
			var current [sha256.Size]byte
			if found {
				current = refs[at].digest
			}
			if current != change.Expected {
				return ErrCatalogObjectConflict
			}
			if kind == catalogObjectView && docs[i] != nil {
				if _, table := head.Placement(change.Name); table {
					return sqlStateError{"42P07", fmt.Sprintf("relation %q already exists", change.Name)}
				}
			}
			key := fixedControlPlaneKey(catalogObjectDocumentID(kind, change.Name))
			if docs[i] == nil {
				if found {
					mutations = append(mutations, NativeMutation{Kind: replication.MutationDeleteDigestEqual, Key: key,
						ExpectedValueLength: refs[at].bytes, ExpectedValueDigest: replication.Digest(refs[at].digest)})
					refs = slices.Delete(refs, at, at+1)
				}
				continue
			}
			ref := catalogObjectRef{kind: kind, name: change.Name, bytes: uint64(len(docs[i])), digest: sha256.Sum256(docs[i])}
			if found {
				mutations = append(mutations, NativeMutation{Kind: replication.MutationPutDigestEqual, Key: key, Value: docs[i],
					ExpectedValueLength: refs[at].bytes, ExpectedValueDigest: replication.Digest(refs[at].digest)})
				refs[at] = ref
			} else {
				// The head commits in the same batch and is the arbiter of
				// what exists, so an unlisted document is replaced.
				mutations = append(mutations, NativeMutation{Kind: replication.MutationPut, Key: key, Value: docs[i]})
				refs = slices.Insert(refs, at, ref)
			}
		}
		if len(mutations) == 0 {
			return nil // deletes of objects that are already absent
		}
		objects := noCatalogObjects
		if len(refs) != 0 {
			objects = &catalogObjects{refs: refs}
		}
		next := head.withCatalogObjects(objects, head.Generation()+1)
		err = authority.publishCatalogHeadWith(ctx, head.Generation(), next, nil, nil, mutations...)
		if err == nil {
			return nil
		}
		if !errors.Is(err, ErrCatalogGenerationMismatch) && !errors.Is(err, ErrReplicatedCatalogConflict) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
}

// PrepareCatalogTable runs on the DDL owner before it creates table: a view
// of that name refuses the table with 42P07, and statistics a dropped table
// of that name left behind are deleted so the new table starts without
// them.
func PrepareCatalogTable(ctx context.Context, authority *ReplicatedCatalogAuthority, table string) error {
	head, err := authority.Read(ctx)
	if err != nil {
		return err
	}
	if _, view := head.objects.lookup(catalogObjectView, table); view {
		return sqlStateError{"42P07", fmt.Sprintf("relation %q already exists", table)}
	}
	return DropCatalogTableStatistics(ctx, authority, table)
}

// DropCatalogTableStatistics deletes the statistics object of table, if the
// catalog lists one. The DDL owner runs it after DROP TABLE.
func DropCatalogTableStatistics(ctx context.Context, authority *ReplicatedCatalogAuthority, table string) error {
	for {
		head, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		ref, ok := head.objects.lookup(catalogObjectStatistics, table)
		if !ok {
			return nil
		}
		err = ApplyCatalogObjectChanges(ctx, authority, "statistics", []CatalogObjectChange{{Name: table, Expected: ref.digest}})
		if !errors.Is(err, ErrCatalogObjectConflict) {
			return err
		}
	}
}
