package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/replication"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// Roles, memberships, grants, default privileges and the ALTER SYSTEM /
// ALTER DATABASE / ALTER ROLE ... SET defaults are cluster catalog state.
//
// The role catalog is one control-plane document beside the catalog head,
// not inside it: table DDL, splits and moves rewrite the head and must not
// carry the role catalog with them. The head records only which role
// catalog generation it publishes (generation, length, SHA-256). A role
// change replaces the document and publishes a new head that references it
// in one replicated batch, so the two can never disagree.
//
// Every gateway already follows the catalog head, so learning that roles
// changed costs nothing on the statement path: a gateway compares the
// generation the current head names with the generation it compiled, and
// reads the document once when the head moves past it.

var (
	rbacCatalogDocumentID  = []byte("cluster/rbac")
	rbacCatalogDocumentKey = fixedControlPlaneKey(rbacCatalogDocumentID)
)

// MaxRBACCatalogPayloadBytes is the role catalog payload one replicated
// value can carry once framed as a control-plane document.
const MaxRBACCatalogPayloadBytes = maxReplicatedCatalogBytes - len("cluster/rbac") - controlPlaneEnvelopeBaseBytes

const maxRBACCatalogPayloadBytes = MaxRBACCatalogPayloadBytes

// ErrRBACCatalogConflict reports that the role catalog moved past the
// generation a change was computed from. The issuer re-reads and retries.
var ErrRBACCatalogConflict = sqlStateError{"40001", "concurrent role catalog change"}

// catalogRBACRef is the role catalog generation a catalog head publishes.
// The zero value means no role catalog has been written.
type catalogRBACRef struct {
	generation uint64
	bytes      uint64
	digest     [sha256.Size]byte
}

// noCatalogRBAC is the explicit empty reference a decoded catalog document
// without a role catalog carries. A nil *catalogRBACRef on a Snapshot means
// the snapshot was assembled from parts and inherits its predecessor's.
var noCatalogRBAC = &catalogRBACRef{}

func newCatalogRBACRef(p *persistedCatalogRBAC) (*catalogRBACRef, error) {
	if p == nil {
		return noCatalogRBAC, nil
	}
	ref := &catalogRBACRef{generation: p.Generation, bytes: p.Bytes}
	if n, err := hex.Decode(ref.digest[:], []byte(p.Digest)); err != nil || n != sha256.Size ||
		hex.EncodeToString(ref.digest[:]) != p.Digest || p.Generation == 0 || p.Bytes == 0 ||
		p.Bytes > uint64(maxRBACCatalogPayloadBytes) {
		return nil, &CatalogError{Reason: "catalog role reference is not canonical"}
	}
	return ref, nil
}

func rbacRefForPayload(generation uint64, payload []byte) *catalogRBACRef {
	return &catalogRBACRef{generation: generation, bytes: uint64(len(payload)), digest: sha256.Sum256(payload)}
}

func (r *catalogRBACRef) empty() bool { return r == nil || r.generation == 0 }

func (r *catalogRBACRef) persisted() *persistedCatalogRBAC {
	if r.empty() {
		return nil
	}
	return &persistedCatalogRBAC{Generation: r.generation, Bytes: r.bytes, Digest: hex.EncodeToString(r.digest[:])}
}

// RBACGeneration is the role catalog generation this catalog generation
// publishes; zero when no role has ever been created.
func (s *Snapshot) RBACGeneration() uint64 {
	if s == nil || s.rbac == nil {
		return 0
	}
	return s.rbac.generation
}

// withCatalogRBAC returns a shallow copy of s publishing ref at generation.
func (s *Snapshot) withCatalogRBAC(ref *catalogRBACRef, generation uint64) *Snapshot {
	return s.withCatalogState(s.extensions, ref, s.objects, generation)
}

// EncodeRBACCatalog renders snap as the canonical role catalog payload.
func EncodeRBACCatalog(snap driver.RBACCatalogSnapshot) ([]byte, error) {
	cp := snap.Clone()
	cp.Normalize()
	if err := cp.Validate(); err != nil {
		return nil, err
	}
	raw, err := vibejson.Marshal(&cp)
	if err != nil {
		return nil, err
	}
	// The control-plane relation stores vibejson's canonical form; encode
	// in it so the bytes the head's digest covers are the bytes stored.
	payload, err := vibejson.AppendCanonicalize(nil, raw)
	if err != nil {
		return nil, err
	}
	if len(payload) > maxRBACCatalogPayloadBytes {
		return nil, sqlStateError{"54000", fmt.Sprintf(
			"role catalog of %d bytes exceeds the %d bytes one replicated catalog value holds",
			len(payload), maxRBACCatalogPayloadBytes)}
	}
	return payload, nil
}

// DecodeRBACCatalog opens a canonical role catalog payload.
func DecodeRBACCatalog(payload []byte) (driver.RBACCatalogSnapshot, error) {
	var snap driver.RBACCatalogSnapshot
	if len(payload) == 0 || len(payload) > maxRBACCatalogPayloadBytes || vibejson.Unmarshal(payload, &snap) != nil {
		return driver.RBACCatalogSnapshot{}, driver.ErrCorruptRBACState
	}
	canonical, err := EncodeRBACCatalog(snap)
	if err != nil || !bytes.Equal(canonical, payload) || snap.Generation == 0 {
		return driver.RBACCatalogSnapshot{}, errors.Join(driver.ErrCorruptRBACState, err)
	}
	return snap, nil
}

func rbacCatalogDocument(payload []byte) []byte {
	doc := make([]byte, 0, len(payload)+len(rbacCatalogDocumentID)+controlPlaneEnvelopeBaseBytes)
	doc = appendControlPlaneDocumentPrefix(doc, rbacCatalogDocumentID)
	return append(append(doc, payload...), '}')
}

// LoadRBACCatalog reads the role catalog at a linearizable cut. It returns
// the empty generation-zero catalog when no role catalog was ever written.
func (authority *ReplicatedCatalogAuthority) LoadRBACCatalog(ctx context.Context) (driver.RBACCatalogSnapshot, error) {
	snap, _, err := authority.loadRBACCatalog(ctx)
	return snap, err
}

// LoadRBACCatalogFor reads the role catalog for a catalog head that names
// generation ref. A document at that generation must be exactly the one the
// head's length and digest record; a newer one was published after head.
func (authority *ReplicatedCatalogAuthority) LoadRBACCatalogFor(ctx context.Context, head *Snapshot) (driver.RBACCatalogSnapshot, error) {
	snap, doc, err := authority.loadRBACCatalog(ctx)
	if err != nil {
		return driver.RBACCatalogSnapshot{}, err
	}
	ref := noCatalogRBAC
	if head != nil && head.rbac != nil {
		ref = head.rbac
	}
	switch {
	case snap.Generation < ref.generation:
		return driver.RBACCatalogSnapshot{}, fmt.Errorf("%w: role catalog generation %d is older than the catalog head's %d",
			ErrReplicatedCatalog, snap.Generation, ref.generation)
	case snap.Generation == ref.generation && !ref.empty():
		payload, _ := openTypedControlPlaneDocument(doc, rbacCatalogDocumentID, maxReplicatedCatalogBytes)
		if uint64(len(payload)) != ref.bytes || sha256.Sum256(payload) != ref.digest {
			return driver.RBACCatalogSnapshot{}, fmt.Errorf("%w: role catalog generation %d does not match the catalog head",
				ErrReplicatedCatalog, snap.Generation)
		}
	}
	return snap, nil
}

func (authority *ReplicatedCatalogAuthority) loadRBACCatalog(ctx context.Context) (driver.RBACCatalogSnapshot, []byte, error) {
	result, err := authority.readRaw(ctx, rbacCatalogDocumentKey, uint32(maxReplicatedCatalogBytes))
	if err != nil || !result.Found {
		return driver.RBACCatalogSnapshot{}, nil, err
	}
	payload, err := openTypedControlPlaneDocument(result.Value, rbacCatalogDocumentID, maxReplicatedCatalogBytes)
	if err != nil {
		return driver.RBACCatalogSnapshot{}, nil, err
	}
	snap, err := DecodeRBACCatalog(payload)
	if err != nil {
		return driver.RBACCatalogSnapshot{}, nil, err
	}
	return snap, result.Value, nil
}

// ApplyRBACCatalogChange replaces the role catalog at generation expected
// with payload (which must be generation expected+1) and publishes a
// catalog head referencing it, as one replicated batch. The DDL owner runs
// it; ErrRBACCatalogConflict means another change won and the issuer must
// recompute from the newer catalog.
func ApplyRBACCatalogChange(ctx context.Context, authority *ReplicatedCatalogAuthority, expected uint64, payload []byte) error {
	if authority == nil || ctx == nil {
		return fmt.Errorf("%w: invalid role catalog change", ErrReplicatedCatalog)
	}
	next, err := DecodeRBACCatalog(payload)
	if err != nil {
		return err
	}
	if next.Generation != expected+1 {
		return ErrRBACCatalogConflict
	}
	for {
		head, err := authority.Read(ctx)
		if err != nil {
			return err
		}
		current, currentDoc, err := authority.loadRBACCatalog(ctx)
		if err != nil {
			return err
		}
		if current.Generation != expected {
			return ErrRBACCatalogConflict
		}
		if head.RBACGeneration() != current.Generation {
			// The document and the head that references it commit in one
			// batch, and the head was read first: once the document is
			// confirmed at expected, any other head is a broken invariant.
			return fmt.Errorf("%w: catalog head names role catalog generation %d, document is at %d",
				ErrReplicatedCatalog, head.RBACGeneration(), current.Generation)
		}
		var docMutation NativeMutation
		if currentDoc == nil {
			docMutation = NativeMutation{Kind: replication.MutationPutAbsentOrEqual,
				Key: rbacCatalogDocumentKey, Value: rbacCatalogDocument(payload)}
		} else {
			docMutation = NativeMutation{Kind: replication.MutationPutDigestEqual,
				Key: rbacCatalogDocumentKey, Value: rbacCatalogDocument(payload),
				ExpectedValueLength: uint64(len(currentDoc)),
				ExpectedValueDigest: replication.Digest(sha256.Sum256(currentDoc))}
		}
		nextHead := head.withCatalogRBAC(rbacRefForPayload(next.Generation, payload), head.Generation()+1)
		err = authority.publishCatalogHeadWith(ctx, head.Generation(), nextHead, nil, nil, docMutation)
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
