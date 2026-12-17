package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"maps"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/sql/driver"
)

// EncodePromotionProcedures freezes the exact RF3 payloads before fencing the
// source. All participants and crash retries must propose identical bytes.
func EncodePromotionProcedures(jobID string, definitions driver.ImageProcedures) ([]byte, error) {
	if len(definitions) == 0 {
		return nil, nil
	}
	if len(jobID) != 64 {
		return nil, ErrReplicatedCatalog
	}
	rows := make(map[string]json.RawMessage, len(definitions))
	for name, spec := range definitions {
		if name == "" || spec.Name != name || spec.Schema != "" || spec.ReturnType != "void" || strings.ToLower(name) != name {
			return nil, ErrReplicatedCatalog
		}
		digest := sha256.Sum256([]byte(jobID + name))
		raw, err := json.Marshal(procedureRecord{Version: 1, Name: name, Mutation: [16]byte(digest[:16]), Spec: &spec})
		if err != nil {
			return nil, err
		}
		if len(raw) > maxReplicatedCatalogBytes-len(procedureID(name))-controlPlaneEnvelopeBaseBytes {
			return nil, sqlStateError{"54000", "procedure exceeds replicated catalog row limit"}
		}
		rows[name] = raw
	}
	return json.Marshal(rows)
}

// RegisterPromotionProcedures runs before admitting any SQL session. The
// completion witness is written last. Once published, even a gateway that
// missed preflight must preserve every subsequent DROP and replacement.
func (a *ReplicatedCatalogAuthority) RegisterPromotionProcedures(ctx context.Context, raw []byte) error {
	if len(raw) == 0 {
		return nil
	}
	id := []byte("schema/promoted-procedures")
	key := fixedControlPlaneKey(id)
	digest := sha256.Sum256(raw)
	witness := appendControlPlaneDocumentPrefix(nil, id)
	witness = hex.AppendEncode(append(witness, '"'), digest[:])
	witness = append(witness, '"', '}')
	complete := func() (bool, error) {
		observed, err := a.readRaw(ctx, key, uint32(len(witness)))
		if err != nil || !observed.Found {
			return false, err
		}
		if !bytes.Equal(observed.Value, witness) {
			return false, ErrReplicatedCatalogConflict
		}
		return true, nil
	}
	if done, err := complete(); err != nil || done {
		return err
	}
	var rows map[string]json.RawMessage
	if json.Unmarshal(raw, &rows) != nil || len(rows) == 0 {
		return ErrReplicatedCatalog
	}
	names := slices.Sorted(maps.Keys(rows))
	for _, name := range names {
		spec, err := decodeProcedure(name, rows[name])
		if err != nil || spec == nil {
			return ErrReplicatedCatalog
		}
		if _, err = driver.CompileProcedure(*spec); err != nil {
			return err
		}
	}
	for _, name := range names {
		ok, err := a.SwapProcedure(ctx, name, nil, rows[name])
		if err != nil {
			return err
		}
		if !ok {
			// A peer can finish and accept DDL while our import is in flight.
			if done, err := complete(); err != nil || done {
				return err
			}
			return ErrReplicatedCatalogConflict
		}
	}
	ok, err := a.swapCatalogDocument(ctx, key, nil, witness)
	if err == nil && !ok {
		return ErrReplicatedCatalogConflict
	}
	return err
}
