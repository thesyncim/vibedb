package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"maps"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// EncodePromotionRoutines freezes the exact RF3 payloads before fencing the
// source. All participants and crash retries must propose identical bytes.
func EncodePromotionRoutines(jobID string, definitions driver.ImageProcedures, triggers map[string]string) ([]byte, error) {
	if len(definitions)+len(triggers) == 0 {
		return nil, nil
	}
	if len(jobID) != 64 {
		return nil, ErrReplicatedCatalog
	}
	rows := make(map[string][]byte, len(definitions)+len(triggers))
	for name, spec := range definitions {
		if name == "" || strings.ContainsRune(name, 0) || spec.Name != name || spec.Schema != "" || spec.ReturnType != "void" || strings.ToLower(name) != name {
			return nil, ErrReplicatedCatalog
		}
		digest := sha256.Sum256([]byte(jobID + name))
		raw, err := vibejson.Marshal(&procedureRecord{Version: 1, Name: name, Mutation: [16]byte(digest[:16]), Spec: &spec})
		if err != nil {
			return nil, err
		}
		if len(raw) > maxReplicatedCatalogBytes-len(procedureID(name))-controlPlaneEnvelopeBaseBytes {
			return nil, sqlStateError{"54000", "procedure exceeds replicated catalog row limit"}
		}
		rows[name] = raw
	}
	for name, body := range triggers {
		if name == "" || strings.ContainsRune(name, 0) || strings.ToLower(name) != name {
			return nil, ErrReplicatedCatalog
		}
		if _, err := sqlfunc.CompileTrigger(body); err != nil {
			return nil, err
		}
		key := triggerStorePrefix + name
		digest := sha256.Sum256([]byte(jobID + key))
		raw, err := vibejson.Marshal(&triggerFunctionRecord{Version: 1, Name: name, Mutation: [16]byte(digest[:16]), Body: body})
		if err != nil {
			return nil, err
		}
		if len(raw) > maxReplicatedCatalogBytes-len(procedureID(key))-controlPlaneEnvelopeBaseBytes {
			return nil, sqlStateError{"54000", "trigger function exceeds replicated catalog row limit"}
		}
		rows[key] = raw
	}
	// Promotion witnesses hash the exact object bytes, including key order.
	out := []byte{'{'}
	for i, name := range slices.Sorted(maps.Keys(rows)) {
		if i != 0 {
			out = append(out, ',')
		}
		key, err := vibejson.Marshal(&name)
		if err != nil {
			return nil, err
		}
		out = append(out, key...)
		out = append(out, ':')
		out = append(out, rows[name]...)
	}
	return append(out, '}'), nil
}

// RegisterPromotionRoutines runs before admitting any SQL session. The
// completion witness is written last. Once published, even a gateway that
// missed preflight must preserve every subsequent DROP and replacement.
func (a *ReplicatedCatalogAuthority) RegisterPromotionRoutines(ctx context.Context, raw []byte) error {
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
	rows := make(map[string][]byte)
	if err := vibejson.EachObject(raw, func(name string, value vibejson.RawValue) error {
		if _, exists := rows[name]; exists {
			return ErrReplicatedCatalog
		}
		rows[name] = value.Src
		return nil
	}); err != nil || len(rows) == 0 {
		return ErrReplicatedCatalog
	}
	names := slices.Sorted(maps.Keys(rows))
	for _, name := range names {
		if fn, ok := strings.CutPrefix(name, triggerStorePrefix); ok {
			var rec triggerFunctionRecord
			if fn == "" || vibejson.Unmarshal(rows[name], &rec) != nil || rec.Version != 1 || rec.Mutation == [16]byte{} || rec.Name != fn {
				return ErrReplicatedCatalog
			}
			if _, err := sqlfunc.CompileTrigger(rec.Body); err != nil {
				return err
			}
			continue
		}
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
