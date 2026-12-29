package gateway

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// DistributedProcedureStore reads a single canonical name at a linearizable
// cut. LoadProcedure returns immutable bytes, or nil if absent.
// SwapProcedure compares the entire previous value (nil means absent).
// Dropping a procedure writes a tombstone so a stale writer can't recreate it.
type DistributedProcedureStore interface {
	LoadProcedure(ctx context.Context, name string) ([]byte, error)
	SwapProcedure(ctx context.Context, name string, old, next []byte) (bool, error)
}

func procedureID(name string) []byte {
	digest := sha256.Sum256([]byte(name))
	return hex.AppendEncode([]byte("schema/procedure/"), digest[:])
}

func (a *ReplicatedCatalogAuthority) LoadProcedure(ctx context.Context, name string) ([]byte, error) {
	id := procedureID(name)
	result, err := a.readRaw(ctx, fixedControlPlaneKey(id), maxReplicatedCatalogBytes)
	if err != nil || !result.Found {
		return nil, err
	}
	return openTypedControlPlaneDocument(result.Value, id, maxReplicatedCatalogBytes)
}

func (a *ReplicatedCatalogAuthority) SwapProcedure(ctx context.Context, name string, old, next []byte) (bool, error) {
	id := procedureID(name)
	wrap := func(raw []byte) []byte {
		if len(raw) == 0 {
			return nil
		}
		doc := appendControlPlaneDocumentPrefix(make([]byte, 0, len(raw)+len(id)+controlPlaneEnvelopeBaseBytes), id)
		return append(append(doc, raw...), '}')
	}
	if len(next) == 0 || len(next) > maxReplicatedCatalogBytes-len(id)-controlPlaneEnvelopeBaseBytes || !vibejson.Valid(next) {
		return false, ErrReplicatedCatalog
	}
	return a.swapCatalogDocument(ctx, fixedControlPlaneKey(id), wrap(old), wrap(next))
}

type procedureRecord struct {
	Version uint8
	Name    string
	// Unique per mutation, even when two CREATEs race with identical text.
	// PutIfAbsentOrEqual would otherwise treat the loser as a successful retry.
	Mutation [16]byte
	Spec     *sqlfunc.FuncSpec
	// Overloads holds additional definitions sharing Name with distinct input
	// signatures. Omitted when empty so existing promotion witnesses stay identical.
	Overloads []sqlfunc.FuncSpec `json:"overloads,omitempty"`
}

func decodeProcedure(name string, raw []byte) (*sqlfunc.FuncSpec, error) {
	if raw == nil {
		return nil, nil
	}
	var rec procedureRecord
	if vibejson.Unmarshal(raw, &rec) != nil || rec.Version != 1 || rec.Name != name || rec.Mutation == [16]byte{} ||
		rec.Spec != nil && (rec.Spec.Name != name || rec.Spec.ReturnType != "void" || rec.Spec.Schema != "") {
		return nil, ErrReplicatedCatalog
	}
	if rec.Spec == nil && len(rec.Overloads) != 0 {
		return nil, ErrReplicatedCatalog
	}
	return rec.Spec, nil
}

func decodeProcedureSpecs(name string, raw []byte) ([]sqlfunc.FuncSpec, error) {
	if raw == nil {
		return nil, nil
	}
	var rec procedureRecord
	if vibejson.Unmarshal(raw, &rec) != nil || rec.Version != 1 || rec.Name != name || rec.Mutation == [16]byte{} ||
		rec.Spec != nil && (rec.Spec.Name != name || rec.Spec.ReturnType != "void" || rec.Spec.Schema != "") {
		return nil, ErrReplicatedCatalog
	}
	if rec.Spec == nil {
		if len(rec.Overloads) != 0 {
			return nil, ErrReplicatedCatalog
		}
		return nil, nil
	}
	for i := range rec.Overloads {
		s := &rec.Overloads[i]
		if s.Name != name || s.ReturnType != "void" || s.Schema != "" {
			return nil, ErrReplicatedCatalog
		}
	}
	specs := make([]sqlfunc.FuncSpec, 1, 1+len(rec.Overloads))
	specs[0] = *rec.Spec
	specs = append(specs, rec.Overloads...)
	return specs, nil
}

// resolveProcedure avoids decoding an unchanged definition on prepared CALL.
// The cache must be scoped to this name and populated only on successful lookup.
func (b *PostgreSQLBackend) resolveProcedure(ctx context.Context, schema, name string, cached []byte) ([]byte, *sqlfunc.FuncSpec, error) {
	name, err := driver.ProcedureName(schema, name)
	if err != nil {
		return nil, nil, err
	}
	if b.ProcedureStore == nil {
		return nil, nil, sqlStateError{"0A000", "distributed procedure catalog is not configured"}
	}
	raw, err := b.ProcedureStore.LoadProcedure(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	if len(cached) > 0 && bytes.Equal(raw, cached) {
		return raw, nil, nil
	}
	spec, err := decodeProcedure(name, raw)
	if err != nil {
		return nil, nil, err
	}
	if spec == nil {
		return nil, nil, sqlStateError{"42883", "procedure " + name + " does not exist"}
	}
	return raw, spec, nil
}

// resolveProcedureSpecs returns all overloads sharing name. When cached
// matches the authoritative raw bytes, it returns (raw, nil, nil).
func (b *PostgreSQLBackend) resolveProcedureSpecs(ctx context.Context, schema, name string, cached []byte) ([]byte, []sqlfunc.FuncSpec, error) {
	name, err := driver.ProcedureName(schema, name)
	if err != nil {
		return nil, nil, err
	}
	if b.ProcedureStore == nil {
		return nil, nil, sqlStateError{"0A000", "distributed procedure catalog is not configured"}
	}
	raw, err := b.ProcedureStore.LoadProcedure(ctx, name)
	if err != nil {
		return nil, nil, err
	}
	if len(cached) > 0 && bytes.Equal(raw, cached) {
		return raw, nil, nil
	}
	specs, err := decodeProcedureSpecs(name, raw)
	if err != nil {
		return nil, nil, err
	}
	if len(specs) == 0 {
		return nil, nil, sqlStateError{"42883", "procedure " + name + " does not exist"}
	}
	return raw, specs, nil
}

func (b *PostgreSQLBackend) changeProcedure(ctx context.Context, name string, tree *sqlast.Statement) error {
	for i := 0; i < 8; i++ {
		raw, err := b.ProcedureStore.LoadProcedure(ctx, name)
		if err != nil {
			return err
		}
		existing, err := decodeProcedureSpecs(name, raw)
		if err != nil {
			return err
		}
		nextSpecs, changed, err := driver.ChangeProcedureOverloads(tree, existing)
		if err != nil || !changed {
			return err
		}
		rec := procedureRecord{Version: 1, Name: name}
		if len(nextSpecs) > 0 {
			rec.Spec = &nextSpecs[0]
			if len(nextSpecs) > 1 {
				rec.Overloads = nextSpecs[1:]
			}
		}
		if _, err = rand.Read(rec.Mutation[:]); err != nil {
			return err
		}
		next, err := vibejson.Marshal(&rec)
		if err != nil {
			return err
		}
		if i == 0 {
			if err = SealSchemaJob(ctx); err != nil {
				return err
			}
		}
		ok, err := b.ProcedureStore.SwapProcedure(ctx, name, raw, next)
		if err != nil || ok {
			return err
		}
	}
	return sqlStateError{"40001", "concurrent procedure definition changes"}
}
