package gateway

import (
	"context"
	"crypto/rand"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// The function queue has its own namespace. The binary key prefix is not
// representable in a PostgreSQL identifier, including a quoted one.
const triggerJobPrefix = "trigger-function/"
const triggerStorePrefix = "\x00trigger/"

func routineDDL(k sqlast.Kind) bool {
	switch k {
	case sqlast.KindCreateProcedure, sqlast.KindDropProcedure, sqlast.KindCreateFunction, sqlast.KindDropFunction:
		return true
	}
	return false
}

func routineJobTarget(tree *sqlast.Statement) (string, error) {
	var name, schema string
	if f := tree.CreateFunction; f != nil {
		name, schema = f.Name, f.Schema
	} else if f := tree.DropFunction; f != nil {
		name, schema = f.Name, f.Schema
	} else {
		return "", ErrReplicatedCatalog
	}
	if name == "" || strings.IndexByte(name, 0) >= 0 {
		return "", sqlStateError{"42602", "invalid routine name"}
	}
	if tree.Kind == sqlast.KindCreateProcedure || tree.Kind == sqlast.KindDropProcedure {
		name, err := driver.ProcedureName(schema, name)
		if err != nil {
			return "", err
		}
		return "procedure/" + name, nil
	}
	if schema != "" && !strings.EqualFold(schema, "public") {
		return "", sqlStateError{"3F000", "trigger functions require the public schema"}
	}
	return triggerJobPrefix + name, nil
}

// Hold the same queue as DROP/REPLACE from lookup until the table rollout
// publishes. Always take the table queue first. Function DDL reads a fresh
// catalog cut without entering any table queue.
func (s *postgresSession) holdTriggerFunction(ctx context.Context, name string) (func(error) error, error) {
	r := &s.backend.jobs
	spec := dbjob.Spec{Kind: dbjob.Schema, Table: triggerJobPrefix + name, Operation: "BIND TRIGGER FUNCTION"}
	// The outer table job owns cancellation. Admit the guard as sealed
	// directly so it costs one less RF3 write on the uncontended path.
	if r.Store != nil {
		job, err := r.BeginDurable(ctx, s.sessionUser, spec, true)
		if err != nil {
			return nil, err
		}
		return func(result error) error { return job.Complete(ctx, result) }, nil
	}
	jc, job, err := r.Admit(ctx, s.sessionUser, spec)
	if err != nil {
		return nil, err
	}
	if err := SealSchemaJob(jc); err != nil {
		return nil, job.Complete(jc, err)
	}
	return func(result error) error { return job.Complete(jc, result) }, nil
}

// Body is empty for a tombstone. Mutation prevents stale retries from
// replacing a later creation with identical source.
type triggerFunctionRecord struct {
	Version  uint8
	Mutation [16]byte
	Name     string
	Body     string
}

func (b *PostgreSQLBackend) loadTriggerFunction(ctx context.Context, name string) ([]byte, string, error) {
	if b.ProcedureStore == nil {
		return nil, "", sqlStateError{"0A000", "distributed routine catalog is not configured"}
	}
	raw, err := b.ProcedureStore.LoadProcedure(ctx, triggerStorePrefix+name)
	if err != nil || raw == nil {
		return nil, "", err
	}
	var rec triggerFunctionRecord
	if vibejson.Unmarshal(raw, &rec) != nil || rec.Version != 1 || rec.Mutation == [16]byte{} || rec.Name != name {
		return nil, "", ErrReplicatedCatalog
	}
	return raw, rec.Body, nil
}

func (b *PostgreSQLBackend) resolveTriggerFunction(ctx context.Context, name string) (*sqlfunc.Trigger, error) {
	_, body, err := b.loadTriggerFunction(ctx, name)
	if err != nil {
		return nil, err
	}
	if body == "" {
		return nil, sqlStateError{"42883", "trigger function does not exist: " + name}
	}
	tr, err := sqlfunc.CompileTrigger(body)
	if err != nil {
		return nil, ErrReplicatedCatalog
	}
	return tr, nil
}

func (b *PostgreSQLBackend) triggerSnapshot(ctx context.Context) (*Snapshot, error) {
	var snap *Snapshot
	if a, ok := b.ProcedureStore.(interface {
		Read(context.Context) (*Snapshot, error)
	}); ok {
		var err error
		snap, err = a.Read(ctx)
		if err != nil {
			return nil, err
		}
	} else if b.jobs.Store == nil && b.Executor != nil && b.Executor.catalog != nil {
		snap = b.Executor.catalog.Current()
	}
	if snap == nil {
		return nil, ErrReplicatedCatalog
	}
	return snap, nil
}

func (b *PostgreSQLBackend) checkTriggerDependencies(ctx context.Context, name string) error {
	snap, err := b.triggerSnapshot(ctx)
	if err != nil {
		return err
	}
	for i := range snap.replicatedTableDeclarations {
		for _, tr := range snap.replicatedTableDeclarations[i].info.Triggers {
			if tr.Function == name {
				return sqlStateError{"2BP01", "drop dependent triggers before changing function " + name}
			}
		}
	}
	return nil
}

func (b *PostgreSQLBackend) changeTriggerFunction(ctx context.Context, tree *sqlast.Statement) error {
	if err := ValidateClusterDDL("", tree); err != nil {
		return err
	}
	key, err := routineJobTarget(tree)
	if err != nil {
		return err
	}
	name := strings.TrimPrefix(key, triggerJobPrefix)
	raw, body, err := b.loadTriggerFunction(ctx, name)
	if err != nil {
		return err
	}
	rec := triggerFunctionRecord{Version: 1, Name: name}
	if f := tree.CreateFunction; f != nil {
		if body != "" && !f.OrReplace {
			return sqlStateError{"42723", "trigger function already exists: " + name}
		}
		if _, err = sqlfunc.CompileTrigger(f.Source); err != nil {
			return sqlStateError{"0A000", err.Error()}
		}
		rec.Body = f.Source
	} else if f := tree.DropFunction; body == "" || f.HasArity && f.Arity != 0 {
		if f.IfExists {
			return nil
		}
		return sqlStateError{"42883", "trigger function does not exist: " + name}
	}
	if body != "" {
		if err = b.checkTriggerDependencies(ctx, name); err != nil {
			return err
		}
	}
	if _, err = rand.Read(rec.Mutation[:]); err != nil {
		return err
	}
	next, err := vibejson.Marshal(&rec)
	if err != nil {
		return err
	}
	if err = SealSchemaJob(ctx); err != nil {
		return err
	}
	ok, err := b.ProcedureStore.SwapProcedure(ctx, triggerStorePrefix+name, raw, next)
	if err == nil && !ok {
		return sqlStateError{"40001", "concurrent trigger function definition change"}
	}
	return err
}
