package gateway

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unsafe"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

func TestPostgreSQLWriteUsesDurableCallbackAndDocumentParameters(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	writes := 0
	b := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil }, Write: func(_ context.Context, got serviceauthz.Authority, q Query) (*Result, error) {
		writes++
		if got != authority || len(q.Params) != 2 || q.Params[0].Kind != shardservice.ParamDocument || string(q.Params[1].Bytes) != "a" {
			t.Fatalf("lost write authority or parameters: %+v", q)
		}
		return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
	}}
	s, err := b.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	insert, err := s.Prepare(t.Context(), `INSERT INTO messages VALUES (?)`)
	if err != nil {
		t.Fatal(err)
	}
	insertWrite := insert.(*postgresWriteStatement)
	if insertWrite.compiled != nil || insertWrite.paramTypes != nil ||
		insert.(pgwire.BackendStatementParamTyper).ParamType(0) != driver.ParamTypeUnspecified ||
		insert.(pgwire.BackendStatementParamTypePositioner).ParamTypePosition(0) != -1 {
		insert.Close()
		t.Fatal("ordinary insert retained optional typed DML analysis")
	}
	if err := insert.Close(); err != nil {
		t.Fatal(err)
	}
	p, err := s.Prepare(t.Context(), `UPDATE messages SET "$doc" = ? WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if p.(*postgresWriteStatement).compiled != nil || p.(*postgresWriteStatement).paramTypes != nil {
		t.Fatal("ordinary write retained optional typed DML analysis")
	}
	if p.ParamKind(0) != driver.ParamDocument || p.ParamKind(1) != driver.ParamScalar {
		t.Fatal("wrong bind roles")
	}
	typed := p.(pgwire.BackendStatementParamTyper)
	if typed.ParamType(0) != driver.ParamTypeUnspecified ||
		typed.ParamType(1) != driver.ParamTypeUnspecified ||
		typed.ParamType(2) != driver.ParamTypeInvalid ||
		p.(pgwire.BackendStatementParamTypePositioner).ParamTypePosition(0) != -1 {
		t.Fatalf("untyped write metadata = %v, %v, %v",
			typed.ParamType(0), typed.ParamType(1), typed.ParamType(2))
	}
	doc, id := `{"id":"a","value":"after"}`, "a"
	result, err := p.Exec(t.Context(), []any{&doc, &id})
	if err != nil || result.RowsAffected != 1 || writes != 1 {
		t.Fatalf("result=%+v err=%v writes=%d", result, err, writes)
	}
	if err = s.Begin(t.Context(), driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err = p.Exec(t.Context(), []any{&doc, &id}); err == nil || writes != 1 {
		t.Fatal("explicit transaction mutated")
	}
	s.Rollback(t.Context())
	var flag query.CancelFlag
	flag.Cancel()
	s.SetCancelFlag(&flag)
	if _, err = p.Exec(t.Context(), []any{&doc, &id}); !errors.Is(err, query.ErrCanceled) || writes != 1 {
		t.Fatal("canceled write dispatched")
	}
}

func TestPostgreSQLWriteRetainedBytesOnlyClaimsOwnedOrdinaryShape(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return &Result{Kind: shardservice.ResponseCompletion}, nil
		},
	}
	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	const source = `INSERT INTO messages (id, n) VALUES ('a', 1)`
	statement, err := session.Prepare(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	prepared := statement.(*postgresWriteStatement)
	retained, ok := prepared.RetainedBytes()
	want := int(unsafe.Sizeof(*prepared)) + len(prepared.text)
	if !ok || retained != want {
		t.Fatalf("ordinary write retained bytes = (%d, %v), want (%d, true)", retained, ok, want)
	}
	prepared.documents.clear()
	prepared.documents.add(0, 1)
	if _, ok := prepared.RetainedBytes(); ok {
		t.Fatal("document sidecar was reported as exact ordinary storage")
	}
	prepared.documents.clear()
	prepared.paramTypes = []driver.ParamType{driver.ParamTypeText}
	if _, ok := prepared.RetainedBytes(); ok {
		t.Fatal("parameter-type sidecar was reported as exact ordinary storage")
	}
	prepared.paramTypes = nil
	prepared.compiled = new(query.DMLStatement)
	if _, ok := prepared.RetainedBytes(); ok {
		t.Fatal("compiled DML plan was reported as exact ordinary storage")
	}
	prepared.compiled.Release()
	prepared.compiled = nil
	if err := statement.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := prepared.RetainedBytes(); ok {
		t.Fatal("closed write statement was reported as retained")
	}
}

func TestPostgreSQLWriteTypedPreparationSuppressesDocumentHints(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	var written Query
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(_ context.Context, _ serviceauthz.Authority, query Query) (*Result, error) {
			written = query
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
	}
	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()
	preparer := session.(pgwire.BackendSessionParameterPreparer)
	statement, err := preparer.PrepareWithParameterTypes(
		t.Context(),
		`UPDATE messages SET "$doc" = ? WHERE id IN (SELECT ? UNION ALL SELECT ?)`,
		[]driver.ParamType{
			driver.ParamTypeOther, driver.ParamTypeBool, driver.ParamTypeUnspecified,
		},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Close()
	typed := statement.(pgwire.BackendStatementParamTyper)
	if statement.ParamKind(0) != driver.ParamDocument ||
		typed.ParamType(0) != driver.ParamTypeUnspecified ||
		typed.ParamType(1) != driver.ParamTypeBool ||
		typed.ParamType(2) != driver.ParamTypeBool {
		t.Fatalf("write metadata roles=%v/%v/%v types=%v/%v/%v",
			statement.ParamKind(0), statement.ParamKind(1), statement.ParamKind(2),
			typed.ParamType(0), typed.ParamType(1), typed.ParamType(2))
	}
	document := `{"id":"a"}`
	if _, err := statement.Exec(t.Context(), []any{&document, nil, nil}); err != nil {
		t.Fatal(err)
	}
	if len(written.ParamTypes) != 3 ||
		written.ParamTypes[0] != driver.ParamTypeUnspecified ||
		written.ParamTypes[1] != driver.ParamTypeBool ||
		written.ParamTypes[2] != driver.ParamTypeBool {
		t.Fatalf("durable write parameter types = %v", written.ParamTypes)
	}

	_, err = preparer.PrepareWithParameterTypes(
		t.Context(),
		`DELETE FROM messages WHERE id IN (SELECT ? UNION ALL SELECT ?)`,
		[]driver.ParamType{driver.ParamTypeOther, driver.ParamTypeBool},
	)
	if err == nil {
		t.Fatal("scalar Other did not reach typed DML analysis")
	}
}

func TestPostgreSQLWriteInfersSetParameterTypeWithoutClientOID(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	var written Query
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(_ context.Context, _ serviceauthz.Authority, query Query) (*Result, error) {
			written = query
			return &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}, nil
		},
	}
	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	const source = `DELETE FROM messages WHERE id IN (` +
		`SELECT TEXT 'x' UNION ALL SELECT ?)`
	statement, err := session.Prepare(t.Context(), source)
	if err != nil {
		t.Fatal(err)
	}
	defer statement.Close()
	prepared := statement.(*postgresWriteStatement)
	if prepared.compiled == nil ||
		len(prepared.paramTypes) != 1 ||
		prepared.paramTypes[0] != driver.ParamTypeText {
		t.Fatalf("inferred write metadata = compiled %v, types %v",
			prepared.compiled != nil, prepared.paramTypes)
	}
	typed := statement.(pgwire.BackendStatementParamTyper)
	positioned := statement.(pgwire.BackendStatementParamTypePositioner)
	if typed.ParamType(0) != driver.ParamTypeText ||
		positioned.ParamTypePosition(0) != strings.Index(source, "?") {
		t.Fatalf("inferred parameter = %v at %d, want text at %d",
			typed.ParamType(0), positioned.ParamTypePosition(0),
			strings.Index(source, "?"))
	}

	value := "y"
	result, err := statement.Exec(t.Context(), []any{&value})
	if err != nil || result.RowsAffected != 1 {
		t.Fatalf("execute inferred write = %+v, %v", result, err)
	}
	if len(written.ParamTypes) != 1 ||
		written.ParamTypes[0] != driver.ParamTypeText {
		t.Fatalf("durable inferred parameter types = %v", written.ParamTypes)
	}
}

func TestPostgreSQLWritePointerBindings(t *testing.T) {
	str, bytes, boolean, integer, decimal, number := "hello", []byte("bytes"), true, int64(42), 1.5, query.Number("123.4")
	for _, v := range []any{&str, &bytes, &boolean, &integer, &decimal, &number, (*string)(nil), (*int64)(nil)} {
		if p, err := postgresWriteParam(v, false); err != nil || !p.Valid() {
			t.Fatalf("%T: %+v %v", v, p, err)
		}
	}
	if _, err := postgresWriteParam(&str, true); err == nil {
		t.Fatal("invalid document accepted")
	}
}

func TestPostgreSQLWriteUnknownOutcomeDominatesNestedRefusal(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	b := &PostgreSQLBackend{Executor: executor, Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) { return authority, nil }, Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
		return nil, errors.Join(durable.ErrCommitOutcomeUnknown, ErrReplicatedSQLTransactionUnsupported, query.ErrCanceled)
	}}
	s, err := b.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	p, err := s.Prepare(t.Context(), `DELETE FROM messages WHERE id = 'a'`)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = p.Exec(t.Context(), nil); !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
		t.Fatalf("unknown outcome lost: %v", err)
	}
	if err = s.Close(); err != nil {
		t.Fatal(err)
	}
	if !p.(*postgresWriteStatement).closed || p.(*postgresWriteStatement).text != "" {
		t.Fatal("session close retained write statement")
	}
}

func TestPostgreSQLWritePreparedExecZeroAllocs(t *testing.T) {
	executor, _ := newSQLRF3TestExecutor(t)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	okResult := &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}
	var lastParams []shardservice.Param
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(_ context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
			lastParams = q.Params
			return okResult, nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	insertStmt, err := session.Prepare(context.Background(), `INSERT INTO messages (id, n, city, active, score, amount, raw) VALUES (?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer insertStmt.Close()

	updateDocStmt, err := session.Prepare(context.Background(), `UPDATE messages SET "$doc" = ? WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer updateDocStmt.Close()

	oneParamStmt, err := session.Prepare(context.Background(), `DELETE FROM messages WHERE id = ?`)
	if err != nil {
		t.Fatal(err)
	}
	defer oneParamStmt.Close()

	ctx := context.Background()
	id := "msg-0001"
	n := int64(42000)
	city := []byte("Lisbon")
	active := true
	score := 98.5
	amount := query.Number("1234.56")
	rawNum := vibejson.RawValue{Src: []byte("789")}
	doc := `{"id":"msg-0001","n":42000}`
	rawDoc := vibejson.RawValue{Src: []byte(`{"id":"msg-0001","n":42000}`)}

	valueArgs := []any{id, n, city, active, score, amount, rawNum}
	ptrArgs := []any{&id, &n, &city, &active, &score, &amount, &rawNum}
	nilPtrArgs := []any{&id, (*int64)(nil), (*[]byte)(nil), (*bool)(nil), (*float64)(nil), (*query.Number)(nil), (*vibejson.RawValue)(nil)}
	docPtrArgs := []any{&doc, &id}
	rawDocPtrArgs := []any{&rawDoc, &id}

	// Warm session buffers once.
	for _, run := range []struct {
		stmt pgwire.BackendStatement
		args []any
	}{
		{insertStmt, valueArgs},
		{insertStmt, ptrArgs},
		{insertStmt, nilPtrArgs},
		{updateDocStmt, docPtrArgs},
		{updateDocStmt, rawDocPtrArgs},
	} {
		if _, err := run.stmt.Exec(ctx, run.args); err != nil {
			t.Fatalf("warm Exec failed: %v", err)
		}
	}

	assertZero := func(name string, stmt pgwire.BackendStatement, args []any) {
		t.Helper()
		allocs := testing.AllocsPerRun(100, func() {
			if _, err := stmt.Exec(ctx, args); err != nil {
				t.Fatalf("%s Exec: %v", name, err)
			}
		})
		if allocs != 0 {
			t.Fatalf("%s allocs/run = %v, want 0", name, allocs)
		}
	}
	assertZero("ScalarValues", insertStmt, valueArgs)
	assertZero("PointerArgs", insertStmt, ptrArgs)
	assertZero("TypedNilPointerArgs", insertStmt, nilPtrArgs)
	assertZero("DocumentPointerArgs", updateDocStmt, docPtrArgs)
	assertZero("RawValueDocumentPointerArgs", updateDocStmt, rawDocPtrArgs)

	// Verify shrinking param count clears unused tail slots without dropping the
	// active prefix.
	if _, err := insertStmt.Exec(ctx, ptrArgs); err != nil {
		t.Fatal(err)
	}
	if _, err := oneParamStmt.Exec(ctx, []any{&id}); err != nil {
		t.Fatal(err)
	}
	if len(lastParams) != 1 || string(lastParams[0].Bytes) != id {
		t.Fatalf("shrunk active param corrupted: %+v", lastParams)
	}
	ps := session.(*postgresSession)
	full := ps.params[:cap(ps.params)]
	for i := 1; i < len(full); i++ {
		if full[i].Bytes != nil || full[i].Kind != 0 {
			t.Fatalf("stale tail param slot %d retained after shrink: %+v", i, full[i])
		}
	}

	// Verify oversized payload detaches session scratch without mutating the
	// slice already handed to Write.
	bigDoc := `{"id":"msg-0001","pad":"` + strings.Repeat("x", maxRetainedPostgresWriteParamPayload+64) + `"}`
	if _, err := updateDocStmt.Exec(ctx, []any{&bigDoc, &id}); err != nil {
		t.Fatal(err)
	}
	if ps.params != nil {
		t.Fatalf("oversized write payload remained pinned in session.params (cap=%d)", cap(ps.params))
	}
	if len(lastParams) != 2 || len(lastParams[0].Bytes) != len(bigDoc) {
		t.Fatalf("detached write mutated caller-visible params: len=%d bytes=%d", len(lastParams), len(lastParams[0].Bytes))
	}
}

func TestPostgreSQLWriteBigSerialUniqueOmitIDReturning(t *testing.T) {
	snapshot, executor := bigSerialUniqueTransactionFixture(t, `CREATE TABLE gorm_users (
		id BIGSERIAL PRIMARY KEY,
		email TEXT NOT NULL UNIQUE,
		name TEXT NOT NULL,
		role TEXT NOT NULL DEFAULT 'member',
		active BOOLEAN NOT NULL DEFAULT true
	)`)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	directWrites := 0
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(ctx context.Context, _ serviceauthz.Authority, q Query) (*Result, error) {
			directWrites++
			targets, handled, err := executor.planReplicatedSQLTransactionWithData(
				ctx, snapshot, []Query{q}, executor.profileFor(q.Class), nil,
			)
			if err != nil || !handled {
				return nil, err
			}
			var retDocs [][]byte
			if len(targets) > 0 {
				retDocs = targets[0].ReturningDocs
			}
			return &Result{
				Kind:          shardservice.ResponseCompletion,
				RowsAffected:  int64(len(retDocs)),
				ReturningDocs: retDocs,
			}, nil
		},
	}
	session, err := backend.NewSession(t.Context(), pgwire.SessionIdentity{})
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	stmt, err := session.Prepare(t.Context(), `INSERT INTO gorm_users (email, name) VALUES (?, ?) RETURNING id, role, active`)
	if err != nil {
		t.Fatalf("Prepare BIGSERIAL+UNIQUE omitting id: %v", err)
	}
	defer stmt.Close()
	if !stmt.ReturnsRows() {
		t.Fatal("INSERT ... RETURNING did not report ReturnsRows")
	}

	var rows pgwire.BackendRows
	email, name := "unique-probe@gorm.dev", "UniqueProbe"
	if err := stmt.QueryInto(t.Context(), []any{&email, &name}, &rows); err != nil {
		t.Fatalf("QueryInto BIGSERIAL+UNIQUE omitting id: %v", err)
	}
	defer rows.Close()
	if directWrites != 1 {
		t.Fatalf("directWrites=%d, want 1", directWrites)
	}
	if !rows.Next() {
		t.Fatal("RETURNING yielded 0 rows")
	}
	idCell := rows.Cell(0)
	if idCell.IsNull() {
		t.Fatal("generated BIGSERIAL id is NULL")
	}
	idVal, ok := idCell.Int64()
	if !ok || idVal <= 0 {
		t.Fatalf("generated BIGSERIAL id=%v (ok=%t), want >0", idVal, ok)
	}
	if role := rows.Cell(1).String(); role != `"member"` && role != "member" {
		t.Fatalf("default role=%q, want member", role)
	}
	if active, ok := rows.Cell(2).Bool(); !ok || !active {
		t.Fatalf("default active=%v (ok=%t), want true", active, ok)
	}
	if rows.Next() {
		t.Fatal("unexpected second RETURNING row")
	}
}

func BenchmarkPostgreSQLWritePreparedExec(b *testing.B) {
	executor, _ := newSQLRF3TestExecutor(b)
	authority := serviceauthz.Authority{Generation: 1}
	authority.Node[0] = 1
	okResult := &Result{Kind: shardservice.ResponseCompletion, RowsAffected: 1}
	backend := &PostgreSQLBackend{
		Executor: executor,
		Authorize: func(pgwire.SessionIdentity) (serviceauthz.Authority, error) {
			return authority, nil
		},
		Write: func(context.Context, serviceauthz.Authority, Query) (*Result, error) {
			return okResult, nil
		},
	}
	session, err := backend.NewSession(context.Background(), pgwire.SessionIdentity{})
	if err != nil {
		b.Fatal(err)
	}
	defer session.Close()

	insertStmt, err := session.Prepare(context.Background(), `INSERT INTO messages (id, n, city) VALUES (?, ?, ?)`)
	if err != nil {
		b.Fatal(err)
	}
	defer insertStmt.Close()

	updateDocStmt, err := session.Prepare(context.Background(), `UPDATE messages SET "$doc" = ? WHERE id = ?`)
	if err != nil {
		b.Fatal(err)
	}
	defer updateDocStmt.Close()

	ctx := context.Background()
	id := "msg-0001"
	n := int64(42000)
	city := "Lisbon"
	doc := `{"id":"msg-0001","n":42000,"city":"Lisbon"}`

	valueArgs := []any{id, n, city}
	ptrArgs := []any{&id, &n, &city}
	docPtrArgs := []any{&doc, &id}

	// Warm statement context and session scratch buffers once.
	if _, err := insertStmt.Exec(ctx, valueArgs); err != nil {
		b.Fatal(err)
	}
	if _, err := updateDocStmt.Exec(ctx, docPtrArgs); err != nil {
		b.Fatal(err)
	}

	b.Run("ScalarValues", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := insertStmt.Exec(ctx, valueArgs); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("PointerArgs", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := insertStmt.Exec(ctx, ptrArgs); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("DocumentPointerArgs", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := updateDocStmt.Exec(ctx, docPtrArgs); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func newPreparedWriteSession(t *testing.T) *postgresSession {
	t.Helper()
	executor, _ := newSQLRF3TestExecutor(t)
	coord, err := distributedtxn.NewInteractiveCoordinator(distributedtxn.InteractiveConfig{
		Clock: hlc.NewClock(nil, 0), Decisions: distributedtxn.NewMemoryDecisionStore(),
		Participants: NewShardParticipantAdapter(distributedtxn.NewMemoryParticipantStore()), Isolation: distributedtxn.IsolationSerializable,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	s, err := procedureTestBackend(executor, coord, &procedureTestStore{}).NewSession(ctx, pgwire.SessionIdentity{User: "alice", Database: "app"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s.(*postgresSession)
}

func TestPreparedDistributedWriteReusesSessionStorage(t *testing.T) {
	ctx, s := t.Context(), newPreparedWriteSession(t)
	prepare := func(text string) pgwire.BackendStatement {
		st, err := s.Prepare(ctx, text)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}
	one := prepare("INSERT INTO messages(id,n) VALUES(?,?)")
	defer one.Close()
	two := prepare("INSERT INTO messages(id,n) VALUES(?,?),(?,?)")
	defer two.Close()
	run := func(st pgwire.BackendStatement, args []any, want int64) {
		if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := s.Savepoint(ctx, "nested"); err != nil {
			t.Fatal(err)
		}
		if result, err := st.Exec(ctx, args); err != nil || result.RowsAffected != want {
			t.Fatalf("got %+v, %v, want %d rows", result, err, want)
		}
		if err := s.ReleaseSavepoint(ctx, "nested"); err != nil {
			t.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	args := []any{"key", int64(42)}
	run(one, args, 1)
	run(two, []any{"first", int64(1), "second", int64(2)}, 2)
	run(one, args, 1)
	if !raceDetectorEnabled {
		// First use initializes each of the coordinator's transaction shards.
		for range 128 {
			run(one, args, 1)
		}
		if got := testing.AllocsPerRun(100, func() { run(one, args, 1) }); got != 0 {
			t.Fatalf("prepared INSERT with savepoint and rollback: %v allocs/run", got)
		}
	}
}

func TestPreparedDistributedReturningImageLifetime(t *testing.T) {
	ctx, s := t.Context(), newPreparedWriteSession(t)
	const sql = "INSERT INTO messages(id,n) VALUES(?,?) RETURNING id,n"
	st, err := s.Prepare(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	_, owned, err := s.distTx.ExecSQLWithReturning(ctx, sql, []any{"own", int64(11)})
	if err != nil || len(owned) != 1 {
		t.Fatalf("public RETURNING: %q, %v", owned, err)
	}
	before := string(owned[0])
	var first, second pgwire.BackendRows
	defer first.Close()
	defer second.Close()
	if err := st.QueryInto(ctx, []any{"one", int64(22)}, &first); err != nil {
		t.Fatal(err)
	}
	if err := st.QueryInto(ctx, []any{"two", int64(33)}, &second); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	check := func(rows *pgwire.BackendRows, key string, want int64) {
		t.Helper()
		if !rows.Next() {
			t.Fatal("missing RETURNING row")
		}
		id, _ := rows.Cell(0).TextBytes()
		n, _ := rows.Cell(1).Int64()
		if string(id) != key || n != want || rows.Next() {
			t.Fatalf("expected (%s,%d), got (%s,%d)", key, want, id, n)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
	}
	check(&second, "two", 33)
	// Reuse the closed cursor's storage while the first portal is still open.
	other, err := s.Prepare(ctx, sql)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := other.QueryInto(ctx, []any{"new", int64(44)}, &second); err != nil {
		t.Fatal(err)
	}
	check(&second, "new", 44)
	if err := s.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	check(&first, "one", 22)
	if string(owned[0]) != before {
		t.Fatalf("caller-owned image changed from %s to %s", before, owned[0])
	}
}

func TestPreparedDistributedReturningImageReuse(t *testing.T) {
	ctx, s := t.Context(), newPreparedWriteSession(t)
	st, err := s.Prepare(ctx, "INSERT INTO messages(id,n) VALUES(?,?) RETURNING n")
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	args := []any{"key", int64(42)}
	var rows pgwire.BackendRows
	run := func() {
		if err := s.Begin(ctx, driver.TxOptions{}); err != nil {
			t.Fatal(err)
		}
		if err := st.QueryInto(ctx, args, &rows); err != nil {
			t.Fatal(err)
		}
		if !rows.Next() {
			t.Fatal("missing RETURNING row")
		}
		if n, _ := rows.Cell(0).Int64(); n != 42 || rows.Next() {
			t.Fatalf("unexpected RETURNING value %d", n)
		}
		if err := rows.Close(); err != nil {
			t.Fatal(err)
		}
		if err := s.Rollback(ctx); err != nil {
			t.Fatal(err)
		}
	}
	for range 128 {
		run()
	}
	if !raceDetectorEnabled {
		if got := testing.AllocsPerRun(100, run); got != 0 {
			t.Fatalf("prepared INSERT RETURNING and rollback: %v allocs/run", got)
		}
	}
}
