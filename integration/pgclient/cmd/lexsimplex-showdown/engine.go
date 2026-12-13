package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"runtime/debug"
	"strconv"
	"sync"

	"github.com/jackc/pgx/v5"

	"github.com/thesyncim/vibedb/pgwire"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// session is one single-threaded client connection. query executes the
// statement through the engine's prepared-statement path and fully drains
// the result, so a timed call includes transferring every row.
type session interface {
	query(ctx context.Context, text string, args []any) ([][]any, error)
	close()
}

// engine opens independent sessions against one database.
type engine interface {
	label() string
	newSession(ctx context.Context) (session, error)
	close() error
}

// safeQuery converts a panic inside an in-process engine into an error so
// one bad query cannot abort the suite.
func safeQuery(ctx context.Context, s session, text string, args []any) (rows [][]any, err error) {
	defer func() {
		if r := recover(); r != nil {
			rows = nil
			err = fmt.Errorf("panic: %v\n%s", r, firstStackLines(debug.Stack(), 12))
		}
	}()
	return s.query(ctx, text, args)
}

func firstStackLines(stack []byte, n int) string {
	lines := 0
	for i, c := range stack {
		if c == '\n' {
			lines++
			if lines == n {
				return string(stack[:i])
			}
		}
	}
	return string(stack)
}

// ---- pgx (PostgreSQL, or VibeDB over pgwire) ----

type pgxEngine struct {
	name     string
	cfg      *pgx.ConnConfig
	shutdown func() error
}

func newPGXEngine(name, url string, readOnly bool) (*pgxEngine, error) {
	cfg, err := pgx.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("%s: parse url: %w", name, err)
	}
	if cfg.RuntimeParams == nil {
		cfg.RuntimeParams = map[string]string{}
	}
	cfg.RuntimeParams["application_name"] = "lexsimplex-showdown"
	if readOnly {
		// Every session is read-only at the server: the harness never writes.
		cfg.RuntimeParams["default_transaction_read_only"] = "on"
	}
	return &pgxEngine{name: name, cfg: cfg}, nil
}

func (e *pgxEngine) label() string { return e.name }

func (e *pgxEngine) newSession(ctx context.Context) (session, error) {
	conn, err := pgx.ConnectConfig(ctx, e.cfg.Copy())
	if err != nil {
		return nil, err
	}
	return &pgxSession{conn: conn, prepared: map[string]string{}}, nil
}

func (e *pgxEngine) close() error {
	if e.shutdown != nil {
		return e.shutdown()
	}
	return nil
}

type pgxSession struct {
	conn     *pgx.Conn
	prepared map[string]string
}

func (s *pgxSession) query(ctx context.Context, text string, args []any) ([][]any, error) {
	name, ok := s.prepared[text]
	if !ok {
		name = "showdown_" + strconv.Itoa(len(s.prepared))
		if _, err := s.conn.Prepare(ctx, name, text); err != nil {
			return nil, err
		}
		s.prepared[text] = name
	}
	rows, err := s.conn.Query(ctx, name, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][]any
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

func (s *pgxSession) close() { _ = s.conn.Close(context.Background()) }

// ---- embedded VibeDB through database/sql ----

type sqlEngine struct {
	db *sql.DB
}

func newEmbeddedEngine(path string, conns int) (*sqlEngine, error) {
	db, err := sql.Open("vibedb", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(conns)
	db.SetMaxIdleConns(conns)
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &sqlEngine{db: db}, nil
}

func (e *sqlEngine) label() string { return "vibedb" }

func (e *sqlEngine) newSession(ctx context.Context) (session, error) {
	conn, err := e.db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	return &sqlSession{conn: conn, stmts: map[string]*sql.Stmt{}}, nil
}

func (e *sqlEngine) close() error { return e.db.Close() }

type sqlSession struct {
	conn  *sql.Conn
	stmts map[string]*sql.Stmt
}

func (s *sqlSession) query(ctx context.Context, text string, args []any) ([][]any, error) {
	stmt, ok := s.stmts[text]
	if !ok {
		var err error
		stmt, err = s.conn.PrepareContext(ctx, text)
		if err != nil {
			return nil, err
		}
		s.stmts[text] = stmt
	}
	rows, err := stmt.QueryContext(ctx, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols, err := rows.Columns()
	if err != nil {
		return nil, err
	}
	var out [][]any
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, err
		}
		out = append(out, vals)
	}
	return out, rows.Err()
}

func (s *sqlSession) close() {
	for _, st := range s.stmts {
		_ = st.Close()
	}
	_ = s.conn.Close()
}

// ---- embedded VibeDB served over an in-process loopback pgwire listener ----

// newLoopbackPGWireEngine serves the embedded database on 127.0.0.1 with the
// repository's pgwire server and connects to it with pgx, the same client
// library and prepared-statement path used for PostgreSQL. Protocol
// encoding, the TCP loopback and per-session server goroutines are then on
// the measured path for both engines.
func newLoopbackPGWireEngine(path string, conns int) (*pgxEngine, error) {
	db, err := sqldriver.Open(path)
	if err != nil {
		return nil, err
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:           pgwire.Trust(),
		MaxConnections: conns + 4,
	})
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		return nil, err
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = srv.Serve(ln)
	}()
	url := fmt.Sprintf("postgres://showdown@%s/lexsimplex?sslmode=disable", ln.Addr().String())
	e, err := newPGXEngine("vibedb", url, false)
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		return nil, err
	}
	e.shutdown = func() error {
		err := srv.Close()
		wg.Wait()
		if cerr := db.Close(); cerr != nil && !errors.Is(cerr, sqldriver.ErrDatabaseClosed) {
			err = errors.Join(err, cerr)
		}
		return err
	}
	return e, nil
}
