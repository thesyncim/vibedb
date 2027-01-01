package vibedb

import (
	"bytes"
	"context"
	"errors"
	"net"
	"testing"

	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/sql/driver"
)

type round7SQLStateErr struct {
	code string
	msg  string
	err  error
}

func (e round7SQLStateErr) Error() string    { return e.msg }
func (e round7SQLStateErr) Unwrap() error    { return e.err }
func (e round7SQLStateErr) SQLState() string { return e.code }

type round7RemoteErrDB struct {
	DB
	err error
}

func (d round7RemoteErrDB) Exec(context.Context, string, ...any) (Result, error) {
	return Result{}, d.err
}
func (d round7RemoteErrDB) State() SessionState { return driver.SessionIdle }
func (d round7RemoteErrDB) Close() error        { return nil }

func TestRound7RemoteByteaNilAndEmpty(t *testing.T) {
	var p packet
	p, err := p.argument([]byte(nil))
	if err != nil {
		t.Fatalf("encode nil []byte: %v", err)
	}
	if len(p) != 1 || p[0] != argNull {
		t.Fatalf("nil []byte encoded as %v, want [argNull]", p)
	}

	p = p[:0]
	p, err = p.argument([]byte{})
	if err != nil {
		t.Fatalf("encode empty []byte{}: %v", err)
	}
	if len(p) == 0 || p[0] != argBytes {
		t.Fatalf("empty []byte{} encoded as %v, want argBytes", p)
	}

	var slot bindSlot
	decoded, err := p.bind(&slot)
	if err != nil {
		t.Fatalf("decode empty []byte{}: %v", err)
	}
	bp, ok := decoded.(*[]byte)
	if !ok || bp == nil || *bp == nil || len(*bp) != 0 {
		t.Fatalf("decoded empty []byte{} = %#v, want pointer to non-nil empty slice", decoded)
	}

	// Nil *[]byte also encodes as argNull, and pointer to nil []byte encodes as argNull.
	var nilSlice []byte
	for name, arg := range map[string]any{
		"nil_ptr":    (*[]byte)(nil),
		"ptr_to_nil": &nilSlice,
	} {
		p = p[:0]
		p, err = p.argument(arg)
		if err != nil {
			t.Fatalf("encode %s: %v", name, err)
		}
		if len(p) != 1 || p[0] != argNull {
			t.Fatalf("%s encoded as %v, want [argNull]", name, p)
		}
	}

	// End-to-end BYTEA parameter round-trip over ServeRemote/OpenRemote.
	s, err := Open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	clientConn, serverConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- ServeRemote(ctx, serverConn, s)
	}()
	db, err := OpenRemote(ctx, clientConn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = db.Close()
		<-done
	}()
	if _, err := db.Exec(ctx, `CREATE TABLE r7_bin (id BIGINT PRIMARY KEY, b TEXT)`); err != nil {
		t.Fatal(err)
	}
	var nilPtr *[]byte
	empty := []byte{}
	data := []byte("hello")
	for _, tc := range []struct {
		id  int64
		arg any
	}{
		{1, []byte(nil)},
		{2, nilPtr},
		{3, empty},
		{4, &data},
		{5, data},
	} {
		if _, err := db.Exec(ctx, `INSERT INTO r7_bin (id, b) VALUES ($1, $2)`, tc.id, tc.arg); err != nil {
			t.Fatalf("remote INSERT id=%d: %v", tc.id, err)
		}
	}
	var cur Cursor
	if err := db.QueryInto(ctx, `SELECT id, b FROM r7_bin ORDER BY id`, nil, &cur); err != nil {
		t.Fatal(err)
	}
	defer cur.Close()
	want := []struct {
		isNull bool
		val    string
	}{
		{isNull: true},
		{isNull: true},
		{val: ""},
		{val: "hello"},
		{val: "hello"},
	}
	i := 0
	for cur.Next() {
		cell := cur.Cell(1)
		if cell.IsNull() != want[i].isNull {
			t.Fatalf("row %d null=%v, want %v", i+1, cell.IsNull(), want[i].isNull)
		}
		if !want[i].isNull {
			s, _ := cell.TextBytes()
			if !bytes.Equal(s, []byte(want[i].val)) {
				t.Fatalf("row %d val=%q, want %q", i+1, s, want[i].val)
			}
		}
		i++
	}
	if i != len(want) {
		t.Fatalf("got %d rows, want %d", i, len(want))
	}
}

func TestRound7RemotePreservesSQLStateAndSentinels(t *testing.T) {
	cases := []struct {
		name     string
		err      error
		wantCode string
		wantIs   error
	}{
		{
			name:   "div_zero",
			err:    query.ErrScalarDivisionByZero,
			wantIs: query.ErrScalarDivisionByZero,
		},
		{
			name:   "invalid_text",
			err:    query.ErrScalarInvalidText,
			wantIs: query.ErrScalarInvalidText,
		},
		{
			name:   "numeric_range",
			err:    query.ErrScalarNumericRange,
			wantIs: query.ErrScalarNumericRange,
		},
		{
			name:   "check_violation",
			err:    driver.ErrCheckViolation,
			wantIs: driver.ErrCheckViolation,
		},
		{
			name:   "permission_denied",
			err:    driver.ErrPermissionDenied,
			wantIs: driver.ErrPermissionDenied,
		},
		{
			name:     "sqlstate_only",
			err:      round7SQLStateErr{code: "22012", msg: "division by zero"},
			wantCode: "22012",
		},
		{
			name:     "sqlstate_and_sentinel",
			err:      round7SQLStateErr{code: "42501", msg: "permission denied", err: driver.ErrPermissionDenied},
			wantCode: "42501",
			wantIs:   driver.ErrPermissionDenied,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clientConn, serverConn := net.Pipe()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- ServeRemote(ctx, serverConn, round7RemoteErrDB{err: tc.err})
			}()
			client, err := OpenRemote(ctx, clientConn)
			if err != nil {
				t.Fatalf("OpenRemote: %v", err)
			}
			_, execErr := client.Exec(ctx, `SELECT 1`)
			_ = client.Close()
			<-done
			if execErr == nil {
				t.Fatal("expected error, got nil")
			}
			if tc.wantIs != nil && !errors.Is(execErr, tc.wantIs) {
				t.Fatalf("errors.Is(%v, %v) = false", execErr, tc.wantIs)
			}
			if tc.wantCode != "" {
				var st interface{ SQLState() string }
				if !errors.As(execErr, &st) || st.SQLState() != tc.wantCode {
					t.Fatalf("SQLState() = %v, want %q", execErr, tc.wantCode)
				}
			}
		})
	}
}
