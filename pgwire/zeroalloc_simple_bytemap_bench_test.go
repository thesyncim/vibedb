//go:build darwin || freebsd || netbsd || openbsd || linux

package pgwire

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/settings"
)

func newBenchSimpleSession(b *testing.B, query string) (*Server, *session) {
	b.Helper()
	db := testDatabase(b, "users", []string{
		`{"id":1,"name":"alice","email":"alice@example.com","score":10,"active":true}`,
	})
	srv, err := NewServer(db, Options{Auth: Trust()})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = srv.Close() })

	sqlSess, err := srv.backend.NewSession(context.Background(), SessionIdentity{User: "tester", Database: "app"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = sqlSess.Close() })

	s := newSession(srv, nil)
	s.sql = sqlSess
	s.w = newWriter(io.Discard, 1<<20)
	s.r = newReader(nil, 4<<10)
	s.user = "tester"
	s.database = "app"
	for _, e := range parameters {
		name, p := e.canonical, e.p
		initial := s.initialParam(name, p)
		s.setParamRaw(name, initial)
		s.updateCachedParam(name, initial)
	}
	s.bindCancellationCheck()
	b.Cleanup(func() {
		s.clearSimpleCache()
	})
	if query != "" {
		if err := s.runSimple(query); err != nil {
			b.Fatal(err)
		}
		_ = s.w.flush()
	}
	return srv, s
}

func makeQueryFrame(sql string) []byte {
	msgLen := 4 + len(sql) + 1
	frame := make([]byte, 1+msgLen)
	frame[0] = msgQuery
	binary.BigEndian.PutUint32(frame[1:5], uint32(msgLen))
	copy(frame[5:], sql)
	frame[len(frame)-1] = 0
	return frame
}

func BenchmarkSimpleCacheLookup(b *testing.B) {
	const exactQ = `SELECT id, name, email, score, active FROM users WHERE id = 1`
	_, s := newBenchSimpleSession(b, exactQ)
	// Warm a second identical-shape query to populate the shaped cache entry.
	if err := s.runSimple(`SELECT id, name, email, score, active FROM users WHERE id = 2`); err != nil {
		b.Fatal(err)
	}
	_ = s.w.flush()
	if err := s.runSimple(`SELECT id, name, email, score, active FROM users WHERE id = 3`); err != nil {
		b.Fatal(err)
	}
	_ = s.w.flush()

	exactBytes := []byte(exactQ)
	missBytes := []byte(`SELECT id, name, email, score, active FROM users WHERE id = 999999`)
	s.shape.scan(exactQ)
	shapeBytes := append([]byte(nil), s.shape.text...)

	b.Run("exact_hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if hit := s.cachedSimpleBytes(exactBytes, false); hit == nil {
				b.Fatal("expected exact cache hit")
			}
		}
	})
	b.Run("exact_miss", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if hit := s.cachedSimpleBytes(missBytes, false); hit != nil {
				b.Fatal("expected miss")
			}
		}
	})
	b.Run("shaped_hit", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if hit := s.cachedSimpleBytes(shapeBytes, true); hit == nil {
				b.Fatal("expected shaped cache hit")
			}
		}
	})
}

func BenchmarkTrySimpleQueryDirectCacheHit(b *testing.B) {
	const q = `SELECT id, name, email, score, active FROM users WHERE id = 1`
	_, s := newBenchSimpleSession(b, q)
	frame := makeQueryFrame(q)
	sh := &reactorShard{pool: &reactorPool{}}
	rc := &reactorConn{}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		stay, handled, alive := sh.trySimpleQueryDirect(rc, s, frame)
		if !stay || !handled || !alive {
			b.Fatalf("unexpected direct result: stay=%v handled=%v alive=%v", stay, handled, alive)
		}
	}
}

func BenchmarkSessionParamsOps(b *testing.B) {
	b.Run("startup_fill", func(b *testing.B) {
		srv, _ := newBenchSimpleSession(b, "")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s := newSession(srv, nil)
			for _, e := range parameters {
				name, p := e.canonical, e.p
				initial := s.initialParam(name, p)
				s.setParamRaw(name, initial)
				s.updateCachedParam(name, initial)
			}
		}
	})

	b.Run("set_show_tx_cycle", func(b *testing.B) {
		_, s := newBenchSimpleSession(b, "")
		s.setResetValue("application_name", "boot", settings.SourceClient)
		appParam, _ := parameterByName("application_name")
		searchParam, _ := parameterByName("search_path")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s.saveTxParam("application_name", true, false)
			s.setParameter("application_name", appParam, "bench")
			s.saveTxParam("search_path", true, true)
			s.setParameter("search_path", searchParam, "app")
			_ = s.paramSource("application_name", appParam)
			_ = s.initialParam("application_name", appParam)
			s.restoreTxParams(i&1 == 0)
		}
	})

	b.Run("app_name_read", func(b *testing.B) {
		_, s := newBenchSimpleSession(b, "")
		appParam, _ := parameterByName("application_name")
		s.setParameter("application_name", appParam, "vibedb-bench")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			s.recordActivityQuery("SELECT 1")
		}
	})
}

func BenchmarkNamedStmtLookup(b *testing.B) {
	for _, n := range []int{1, 4, 8} {
		gm := make(map[string]*prepared, n)
		bt := bytemap.NewTable[*prepared](n)
		keys := make([][]byte, n)
		for i := range n {
			k := fmt.Sprintf("stmt_%d", i)
			p := &prepared{sql: k}
			gm[k] = p
			keys[i] = []byte(k)
			bt.Put(keys[i], p)
		}
		probe := keys[n-1]
		b.Run(fmt.Sprintf("gomap/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if gm[string(probe)] == nil {
					b.Fatal("nil")
				}
			}
		})
		b.Run(fmt.Sprintf("bytemap/n=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if v, ok := bt.Get(probe); !ok || v == nil {
					b.Fatal("nil")
				}
			}
		})
	}
}

func BenchmarkCommandCompleteMultiInsert(b *testing.B) {
	w := newWriter(io.Discard, 1<<20)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		w.out = w.out[:0]
		var tagBuf [24]byte
		tag := strconv.AppendInt(append(tagBuf[:0], "INSERT 0 "...), int64(i+2), 10)
		w.commandCompleteBytes(tag)
	}
}

func BenchmarkHotStringCleanups(b *testing.B) {
	b.Run("vcat_name_upper", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok := canonicalVirtualCatalogName("PG_CATALOG.PG_CLASS"); !ok {
				b.Fatal("expected match")
			}
		}
	})
	b.Run("vcat_col_upper", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, ok := virtualCatalogColumnType("pg_catalog.pg_class", "RELNAME"); !ok {
				b.Fatal("expected match")
			}
		}
	})
	b.Run("parse_sota_startup", func(b *testing.B) {
		body := []byte("user\x00tester\x00database\x00app\x00_vibedb_wire\x00pgv3\x00\x00")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := parseSOTAStartupBody(body); err != nil {
				b.Fatal(err)
			}
		}
	})
}
