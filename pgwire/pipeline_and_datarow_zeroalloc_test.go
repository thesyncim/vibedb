package pgwire

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"github.com/thesyncim/vibekit/pgv3enc"
	"io"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// ---------------------------------------------------------------------------
// Fix #1 Tests: resolveDirectPipelineKey, directPipelineConflicts, 16-deep pipeline
// ---------------------------------------------------------------------------

func TestResolveDirectPipelineKeyZeroAllocAndTypes(t *testing.T) {
	insSpec := analyzeDirectPipelineSpec(`INSERT INTO items (id, note) VALUES (?, ?)`)
	if insSpec.table != "items" || insSpec.keyCol != "id" || insSpec.keySource != directPipelineKeyParam || insSpec.keyParam != 0 {
		t.Fatalf("unexpected insert spec: %+v", insSpec)
	}
	updSpec := analyzeDirectPipelineSpec(`UPDATE items SET note = ? WHERE id = ?`)
	if updSpec.table != "items" || updSpec.keyCol != "id" || updSpec.keySource != directPipelineKeyParam || updSpec.keyParam != 1 {
		t.Fatalf("unexpected update spec: %+v", updSpec)
	}
	litIntSpec := analyzeDirectPipelineSpec(`UPDATE items SET note = ? WHERE id = 1`)
	litStrSpec := analyzeDirectPipelineSpec(`UPDATE items SET note = ? WHERE id = 'k1'`)
	litBoolSpec := analyzeDirectPipelineSpec(`UPDATE items SET note = ? WHERE active = true`)
	litNullSpec := analyzeDirectPipelineSpec(`INSERT INTO items (id, note) VALUES (NULL, ?)`)

	// 1. Cross-representation equality: all representations of numeric 1 must yield
	// identical keys so text-bound, binary-bound, and literal writes on the same key serialize.
	i64One := int64(1)
	i32One := int32(1)
	i16One := int16(1)
	i8One := int8(1)
	intOne := int(1)
	u64One := uint64(1)
	u32One := uint32(1)
	f64One := float64(1.0)
	f32One := float32(1.0)
	numOne := query.Number("1")
	numOneDec := query.Number("1.00")
	numOneLead := query.Number("+001.0")
	note := "payload"

	wantOne := directPipelineKey{kind: directPipelineKeyKindInt64, i64: 1}
	oneEquiv := []struct {
		name string
		spec directPipelineSpec
		args []any
	}{
		{"ptr_int64", insSpec, []any{&i64One, &note}},
		{"ptr_int32", insSpec, []any{&i32One, &note}},
		{"ptr_int16", insSpec, []any{&i16One, &note}},
		{"ptr_int8", insSpec, []any{&i8One, &note}},
		{"ptr_int", insSpec, []any{&intOne, &note}},
		{"ptr_uint64", insSpec, []any{&u64One, &note}},
		{"ptr_uint32", insSpec, []any{&u32One, &note}},
		{"ptr_float64", insSpec, []any{&f64One, &note}},
		{"ptr_float32", insSpec, []any{&f32One, &note}},
		{"ptr_query_number", insSpec, []any{&numOne, &note}},
		{"ptr_query_number_dec", insSpec, []any{&numOneDec, &note}},
		{"ptr_query_number_lead", insSpec, []any{&numOneLead, &note}},
		{"val_int64", insSpec, []any{int64(1), note}},
		{"val_int32", insSpec, []any{int32(1), note}},
		{"val_int16", insSpec, []any{int16(1), note}},
		{"val_int8", insSpec, []any{int8(1), note}},
		{"val_int", insSpec, []any{int(1), note}},
		{"val_uint64", insSpec, []any{uint64(1), note}},
		{"val_uint32", insSpec, []any{uint32(1), note}},
		{"val_uint16", insSpec, []any{uint16(1), note}},
		{"val_uint8", insSpec, []any{uint8(1), note}},
		{"val_uint", insSpec, []any{uint(1), note}},
		{"val_float64", insSpec, []any{float64(1.0), note}},
		{"val_float32", insSpec, []any{float32(1.0), note}},
		{"val_query_number", insSpec, []any{query.Number("1"), note}},
		{"literal_int", litIntSpec, []any{&note}},
	}
	for _, tc := range oneEquiv {
		got, ok := resolveDirectPipelineKey(tc.spec, tc.args)
		if !ok || got != wantOne {
			t.Fatalf("%s: resolveDirectPipelineKey = (%+v, %v), want (%+v, true)", tc.name, got, ok, wantOne)
		}
	}

	// Zero normalizations: -0.0, 0.0, "-0", "0.00", "-0.00" all match Int64(0).
	negZeroF := math.Copysign(0, -1)
	negZeroN := query.Number("-0.00")
	for _, arg := range []any{int64(0), &negZeroF, &negZeroN, query.Number("-0"), query.Number("0.000")} {
		got, ok := resolveDirectPipelineKey(insSpec, []any{arg, &note})
		if !ok || got != (directPipelineKey{kind: directPipelineKeyKindInt64, i64: 0}) {
			t.Fatalf("zero arg %T(%v): got (%+v, %v), want Int64(0)", arg, arg, got, ok)
		}
	}

	// Huge uint64 (> MaxInt64) & MinInt64 & decimals.
	hugeU64 := uint64(math.MaxUint64)
	if got, ok := resolveDirectPipelineKey(insSpec, []any{&hugeU64}); !ok || got.kind != directPipelineKeyKindUint64 || got.u64 != hugeU64 {
		t.Fatalf("MaxUint64 = (%+v, %v)", got, ok)
	}
	if got, ok := resolveDirectPipelineKey(insSpec, []any{query.Number("18446744073709551615")}); !ok || got.kind != directPipelineKeyKindUint64 || got.u64 != hugeU64 {
		t.Fatalf("Number(MaxUint64) = (%+v, %v)", got, ok)
	}
	if got, ok := resolveDirectPipelineKey(insSpec, []any{query.Number("-9223372036854775808")}); !ok || got.kind != directPipelineKeyKindInt64 || got.i64 != math.MinInt64 {
		t.Fatalf("Number(MinInt64) = (%+v, %v)", got, ok)
	}
	if a, _ := resolveDirectPipelineKey(insSpec, []any{query.Number("12.34")}); true {
		b, _ := resolveDirectPipelineKey(insSpec, []any{query.Number("+0012.3400")})
		c, _ := resolveDirectPipelineKey(insSpec, []any{query.Number("12.35")})
		if !directPipelineKeysConflict(a, b) {
			t.Fatalf("expected 12.34 and +0012.3400 to conflict: a=%+v b=%+v", a, b)
		}
		if directPipelineKeysConflict(a, c) {
			t.Fatalf("expected 12.34 and 12.35 NOT to conflict: a=%+v c=%+v", a, c)
		}
	}

	// Strings, bools, bytes, NULLs, and literals.
	strK1 := "k1"
	gotLitStr, ok := resolveDirectPipelineKey(litStrSpec, []any{&note})
	gotPtrStr, ok2 := resolveDirectPipelineKey(insSpec, []any{&strK1, &note})
	if !ok || !ok2 || gotLitStr != gotPtrStr {
		t.Fatalf("string literal vs *string mismatch: %+v vs %+v", gotLitStr, gotPtrStr)
	}
	bTrue := true
	gotLitBool, _ := resolveDirectPipelineKey(litBoolSpec, []any{&note})
	gotPtrBool, _ := resolveDirectPipelineKey(insSpec, []any{&bTrue, &note})
	if gotLitBool != gotPtrBool {
		t.Fatalf("bool literal vs *bool mismatch: %+v vs %+v", gotLitBool, gotPtrBool)
	}
	rawBytes := []byte("bin-key")
	gotPtrBytes, okB1 := resolveDirectPipelineKey(insSpec, []any{&rawBytes, &note})
	gotValBytes, okB2 := resolveDirectPipelineKey(insSpec, []any{rawBytes, &note})
	if !okB1 || !okB2 || gotPtrBytes != gotValBytes || gotPtrBytes.kind != directPipelineKeyKindBytes {
		t.Fatalf("bytes mismatch: (%+v,%v) vs (%+v,%v)", gotPtrBytes, okB1, gotValBytes, okB2)
	}

	// Nil and typed-nil pointers normalize cleanly to Null.
	gotLitNull, okN := resolveDirectPipelineKey(litNullSpec, []any{&note})
	if !okN || gotLitNull.kind != directPipelineKeyKindNull {
		t.Fatalf("literal NULL = (%+v, %v)", gotLitNull, okN)
	}
	for _, nilArg := range []any{
		nil, (*int64)(nil), (*string)(nil), (*query.Number)(nil),
		(*float64)(nil), (*bool)(nil), (*[]byte)(nil), []byte(nil),
	} {
		got, ok := resolveDirectPipelineKey(insSpec, []any{nilArg, &note})
		if !ok || got.kind != directPipelineKeyKindNull {
			t.Fatalf("nil arg %T: got (%+v, %v), want Null", nilArg, got, ok)
		}
	}

	// Unknown exotic type returns hasKey=false conservatively (0 allocs, no fmt.Sprintf).
	type unknownKey struct{ x int }
	if _, ok := resolveDirectPipelineKey(insSpec, []any{unknownKey{x: 7}}); ok {
		t.Fatal("expected unknown type to return hasKey=false")
	}

	// 2. Reused portal.valueSlots pointer address regression test:
	// Mutating the EXACT SAME slot address for keys 1..16 (and string keys k1..k16)
	// must NEVER cause false-positive conflicts, and detaching into pooled buffers
	// must insulate stored keys from subsequent in-place portal rebinds.
	s := &session{}
	var reusedSlot boundValueSlot
	var argStore []byte
	var pooledBufs [directPipelineDepth][]byte
	var pooledSlots [directPipelineDepth][]boundValueSlot
	var pooledArgs [directPipelineDepth][]any

	for i := range directPipelineDepth {
		argStore = append(argStore[:0], fmt.Sprintf("user-key-%02d", i+1)...)
		reusedSlot.text = string(argStore) // simulates portal.argStore view overwritten each Bind
		pArgs := []any{&reusedSlot.text, &note}

		k, hasKey := resolveDirectPipelineKey(insSpec, pArgs)
		if !hasKey {
			t.Fatalf("iter %d: expected hasKey=true", i)
		}
		if s.directPipelineConflicts(insSpec, k, hasKey) {
			t.Fatalf("iter %d: false-positive conflict on distinct key %q with reused slot address %p", i, reusedSlot.text, &reusedSlot.text)
		}
		detached := detachBoundArgsInto(pArgs, &pooledArgs[i], &pooledSlots[i], &pooledBufs[i])
		storedKey, storedHas := resolveDirectPipelineKey(insSpec, detached)
		s.directPending = append(s.directPending, pendingDirectExec{
			kind:           pendingDirectExecResult,
			conflictTable:  insSpec.table,
			conflictKind:   insSpec.kind,
			conflictKeyCol: insSpec.keyCol,
			conflictKey:    storedKey,
			conflictHasKey: storedHas,
		})
	}
	// Overwrite argStore and reusedSlot with an existing key ("user-key-01") -> MUST conflict!
	argStore = append(argStore[:0], "user-key-01"...)
	reusedSlot.text = string(argStore)
	dupKey, dupHas := resolveDirectPipelineKey(insSpec, []any{&reusedSlot.text, &note})
	if !s.directPipelineConflicts(insSpec, dupKey, dupHas) {
		t.Fatal("expected duplicate key user-key-01 to conflict against 16-deep pending queue")
	}
	// Fresh distinct key ("user-key-99") -> MUST NOT conflict!
	argStore = append(argStore[:0], "user-key-99"...)
	reusedSlot.text = string(argStore)
	newKey, newHas := resolveDirectPipelineKey(insSpec, []any{&reusedSlot.text, &note})
	if s.directPipelineConflicts(insSpec, newKey, newHas) {
		t.Fatal("unexpected conflict on distinct key user-key-99")
	}

	// 3. Zero-alloc assertion on resolveDirectPipelineKey + directPipelineConflicts
	// across ALL scalar pointer/value types against a 15-deep in-flight queue!
	sAlloc := &session{}
	for i := 1; i < directPipelineDepth; i++ {
		sAlloc.directPending = append(sAlloc.directPending, pendingDirectExec{
			kind:           pendingDirectExecResult,
			conflictTable:  insSpec.table,
			conflictKind:   insSpec.kind,
			conflictKeyCol: insSpec.keyCol,
			conflictKey:    directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(i)},
			conflictHasKey: true,
		})
	}
	i64Fresh := int64(999)
	numFresh := query.Number("999")
	decFresh := query.Number("123.450")
	strFresh := "key-999"
	fltFresh := 99.5
	boolFresh := true
	bytesFresh := []byte("bytes-999")
	allocCases := []struct {
		name string
		spec directPipelineSpec
		args []any
	}{
		{"ptr_int64", insSpec, []any{&i64Fresh, &note}},
		{"ptr_query_number_int", insSpec, []any{&numFresh, &note}},
		{"ptr_query_number_dec", insSpec, []any{&decFresh, &note}},
		{"ptr_string", insSpec, []any{&strFresh, &note}},
		{"ptr_float64", insSpec, []any{&fltFresh, &note}},
		{"ptr_bool", insSpec, []any{&boolFresh, &note}},
		{"ptr_bytes", insSpec, []any{&bytesFresh, &note}},
		{"val_int64", insSpec, []any{int64(999), note}},
		{"val_int32", insSpec, []any{int32(999), note}},
		{"val_int", insSpec, []any{int(999), note}},
		{"val_uint64", insSpec, []any{uint64(999), note}},
		{"val_float64", insSpec, []any{float64(99.5), note}},
		{"val_bool", insSpec, []any{true, note}},
		{"val_string", insSpec, []any{"key-999", note}},
		{"val_bytes", insSpec, []any{bytesFresh, note}},
		{"val_query_number", insSpec, []any{query.Number("999"), note}},
		{"nil", insSpec, []any{nil, note}},
		{"literal", litIntSpec, []any{&note}},
	}
	for _, tc := range allocCases {
		t.Run("zeroalloc/"+tc.name, func(t *testing.T) {
			allocs := testing.AllocsPerRun(100, func() {
				k, ok := resolveDirectPipelineKey(tc.spec, tc.args)
				_ = sAlloc.directPipelineConflicts(tc.spec, k, ok)
			})
			if allocs != 0 {
				t.Fatalf("resolveDirectPipelineKey+directPipelineConflicts(%s) allocated %.2f times, want 0", tc.name, allocs)
			}
		})
	}
}

type pipelineProbeBackend struct {
	Backend
	substring string

	// Barrier mode: if targetDepth > 0, each matching Exec waits until targetDepth
	// executions are concurrently active (or barrierTimeout elapses).
	targetDepth    int64
	barrierTimeout time.Duration
	barrierOnce    sync.Once
	barrierCh      chan struct{}

	// First-exec delay mode: delays the first matching Exec to expose out-of-order races.
	delayFirst time.Duration
	delayed    atomic.Bool

	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	execCount   atomic.Int64
}

func newPipelineProbeBackend(base Backend, substring string, targetDepth int64, delayFirst time.Duration) *pipelineProbeBackend {
	return &pipelineProbeBackend{
		Backend:        base,
		substring:      substring,
		targetDepth:    targetDepth,
		barrierTimeout: 2 * time.Second,
		barrierCh:      make(chan struct{}),
		delayFirst:     delayFirst,
	}
}

func (b *pipelineProbeBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &pipelineProbeSession{BackendSession: sess, parent: b}, nil
}

type pipelineProbeSession struct {
	BackendSession
	parent *pipelineProbeBackend
}

func (s *pipelineProbeSession) DirectAutocommit() bool { return true }

func (s *pipelineProbeSession) Prepare(ctx context.Context, text string) (BackendStatement, error) {
	st, err := s.BackendSession.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	return &pipelineProbeStmt{BackendStatement: st, text: text, parent: s.parent}, nil
}

type pipelineProbeStmt struct {
	BackendStatement
	text   string
	parent *pipelineProbeBackend
}

func (st *pipelineProbeStmt) Exec(ctx context.Context, args []any) (sqldriver.Result, error) {
	if st.parent.substring == "" || strings.Contains(st.text, st.parent.substring) {
		st.parent.execCount.Add(1)
		cur := st.parent.inFlight.Add(1)
		defer st.parent.inFlight.Add(-1)
		for {
			prev := st.parent.maxInFlight.Load()
			if cur <= prev || st.parent.maxInFlight.CompareAndSwap(prev, cur) {
				break
			}
		}
		if st.parent.targetDepth > 0 {
			if cur >= st.parent.targetDepth {
				st.parent.barrierOnce.Do(func() { close(st.parent.barrierCh) })
			}
			select {
			case <-st.parent.barrierCh:
			case <-time.After(st.parent.barrierTimeout):
			case <-ctx.Done():
				return sqldriver.Result{}, ctx.Err()
			}
		}
		if st.parent.delayFirst > 0 && st.parent.delayed.CompareAndSwap(false, true) {
			select {
			case <-time.After(st.parent.delayFirst):
			case <-ctx.Done():
				return sqldriver.Result{}, ctx.Err()
			}
		}
	}
	return st.BackendStatement.Exec(ctx, args)
}

func TestDirectPipeline16DeepConcurrentParameterizedWrites(t *testing.T) {
	cases := []struct {
		name     string
		ddl      string
		stmtSQL  string
		paramOID int32
		formats  []int16
		makeKey  func(i int) []byte
	}{
		{
			name:     "binary_int64_keys",
			ddl:      `CREATE TABLE p16 (id BIGINT PRIMARY KEY, note TEXT)`,
			stmtSQL:  `INSERT INTO p16 (id, note) VALUES ($1, $2)`,
			paramOID: oidInt8,
			formats:  []int16{formatBinary, formatText},
			makeKey: func(i int) []byte {
				var b [8]byte
				binary.BigEndian.PutUint64(b[:], uint64(i))
				return b[:]
			},
		},
		{
			name:     "text_query_number_keys",
			ddl:      `CREATE TABLE p16 (id BIGINT PRIMARY KEY, note TEXT)`,
			stmtSQL:  `INSERT INTO p16 (id, note) VALUES ($1, $2)`,
			paramOID: oidInt8,
			formats:  nil,
			makeKey: func(i int) []byte {
				return []byte(strconv.Itoa(i))
			},
		},
		{
			name:     "text_string_keys",
			ddl:      `CREATE TABLE p16 (id TEXT PRIMARY KEY, note TEXT)`,
			stmtSQL:  `INSERT INTO p16 (id, note) VALUES ($1, $2)`,
			paramOID: oidText,
			formats:  nil,
			makeKey: func(i int) []byte {
				return []byte(fmt.Sprintf("key-%02d", i))
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", nil)}}
			probe := newPipelineProbeBackend(base, "INSERT", directPipelineDepth, 0)
			srv, err := NewServerWithBackend(probe, Options{Auth: Trust(), Database: "pipe16"})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()

			c := dial(t, srv)
			c.startup(map[string]string{"user": "bob", "database": "pipe16"})
			requireWireOK(t, c.query(tc.ddl))

			c.send(msgParse, parseMsg("ins16", tc.stmtSQL, tc.paramOID, oidText))
			c.send(msgSync, nil)
			requireWireOK(t, c.until(msgReadyForQuery))

			// Coalesce all 16 Bind+Execute+Sync triples into one wire write so
			// s.r.buffered() stays > 0 across writes 1..15 deterministically.
			var batch []byte
			for i := 1; i <= directPipelineDepth; i++ {
				keyBytes := tc.makeKey(i)
				noteBytes := []byte(fmt.Sprintf("note-%02d", i))
				batch = appendFrontendFrame(batch, msgBind, bindMsg("", "ins16", tc.formats, [][]byte{keyBytes, noteBytes}, nil))
				batch = appendFrontendFrame(batch, msgExecute, executeMsg("", 0))
				batch = appendFrontendFrame(batch, msgSync, nil)
			}
			c.sendRaw(batch)
			for range directPipelineDepth {
				requireWireOK(t, c.until(msgReadyForQuery))
			}

			if got := probe.maxInFlight.Load(); got != directPipelineDepth {
				t.Fatalf("%s: max concurrent in-flight writes = %d, want %d (false-positive pipeline drains collapsed depth)",
					tc.name, got, directPipelineDepth)
			}
			rows := rowsOf(t, c.query(`SELECT COUNT(*) FROM p16`))
			if len(rows) != 1 || string(rows[0][0]) != "16" {
				t.Fatalf("%s: COUNT(*) = %v, want 16", tc.name, rows)
			}
		})
	}
}

func TestDirectPipelineDuplicateKeySerializesStrictlyInOrder(t *testing.T) {
	binInt64 := func(v int64) []byte {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v))
		return b[:]
	}

	type updateStep struct {
		formats []int16
		idParam []byte
		note    string
	}
	cases := []struct {
		name     string
		ddl      string
		seedSQL  string
		updSQL   string
		idOID    int32
		checkSQL string
		steps    []updateStep
	}{
		{
			name:     "binary_int64_same_key",
			ddl:      `CREATE TABLE dup_items (id BIGINT PRIMARY KEY, note TEXT)`,
			seedSQL:  `INSERT INTO dup_items (id, note) VALUES (1, 'init')`,
			updSQL:   `UPDATE dup_items SET note = $1 WHERE id = $2`,
			idOID:    oidInt8,
			checkSQL: `SELECT note FROM dup_items WHERE id = 1`,
			steps: []updateStep{
				{formats: []int16{formatText, formatBinary}, idParam: binInt64(1), note: "v1"},
				{formats: []int16{formatText, formatBinary}, idParam: binInt64(1), note: "v2"},
				{formats: []int16{formatText, formatBinary}, idParam: binInt64(1), note: "v3"},
			},
		},
		{
			name:     "text_query_number_same_key",
			ddl:      `CREATE TABLE dup_items (id BIGINT PRIMARY KEY, note TEXT)`,
			seedSQL:  `INSERT INTO dup_items (id, note) VALUES (1, 'init')`,
			updSQL:   `UPDATE dup_items SET note = $1 WHERE id = $2`,
			idOID:    oidInt8,
			checkSQL: `SELECT note FROM dup_items WHERE id = 1`,
			steps: []updateStep{
				{formats: nil, idParam: []byte("1"), note: "v1"},
				{formats: nil, idParam: []byte("1"), note: "v2"},
				{formats: nil, idParam: []byte("1"), note: "v3"},
			},
		},
		{
			name:     "cross_format_text_then_binary_same_key",
			ddl:      `CREATE TABLE dup_items (id BIGINT PRIMARY KEY, note TEXT)`,
			seedSQL:  `INSERT INTO dup_items (id, note) VALUES (1, 'init')`,
			updSQL:   `UPDATE dup_items SET note = $1 WHERE id = $2`,
			idOID:    oidInt8,
			checkSQL: `SELECT note FROM dup_items WHERE id = 1`,
			steps: []updateStep{
				{formats: nil, idParam: []byte("1"), note: "v1"},
				{formats: []int16{formatText, formatBinary}, idParam: binInt64(1), note: "v2"},
				{formats: nil, idParam: []byte("1"), note: "v3"},
			},
		},
		{
			name:     "text_string_same_key",
			ddl:      `CREATE TABLE dup_items (id TEXT PRIMARY KEY, note TEXT)`,
			seedSQL:  `INSERT INTO dup_items (id, note) VALUES ('k1', 'init')`,
			updSQL:   `UPDATE dup_items SET note = $1 WHERE id = $2`,
			idOID:    oidText,
			checkSQL: `SELECT note FROM dup_items WHERE id = 'k1'`,
			steps: []updateStep{
				{formats: nil, idParam: []byte("k1"), note: "v1"},
				{formats: nil, idParam: []byte("k1"), note: "v2"},
				{formats: nil, idParam: []byte("k1"), note: "v3"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			base := atomicTestBackend{embeddedBackend{database: testDatabase(t, "items", nil)}}
			probe := newPipelineProbeBackend(base, "UPDATE", 0, 40*time.Millisecond)
			srv, err := NewServerWithBackend(probe, Options{Auth: Trust(), Database: "pipedup"})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Close()

			c := dial(t, srv)
			c.startup(map[string]string{"user": "bob", "database": "pipedup"})
			requireWireOK(t, c.query(tc.ddl))
			requireWireOK(t, c.query(tc.seedSQL))

			c.send(msgParse, parseMsg("upd", tc.updSQL, oidText, tc.idOID))
			c.send(msgSync, nil)
			requireWireOK(t, c.until(msgReadyForQuery))

			var batch []byte
			for _, step := range tc.steps {
				batch = appendFrontendFrame(batch, msgBind, bindMsg("", "upd", step.formats, [][]byte{[]byte(step.note), step.idParam}, nil))
				batch = appendFrontendFrame(batch, msgExecute, executeMsg("", 0))
				batch = appendFrontendFrame(batch, msgSync, nil)
			}
			c.sendRaw(batch)
			for range len(tc.steps) {
				requireWireOK(t, c.until(msgReadyForQuery))
			}

			if got := probe.maxInFlight.Load(); got != 1 {
				t.Fatalf("%s: same-key UPDATEs ran concurrently (maxInFlight=%d, want 1)", tc.name, got)
			}
			rows := rowsOf(t, c.query(tc.checkSQL))
			if len(rows) != 1 || string(rows[0][0]) != `"v3"` {
				t.Fatalf("%s: final note = %v, want [[\"v3\"]]", tc.name, rows)
			}
		})
	}
}

// ---------------------------------------------------------------------------
// Fix #2 Tests: Binary DATE / TIME / TIMESTAMP / TIMESTAMPTZ / NUMERIC
//               wire parity + 0 allocs/op across verifyDataRows & appendDataRow
// ---------------------------------------------------------------------------

func TestBinaryTemporalAndNumericWireParity(t *testing.T) {
	t.Run("date_days_match_time_oracle", func(t *testing.T) {
		dates := []struct {
			input   string
			y, m, d int
			want    int32
		}{
			{"2000-01-01", 2000, 1, 1, 0},
			{"1999-12-31", 1999, 12, 31, -1},
			{"2000-02-29", 2000, 2, 29, 59},
			{"2000-03-01", 2000, 3, 1, 60},
			{"1900-02-28", 1900, 2, 28, -36466},
			{"1900-03-01", 1900, 3, 1, -36465},
			{"1970-01-01", 1970, 1, 1, -10957},
			{"2024-02-29", 2024, 2, 29, 8825},
			{"2026-05-01", 2026, 5, 1, 9617},
			{"0001-01-01", 1, 1, 1, minISODateDays},
			{"9999-12-31", 9999, 12, 31, maxISODateDays},
			{"  2026-05-01  ", 2026, 5, 1, 9617},
			{"2026-05-01T18:45:00Z", 2026, 5, 1, 9617},
			{"2026-05-01T18:45:00+02:00", 2026, 5, 1, 9617},
			{"2026-05-01 18:45:00.123456", 2026, 5, 1, 9617},
		}
		for _, tc := range dates {
			got, ok := pgv3enc.ParsePGDateDays([]byte(tc.input))
			if !ok {
				t.Fatalf("pgv3enc.ParsePGDateDays(%q) failed", tc.input)
			}
			oracleSec := time.Date(tc.y, time.Month(tc.m), tc.d, 0, 0, 0, 0, time.UTC).Unix() - pgEpochUnix
			oracleDays := int32(oracleSec / 86400)
			if oracleSec < 0 && oracleSec%86400 != 0 {
				oracleDays--
			}
			if got != tc.want || got != oracleDays {
				t.Fatalf("pgv3enc.ParsePGDateDays(%q) = %d, want %d (oracle=%d)", tc.input, got, tc.want, oracleDays)
			}
		}
		for _, bad := range []string{"", "not-a-date", "2026-02-29", "1900-02-29", "2026-13-01", "2026-00-10", "2026-05-32"} {
			if _, ok := pgv3enc.ParsePGDateDays([]byte(bad)); ok {
				t.Fatalf("pgv3enc.ParsePGDateDays(%q) unexpectedly succeeded", bad)
			}
		}
	})

	t.Run("time_micros_parity", func(t *testing.T) {
		times := []struct {
			input string
			want  int64
		}{
			{"00:00:00", 0},
			{"00:00:00.000001", 1},
			{"14:30", (14*3600 + 30*60) * 1_000_000},
			{"14:30:15", (14*3600 + 30*60 + 15) * 1_000_000},
			{"14:30:15.5", (14*3600+30*60+15)*1_000_000 + 500_000},
			{"14:30:15.123456", (14*3600+30*60+15)*1_000_000 + 123_456},
			{"14:30:15.123456789", (14*3600+30*60+15)*1_000_000 + 123_456},
			{"  9:05:03  ", (9*3600 + 5*60 + 3) * 1_000_000},
			{"23:59:59.999999", 86_399_999_999},
			{"24:00:00", maxPGTimeMicros},
			{"24:00:00.000000", maxPGTimeMicros},
		}
		for _, tc := range times {
			got, ok := pgv3enc.ParsePGTimeText(pgv3enc.TrimASCIIBytes([]byte(tc.input)))
			if !ok || got != tc.want {
				t.Fatalf("pgv3enc.ParsePGTimeText(%q) = (%d, %v), want (%d, true)", tc.input, got, ok, tc.want)
			}
		}
		for _, bad := range []string{"", "25:00:00", "24:00:01", "12:60:00", "12:00:60", "12:00:00.", "not-a-time"} {
			if _, ok := pgv3enc.ParsePGTimeText(pgv3enc.TrimASCIIBytes([]byte(bad))); ok {
				t.Fatalf("pgv3enc.ParsePGTimeText(%q) unexpectedly succeeded", bad)
			}
		}
	})

	t.Run("timestamp_and_timestamptz_micros_parity", func(t *testing.T) {
		cases := []struct {
			input  string
			withTZ bool
			want   int64
		}{
			{"2000-01-01 00:00:00", false, 0},
			{"2000-01-01T00:00:00Z", true, 0},
			{"1999-12-31 23:59:59.5", false, -500_000},
			{"1999-12-31T23:59:59.999999Z", true, -1},
			{"0001-01-01 00:00:00", false, minISOTimestampMicros},
			{"9999-12-31 23:59:59.999999", false, maxISOTimestampMicros},
			{"2026-05-01", false, pgMicrosOf(time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC))},
			{"2026-05-01 14:30:15.123456", false, pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC))},
			{"2026-05-01T14:30:15.123456789", false, pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC))},
			// TIMESTAMP ignores zone offset; TIMESTAMPTZ normalizes offset to UTC.
			{"2026-05-01 16:30:15.123456+02:00", false, pgMicrosOf(time.Date(2026, 5, 1, 16, 30, 15, 123456000, time.UTC))},
			{"2026-05-01 16:30:15.123456+02:00", true, pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 123456000, time.UTC))},
			{"2026-05-01 09:30:15-05", true, pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 0, time.UTC))},
			{"2026-05-01 09:30:15-0500", true, pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 0, time.UTC))},
			{"2026-05-01 17:00:30+02:30:15", true, pgMicrosOf(time.Date(2026, 5, 1, 14, 30, 15, 0, time.UTC))},
		}
		for _, tc := range cases {
			got, ok := pgv3enc.ParsePGTimestampMicros([]byte(tc.input), tc.withTZ)
			if !ok || got != tc.want {
				t.Fatalf("pgv3enc.ParsePGTimestampMicros(%q, withTZ=%v) = (%d, %v), want (%d, true)",
					tc.input, tc.withTZ, got, ok, tc.want)
			}
		}
	})

	t.Run("numeric_exact_binary_wire_and_edge_cases", func(t *testing.T) {
		exactCases := []struct {
			input string
			want  []byte
		}{
			{"NaN", encodeBinaryNumericRaw(0, 0, pgNumericNaN, 0)},
			{"  nan  ", encodeBinaryNumericRaw(0, 0, pgNumericNaN, 0)},
			{"0", encodeBinaryNumericRaw(0, 0, pgNumericPos, 0)},
			{"-0", encodeBinaryNumericRaw(0, 0, pgNumericPos, 0)},
			{"0.00", encodeBinaryNumericRaw(0, 0, pgNumericPos, 2)},
			{"-0.0000", encodeBinaryNumericRaw(0, 0, pgNumericPos, 4)},
			{"0e-5", encodeBinaryNumericRaw(0, 0, pgNumericPos, 5)},
			{"0.00e5", encodeBinaryNumericRaw(0, 0, pgNumericPos, 0)},
			{"12345.67", encodeBinaryNumericRaw(3, 1, pgNumericPos, 2, 1, 2345, 6700)},
			{"-12345.67", encodeBinaryNumericRaw(3, 1, pgNumericNeg, 2, 1, 2345, 6700)},
			{"+00012345.6700", encodeBinaryNumericRaw(3, 1, pgNumericPos, 4, 1, 2345, 6700)},
			{"-0.000500", encodeBinaryNumericRaw(1, -1, pgNumericNeg, 6, 5)},
			{"0.0000050", encodeBinaryNumericRaw(1, -2, pgNumericPos, 7, 500)},
			{".5", encodeBinaryNumericRaw(1, -1, pgNumericPos, 1, 5000)},
			{"5.", encodeBinaryNumericRaw(1, 0, pgNumericPos, 0, 5)},
			{".5e2", encodeBinaryNumericRaw(1, 0, pgNumericPos, 0, 50)},
			{"1.25e6", encodeBinaryNumericRaw(1, 1, pgNumericPos, 0, 125)},
			{"1.25e1", encodeBinaryNumericRaw(2, 0, pgNumericPos, 1, 12, 5000)},
			{"5e-3", encodeBinaryNumericRaw(1, -1, pgNumericPos, 3, 50)},
			{"1230000000000", encodeBinaryNumericRaw(2, 3, pgNumericPos, 0, 1, 2300)},
			{"100000000.00000001", encodeBinaryNumericRaw(5, 2, pgNumericPos, 8, 1, 0, 0, 0, 1)},
			{"1e131068", encodeBinaryNumericRaw(1, 32767, pgNumericPos, 0, 1)},
			{"1e-16383", encodeBinaryNumericRaw(1, -4096, pgNumericPos, 16383, 10)},
		}
		for _, tc := range exactCases {
			gotBytes, err := pgv3enc.AppendNumericBinary(nil, []byte(tc.input))
			if err != nil {
				t.Fatalf("pgv3enc.AppendNumericBinary([]byte(%q)): %v", tc.input, err)
			}
			gotStr, err := pgv3enc.AppendNumericBinary(nil, tc.input)
			if err != nil {
				t.Fatalf("pgv3enc.AppendNumericBinary(string(%q)): %v", tc.input, err)
			}
			if !bytes.Equal(gotBytes, tc.want) {
				t.Fatalf("pgv3enc.AppendNumericBinary(%q) = %x, want %x", tc.input, gotBytes, tc.want)
			}
			if !bytes.Equal(gotStr, tc.want) {
				t.Fatalf("appendPGNumericBinary string(%q) = %x, want %x", tc.input, gotStr, tc.want)
			}
			spec, err := pgv3enc.ParseNumericSpec([]byte(tc.input))
			if err != nil || spec.WireLen() != len(gotBytes) {
				t.Fatalf("pgv3enc.ParseNumericSpec(%q).WireLen() = %d (err=%v), want %d", tc.input, spec.WireLen(), err, len(gotBytes))
			}
		}

		// Huge >128-digit numerics (200 int digits + 200 frac digits, negative, uneven alignment, max dscale).
		hugeCases := []string{
			strings.Repeat("9", 200) + "." + strings.Repeat("8", 200),
			"-" + strings.Repeat("1234567890", 16) + "." + strings.Repeat("0987654321", 16),
			"1" + strings.Repeat("0", 180) + "." + strings.Repeat("0", 180) + "7",
			"0." + strings.Repeat("0", 200) + "123456789",
			strings.Repeat("7", 131) + "." + strings.Repeat("3", 137),
			"-" + strings.Repeat("4", 129) + "." + strings.Repeat("6", 133) + "000",
			"0." + strings.Repeat("0", 16382) + "1",
		}
		for _, want := range hugeCases {
			wire, err := pgv3enc.AppendNumericBinary(nil, []byte(want))
			if err != nil {
				t.Fatalf("pgv3enc.AppendNumericBinary(huge len=%d): %v", len(want), err)
			}
			spec, err := pgv3enc.ParseNumericSpec([]byte(want))
			if err != nil || spec.WireLen() != len(wire) {
				t.Fatalf("huge wireLen=%d != len(wire)=%d (err=%v)", spec.WireLen(), len(wire), err)
			}
			roundTrip, err := appendDecodedBinaryNumeric(nil, wire)
			if err != nil {
				t.Fatalf("appendDecodedBinaryNumeric(huge len=%d): %v", len(want), err)
			}
			if string(roundTrip) != want {
				t.Fatalf("huge numeric round-trip mismatch: got len=%d, want len=%d", len(roundTrip), len(want))
			}
		}

		// Invalid / out-of-range numerics must fail cleanly without panic or huge alloc.
		badCases := []string{
			"", "   ", ".", "+", "-", "+.", "-.", "1.2.3", "e5", ".e5",
			"1e", "1e+", "1e-", "1e1.5", "1e 5", "12a", "Infinity", "-Infinity",
			"+NaN", "-NaN", "NaN1",
			"1e99999999999999999999999",
			"1e131072", // weight = 32768 > MaxInt16
			"1e-16384", // dscale = 16384 > pgNumericMaxDScale
			"0e-20000", // dscale = 20000 > pgNumericMaxDScale
		}
		for _, bad := range badCases {
			if _, err := pgv3enc.AppendNumericBinary(nil, []byte(bad)); err == nil {
				t.Fatalf("pgv3enc.AppendNumericBinary(%q) unexpectedly succeeded", bad)
			}
		}
	})
}

func TestBinaryTypedDataRowZeroAlloc(t *testing.T) {
	hugeNum := strings.Repeat("1234567890", 15) + "." + strings.Repeat("9876543210", 15) // 300 digits
	doc := fmt.Sprintf(`{
		"d":"2026-05-01",
		"d_rfc":"2026-05-01T18:45:00Z",
		"tm":"14:30:15.123456",
		"tm_short":"14:30",
		"tm_24":"24:00:00",
		"ts":"2026-05-01 14:30:15.123456",
		"ts_t":"2026-05-01T14:30:15.5",
		"tstz":"2026-05-01T14:30:15.123456Z",
		"tstz_off":"2026-05-01 16:30:15.123456+02:00",
		"tstz_short":"2026-05-01 09:30:15-05",
		"num":12345.67,
		"num_neg":"-0.000500",
		"num_zero":"0.00",
		"num_sci":"1.25e6",
		"num_nan":"NaN",
		"num_38":"-999999999999999999999999999999.12345678",
		"num_huge":%q,
		"u":"550e8400-e29b-41d4-a716-446655440000",
		"bhex":"\\xdeadbeef"
	}`, hugeNum)

	db := testDatabase(t, "items", []string{doc})
	sess, err := db.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer sess.Close()

	stmt, err := sess.Prepare(context.Background(),
		`SELECT d, d_rfc, tm, tm_short, tm_24, ts, ts_t, tstz, tstz_off, tstz_short, num, num_neg, num_zero, num_sci, num_nan, num_38, num_huge, u, bhex FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()

	var rc sqldriver.Cursor
	if err := stmt.QueryInto(context.Background(), nil, &rc); err != nil {
		t.Fatal(err)
	}
	defer rc.Close()

	cols := []column{
		{name: "d", typ: typeDate},
		{name: "d_rfc", typ: typeDate},
		{name: "tm", typ: typeTime},
		{name: "tm_short", typ: typeTime},
		{name: "tm_24", typ: typeTime},
		{name: "ts", typ: typeTimestamp},
		{name: "ts_t", typ: typeTimestamp},
		{name: "tstz", typ: typeTimestamptz},
		{name: "tstz_off", typ: typeTimestamptz},
		{name: "tstz_short", typ: typeTimestamptz},
		{name: "num", typ: typeNumeric},
		{name: "num_neg", typ: typeNumeric},
		{name: "num_zero", typ: typeNumeric},
		{name: "num_sci", typ: typeNumeric},
		{name: "num_nan", typ: typeNumeric},
		{name: "num_38", typ: typeNumeric},
		{name: "num_huge", typ: typeNumeric},
		{name: "u", typ: typeUUID},
		{name: "bhex", typ: typeBytea},
	}
	formats := []int16{formatBinary}

	cur := rc.Snapshot()
	if !cur.Next() {
		t.Fatal("expected 1 row")
	}
	cells := make([]query.Cell, len(cols))
	for i := range cols {
		cells[i] = cur.Cell(i)
	}

	// Verify verifyDataRows allocates 0 across all 19 binary typed columns.
	if err := verifyDataRows(rc.Snapshot(), cols, formats); err != nil {
		t.Fatalf("verifyDataRows: %v", err)
	}
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(100, func() {
			if err := verifyDataRows(rc.Snapshot(), cols, formats); err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("verifyDataRows (binary typed cols) allocated %.2f times, want 0", allocs)
		}
	}

	// Verify appendDataRow and writeDataRow allocate 0 across all 19 binary typed columns
	// (including the 300-digit numeric!).
	dst := make([]byte, 0, 2048)
	var encErr error
	dst, encErr = appendDataRow(dst[:0], cells, cols, formats)
	if encErr != nil {
		t.Fatalf("appendDataRow: %v", encErr)
	}
	if fields := decodeSingleDataRowFrame(t, dst); len(fields) != len(cols) {
		t.Fatalf("encoded %d fields, want %d", len(fields), len(cols))
	}
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(100, func() {
			var err error
			dst, err = appendDataRow(dst[:0], cells, cols, formats)
			if err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("appendDataRow (binary typed cols) allocated %.2f times, want 0", allocs)
		}
	}

	w := newWriter(io.Discard, 1<<20)
	if err := w.writeDataRow(cells, cols, formats); err != nil {
		t.Fatalf("warm writeDataRow: %v", err)
	}
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(100, func() {
			if err := w.writeDataRow(cells, cols, formats); err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("writeDataRow (binary typed cols) allocated %.2f times, want 0", allocs)
		}
	}

	// Close first cursor before opening a second cursor on the same SQL session.
	_ = rc.Close()

	// Also verify computed numeric cell (cell.Payload() == nil, e.g. COUNT(*)) allocates 0!
	cntStmt, err := sess.Prepare(context.Background(), `SELECT COUNT(*) FROM items`)
	if err != nil {
		t.Fatal(err)
	}
	defer cntStmt.Close()
	var cntRC sqldriver.Cursor
	if err := cntStmt.QueryInto(context.Background(), nil, &cntRC); err != nil {
		t.Fatal(err)
	}
	defer cntRC.Close()
	cntCols := []column{{name: "cnt", typ: typeNumeric}}
	cntCur := cntRC.Snapshot()
	if !cntCur.Next() {
		t.Fatal("expected COUNT(*) row")
	}
	cntCells := []query.Cell{cntCur.Cell(0)}
	if cntCells[0].Payload() != nil {
		t.Fatalf("expected computed COUNT(*) cell to have nil Payload(), got %q", cntCells[0].Payload())
	}
	if !raceDetectorEnabled() {
		if allocs := testing.AllocsPerRun(100, func() {
			if err := verifyDataRows(cntRC.Snapshot(), cntCols, formats); err != nil {
				panic(err)
			}
			var err error
			dst, err = appendDataRow(dst[:0], cntCells, cntCols, formats)
			if err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("computed numeric verifyDataRows+appendDataRow allocated %.2f times, want 0", allocs)
		}
	}
}

// ---------------------------------------------------------------------------
// Benchmarks
// ---------------------------------------------------------------------------

func BenchmarkDirectPipelineResolveKey(b *testing.B) {
	spec := analyzeDirectPipelineSpec(`INSERT INTO items (id, note) VALUES (?, ?)`)
	sEmpty := &session{}
	sDepth15 := &session{sessionPipeline: sessionPipeline{directPending: make([]pendingDirectExec, 0, directPipelineDepth)}}
	for i := 1; i < directPipelineDepth; i++ {
		sDepth15.directPending = append(sDepth15.directPending, pendingDirectExec{
			kind:           pendingDirectExecResult,
			conflictTable:  spec.table,
			conflictKind:   sqlast.KindInsert,
			conflictKeyCol: spec.keyCol,
			conflictKey:    directPipelineKey{kind: directPipelineKeyKindInt64, i64: int64(i)},
			conflictHasKey: true,
		})
	}

	var intSlot, numSlot, strSlot, fltSlot, boolSlot boundValueSlot
	intSlot.integer = 999
	numSlot.number = "999"
	strSlot.text = "key-0999"
	fltSlot.floating = 99.5
	boolSlot.boolean = true
	note := "payload"

	cases := []struct {
		name string
		sess *session
		args []any
	}{
		{name: "ptr_int64", sess: sEmpty, args: []any{&intSlot.integer, &note}},
		{name: "ptr_query_number", sess: sEmpty, args: []any{&numSlot.number, &note}},
		{name: "ptr_string", sess: sEmpty, args: []any{&strSlot.text, &note}},
		{name: "ptr_float64", sess: sEmpty, args: []any{&fltSlot.floating, &note}},
		{name: "ptr_bool", sess: sEmpty, args: []any{&boolSlot.boolean, &note}},
		{name: "val_int64", sess: sEmpty, args: []any{int64(999), "payload"}},
		{name: "val_string", sess: sEmpty, args: []any{"key-0999", "payload"}},
		{name: "depth15_ptr_int64", sess: sDepth15, args: []any{&intSlot.integer, &note}},
		{name: "depth15_ptr_query_number", sess: sDepth15, args: []any{&numSlot.number, &note}},
		{name: "depth15_ptr_string", sess: sDepth15, args: []any{&strSlot.text, &note}},
	}

	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				k, ok := resolveDirectPipelineKey(spec, tc.args)
				if !ok {
					b.Fatal("expected key")
				}
				_ = tc.sess.directPipelineConflicts(spec, k, ok)
			}
		})
	}
}

type benchPipelineLatencyBackend struct {
	Backend
	delay       time.Duration
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func (b *benchPipelineLatencyBackend) NewSession(ctx context.Context, id SessionIdentity) (BackendSession, error) {
	sess, err := b.Backend.NewSession(ctx, id)
	if err != nil {
		return nil, err
	}
	return &benchPipelineLatencySession{BackendSession: sess, parent: b}, nil
}

type benchPipelineLatencySession struct {
	BackendSession
	parent *benchPipelineLatencyBackend
}

func (s *benchPipelineLatencySession) DirectAutocommit() bool { return true }

func (s *benchPipelineLatencySession) Prepare(ctx context.Context, text string) (BackendStatement, error) {
	st, err := s.BackendSession.Prepare(ctx, text)
	if err != nil {
		return nil, err
	}
	return &benchPipelineLatencyStmt{BackendStatement: st, parent: s.parent}, nil
}

type benchPipelineLatencyStmt struct {
	BackendStatement
	parent *benchPipelineLatencyBackend
}

func (st *benchPipelineLatencyStmt) Exec(ctx context.Context, args []any) (sqldriver.Result, error) {
	cur := st.parent.inFlight.Add(1)
	for {
		prev := st.parent.maxInFlight.Load()
		if cur <= prev || st.parent.maxInFlight.CompareAndSwap(prev, cur) {
			break
		}
	}
	if st.parent.delay > 0 {
		time.Sleep(st.parent.delay)
	}
	res, err := st.BackendStatement.Exec(ctx, args)
	st.parent.inFlight.Add(-1)
	return res, err
}

type benchPipeClient struct {
	tb      testing.TB
	conn    net.Conn
	br      *bufio.Reader
	outbox  chan []byte
	bodyBuf []byte
}

func dialBenchPipe(tb testing.TB, srv *Server) *benchPipeClient {
	tb.Helper()
	client, server := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		srv.ServeConn(server)
	}()
	c := &benchPipeClient{
		tb:     tb,
		conn:   client,
		br:     bufio.NewReaderSize(client, 64<<10),
		outbox: make(chan []byte, 16),
	}
	go func() {
		for data := range c.outbox {
			_, _ = client.Write(data)
		}
	}()
	tb.Cleanup(func() {
		close(c.outbox)
		_ = client.Close()
		<-done
	})
	return c
}

func (c *benchPipeClient) startup(params map[string]string) {
	c.tb.Helper()
	body := binary.BigEndian.AppendUint32(nil, protocolVersion30)
	for k, v := range params {
		body = append(body, k...)
		body = append(body, 0)
		body = append(body, v...)
		body = append(body, 0)
	}
	body = append(body, 0)
	pkt := binary.BigEndian.AppendUint32(nil, uint32(len(body)+4))
	pkt = append(pkt, body...)
	c.outbox <- pkt
	c.drainUntilReady()
}

func (c *benchPipeClient) send(tag byte, body []byte) {
	frame := make([]byte, 0, 5+len(body))
	frame = append(frame, tag)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(body)+4))
	frame = append(frame, body...)
	c.outbox <- frame
}

func (c *benchPipeClient) sendRaw(raw []byte) {
	c.outbox <- raw
}

func (c *benchPipeClient) drainUntilReady() {
	c.tb.Helper()
	var head [5]byte
	for {
		if _, err := io.ReadFull(c.br, head[:]); err != nil {
			c.tb.Fatalf("read header: %v", err)
		}
		size := int(binary.BigEndian.Uint32(head[1:])) - 4
		if cap(c.bodyBuf) < size {
			c.bodyBuf = make([]byte, size)
		}
		body := c.bodyBuf[:size]
		if _, err := io.ReadFull(c.br, body); err != nil {
			c.tb.Fatalf("read body: %v", err)
		}
		if head[0] == msgErrorResponse {
			c.tb.Fatalf("server error: %s", formatError(body))
		}
		if head[0] == msgReadyForQuery {
			return
		}
	}
}

func buildPipelinedWriteBatch(dst []byte, stmtName string, startID, count int, binaryID bool) []byte {
	dst = dst[:0]
	var idBuf [24]byte
	for i := range count {
		id := startID + i
		var paramFormats []int16
		var idParam []byte
		if binaryID {
			paramFormats = []int16{formatBinary, formatText}
			binary.BigEndian.PutUint64(idBuf[:8], uint64(id))
			idParam = idBuf[:8]
		} else {
			idParam = strconv.AppendInt(idBuf[:0], int64(id), 10)
		}
		bindBody := bindMsg("", stmtName, paramFormats, [][]byte{idParam, []byte("val")}, nil)
		execBody := executeMsg("", 0)
		dst = appendFrontendFrame(dst, msgBind, bindBody)
		dst = appendFrontendFrame(dst, msgExecute, execBody)
		dst = appendFrontendFrame(dst, msgSync, nil)
	}
	return dst
}

func appendFrontendFrame(dst []byte, tag byte, body []byte) []byte {
	dst = append(dst, tag)
	dst = binary.BigEndian.AppendUint32(dst, uint32(len(body)+4))
	return append(dst, body...)
}

func BenchmarkDirectPipeline16DeepWrites(b *testing.B) {
	for _, tc := range []struct {
		name     string
		delay    time.Duration
		binaryID bool
	}{
		{name: "inmemory_text_id", delay: 0, binaryID: false},
		{name: "inmemory_binary_id", delay: 0, binaryID: true},
		{name: "latency_500us_binary_id", delay: 500 * time.Microsecond, binaryID: true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			base := atomicTestBackend{embeddedBackend{database: testDatabase(b, "items", nil)}}
			backend := &benchPipelineLatencyBackend{Backend: base, delay: tc.delay}
			srv, err := NewServerWithBackend(backend, Options{Auth: Trust(), Database: "benchpipe"})
			if err != nil {
				b.Fatal(err)
			}
			defer srv.Close()

			c := dialBenchPipe(b, srv)
			c.startup(map[string]string{"user": "bob", "database": "benchpipe"})
			c.send(msgQuery, append([]byte(`CREATE TABLE bench_pipe (id BIGINT PRIMARY KEY, note TEXT)`), 0))
			c.drainUntilReady()

			for id := 1; id <= directPipelineDepth; id++ {
				c.send(msgQuery, append([]byte(fmt.Sprintf(`INSERT INTO bench_pipe (id, note) VALUES (%d, 'init')`, id)), 0))
				c.drainUntilReady()
			}
			c.send(msgParse, parseMsg("upd", `UPDATE bench_pipe SET note = $2 WHERE id = $1`, oidInt8, oidText))
			c.send(msgSync, nil)
			c.drainUntilReady()

			batch := buildPipelinedWriteBatch(nil, "upd", 1, directPipelineDepth, tc.binaryID)
			c.sendRaw(batch)
			for range directPipelineDepth {
				c.drainUntilReady()
			}
			backend.maxInFlight.Store(0)

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				c.sendRaw(batch)
				for range directPipelineDepth {
					c.drainUntilReady()
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(backend.maxInFlight.Load()), "max_depth")
		})
	}
}

func BenchmarkBinaryTypedDataRow(b *testing.B) {
	cells, _ := querySingleRowCells(b,
		[]string{`{
			"d":"2026-05-01",
			"tm":"14:30:15.123456",
			"ts":"2026-05-01 14:30:15.123456",
			"tstz":"2026-05-01T14:30:15.123456Z",
			"num":12345.67
		}`},
		`SELECT d, tm, ts, tstz, num FROM items`,
	)
	cols := []column{
		{name: "d", typ: typeDate},
		{name: "tm", typ: typeTime},
		{name: "ts", typ: typeTimestamp},
		{name: "tstz", typ: typeTimestamptz},
		{name: "num", typ: typeNumeric},
	}
	formats := []int16{formatBinary}

	for i, col := range cols {
		singleCell := cells[i : i+1]
		singleCol := cols[i : i+1]
		b.Run("appendDataRow/"+col.name, func(b *testing.B) {
			dst := make([]byte, 0, 256)
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				var err error
				dst, err = appendDataRow(dst[:0], singleCell, singleCol, formats)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	b.Run("all_5_cols/appendDataRow", func(b *testing.B) {
		dst := make([]byte, 0, 256)
		b.ReportAllocs()
		for n := 0; n < b.N; n++ {
			var err error
			dst, err = appendDataRow(dst[:0], cells, cols, formats)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("all_5_cols/verifyDataRows+row", func(b *testing.B) {
		db := testDatabase(b, "items", []string{`{
			"d":"2026-05-01",
			"tm":"14:30:15.123456",
			"ts":"2026-05-01 14:30:15.123456",
			"tstz":"2026-05-01T14:30:15.123456Z",
			"num":12345.67
		}`})
		sess, err := db.NewSession(context.Background())
		if err != nil {
			b.Fatal(err)
		}
		defer sess.Close()
		stmt, err := sess.Prepare(context.Background(), `SELECT d, tm, ts, tstz, num FROM items`)
		if err != nil {
			b.Fatal(err)
		}
		defer stmt.Close()
		var rc sqldriver.Cursor
		if err := stmt.QueryInto(context.Background(), nil, &rc); err != nil {
			b.Fatal(err)
		}
		defer rc.Close()

		w := newWriter(io.Discard, 1<<20)
		rowCells := make([]query.Cell, len(cols))

		b.ReportAllocs()
		b.ResetTimer()
		for n := 0; n < b.N; n++ {
			if err := verifyDataRows(rc.Snapshot(), cols, formats); err != nil {
				b.Fatal(err)
			}
			cur := rc.Snapshot()
			for cur.Next() {
				for i := range cols {
					rowCells[i] = cur.Cell(i)
				}
				if err := w.writeDataRow(rowCells, cols, formats); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}

func BenchmarkNumericBinary(b *testing.B) {
	huge200 := strings.Repeat("1234567890", 10) + "." + strings.Repeat("9876543210", 10)
	cases := []struct {
		name string
		raw  []byte
	}{
		{name: "simple_decimal", raw: []byte("12345.67")},
		{name: "neg_small_frac", raw: []byte("-0.000500")},
		{name: "scientific", raw: []byte("1.25e6")},
		{name: "zero_scaled", raw: []byte("0.00")},
		{name: "nan", raw: []byte("NaN")},
		{name: "precision_38", raw: []byte("-999999999999999999999999999999.12345678")},
		{name: "huge_200_digits", raw: []byte(huge200)},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			dst := make([]byte, 0, 256)
			b.ReportAllocs()
			for n := 0; n < b.N; n++ {
				var err error
				dst, err = pgv3enc.AppendNumericBinary(dst[:0], tc.raw)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
