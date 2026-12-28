package sql

import (
	"errors"
	"reflect"
	"strings"
	"testing"
	"unsafe"
)

func TestParserReadPreparationRetainedBytesCountsGrowth(t *testing.T) {
	var parser Parser
	var tree SelectStmt
	if err := parser.Parse(&tree, `SELECT id FROM docs WHERE id = ?`); err != nil {
		t.Fatalf("Parse: %v", err)
	}
	small, ok := parser.ReadPreparationRetainedBytes()
	if !ok {
		t.Fatal("ordinary direct parser shape declined")
	}
	if small < int64(unsafe.Sizeof(parser)) {
		t.Fatalf("retained bytes = %d, parser object = %d", small, unsafe.Sizeof(parser))
	}

	longName := strings.Repeat("x", 1200)
	if err := parser.Parse(&tree, `SELECT `+longName+` FROM docs WHERE `+longName+` = ?`); err == nil {
		// The long identifier is intentionally not a valid physical schema name
		// for lowering, but the parser itself must retain it when the syntax is
		// valid. The parser accepts it as a field name.
	} else {
		t.Fatalf("Parse(long identifier): %v", err)
	}
	large, ok := parser.ReadPreparationRetainedBytes()
	if !ok {
		t.Fatal("long direct parser shape declined")
	}
	if large <= small {
		t.Fatalf("long parse retained bytes = %d, warm small parse = %d", large, small)
	}

	parser.Release()
	if got, ok := parser.ReadPreparationRetainedBytes(); !ok || got != int64(unsafe.Sizeof(parser)) {
		t.Fatalf("released parser retained bytes = (%d, %v), want parser object only", got, ok)
	}
}

func TestParserReadPreparationCountsEveryDirectSliceCapacity(t *testing.T) {
	// Inventory the struct independently of the accountant's field list, so
	// future retained slice fields cannot silently disappear from the charge.
	for _, field := range reflect.VisibleFields(reflect.TypeFor[Parser]()) {
		if field.Type.Kind() != reflect.Slice {
			continue
		}
		var parser Parser
		v, err := reflect.ValueOf(&parser).Elem().FieldByIndexErr(field.Index)
		if err != nil { // An optional state is absent from a direct read.
			continue
		}
		t.Run(field.Name, func(t *testing.T) {
			owned := reflect.MakeSlice(v.Type(), 0, 3)
			reflect.NewAt(v.Type(), unsafe.Pointer(v.UnsafeAddr())).Elem().Set(owned)
			got, ok := parser.ReadPreparationRetainedBytes()
			want := int64(unsafe.Sizeof(parser)) + int64(3*v.Type().Elem().Size())
			if !ok || got != want {
				t.Fatalf("retained=%d/%v want=%d", got, ok, want)
			}
		})
	}
}

func TestParserReadPreparationClearsCanceledRequest(t *testing.T) {
	var parser Parser
	canceled := errors.New("request canceled")
	parser.SetCancellationCheck(func() error { return canceled })
	var tree SelectStmt
	if err := parser.Parse(&tree, `SELECT id FROM docs WHERE id = ?`); !errors.Is(err, canceled) {
		t.Fatalf("parse error=%v", err)
	}
	parser.SetCancellationCheck(nil)
	if parser.cancel != nil || parser.lx.cancel != nil || parser.lx.cancelErr != nil {
		t.Fatal("canceled request remained reachable")
	}
	if err := parser.Parse(&tree, `SELECT id FROM docs WHERE id = ?`); err != nil {
		t.Fatal(err)
	}
	if _, ok := parser.ReadPreparationRetainedBytes(); !ok {
		t.Fatal("fresh parse after cancellation declined")
	}
	if readReuseProduct(-1, 8) >= 0 {
		t.Fatal("negative capacity accepted")
	}
	if readReuseAdd(1<<63-1, 1) >= 0 {
		t.Fatal("overflowing total accepted")
	}
}

func TestParserReadPreparationRetainedBytesDeclinesUnownedState(t *testing.T) {
	var canceled Parser
	canceled.SetCancellationCheck(func() error { return nil })
	var tree SelectStmt
	if err := canceled.Parse(&tree, `SELECT id FROM docs WHERE id = ?`); err != nil {
		t.Fatalf("Parse(cancellation hook): %v", err)
	}
	if got, ok := canceled.ReadPreparationRetainedBytes(); ok || got != 0 {
		t.Fatalf("cancellation parser retained bytes = (%d, %v), want (0, false)", got, ok)
	}
	canceled.SetCancellationCheck(nil)
	if got, ok := canceled.ReadPreparationRetainedBytes(); !ok || got <= int64(unsafe.Sizeof(canceled)) {
		t.Fatalf("cleared cancellation parser retained bytes = (%d, %v), want retained arenas", got, ok)
	}

	var scalar Parser
	if err := scalar.Parse(&tree, `SELECT id + 1 FROM docs WHERE id = ?`); err != nil {
		t.Fatalf("Parse(scalar): %v", err)
	}
	if got, ok := scalar.ReadPreparationRetainedBytes(); ok || got != 0 {
		t.Fatalf("scalar parser retained bytes = (%d, %v), want (0, false)", got, ok)
	}
}

func TestSessionReadScalarBudget(t *testing.T) {
	var p Parser
	var tree SelectStmt
	if err := p.Parse(&tree, "SELECT id FROM posts WHERE title ==> ? ORDER BY SCORE() DESC LIMIT 1"); err != nil {
		t.Fatal(err)
	}
	if _, ok := p.ReadPreparationRetainedBytes(); ok {
		t.Fatal("replicated parser should decline scalar state")
	}
	before, ok := p.SessionReadRetainedBytes()
	if !ok || before < int64(unsafe.Sizeof(p))+int64(unsafe.Sizeof(*p.scalar)) {
		t.Fatal(before, ok)
	}
	p.scalar.arguments = make([]*ScalarExpr, 0, 100)
	after, ok := p.SessionReadRetainedBytes()
	if !ok || after-before != 100*int64(unsafe.Sizeof((*ScalarExpr)(nil))) {
		t.Fatal(before, after, ok)
	}
	p.SetCancellationCheck(func() error { return nil })
	if _, ok := p.SessionReadRetainedBytes(); ok {
		t.Fatal("retained cancellation callback")
	}
}

func TestParserResetForReuseZeroAlloc(t *testing.T) {
	var p Parser
	var stmt SelectStmt
	const budget = 256 << 10
	query := "SELECT ID, name FROM docs WHERE id = ?"
	p.SetCancellationCheck(func() error { return nil })
	p.funcResolver = func(string) bool { return false }
	if err := p.Parse(&stmt, query); err != nil {
		t.Fatal(err)
	}
	p.cteNameScratch = []string{"borrowed"}
	p.cteNameScratch = p.cteNameScratch[:0]
	if !p.ResetForReuse(budget) || p.start == nil {
		t.Fatal("discarded ordinary parser storage")
	}
	if p.lx.src != "" || p.out != nil || p.cancel != nil || p.lx.cancel != nil || p.funcResolver != nil ||
		p.cteNameScratch[:1][0] != "" || !reflect.ValueOf(p.start.columns).IsZero() {
		t.Fatal("parser retained caller data or pointers in unused scratch")
	}
	if n := testing.AllocsPerRun(100, func() {
		if err := p.Parse(&stmt, query); err != nil || !p.ResetForReuse(budget) {
			t.Fatalf("warm parser reuse failed: %v", err)
		}
	}); n != 0 {
		t.Fatalf("warm parse and reset allocated %v times", n)
	}
	p.tmp = make([]byte, 0, budget)
	if p.ResetForReuse(budget) || !reflect.ValueOf(p).IsZero() {
		t.Fatal("oversized parser storage survived release")
	}
}
