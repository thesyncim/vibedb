package pgwire

import (
	"strconv"
	"strings"
	"testing"
)

func TestClosePortalsOfNamedAndUnnamed(t *testing.T) {
	var s session
	var stmts [2]prepared
	s.portals.set("", &portal{stmt: &stmts[0], retainedBytes: 1})
	s.portalBytes++
	if s.portals.named != nil {
		t.Fatal("unnamed portal allocated a name table")
	}
	const count = 64
	for i := range count {
		name := strconv.Itoa(i)
		s.portals.set(name, &portal{name: name, stmt: &stmts[i%2], retainedBytes: 1})
		s.portalBytes++
	}
	s.closePortalsOf(&stmts[0])
	if s.portals.unnamed != nil || s.portals.namedLen() != count/2 || s.portalBytes != count/2 {
		t.Fatalf("after closing first statement: %d named, %d bytes", s.portals.namedLen(), s.portalBytes)
	}
	for i := range count {
		p, ok := s.portals.get(strconv.Itoa(i))
		if ok != (i%2 == 1) || ok && p.stmt != &stmts[1] {
			t.Fatalf("unexpected portal %d after close", i)
		}
	}
	s.closePortalsOf(&stmts[1])
	if s.portals.namedLen() != 0 || s.portalBytes != 0 {
		t.Fatal("closing last statement left portals behind")
	}
}

func TestNamedProtocolObjectZeroAlloc(t *testing.T) {
	var objects protocolObjects[prepared]
	stmt := &prepared{name: "FindByID"}
	objects.set(stmt.name, stmt)
	key := []byte(stmt.name)
	if n := testing.AllocsPerRun(100, func() {
		if got, ok := objects.getBytes(key); !ok || got != stmt {
			t.Fatal("missing named statement")
		}
		if _, ok := objects.get("findbyid"); ok {
			t.Fatal("statement names must be case-sensitive")
		}
		objects.delete(stmt.name)
		objects.set(stmt.name, stmt)
	}); n != 0 {
		t.Fatalf("named statement lookup and replacement allocated %v times", n)
	}
}

func TestMixedCaseOptionsZeroAlloc(t *testing.T) {
	if n := testing.AllocsPerRun(100, func() {
		if on, ok := parseBoolSetting("TrU"); !ok || !on {
			t.Fatal("boolean prefix was rejected")
		}
		s := newScanner("FoRmAt CsV", nil)
		var cmd copyCommand
		var delimiter, null, escape bool
		if err := s.parseCopyOption(&cmd, &delimiter, &null, &escape); err != nil || cmd.format != copyFormatCSV {
			t.Fatalf("mixed-case COPY format: %v", err)
		}
	}); n != 0 {
		t.Fatalf("option parsing allocated %v times", n)
	}
}

func TestProtocolObjectDropsLargeKeyArena(t *testing.T) {
	var objects protocolObjects[prepared]
	stmt := &prepared{name: strings.Repeat("X", retainedBuffer+1)}
	objects.set(stmt.name, stmt)
	objects.delete(stmt.name)
	if objects.named != nil {
		t.Fatal("last deletion retained a large key arena")
	}
	objects.set(stmt.name, stmt)
	objects.resetNamed()
	if objects.named != nil {
		t.Fatal("reset retained a large key arena")
	}
}
