// Package settings is the typed registry of run-time settings and the
// catalog of their persisted defaults.
//
// # Model
//
// The model is PostgreSQL's grand unified configuration (GUC). A [Setting] has
// a type, an optional unit, bounds and a [Context] that says who may change it
// and when. A value can come from several layers. Each layer has a [Source],
// and a higher source replaces a lower one:
//
//	default < ALTER SYSTEM < server flag < ALTER ROLE ALL SET
//	        < ALTER DATABASE SET < ALTER ROLE SET
//	        < ALTER ROLE ... IN DATABASE SET < startup packet
//	        < SET < SET LOCAL
//
// ALTER SYSTEM ranks below a server flag, as postgresql.auto.conf ranks below
// the command line in PostgreSQL: an operator who starts one gateway with a
// flag overrides the cluster default on that gateway only.
//
// # Limits
//
// A setting flagged [FlagLimit] is an operator limit. Its default is always
// unlimited (zero or -1, the value PostgreSQL uses for the same setting), so
// the engine has no built-in cap. Limits that a governed role must not lift
// for itself use [ContextSuperuser] (only a superuser may SET them) or
// [ContextSuperuserBackend] (fixed at connection start from the catalog).
//
// # Cost
//
// The registry is read when a value is parsed: at SET, ALTER ... SET and
// session start. Enforcement sites never consult it; they read typed fields
// resolved once per session, so an unset limit costs one predictable branch.
package settings

import (
	"math"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Kind is the type of a setting's value.
type Kind uint8

const (
	KindBool Kind = iota + 1
	KindInt
	KindReal
	KindString
	KindEnum
)

// String returns the pg_settings.vartype spelling.
func (k Kind) String() string {
	switch k {
	case KindBool:
		return "bool"
	case KindInt:
		return "integer"
	case KindReal:
		return "real"
	case KindEnum:
		return "enum"
	}
	return "string"
}

// Unit is the base unit an integer setting is stored in. A value written with
// another unit of the same dimension is converted on input.
type Unit uint8

const (
	UnitNone Unit = iota
	UnitMillisecond
	UnitSecond
	UnitByte
	UnitKilobyte
)

// String returns the pg_settings.unit spelling, or "" for none.
func (u Unit) String() string {
	switch u {
	case UnitMillisecond:
		return "ms"
	case UnitSecond:
		return "s"
	case UnitByte:
		return "B"
	case UnitKilobyte:
		return "kB"
	}
	return ""
}

func (u Unit) isTime() bool   { return u == UnitMillisecond || u == UnitSecond }
func (u Unit) isMemory() bool { return u == UnitByte || u == UnitKilobyte }

// Context says when a setting may change and who may change it. The order
// matches PostgreSQL's GucContext: a later context is more permissive.
type Context uint8

const (
	// ContextInternal settings report a fact of the build and never change.
	ContextInternal Context = iota
	// ContextPostmaster settings are fixed when the server starts.
	ContextPostmaster
	// ContextSighup settings change only through ALTER SYSTEM or a server
	// flag, cluster-wide; no role or session can override them.
	ContextSighup
	// ContextSuperuserBackend settings are fixed for a connection when it
	// starts, from the catalog defaults, and only a superuser may define them.
	ContextSuperuserBackend
	// ContextBackend settings are fixed for a connection when it starts.
	ContextBackend
	// ContextSuperuser settings may be SET only by a superuser.
	ContextSuperuser
	// ContextUser settings may be SET by anyone.
	ContextUser
)

// String returns the pg_settings.context spelling.
func (c Context) String() string {
	switch c {
	case ContextInternal:
		return "internal"
	case ContextPostmaster:
		return "postmaster"
	case ContextSighup:
		return "sighup"
	case ContextSuperuserBackend:
		return "superuser-backend"
	case ContextBackend:
		return "backend"
	case ContextSuperuser:
		return "superuser"
	}
	return "user"
}

// Source is where the value in effect came from. The order is precedence:
// a later source replaces an earlier one.
type Source uint8

const (
	SourceDefault Source = iota
	// SourceSystem is ALTER SYSTEM, stored in the catalog.
	SourceSystem
	// SourceServer is a server flag of this process.
	SourceServer
	// SourceGlobal is ALTER ROLE ALL SET.
	SourceGlobal
	// SourceDatabase is ALTER DATABASE SET.
	SourceDatabase
	// SourceUser is ALTER ROLE SET.
	SourceUser
	// SourceDatabaseUser is ALTER ROLE ... IN DATABASE ... SET.
	SourceDatabaseUser
	// SourceClient is the startup packet.
	SourceClient
	// SourceSession is SET (and SET LOCAL).
	SourceSession
)

// String returns the pg_settings.source spelling.
func (s Source) String() string {
	switch s {
	case SourceSystem:
		return "configuration file"
	case SourceServer:
		return "command line"
	case SourceGlobal:
		return "global"
	case SourceDatabase:
		return "database"
	case SourceUser:
		return "user"
	case SourceDatabaseUser:
		return "database user"
	case SourceClient:
		return "client"
	case SourceSession:
		return "session"
	}
	return "default"
}

// Flags are boolean properties of a setting.
type Flags uint8

const (
	// FlagReport marks a setting announced with ParameterStatus when it
	// changes (PostgreSQL's GUC_REPORT).
	FlagReport Flags = 1 << iota
	// FlagLimit marks an operator limit whose default is unlimited.
	FlagLimit
	// FlagNoShowAll hides a setting from SHOW ALL and pg_settings.
	FlagNoShowAll
	// FlagListInput marks a setting whose SET value may be a list
	// (PostgreSQL's GUC_LIST_INPUT); SET gives any other setting exactly
	// one argument.
	FlagListInput
)

// Setting describes one run-time setting.
type Setting struct {
	Name     string
	Kind     Kind
	Unit     Unit
	Context  Context
	Flags    Flags
	Category string
	Short    string
	// Default is the boot value, in the canonical text form.
	Default string
	// Min and Max bound an integer (in Unit) or real setting.
	Min, Max float64
	// Enum lists the accepted values of an enum setting, lower case.
	Enum []string
	// Check further validates a parsed value. It is optional.
	Check func(Value) error
}

// Limit reports whether s is an operator limit.
func (s *Setting) Limit() bool { return s.Flags&FlagLimit != 0 }

// Report reports whether a change must be announced to the client.
func (s *Setting) Report() bool { return s.Flags&FlagReport != 0 }

const (
	// maxIntSetting is PostgreSQL's INT_MAX bound for an integer GUC. Byte
	// settings are stored as int64 and may exceed it.
	maxIntSetting = math.MaxInt32
	maxInt64      = float64(math.MaxInt64)
)

// registry is the complete table. It is built once and read-only afterwards.
var (
	registry = func() bytemap.Table[uint32] {
		var t bytemap.Table[uint32]
		t.Reserve(len(definitions))
		var buf [64]byte
		for i := range definitions {
			key := appendLowerASCII(buf[:0], definitions[i].Name)
			if t.Has(key) {
				panic("settings: duplicate definition " + definitions[i].Name)
			}
			t.Put(key, uint32(i))
		}
		return t
	}()
	sortedDefinitions = func() []*Setting {
		out := make([]*Setting, len(definitions))
		for i := range definitions {
			out[i] = &definitions[i]
		}
		slices.SortFunc(out, func(a, b *Setting) int {
			return compareFoldASCII(a.Name, b.Name)
		})
		return out
	}()
)

func lowerASCIIIfNeeded(s string) string {
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			var buf [64]byte
			out := buf[:0]
			if len(s) > len(buf) {
				out = make([]byte, 0, len(s))
			}
			out = append(out, s[:i]...)
			for j := i; j < len(s); j++ {
				ch := s[j]
				if ch >= 'A' && ch <= 'Z' {
					ch += 'a' - 'A'
				}
				out = append(out, ch)
			}
			return string(out)
		}
	}
	return s
}

func appendLowerASCII(dst []byte, s string) []byte {
	dst = dst[:0]
	for i := range len(s) {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		dst = append(dst, c)
	}
	return dst
}

func compareFoldASCII(a, b string) int {
	n := min(len(a), len(b))
	for i := range n {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			if ca < cb {
				return -1
			}
			return 1
		}
	}
	switch {
	case len(a) < len(b):
		return -1
	case len(a) > len(b):
		return 1
	default:
		return 0
	}
}

// Lookup finds a registered setting by its case-insensitive name.
func Lookup(name string) (*Setting, bool) {
	if idx, ok := registry.GetString(name); ok {
		return &definitions[idx], true
	}
	if len(name) <= 64 {
		var buf [64]byte
		ascii := true
		for i := 0; i < len(name); i++ {
			c := name[i]
			if c >= 0x80 {
				ascii = false
				break
			}
			if c >= 'A' && c <= 'Z' {
				c += 'a' - 'A'
			}
			buf[i] = c
		}
		if ascii {
			if idx, found := registry.Get(buf[:len(name)]); found {
				return &definitions[idx], true
			}
			return nil, false
		}
	}
	return nil, false
}

// All returns every registered setting sorted by name.
func All() []*Setting {
	return slices.Clone(sortedDefinitions)
}

// IsCustomName reports whether name is a valid custom placeholder name: two or
// more dot-separated identifiers, as PostgreSQL accepts for extension and
// application settings.
func IsCustomName(name string) bool {
	if !strings.Contains(name, ".") {
		return false
	}
	for part := range strings.SplitSeq(name, ".") {
		if part == "" {
			return false
		}
		for i := 0; i < len(part); i++ {
			c := part[i]
			if c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= 0x80 ||
				i > 0 && (c >= '0' && c <= '9' || c == '$') {
				continue
			}
			return false
		}
	}
	return true
}

// reservedPrefixes are custom prefixes owned by the registry: a name under one
// of them must be registered.
var reservedPrefixes = []string{"vibedb", "hnsw", "pg_trgm", "ivfflat", "sparsevec"}

// reservedPrefix reports whether a dotted name falls under a prefix the
// registry owns.
func reservedPrefix(name string) bool {
	prefix, _, _ := strings.Cut(name, ".")
	for _, r := range reservedPrefixes {
		if strings.EqualFold(prefix, r) {
			return true
		}
	}
	return false
}
