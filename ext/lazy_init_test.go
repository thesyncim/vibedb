package ext

import (
	"sync"
	"testing"
)

func TestLazyBuiltinRegistrationAndASCIITable(t *testing.T) {
	want := []string{
		"btree_gist",
		"citext",
		"daterange",
		"fuzzystrmatch",
		"pg_stat_statements",
		"pg_trgm",
		"pgcrypto",
		"plpgsql",
		"pg_compat_format",
		"unaccent",
		"uuid-ossp",
		"vector",
	}

	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reg := DefaultRegistry()
			for _, name := range want {
				if _, ok := reg.Get(name); !ok {
					t.Errorf("builtin extension %q not registered lazily", name)
				}
			}
		}()
	}
	wg.Wait()

	for i := range 256 {
		b := byte(i)
		var exp byte
		switch {
		case b >= '0' && b <= '9', b >= 'a' && b <= 'z':
			exp = b
		case b >= 'A' && b <= 'Z':
			exp = b + ('a' - 'A')
		}
		if got := asciiAlnumLower[i]; got != exp {
			t.Fatalf("asciiAlnumLower[%d] = %d, want %d", i, got, exp)
		}
	}
}
