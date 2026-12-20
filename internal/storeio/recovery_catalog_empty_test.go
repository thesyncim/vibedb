package storeio

import (
	"errors"
	"testing"
)

func TestEmptyRecoveryCatalogIdentity(t *testing.T) {
	for _, root := range []StateRoot{
		{PageCatalogHead: PageRef{Length: 4096}},
		{PageCatalogDigest: [PageCatalogDigestSize]byte{1}},
	} {
		if ok, err := validateRecoveredPageCatalog(nil, root, 0, nil); ok || !errors.Is(err, ErrPageCatalogCorrupt) {
			t.Fatal(ok, err)
		}
		if c, err := OpenStatePageCatalog(nil, root, 0, nil); c != nil || !errors.Is(err, ErrPageCatalogCorrupt) {
			t.Fatal(c, err)
		}
	}
	if n := testing.AllocsPerRun(100, func() {
		if ok, err := validateRecoveredPageCatalog(nil, StateRoot{}, 0, nil); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}); n != 0 {
		t.Fatal(n)
	}
	if c, err := OpenStatePageCatalog(nil, StateRoot{}, 0, nil); c == nil || err != nil {
		t.Fatal(c, err)
	}
}
