package requestledger

import (
	"encoding/hex"
	"errors"
	"testing"
)

func TestRequestKeyCanonicalGoldenTruncationAndValidity(t *testing.T) {
	key := RequestKey{
		Scope: ScopeAuthenticated, Principal: PrincipalID{0x11, 15: 0x1f},
		Request: RequestID{0x21, 15: 0x2f}, TenantDigest: Digest{0x31, 31: 0x3f},
		IssuerEpoch: 0x0102030405060708, IssuerSequence: 0x1112131415161718,
		IssuerLane: IssuerLane{0x41, 7: 0x48},
	}
	encoded, err := AppendRequestKey(nil, key)
	const want = "01" +
		"110000000000000000000000000000" + "1f" +
		"210000000000000000000000000000" + "2f" +
		"31000000000000000000000000000000000000000000000000000000000000" + "3f" +
		"0102030405060708" + "1112131415161718" + "41000000000000" + "48"
	if err != nil || len(encoded) != RequestKeyBytes || hex.EncodeToString(encoded) != want {
		t.Fatalf("canonical key=%x err=%v", encoded, err)
	}
	opened, err := OpenRequestKey(encoded)
	if err != nil || opened != key {
		t.Fatalf("round trip=%+v err=%v", opened, err)
	}
	for cut := 0; cut < len(encoded); cut++ {
		if _, err := OpenRequestKey(encoded[:cut]); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("truncated key at %d err=%v", cut, err)
		}
	}
	if _, err := OpenRequestKey(append(encoded, 0)); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("extended key err=%v", err)
	}
	for name, mutate := range map[string]func([]byte){
		"scope":            func(raw []byte) { raw[0] = 3 },
		"zero principal":   func(raw []byte) { clear(raw[1:17]) },
		"zero request":     func(raw []byte) { clear(raw[17:33]) },
		"zero tenant":      func(raw []byte) { clear(raw[33:65]) },
		"partial issuer":   func(raw []byte) { clear(raw[73:81]) },
		"issuer zero lane": func(raw []byte) { clear(raw[81:89]) },
	} {
		raw := append([]byte(nil), encoded...)
		mutate(raw)
		if _, err := OpenRequestKey(raw); !errors.Is(err, ErrInvalidKey) {
			t.Fatalf("%s: invalid key opened, err=%v", name, err)
		}
		if fields, ok := OpenRequestKeyFields(raw); !ok || string(AppendRequestKeyFields(nil, fields)) != string(raw) {
			t.Fatalf("%s: field codec is not a byte-exact inverse", name)
		}
	}
	if _, err := AppendRequestKey(nil, RequestKey{}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("zero key append err=%v", err)
	}
}
