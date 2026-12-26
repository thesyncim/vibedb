package loopbackport

import (
	"errors"
	"net"
	"strconv"
	"testing"
)

func TestReserveNReturnsDistinctPersistentPorts(t *testing.T) {
	addresses, err := ReserveN(16)
	if err != nil {
		t.Fatal(err)
	}
	if len(addresses) != 16 {
		t.Fatalf("len(addresses) = %d, want 16", len(addresses))
	}
	seen := make(map[string]struct{}, len(addresses))
	for _, address := range addresses {
		if _, dup := seen[address]; dup {
			t.Fatalf("duplicate address %q in %v", address, addresses)
		}
		seen[address] = struct{}{}
		host, rawPort, err := net.SplitHostPort(address)
		if err != nil || host != "127.0.0.1" {
			t.Fatalf("unexpected address %q: %v", address, err)
		}
		port, err := strconv.Atoi(rawPort)
		if err != nil || port < Low || port >= High {
			t.Fatalf("port %q outside [%d,%d): %v", address, Low, High, err)
		}
	}
	if _, err := ReserveN(-1); err == nil {
		t.Fatal("ReserveN(-1) = nil, want error")
	}
	if _, err := ReserveN(High - Low + 1); !errors.Is(err, ErrExhausted) {
		t.Fatalf("ReserveN(High-Low+1) = %v, want ErrExhausted", err)
	}
}
