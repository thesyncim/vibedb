//go:build unix

package gatewayruntime

import (
	"context"
	"errors"
	"net"
	"syscall"
	"testing"
	"time"
)

func TestPromotionPort(t *testing.T) {
	for _, host := range []string{"127.0.0.1", "::1"} {
		t.Run(host, func(t *testing.T) {
			free, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
			if err != nil {
				if host == "::1" {
					t.Skip(err)
				}
				t.Fatal(err)
			}
			address := free.Addr().String()
			if p, err := reservePromotionPort(address); err == nil {
				p.close()
				t.Fatal("occupied port accepted")
			}
			free.Close()
			reserved, err := reservePromotionPort(address)
			if err != nil {
				t.Fatal(err)
			}
			defer reserved.close()
			if l, err := net.Listen("tcp", address); err == nil {
				l.Close()
				t.Fatal("another listener stole reservation")
			}
			if c, err := net.DialTimeout("tcp", address, time.Second); err == nil {
				c.Close()
				t.Fatal("private socket accepted TCP")
			}
			ln, err := reserved.listen()
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			c, err := net.DialTimeout("tcp", address, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			c.Close()
		})
	}
}

func TestPromotionOccupiedSQLPortPreventsReadiness(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	ready := make(chan struct{})
	rt := Runtime{ctx: ctx, config: Config{PGListenAddress: l.Addr().String(), Prepared: ready, Activation: make(chan struct{})}}
	if err := rt.awaitPromotion(); !errors.Is(err, syscall.EADDRINUSE) {
		t.Fatalf("expected early bind failure, got %v", err)
	}
	select {
	case <-ready:
		t.Fatal("advertised occupied endpoint")
	default:
	}
}
