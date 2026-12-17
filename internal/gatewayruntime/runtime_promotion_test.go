package gatewayruntime

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

func TestPromotionGatewayAdmission(t *testing.T) {
	for _, activate := range []bool{false, true} {
		name := "cancel"
		if activate {
			name = "activate"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			// Reserve the endpoint through preparation. Even a premature bind
			// (without accepting requests) makes Open fail this test.
			reserved, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer reserved.Close()
			prepared, activation := make(chan struct{}), make(chan struct{})
			cfg := Config{DevStaticCatalog: true, DevPlaintext: true, CatalogPath: runtimeLifecycleCatalog(t), ListenAddress: reserved.Addr().String(), Prepared: prepared, Activation: activation}
			result := make(chan error, 1)
			go func() {
				rt, e := Open(ctx, cfg)
				if rt != nil {
					e = errors.Join(e, rt.Close())
				}
				result <- e
			}()
			select {
			case <-prepared:
			case e := <-result:
				t.Fatalf("Open returned before activation: %v", e)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if activate {
				if err = reserved.Close(); err != nil {
					t.Fatal(err)
				}
				close(activation)
			} else {
				cancel()
			}
			select {
			case e := <-result:
				if activate && e != nil || !activate && !errors.Is(e, context.Canceled) {
					t.Fatalf("Open: %v", e)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("Open did not release promotion resources")
			}
		})
	}
}

func TestPromotionRequiresBothChannels(t *testing.T) {
	for _, cfg := range []Config{{Prepared: make(chan struct{})}, {Activation: make(chan struct{})}} {
		cfg.DevStaticCatalog, cfg.DevPlaintext, cfg.CatalogPath = true, true, runtimeLifecycleCatalog(t)
		if _, err := Open(t.Context(), cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("incomplete gate: %v", err)
		}
	}
}
