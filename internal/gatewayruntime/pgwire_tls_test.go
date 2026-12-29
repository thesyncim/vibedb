package gatewayruntime

import (
	"crypto/tls"
	"errors"
	"slices"
	"testing"
)

func TestClonePGTLSConfigWithALPN(t *testing.T) {
	origProtos := []string{"h2"}
	orig := &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: origProtos,
	}
	cloned := clonePGTLSConfigWithALPN(orig)
	if !slices.Equal(cloned.NextProtos, []string{"h2", alpnPostgreSQL}) {
		t.Fatalf("cloned.NextProtos = %v, want [h2 %s]", cloned.NextProtos, alpnPostgreSQL)
	}
	if !slices.Equal(orig.NextProtos, []string{"h2"}) {
		t.Fatalf("caller orig.NextProtos mutated: %v", orig.NextProtos)
	}

	// Idempotent when "postgresql" is already present.
	again := clonePGTLSConfigWithALPN(cloned)
	if !slices.Equal(again.NextProtos, []string{"h2", alpnPostgreSQL}) {
		t.Fatalf("again.NextProtos = %v, want no duplicate", again.NextProtos)
	}

	// Wraps GetConfigForClient without mutating dynamic configs.
	dyn := &tls.Config{
		MinVersion: tls.VersionTLS13,
		NextProtos: []string{"custom"},
	}
	sentinelErr := errors.New("boom")
	var returnNil, returnErr bool
	withCB := clonePGTLSConfigWithALPN(&tls.Config{
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			if returnErr {
				return nil, sentinelErr
			}
			if returnNil {
				return nil, nil
			}
			return dyn, nil
		},
	})
	got, err := withCB.GetConfigForClient(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatalf("GetConfigForClient unexpected err: %v", err)
	}
	if !slices.Equal(got.NextProtos, []string{"custom", alpnPostgreSQL}) {
		t.Fatalf("dynamic NextProtos = %v, want [custom %s]", got.NextProtos, alpnPostgreSQL)
	}
	if !slices.Equal(dyn.NextProtos, []string{"custom"}) {
		t.Fatalf("caller dynamic NextProtos mutated: %v", dyn.NextProtos)
	}

	returnNil = true
	if got, err := withCB.GetConfigForClient(&tls.ClientHelloInfo{}); got != nil || err != nil {
		t.Fatalf("nil passthrough = (%v, %v), want (nil, nil)", got, err)
	}
	returnErr = true
	if _, err := withCB.GetConfigForClient(&tls.ClientHelloInfo{}); !errors.Is(err, sentinelErr) {
		t.Fatalf("err passthrough = %v, want %v", err, sentinelErr)
	}
}
