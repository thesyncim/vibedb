package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRF3ServingEventsJoinOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	signals := rf3ServingSignals{manifest: &rf3Manifest{}}
	stopped := errors.New("listener closed")
	for _, starting := range []bool{true, false} {
		done := make(chan error, 1)
		done <- stopped
		events := rf3ServingEvents{control: done}
		if starting {
			events.gatewayOpened = make(chan *rf3EmbeddedGateway)
		}
		err := events.wait(ctx, &signals)
		if !errors.Is(err, stopped) || strings.Contains(err.Error(), "during frontend startup") != starting {
			t.Fatalf("starting=%t, control failure = %v", starting, err)
		}
		if events.control != nil {
			t.Fatal("shutdown would join the failed listener twice")
		}
	}
}

func TestRF3ServingEventsOpenThenServe(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	signals := rf3ServingSignals{manifest: &rf3Manifest{}}
	opened := make(chan *rf3EmbeddedGateway, 1)
	gateway := new(rf3EmbeddedGateway)
	opened <- gateway
	events := rf3ServingEvents{gatewayOpened: opened}
	if err := events.wait(ctx, &signals); err != nil || events.gateway != gateway || events.gatewayOpened != nil {
		t.Fatalf("gateway readiness was not consumed once: %v", err)
	}

	// Completing the initializer must leave the node running. The next
	// component failure must still be reported in the serving phase.
	genesis := make(chan error)
	done := make(chan error, 1)
	stopped := errors.New("peer failed")
	events.genesis, events.peer = genesis, done
	go func() {
		select {
		case genesis <- nil:
			done <- stopped
		case <-ctx.Done():
		}
	}()
	if err := events.wait(ctx, &signals); !errors.Is(err, stopped) || events.genesis != nil || events.peer != nil {
		t.Fatalf("unexpected result after catalog genesis: %v", err)
	}
}

func TestRF3ServingEventsCancelBeforeGatewayReady(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	signals := rf3ServingSignals{manifest: &rf3Manifest{}}
	events := rf3ServingEvents{
		gatewayOpened: make(chan *rf3EmbeddedGateway), gatewayDone: make(chan error),
		peer: make(chan error),
	}
	if err := events.wait(ctx, &signals); err != nil || events.gatewayOpened == nil || events.gateway != nil ||
		events.gatewayDone == nil || events.peer == nil {
		t.Fatalf("cancellation lost a join or published readiness: %v", err)
	}
}
