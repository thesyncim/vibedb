//go:build !norepl

package schemainstall

import (
	"context"
	"crypto/sha256"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/resourceguard"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func TestSchemaDDLSpaceIntent(t *testing.T) {
	for _, test := range []struct {
		sql  string
		want resourceguard.SpaceIntent
	}{
		{"CREATE TABLE t (id TEXT PRIMARY KEY)", resourceguard.SpaceConsuming},
		{"CREATE INDEX i ON t (v)", resourceguard.SpaceConsuming},
		{"CREATE UNIQUE INDEX i ON t (v)", resourceguard.SpaceConsuming},
		{"ALTER TABLE t ADD COLUMN c TEXT DEFAULT 'x'", resourceguard.SpaceConsuming},
		{"ALTER TABLE t ADD COLUMN c TEXT", resourceguard.SpaceConsuming},
		{"ALTER TABLE t ALTER COLUMN v TYPE BIGINT", resourceguard.SpaceConsuming},
		{"ALTER TABLE t ADD CONSTRAINT u UNIQUE (v)", resourceguard.SpaceConsuming},
		{"ALTER TABLE t RENAME COLUMN v TO w", resourceguard.SpaceConsuming},
		{"ALTER TABLE t RENAME TO u", resourceguard.SpaceConsuming},
		{"ALTER TABLE t DROP COLUMN v, ADD COLUMN w TEXT", resourceguard.SpaceConsuming},
		{"not sql at all", resourceguard.SpaceConsuming},
		{"", resourceguard.SpaceConsuming},
		{"DROP TABLE t", resourceguard.SpaceFreeing},
		{"DROP INDEX i", resourceguard.SpaceFreeing},
		{"TRUNCATE t", resourceguard.SpaceFreeing},
		{"ALTER TABLE t DROP COLUMN v", resourceguard.SpaceFreeing},
		{"ALTER TABLE t DROP CONSTRAINT u", resourceguard.SpaceFreeing},
		{"ALTER TABLE t DROP COLUMN v, DROP CONSTRAINT u", resourceguard.SpaceFreeing},
	} {
		if got := SchemaDDLSpaceIntent(test.sql); got != test.want {
			t.Errorf("SchemaDDLSpaceIntent(%q) = %s, want %s", test.sql, got, test.want)
		}
	}
}

func TestDiskFullResponseCodeRoundTrip(t *testing.T) {
	code := buildResponseCode(resourceguard.ErrDiskHardReserve)
	if code != ResponseDiskFull {
		t.Fatalf("code %d, want ResponseDiskFull", code)
	}
	err := responseError(code)
	var state interface{ SQLState() string }
	if !errors.As(err, &state) || state.SQLState() != resourceguard.SQLStateDiskFull {
		t.Fatalf("decoded %v carries no 53100", err)
	}
	if code == ResponseConflict || code == ResponseOutcomeUnknown {
		t.Fatal("disk refusal would be retried or resumed")
	}
}

// A consuming shadow build is refused at the RPC entry with a definite disk
// refusal (never an unknown outcome the gateway would resume), the builder
// never runs, while discarding an in-flight shadow and freeing DDL proceed.
func TestSchemaBuildAdmitSpaceAtRPCEntry(t *testing.T) {
	base, _, peer := buildFixture()
	deadline := func() time.Time { return time.Now().Add(time.Second) }
	var built []string
	var intents []resourceguard.SpaceIntent
	builder := &shadowDiscardBuilder{shadow: func(_ context.Context, _ BuildRequest, sql string) (bool, error) {
		built = append(built, sql)
		return false, nil
	}}
	service, err := NewBuildControlService(BuildControlOptions{
		Builder:      builder,
		Authorize:    func(rafttransport.PeerIdentity, BuildRequest) bool { return true },
		ReadDeadline: deadline, WriteDeadline: deadline, MaxConcurrent: 1, BuildTimeout: time.Second,
		AdmitSpace: func(intent resourceguard.SpaceIntent) error {
			intents = append(intents, intent)
			if intent == resourceguard.SpaceConsuming {
				return resourceguard.ErrDiskHardReserve
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	client, err := NewClient(ClientOptions{ReadDeadline: deadline, WriteDeadline: deadline,
		Opener: buildTestOpener(func(context.Context, rafttransport.NodeID) (rafttransport.PeerConnection, error) {
			local, remote := net.Pipe()
			go func() { done <- service.Serve(t.Context(), &schemaPeerConnection{Conn: remote, identity: peer}) }()
			return &schemaPeerConnection{Conn: local, identity: peer}, nil
		})})
	if err != nil {
		t.Fatal(err)
	}
	shadow := func(sql string) BuildRequest {
		r := base
		r.Shadow, r.SourceApplied = true, 0
		r.SQLBytes, r.SQLDigest = uint64(len(sql)), sha256.Sum256([]byte(sql))
		return r
	}
	const consuming = "CREATE INDEX i ON t (v)"
	_, err = client.BuildShadow(t.Context(), peer.Node, shadow(consuming), consuming)
	serveErr := <-done
	if !errors.Is(err, resourceguard.ErrDiskHardReserve) || errors.Is(err, ErrOutcomeUnknown) ||
		!errors.Is(serveErr, resourceguard.ErrDiskHardReserve) || len(built) != 0 {
		t.Fatalf("consuming shadow: err=%v serve=%v built=%v", err, serveErr, built)
	}
	const freeing = "DROP INDEX i"
	if _, err = client.BuildShadow(t.Context(), peer.Node, shadow(freeing), freeing); err != nil || <-done != nil {
		t.Fatalf("freeing shadow: %v", err)
	}
	if err = client.DiscardShadow(t.Context(), peer.Node, shadow(consuming)); err != nil || <-done != nil || !builder.discarded {
		t.Fatalf("discard of an in-flight build at the hard reserve: %v", err)
	}
	if len(built) != 1 || built[0] != freeing || len(intents) != 2 {
		t.Fatalf("built=%v intents=%v", built, intents)
	}
}

type shadowDiscardBuilder struct {
	shadow    shadowBuildTestFunc
	discarded bool
}

func (b *shadowDiscardBuilder) BuildSchema(context.Context, BuildRequest, string) (sqldriver.ReplicatedSchemaDDLTarget, error) {
	return sqldriver.ReplicatedSchemaDDLTarget{}, ErrInvalid
}

func (b *shadowDiscardBuilder) BuildSchemaShadow(ctx context.Context, r BuildRequest, sql string) (bool, error) {
	return b.shadow(ctx, r, sql)
}

func (b *shadowDiscardBuilder) DiscardSchemaShadow(context.Context, BuildRequest) error {
	b.discarded = true
	return nil
}
