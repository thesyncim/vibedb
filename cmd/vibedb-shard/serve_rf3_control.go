package main

import (
	"context"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/kubeoperator"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/internal/shardcontrol"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibedb/internal/splitartifact"
	"os"
	"path/filepath"
)

// newRF3ControlMux is the stable composition boundary for all authenticated
// shard-control operations. Snapshot source export and mutating replica
// actions remain optional until their durable local journals are opened; when
// supplied they share the same TLS listener and connection concurrency bound.
func newRF3ControlMux(
	membership, observation, metrics, backup, source, action, split, schema, planObservation, admission, tail,
	terminal, childPrepare, restoreServing, schemaBuild shardcontrol.Handler,
	capacity ...shardcontrol.Handler,
) (*shardcontrol.Mux, error) {
	services := rf3ControlServices{
		membership: membership, observation: observation, metrics: metrics, backup: backup,
		source: source, action: action, split: split, schema: schema, planObservation: planObservation,
		admission: admission, tail: tail, terminal: terminal, childPrepare: childPrepare,
		restoreServing: restoreServing, schemaBuild: schemaBuild,
	}
	if len(capacity) > 0 {
		services.capacity = capacity[0]
	}
	if len(capacity) > 1 {
		services.preparation = capacity[1]
	}
	if len(capacity) > 2 {
		services.enrollment = capacity[2]
	}
	if len(capacity) > 3 {
		services.preparedAck = capacity[3]
	}
	if len(capacity) > 4 {
		services.canonicalSource = capacity[4]
	}
	return services.mux()
}

// newRF3EnrollmentControlService authorizes and applies exactly one
// certified physical-peer enrollment per authenticated shard-control stream.
// It uses the same TLS-identity and CapabilityMembership trust boundary as
// shardservice.NewMembershipGrantControlService: the caller (the gateway) is
// authenticated and authorized once by Authorize, and its enrollment content
// is then trusted the same way an authorized caller's membership grant
// content already is. Every further consistency check (roster digest,
// replica-set version, directory-revision fencing, duplicate/local-member
// rejection) is enforced locally by the registry itself.
func newRF3EnrollmentControlService(
	registry *rafttransport.StaticRegistry, policy *serviceauthz.Policy, deadline rafttransport.DeadlineFunc,
	onEnrolled func(rafttransport.EnrollmentIntent) error,
) (*rafttransport.EnrollmentControlService, error) {
	authorize := func(
		_ context.Context, connection rafttransport.PeerConnection, intent rafttransport.EnrollmentIntent,
	) error {
		identity := connection.PeerIdentity()
		if identity.TrustDomain != intent.Domain ||
			policy.Check(identity.Node, serviceauthz.CapabilityMembership) != serviceauthz.DecisionAllow {
			return rafttransport.ErrEnrollmentControlUnauthorized
		}
		return nil
	}
	verifier := rafttransport.EnrollmentVerifierFunc(func(rafttransport.EnrollmentIntent) error { return nil })
	return rafttransport.NewEnrollmentControlService(rafttransport.EnrollmentControlServiceOptions{
		Registry: registry, Verifier: verifier, Authorize: authorize,
		OnEnrolled:   onEnrolled,
		ReadDeadline: deadline, WriteDeadline: deadline,
	})
}

func hasRestoredRF3PreparingMarker(sqlPath string) (bool, error) {
	_, found, err := restoredRF3PreparingOperation(sqlPath)
	return found, err
}

func rf3PreparingMarkerReadError(sqlPath string) error {
	_, err := readRF3BoundedFile(filepath.Join(filepath.Dir(sqlPath), "restore_preparing"), 37)
	return err
}

func validateRestoredRF3Bootstrap(wal rf3RecoveryLog, sqlPath string, member uint64) ([32]byte, error) {
	base, err := wal.Snapshot()
	if err != nil {
		return [32]byte{}, err
	}
	operation, ordinal, _, restored, err := kubeoperator.RestoreBootstrapOperation(base)
	if err != nil {
		return [32]byte{}, err
	}
	marker, err := readRF3BoundedFile(filepath.Join(filepath.Dir(sqlPath), "restore_preparing"), 37)
	if !restored {
		if errors.Is(err, os.ErrNotExist) {
			return [32]byte{}, nil
		}
		return [32]byte{}, errors.Join(errRF3Serving, err)
	}
	if err != nil || len(marker) != 37 || member == 0 || member > 3 ||
		[32]byte(marker[:32]) != operation || binary.BigEndian.Uint32(marker[32:36]) != ordinal ||
		uint64(marker[36])+1 != member {
		return [32]byte{}, errors.Join(errRF3Serving, err)
	}
	return operation, nil
}

func restoredRF3PreparingOperation(sqlPath string) ([32]byte, bool, error) {
	if sqlPath == "" {
		return [32]byte{}, false, errRF3Serving
	}
	path := filepath.Join(filepath.Dir(sqlPath), "restore_preparing")
	raw, err := readRF3BoundedFile(path, 37)
	if errors.Is(err, os.ErrNotExist) {
		return [32]byte{}, false, nil
	}
	if err != nil || len(raw) != 37 {
		return [32]byte{}, false, errors.Join(errRF3Serving, err)
	}
	var digest [32]byte
	copy(digest[:], raw[:32])
	if digest == ([32]byte{}) || raw[36] >= 3 {
		return [32]byte{}, false, errRF3Serving
	}
	return digest, true, nil
}

func newRF3SnapshotMux(source, artifact shardcontrol.Handler) (*shardcontrol.Mux, error) {
	routes := make([]shardcontrol.Route, 0, 2)
	if source != nil {
		routes = append(routes, shardcontrol.Route{
			Discriminator: snapshottransfer.RequestDiscriminator(), Handler: source,
		})
	}
	if artifact != nil {
		routes = append(routes, shardcontrol.Route{
			Discriminator: splitartifact.RequestDiscriminator(), Handler: artifact,
		})
	}
	return shardcontrol.NewForTraffic(rafttransport.TrafficSnapshot, routes...)
}
