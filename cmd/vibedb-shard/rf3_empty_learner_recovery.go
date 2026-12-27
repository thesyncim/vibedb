package main

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	"github.com/thesyncim/vibejson"
)

// RecoverInstalled reopens only local authenticated installed members. It does
// not consult the catalog: these members may be needed to elect that catalog.
func (factory *rf3DynamicLearnerFactory) RecoverInstalled(ctx context.Context) error {
	return factory.walkEnrollments(ctx, func(ctx context.Context, entry os.DirEntry) error {
		_, err := factory.recoverInstalledEnrollment(ctx, entry)
		return err
	})
}

// Reconcile resumes unfinished transfers after physical services and Raft
// ticks are running. Unavailable remote authority delays only these transfers;
// it never takes the installed quorum or its control listeners down.
func (factory *rf3DynamicLearnerFactory) Reconcile(ctx context.Context) error {
	if factory == nil || ctx == nil || factory.runtime == nil || factory.runtime.reader == nil {
		return nodecontrol.ErrControl
	}
	for {
		err := factory.walkEnrollments(ctx, factory.recoverEnrollment)
		if err == nil || !retryableRF3EnrollmentRecoveryError(err) || ctx.Err() != nil {
			return err
		}
		fmt.Fprintf(os.Stderr, "RF3 enrollment recovery waiting for committed authority: %v\n", err)
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return context.Cause(ctx)
		case <-timer.C:
		}
	}
}

func (factory *rf3DynamicLearnerFactory) walkEnrollments(ctx context.Context, recover func(context.Context, os.DirEntry) error) error {
	if factory == nil || ctx == nil || factory.runtime == nil {
		return nodecontrol.ErrControl
	}
	directory, err := os.Open(filepath.Join(factory.root, "enrollments"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer directory.Close()
	for {
		entries, readErr := directory.ReadDir(maxRF3ManifestGroups)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		for _, entry := range entries {
			if err := context.Cause(ctx); err != nil {
				return err
			}
			if err := recover(ctx, entry); err != nil {
				return fmt.Errorf("recover enrollment %s: %w", entry.Name(), err)
			}
		}
		if errors.Is(readErr, io.EOF) {
			return nil
		}
	}
}

func (factory *rf3DynamicLearnerFactory) recoverInstalledEnrollment(ctx context.Context, entry os.DirEntry) (bool, error) {
	if !entry.IsDir() || len(entry.Name()) != 64 {
		return false, nodecontrol.ErrJournalCorrupt
	}
	if factory.owner == nil || factory.owner.store == nil {
		return false, nil
	}
	root := filepath.Join(factory.root, "enrollments", entry.Name())
	raw, err := readRF3BoundedFile(filepath.Join(root, rf3EnrollmentDescriptorFile), 256<<10)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var receipt rf3EnrollmentDescriptorReceipt
	if err = vibejson.Unmarshal(raw, &receipt); err != nil || !receipt.Intent.Valid() ||
		receipt.Intent.Proof == nil || hex.EncodeToString(receipt.Intent.IntentID[:]) != entry.Name() {
		return false, errors.Join(nodecontrol.ErrJournalCorrupt, err)
	}
	intent := receipt.Intent
	descriptor, found, err := readRF3EnrollmentDescriptor(root, intent)
	if err != nil || !found {
		return false, errors.Join(nodecontrol.ErrJournalCorrupt, err)
	}
	if retired, err := factory.sourceRetired(ctx, intent); err != nil || retired {
		return retired, err
	}
	registered, found := factory.owner.store.GroupByID(intent.Group.GroupID)
	if !found {
		return false, nil
	}
	identity, err := registered.Descriptor()
	if err != nil {
		return false, err
	}
	if identity.MemberID != intent.Target.Member || identity.StoreID != intent.Target.StoreID {
		return false, nil // A different retained member cannot prove this install.
	}
	factory.mu.Lock()
	prior := factory.services[intent.Group]
	bounded := prior == nil && len(factory.services) >= maxRF3ManifestGroups
	factory.mu.Unlock()
	if prior != nil {
		return prior.descriptor == descriptor, nil
	}
	if bounded {
		return false, nodecontrol.ErrBound
	}
	_, resources, err := factory.openService(ctx, intent, *intent.Proof, descriptor)
	if err != nil {
		return false, err
	}
	factory.mu.Lock()
	factory.services[intent.Group] = resources
	factory.mu.Unlock()
	if err = resources.installer.RecoverInstalled(ctx, descriptor); err != nil {
		return false, err
	}
	return true, nil
}

// readEnrollmentRecovery keeps startup bounded while allowing a gateway to
// become available after the empty node has started its authenticated peer.
// Only transport/uncommitted outcomes are retried. A reply that is
// authenticated but conflicts with the requested enrollment remains a hard
// stale failure and is never retried into serving authority.
func (factory *rf3DynamicLearnerFactory) readEnrollmentRecovery(
	ctx context.Context, intentID [32]byte,
) (nodecontrol.BootstrapReadReply, error) {
	ctx, stop := context.WithTimeout(ctx, rf3EnrollmentRecoveryTimeout)
	defer stop()
	var last error
	delay := rf3EnrollmentRecoveryRetryDelay
	for {
		if err := context.Cause(ctx); err != nil {
			return nodecontrol.BootstrapReadReply{}, errors.Join(err, last)
		}
		attemptCtx, cancel := context.WithTimeout(ctx, rf3EnrollmentRecoveryAttemptTimeout)
		cut, err := factory.runtime.reader.ReadEnrollmentRecovery(attemptCtx, intentID)
		cancel()
		if err == nil {
			return cut, nil
		}
		if cause := context.Cause(ctx); cause != nil {
			return nodecontrol.BootstrapReadReply{}, errors.Join(cause, err)
		}
		last = err
		if !retryableRF3EnrollmentRecoveryError(err) {
			return nodecontrol.BootstrapReadReply{}, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return nodecontrol.BootstrapReadReply{}, errors.Join(context.Cause(ctx), last)
		case <-timer.C:
		}
		delay = min(delay*2, 500*time.Millisecond)
	}
}

func retryableRF3EnrollmentRecoveryError(err error) bool {
	if err == nil || errors.Is(err, nodecontrol.ErrBootstrapReadUnauthorized) ||
		errors.Is(err, nodecontrol.ErrBootstrapReadConflict) ||
		errors.Is(err, nodecontrol.ErrBootstrapReadStale) ||
		errors.Is(err, nodecontrol.ErrBootstrapReadRetired) {
		return false
	}
	return errors.Is(err, nodecontrol.ErrBootstrapReadUnavailable) ||
		errors.Is(err, nodecontrol.ErrBootstrapReadOutcomeUnknown) ||
		errors.Is(err, context.DeadlineExceeded)
}

func (factory *rf3DynamicLearnerFactory) recoverEnrollment(ctx context.Context, entry os.DirEntry) error {
	var err error
	if err = context.Cause(ctx); err != nil {
		return err
	}
	if !entry.IsDir() || len(entry.Name()) != 64 {
		return nodecontrol.ErrJournalCorrupt
	}
	intentRoot := filepath.Join(factory.root, "enrollments", entry.Name())
	raw, readErr := readRF3BoundedFile(filepath.Join(intentRoot, rf3EnrollmentDescriptorFile), 256<<10)
	descriptorPresent := !errors.Is(readErr, os.ErrNotExist)
	var intentID [32]byte
	var targetNode rafttransport.NodeID
	var targetIncarnation uint64
	if !descriptorPresent {
		// Adopt is durable before the source can export its first descriptor.
		// A crash at that boundary must restore the pre-Raft receiver too.
		raw, readErr = readRF3BoundedFile(filepath.Join(intentRoot, rf3EnrollmentReceiverFile), 16<<10)
		if errors.Is(readErr, os.ErrNotExist) {
			return nil
		}
		if readErr != nil {
			return readErr
		}
		var receipt rf3EnrollmentReceiverReceipt
		if err := vibejson.Unmarshal(raw, &receipt); err != nil || receipt.Kind != rf3EnrollmentPayloadKind {
			return errors.Join(nodecontrol.ErrJournalCorrupt, err)
		}
		intentID, targetNode, targetIncarnation = receipt.IntentID, receipt.TargetNode, receipt.TargetNodeIncarnation
	} else {
		if readErr != nil {
			return readErr
		}
		var receipt rf3EnrollmentDescriptorReceipt
		if err := vibejson.Unmarshal(raw, &receipt); err != nil || receipt.Kind != rf3EnrollmentPayloadKind || len(receipt.Descriptor) != snapshottransfer.DescriptorBytes {
			return errors.Join(nodecontrol.ErrJournalCorrupt, err)
		}
		if !receipt.Intent.Valid() || receipt.Intent.IntentID != receipt.IntentID {
			return nodecontrol.ErrJournalCorrupt
		}
		if retired, err := factory.sourceRetired(ctx, receipt.Intent); err != nil || retired {
			return err
		}
		factory.mu.Lock()
		installed := factory.services[receipt.Intent.Group]
		factory.mu.Unlock()
		if installed != nil && installed.installer.intent.IntentID == receipt.IntentID {
			return nil
		}
		intentID, targetNode, targetIncarnation = receipt.IntentID, receipt.TargetNode, receipt.TargetIncarnation
	}
	if hex.EncodeToString(intentID[:]) != entry.Name() {
		return nodecontrol.ErrJournalCorrupt
	}
	cut, readErr := factory.readEnrollmentRecovery(ctx, intentID)
	if readErr != nil {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
		if retryableRF3EnrollmentRecoveryError(readErr) {
			return readErr
		}
		return errors.Join(nodecontrol.ErrStale, readErr)
	}
	if cut.EnrollmentMissing() {
		if cut.IntentID != intentID || cut.PhysicalNode != targetNode || cut.Incarnation != targetIncarnation {
			return nodecontrol.ErrStale
		}
		// The catalog pins completed enrollments for every live target. A
		// witnessed absence therefore retires only this old local reservation.
		return nil
	}
	intent := cut.Intent
	if !intent.Valid() || intent.IntentID != intentID {
		return nodecontrol.ErrStale
	}
	if retired, err := factory.sourceRetired(ctx, intent); err != nil {
		return err
	} else if retired {
		return nil
	}
	if intent.State < gateway.EnrollmentEnrolled || intent.State > gateway.EnrollmentComplete || intent.Proof == nil {
		return nil
	}
	var recovery *nodecontrol.BootstrapReadReply
	if intent.State == gateway.EnrollmentComplete {
		if !cut.TargetServing() {
			return nil
		}
		recovery = &cut
	}
	if !descriptorPresent {
		if recovery != nil {
			return nodecontrol.ErrJournalCorrupt
		}
		adopter := rf3NodeControlAdopter{NodeRoot: factory.root, ActivateReceiver: factory.runtime.receivers.Activate}
		found, err := adopter.ObserveAdopted(ctx, intent, *intent.Proof)
		if err != nil {
			return err
		}
		if !found {
			return nodecontrol.ErrJournalCorrupt
		}
		return nil
	}
	descriptor, found, descriptorErr := readRF3EnrollmentDescriptor(intentRoot, intent)
	if descriptorErr != nil {
		return descriptorErr
	}
	if !found {
		return nodecontrol.ErrJournalCorrupt
	}
	factory.mu.Lock()
	bounded := len(factory.services) >= maxRF3ManifestGroups && factory.services[intent.Group] == nil
	factory.mu.Unlock()
	if bounded {
		return nodecontrol.ErrBound
	}
	var resources *rf3DynamicLearnerService
	if recovery != nil {
		// Completed replicas need their retained runtime, not another
		// bootstrap receiver capable of replaying the original artifact.
		_, resources, err = factory.openService(ctx, intent, *intent.Proof, descriptor)
		if err != nil {
			return err
		}
		resources.installer.recovery = recovery
		factory.mu.Lock()
		factory.services[intent.Group] = resources
		factory.mu.Unlock()
	} else {
		if err = factory.runtime.receivers.Activate(ctx, intent, *intent.Proof); err != nil {
			return err
		}
		if err = factory.Register(ctx, intent, *intent.Proof, descriptor); err != nil {
			return err
		}
		factory.mu.Lock()
		resources = factory.services[intent.Group]
		factory.mu.Unlock()
	}
	if resources != nil && resources.installer != nil {
		if err = resources.installer.RecoverInstalled(ctx, descriptor); err != nil {
			return err
		}
	}
	return nil
}
