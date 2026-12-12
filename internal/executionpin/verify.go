package executionpin

// ValidateAcquirePair semantically authenticates an acquired logical pin and
// its exact acquisition authority. Callers derive expectedAuthority from the
// already authenticated outer replicated command.
func ValidateAcquirePair(
	command Command,
	completion Completion,
	expectedAuthority Digest,
) error {
	if command.Operation != OperationAcquire ||
		expectedAuthority == (Digest{}) ||
		completion.Operation != OperationAcquire || !completion.Found ||
		completion.Status != StatusActive || completion.Acquire.PinID != command.PinID ||
		completion.Acquire.Binding != command.Binding ||
		completion.Acquire.AuthorityDigest != expectedAuthority ||
		completion.Lease.AuthorityDigest != expectedAuthority ||
		completion.Acquire.Controller != command.NextController ||
		completion.Acquire.ControllerEpoch != command.NextControllerEpoch ||
		completion.Acquire.LeaseExpiry != command.NextLeaseExpiry ||
		completion.Lease.Controller != command.NextController ||
		completion.Lease.ControllerEpoch != command.NextControllerEpoch ||
		completion.Lease.LeaseExpiry != command.NextLeaseExpiry ||
		completion.Lease.Revision != 1 ||
		completion.Lease.Applied != completion.Acquire.Applied ||
		!command.validFields() {
		return ErrCorrupt
	}
	if ok, _, _, _ := completion.validStructure(); !ok {
		return ErrCorrupt
	}
	derived, err := DerivePinID(command.Binding)
	if err != nil || derived != command.PinID {
		return ErrCorrupt
	}
	if acquireCertificateDigestUnchecked(completion.Acquire) != completion.Lease.AcquireCertificateDigest {
		return ErrCorrupt
	}
	return nil
}

// ValidateReleasePair semantically authenticates the exact inner command and
// transferable proof for a successful PrepareTerminal-bound release. Callers
// separately authenticate the outer replicated command/completion envelope,
// derive expectedAuthority from that outer command, then compare Binding and
// PrepareTerminalDigest with their own durable request state.
func ValidateReleasePair(
	command Command,
	completion Completion,
	expectedAuthority Digest,
) error {
	if command.Operation != OperationRelease ||
		expectedAuthority == (Digest{}) ||
		completion.Operation != OperationRelease ||
		!completion.Found || completion.Status != StatusReleased ||
		completion.Acquire.PinID != command.PinID ||
		completion.Acquire.Binding != command.Binding ||
		completion.Lease.PinID != command.PinID ||
		completion.Terminal.PinID != command.PinID ||
		completion.Lease.Controller != command.ExpectedController ||
		completion.Lease.ControllerEpoch != command.ExpectedControllerEpoch ||
		completion.Lease.LeaseExpiry != command.ExpectedLeaseExpiry ||
		completion.Lease.Revision != command.ExpectedLeaseRevision ||
		completion.Terminal.Controller != command.ExpectedController ||
		completion.Terminal.ControllerEpoch != command.ExpectedControllerEpoch ||
		completion.Terminal.ExpectedLeaseExpiry != command.ExpectedLeaseExpiry ||
		completion.Terminal.AuthorityDigest != expectedAuthority ||
		completion.Terminal.PrepareTerminalDigest != command.PrepareTerminalDigest ||
		!command.validFields() {
		return ErrCorrupt
	}
	if ok, _, _, _ := completion.validStructure(); !ok {
		return ErrCorrupt
	}
	bindingDigest, err := BindingDigest(command.Binding)
	if err != nil || completion.Terminal.BindingDigest != bindingDigest {
		return ErrCorrupt
	}
	derived, err := DerivePinIDFromBindingDigest(bindingDigest)
	if err != nil || derived != command.PinID {
		return ErrCorrupt
	}
	acquireDigest := acquireCertificateDigestUnchecked(completion.Acquire)
	if acquireDigest != command.AcquireCertificateDigest ||
		completion.Lease.AcquireCertificateDigest != acquireDigest ||
		completion.Terminal.AcquireCertificateDigest != acquireDigest {
		return ErrCorrupt
	}
	leaseDigest := leaseCertificateDigestUnchecked(completion.Lease)
	if completion.Terminal.LeaseCertificateDigest != leaseDigest {
		return ErrCorrupt
	}
	return nil
}
