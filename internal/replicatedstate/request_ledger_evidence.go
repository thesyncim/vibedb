package replicatedstate

import (
	"bytes"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

func requestLedgerSchemaReleaseEvidenceAvailable(record requestledger.SchemaPinReleaseRecord) bool {
	command, err := executionpin.OpenCommand(record.Command)
	if err != nil || !requestLedgerSchemaReleaseCommandMatches(record, command) {
		return false
	}
	proof, err := executionpin.OpenCompletion(record.Completion)
	if err != nil {
		return false
	}
	authority, err := executionpin.ReleaseAuthorityDigest(record.Command)
	return err == nil && executionpin.ValidateReleasePair(command, proof, authority) == nil
}

func requestLedgerSchemaReleaseCommandAvailable(record requestledger.SchemaPinReleaseRecord) bool {
	command, err := executionpin.OpenCommand(record.Command)
	return err == nil && requestLedgerSchemaReleaseCommandMatches(record, command)
}

func requestLedgerSchemaReleaseCommandMatches(
	record requestledger.SchemaPinReleaseRecord,
	command executionpin.Command,
) bool {
	bindingDigest, err := executionpin.BindingDigest(command.Binding)
	_, keyDigest, keyErr := replication.ExecutionPinRequestKey(command.Binding)
	return err == nil && keyErr == nil && command.Operation == executionpin.OperationRelease &&
		keyDigest == record.KeyDigest &&
		command.Binding.RequestDigest == executionpin.Digest(record.RequestDigest) &&
		command.Binding.CatalogGeneration == record.CatalogGeneration &&
		// SchemaManifestDigest and RouteSchemaCertificateDigest are distinct
		// domains. The sealed aggregate pin digest authenticates the complete
		// binding, including its schema manifest; the ledger row separately
		// binds the route certificate to its head/prepared result.
		bindingDigest == executionpin.Digest(record.PinDigest) &&
		command.PrepareTerminalDigest == executionpin.Digest(record.PreparedTerminalDigest)
}

func requestLedgerCompletionMatchesCommand(
	command replication.CommandView,
	completion replication.CompletionView,
) bool {
	return completion.AppliedSequence != 0 &&
		completion.ClusterID == command.ClusterID &&
		completion.ClusterIncarnation == command.ClusterIncarnation &&
		completion.TopologyRecoveryEpoch == command.TopologyRecoveryEpoch &&
		bytes.Equal(completion.Distribution, command.Distribution) &&
		bytes.Equal(completion.Shard, command.Shard) &&
		completion.AllocationGeneration == command.AllocationGeneration &&
		completion.ShardIncarnation == command.ShardIncarnation &&
		completion.GroupID == command.GroupID &&
		completion.ReplicaSetVersion == command.ReplicaSetVersion &&
		completion.ActivePolicyGeneration == command.ActivePolicyGeneration &&
		completion.ProtectionEpoch == command.ProtectionEpoch &&
		completion.RoutingVersion == command.RoutingVersion &&
		completion.RouteGeneration == command.RouteGeneration &&
		bytes.Equal(completion.Tenant, command.Tenant) &&
		completion.ClientID == command.ClientID &&
		completion.ClientEpoch == command.ClientEpoch &&
		completion.ClientSequence == command.ClientSequence &&
		completion.Fingerprint == command.Fingerprint &&
		completion.RetryHome == command.RetryHome
}
