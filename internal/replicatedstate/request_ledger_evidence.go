package replicatedstate

import (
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
