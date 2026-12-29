package schemacat

import (
	"crypto/sha256"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/schemachange"
)

// Domain-owned re-exports allowing sql/driver (!norepl) to depend exclusively
// on internal/repldriver/schemacat rather than importing cluster packages directly.
var ErrSchemaSourceNotCommitted = replicatedstate.ErrSchemaSourceNotCommitted

type (
	Binding                    = replicatedstate.Binding
	BundleApplyContractOptions = replicatedstate.BundleApplyContractOptions
	RelationImageCertificate   = replicatedstate.RelationImageCertificate
	RequestLedgerRange         = replicatedstate.RequestLedgerRange
	SchemaImageAudit           = replicatedstate.SchemaImageAudit
	SchemaTransitionView       = replicatedstate.SchemaTransitionView
	TransitionCaptureTarget    = replicatedstate.TransitionCaptureTarget
	RequestLedgerDigest        = requestledger.Digest
	LedgerHome                 = requestledger.LedgerHome
	CaptureConfig              = schemachange.CaptureConfig
	SourceCapture              = schemachange.SourceCapture
)

func AuditSchemaImages(binding Binding, specs []replicatedstate.RelationTable) (*SchemaImageAudit, error) {
	return replicatedstate.AuditSchemaImages(binding, specs)
}

func CertifyRelationImages(binding Binding, specs []replicatedstate.RelationTable) (RelationImageCertificate, error) {
	return replicatedstate.CertifyRelationImages(binding, specs)
}

func OpenSchemaTransition(data []byte) (SchemaTransitionView, error) {
	return replicatedstate.OpenSchemaTransition(data)
}

func RelationBundleApplyContractDigest(binding Binding, specs []replicatedstate.RelationTable, options BundleApplyContractOptions) ([sha256.Size]byte, error) {
	return replicatedstate.RelationBundleApplyContractDigest(binding, specs, options)
}
