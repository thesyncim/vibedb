package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"

	"github.com/thesyncim/vibedb/internal/executionpin"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
)

// DurableRequestTypedExecutionContext binds a sealed recipe to its exact RF3
// ledger identity. The older DurableRequestRunner surface receives neither
// Home nor RequestKey and therefore cannot safely drive typed lifecycle CASes.
// New in-process orchestration uses this context directly.
type DurableRequestTypedExecutionContext struct {
	Home                DurableRequestLedgerHome
	Key                 DurableRequestLedgerKey
	Recipe              DurableRequestRecipe
	Targets             DurableRequestReplayableTargetStream
	ExecutionPinRoute   ReplicatedRoute
	ExecutionPinAcquire executionpin.AcquireCertificate
	ExecutionPinLease   executionpin.LeaseCertificate
	// terminalCut is populated only by authenticated ledger recovery inside
	// the gateway. It is not a caller-supplied permission for new side effects.
	terminalCut *durableRequestTerminalReadCut
}

// BuildDurableRequestExecutionPinBinding derives the one aggregate authority
// for a sealed request. It deliberately names the ledger-home Raft group, not
// a target: a tenant may span any number of shards and tables while one
// clockless controller epoch fences the complete ordered program.
func BuildDurableRequestExecutionPinBinding(
	execution DurableRequestTypedExecutionContext,
) (executionpin.Binding, error) {
	contract := execution.Recipe.Contract
	homeRoute := execution.Home.borrowedRoute()
	requestKey, keyErr := replication.EncodeExecutionPinRequestKey(execution.Key.RequestKey)
	keyDigest, digestErr := requestledger.KeyDigest(execution.Key.RequestKey)
	if keyErr != nil || digestErr != nil ||
		replication.Digest(keyDigest) != execution.Recipe.KeyDigest {
		return executionpin.Binding{}, errors.Join(keyErr, digestErr, ErrDurableRequestConflict)
	}
	binding := executionpin.Binding{
		RequestKey:                requestKey,
		RequestDigest:             executionpin.Digest(execution.Recipe.RequestDigest),
		CatalogGeneration:         execution.Recipe.CatalogGeneration,
		SchemaManifestDigest:      executionpin.Digest(contract.SchemaManifestDigest),
		TransactionManifestDigest: executionpin.Digest(contract.TransactionManifestDigest),
		TargetAuthorityRoot:       executionpin.Digest(contract.LineageForwardingDigest),
		TargetCount:               execution.Recipe.TargetCount,
		ExecutionContractDigest:   executionpin.Digest(contract.ProtocolProgramDigest),
		LedgerHomeGroup:           executionpin.ID(homeRoute.Group.GroupID),
	}
	if !validReplicatedRoute(homeRoute) || !binding.Valid() ||
		contract.CatalogGeneration != execution.Recipe.CatalogGeneration ||
		contract.TargetCount != execution.Recipe.TargetCount ||
		contract.KeyDigest != execution.Recipe.KeyDigest ||
		contract.RequestDigest != execution.Recipe.RequestDigest {
		return executionpin.Binding{}, ErrDurableRequestConflict
	}
	return binding, nil
}

// DurableRequestLedgerKeyFromExecutionPin rebuilds the full ledger key of the
// request an execution pin fences. Ledger reads require the full key; the pin
// binding carries it so an active-pin scan reaches each durable request.
func DurableRequestLedgerKeyFromExecutionPin(record executionpin.Record) (DurableRequestLedgerKey, error) {
	if !record.Valid() {
		return DurableRequestLedgerKey{}, ErrDurableRequestConflict
	}
	key, _, err := replication.ExecutionPinRequestKey(record.Binding)
	if err != nil {
		return DurableRequestLedgerKey{}, errors.Join(err, ErrDurableRequestConflict)
	}
	return DurableRequestLedgerKey{
		RequestKey: key, Digest: replication.Digest(record.Binding.RequestDigest),
	}, nil
}

// BindDurableRequestExecutionPin installs the exact acquired certificate pair
// and its catalog-group route. The binding digest is checked against the
// sealed recipe once; waves then carry the immutable lease certificate.
func BindDurableRequestExecutionPin(
	execution DurableRequestTypedExecutionContext,
	route ReplicatedRoute,
	acquire executionpin.AcquireCertificate,
	lease executionpin.LeaseCertificate,
) (DurableRequestTypedExecutionContext, error) {
	if !validReplicatedRoute(route) || !acquire.Valid() || !lease.Valid() ||
		acquire.PinID != lease.PinID {
		return DurableRequestTypedExecutionContext{}, ErrDurableRequestConflict
	}
	acquireDigest, err := executionpin.AcquireCertificateDigest(acquire)
	bindingDigest, bindingErr := executionpin.BindingDigest(acquire.Binding)
	wantBinding, wantErr := BuildDurableRequestExecutionPinBinding(execution)
	if err != nil || bindingErr != nil || acquireDigest != lease.AcquireCertificateDigest ||
		wantErr != nil || acquire.Binding != wantBinding ||
		replication.Digest(bindingDigest) != execution.Recipe.Contract.PinDigest {
		return DurableRequestTypedExecutionContext{}, errors.Join(err, bindingErr, wantErr, ErrDurableRequestConflict)
	}
	execution.ExecutionPinRoute = route
	execution.ExecutionPinAcquire = acquire
	execution.ExecutionPinLease = lease
	return execution, nil
}

// DurableRequestTypedRunner is the production runner boundary for the typed
// requestledger lifecycle. It is intentionally separate from the coarse
// StepJournal adapter until the shipped executor is switched atomically.
type DurableRequestTypedRunner interface {
	RunTyped(
		context.Context,
		DurableRequestTypedExecutionContext,
	) (DurableRequestTerminalResult, error)
}

// DurableRequestTerminalAuthority is the deterministic, restart-reconstructible
// authority needed after the distributed transaction is retired. Cursor bytes
// are authenticated by the sealed recipe. AckToken is derived with a stable
// deployment key instead of generated at the outcome-unknown boundary.
type DurableRequestTerminalAuthority struct {
	CommitCursor []byte
	AbortCursor  []byte
	AckToken     requestledger.AckToken
	Release      executionpin.Command
}

type DurableRequestAckDerivationKey [sha256.Size]byte

func NewDurableRequestTerminalAuthority(
	execution DurableRequestTypedExecutionContext,
	ackKey DurableRequestAckDerivationKey,
	commitCursor []byte,
	abortCursor []byte,
	release executionpin.Command,
) (DurableRequestTerminalAuthority, error) {
	contract := execution.Recipe.Contract
	wantBinding, bindingErr := BuildDurableRequestExecutionPinBinding(execution)
	if ackKey == (DurableRequestAckDerivationKey{}) || len(commitCursor) == 0 ||
		len(commitCursor) > requestledger.MaxContinuationCursorBytes || len(abortCursor) == 0 ||
		len(abortCursor) > requestledger.MaxContinuationCursorBytes ||
		requestledger.NextStateDigest(contract.CommitTransitionTag, commitCursor) !=
			requestledger.Digest(contract.CommitTerminalStateDigest) ||
		requestledger.NextStateDigest(contract.AbortTransitionTag, abortCursor) !=
			requestledger.Digest(contract.AbortTerminalStateDigest) ||
		release.Operation != executionpin.OperationRelease ||
		release.PrepareTerminalDigest != (executionpin.Digest{}) ||
		bindingErr != nil || release.Binding != wantBinding {
		return DurableRequestTerminalAuthority{}, errors.Join(bindingErr, ErrDurableRequestConflict)
	}
	bindingDigest, err := executionpin.BindingDigest(release.Binding)
	if err != nil || bindingDigest != executionpin.Digest(contract.PinDigest) {
		return DurableRequestTerminalAuthority{}, errors.Join(err, ErrDurableRequestConflict)
	}
	check := release
	check.PrepareTerminalDigest = executionpin.Digest{1}
	if !check.Valid() {
		return DurableRequestTerminalAuthority{}, ErrDurableRequestConflict
	}
	mac := hmac.New(sha256.New, ackKey[:])
	_, _ = mac.Write([]byte("vibedb/durable-request/ack-token/typed-1\x00"))
	_, _ = mac.Write(execution.Key.RequestKey.TenantDigest[:])
	_, _ = mac.Write(execution.Recipe.KeyDigest[:])
	_, _ = mac.Write(execution.Recipe.RequestDigest[:])
	_, _ = mac.Write(execution.Recipe.Contract.TerminalContractDigest[:])
	var token requestledger.AckToken
	_ = mac.Sum(token[:0])
	if token == (requestledger.AckToken{}) {
		return DurableRequestTerminalAuthority{}, ErrDurableRequest
	}
	return DurableRequestTerminalAuthority{
		CommitCursor: append([]byte(nil), commitCursor...),
		AbortCursor:  append([]byte(nil), abortCursor...),
		AckToken:     token,
		Release:      release,
	}, nil
}

func NewDurableRequestTypedExecutionContext(
	home DurableRequestLedgerHome,
	key DurableRequestLedgerKey,
	recipe DurableRequestRecipe,
) (DurableRequestTypedExecutionContext, error) {
	targets, ok := recipe.TargetStream.(DurableRequestReplayableTargetStream)
	if !ok || targets == nil || len(recipe.Targets) != 0 ||
		home.Identity == (replication.Digest{}) || home.Point == (requestledger.LedgerHome{}) ||
		!key.RequestKey.Valid() || key.Digest == (replication.Digest{}) ||
		len(recipe.Tenant) == 0 || len(recipe.Tenant) > replication.MaxIdentityBytes ||
		recipe.RequestID == (replication.ID128{}) || recipe.RequestDigest == (replication.Digest{}) ||
		recipe.KeyDigest == (replication.Digest{}) || recipe.TargetCount == 0 {
		return DurableRequestTypedExecutionContext{}, ErrDurableRequest
	}
	keyDigest, err := requestledger.KeyDigest(key.RequestKey)
	derivedHome, homeErr := requestledger.Home(key.RequestKey)
	if err != nil || homeErr != nil || derivedHome != home.Point ||
		replication.Digest(keyDigest) != recipe.KeyDigest || key.Digest != recipe.RequestDigest ||
		recipe.RequestID != replication.ID128(key.RequestKey.Request) ||
		requestledger.Digest(sha256.Sum256(recipe.Tenant)) != key.RequestKey.TenantDigest ||
		recipe.Contract.KeyDigest != recipe.KeyDigest ||
		recipe.Contract.RequestDigest != recipe.RequestDigest ||
		recipe.Contract.TargetCount != recipe.TargetCount ||
		recipe.Contract.CatalogGeneration != recipe.CatalogGeneration ||
		recipe.Identity.CatalogGeneration != recipe.CatalogGeneration ||
		recipe.Identity.ID == ([16]byte{}) {
		return DurableRequestTypedExecutionContext{}, errors.Join(err, homeErr, ErrDurableRequestConflict)
	}
	recipe.TargetStream = targets
	return DurableRequestTypedExecutionContext{
		Home: home, Key: key, Recipe: recipe, Targets: targets,
	}, nil
}
