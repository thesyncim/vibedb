package replicatedstate

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/requestledger"
)

// requestLedgerImageScanner authenticates the hidden ledger image in one
// ordered pass. Storage keys keep one request contiguous, so reopen scratch is
// constant-sized regardless of retained request count.
type requestLedgerImageScanner struct {
	capacity  uint64
	cleanup   uint64
	authority RequestLedgerRange

	rows, resident, reserved uint64
	ackRows, ackBytes        uint64

	current                                                   bool
	home                                                      requestledger.LedgerHome
	key                                                       requestledger.Digest
	requestRows                                               uint64
	requestBytes                                              uint64
	ackRowBytes                                               uint64
	head                                                      requestledger.HeadRecord
	inlinePlan                                                []byte
	ack                                                       requestledger.AckRecord
	pending                                                   requestledger.PendingWaveRecord
	continuation                                              requestledger.ContinuationRecord
	terminal                                                  requestledger.TerminalRecord
	payloadBuild                                              requestledger.PayloadBuildRecord
	routePin                                                  requestledger.RoutePinRecord
	prepared                                                  requestledger.PreparedTerminalRecord
	schemaPin                                                 requestledger.SchemaPinReleaseRecord
	headFound                                                 bool
	ackFound                                                  bool
	pendingFound                                              bool
	continuationFound                                         bool
	terminalFound                                             bool
	payloadBuildFound                                         bool
	routePinFound, preparedFound, schemaPinFound              bool
	pendingBytes, continuationBytes                           int
	routePinBytes, preparedBytes, schemaPinBytes              int
	payloadResident                                           uint64
	pageCount, pageBytes, pageFirstOrdinal                    uint64
	pageChain, pageRoot                                       requestledger.Digest
	payloadChunkCount, payloadChunkBytes, payloadFirstOrdinal uint64
	payloadChunkDataBytes                                     uint64
	payloadChunkContent, payloadChunkBuild, payloadChunkChain requestledger.Digest

	issuerHighwaters                                         map[requestLedgerIssuerScanKey]requestledger.IssuerHighwaterRecord
	expectedIssuerSequences, actualIssuerSequences           uint64
	expectedIssuerSequenceDigest, actualIssuerSequenceDigest requestledger.Digest
	expectedPlanningExpiry, actualPlanningExpiry             uint64
	expectedPlanningExpiryDigest, actualPlanningExpiryDigest requestledger.Digest
	expectedOpenRequests, actualOpenRequests                 uint64
	expectedOpenRequestDigest, actualOpenRequestDigest       requestledger.Digest
}

type requestLedgerIssuerScanKey struct {
	home   requestledger.LedgerHome
	issuer requestledger.Digest
}

func newRequestLedgerImageScanner(capacity, cleanup uint64, authority RequestLedgerRange) requestLedgerImageScanner {
	return requestLedgerImageScanner{capacity: capacity, cleanup: cleanup, authority: authority}
}

func (scan *requestLedgerImageScanner) observe(key, value []byte) error {
	if scan == nil || !scan.authority.enabled() {
		return ErrStateCorrupt
	}
	view, err := requestledger.OpenStorageKey(key)
	if err != nil || !scan.authority.contains(view.Home) {
		return errors.Join(err, ErrStateCorrupt)
	}
	if scan.current && (scan.home != view.Home || scan.key != view.Key) {
		if err := scan.finishRequest(); err != nil {
			return err
		}
		scan.resetRequest()
	}
	if !scan.current {
		scan.current, scan.home, scan.key = true, view.Home, view.Key
	}
	rowBytes := uint64(len(key) + len(value))
	if scan.rows == math.MaxUint64 || scan.resident > math.MaxUint64-rowBytes ||
		scan.requestRows == math.MaxUint64 || scan.requestBytes > math.MaxUint64-rowBytes {
		return ErrStateCorrupt
	}
	scan.rows++
	scan.resident += rowBytes
	scan.requestRows++
	scan.requestBytes += rowBytes

	switch view.Kind {
	case requestledger.StorageHead:
		if scan.headFound {
			return ErrStateCorrupt
		}
		scan.head, err = requestledger.OpenHead(value)
		if err == nil && scan.head.KeyDigest == view.Key {
			var home requestledger.LedgerHome
			home, err = requestledger.Home(scan.head.Key)
			if err == nil && home != view.Home {
				err = ErrStateCorrupt
			}
		} else if err == nil {
			err = ErrStateCorrupt
		}
		scan.headFound = err == nil
		if err == nil {
			// RangeRaw's value is borrowed only during this callback. Head is
			// revalidated during final reservation accounting, including its
			// inline plan. Own only that bounded plan and reuse its storage for
			// the next request; never retain the entire overflow row.
			if cap(scan.inlinePlan) < len(scan.head.InlinePlan) {
				scan.inlinePlan = make([]byte, len(scan.head.InlinePlan))
			} else {
				scan.inlinePlan = scan.inlinePlan[:len(scan.head.InlinePlan)]
			}
			copy(scan.inlinePlan, scan.head.InlinePlan)
			scan.head.InlinePlan = scan.inlinePlan
		}
	case requestledger.StoragePlanPage:
		page, openErr := requestledger.OpenPlanPage(value)
		if openErr != nil || page.KeyDigest != view.Key || page.Ordinal != view.Ordinal ||
			(scan.pageCount != 0 && (page.Ordinal != scan.pageFirstOrdinal+scan.pageCount ||
				page.PreviousChain != scan.pageChain)) ||
			(scan.pageCount != 0 && page.PlanRoot != scan.pageRoot) ||
			scan.pageBytes > math.MaxUint64-uint64(len(page.Data)) {
			err = errors.Join(openErr, ErrStateCorrupt)
			break
		}
		if scan.pageCount == 0 {
			scan.pageFirstOrdinal = page.Ordinal
			scan.pageRoot = page.PlanRoot
		}
		scan.pageCount++
		scan.pageBytes += uint64(len(page.Data))
		scan.pageChain = page.Chain
	case requestledger.StoragePending:
		if scan.pendingFound {
			return ErrStateCorrupt
		}
		var scratch [requestledger.MaxPendingWaveSteps]requestledger.StepRef
		pending, openErr := requestledger.OpenPendingWaveInto(value, scratch[:])
		if openErr != nil || pending.Key() != view.Key {
			err = errors.Join(openErr, ErrStateCorrupt)
			break
		}
		scan.pending = pending.Record()
		scan.pending.Steps = nil
		scan.pendingBytes = len(value)
		scan.pendingFound = true
	case requestledger.StorageContinuation:
		if scan.continuationFound {
			return ErrStateCorrupt
		}
		scan.continuation, err = requestledger.OpenContinuation(value)
		if err == nil && scan.continuation.KeyDigest != view.Key {
			err = ErrStateCorrupt
		}
		scan.continuationBytes = len(value)
		scan.continuationFound = err == nil
		// Open authenticated the variable bytes; only copied digests and
		// scalar fields participate in the remaining cross-row checks.
		scan.continuation.Cursor, scan.continuation.Observation = nil, nil
	case requestledger.StorageTerminal:
		if scan.terminalFound {
			return ErrStateCorrupt
		}
		scan.terminal, err = requestledger.OpenTerminal(value)
		if err == nil && scan.terminal.KeyDigest != view.Key {
			err = ErrStateCorrupt
		}
		scan.terminalFound = err == nil
		scan.terminal.Result = nil
	case requestledger.StorageAck:
		if scan.ackFound {
			return ErrStateCorrupt
		}
		scan.ack, err = requestledger.OpenAck(value)
		if err == nil && scan.ack.KeyDigest == view.Key {
			var home requestledger.LedgerHome
			home, err = requestledger.Home(scan.ack.Key)
			if err == nil && home != view.Home {
				err = ErrStateCorrupt
			}
		} else if err == nil {
			err = ErrStateCorrupt
		}
		if err == nil {
			if scan.ackRows == math.MaxUint64 || scan.ackBytes > math.MaxUint64-rowBytes {
				return ErrStateCorrupt
			}
			scan.ackFound = true
			scan.ackRowBytes = rowBytes
			scan.ackRows++
			scan.ackBytes += rowBytes
		}
	case requestledger.StoragePayloadChunk:
		chunk, openErr := requestledger.OpenPayloadChunk(value)
		if openErr != nil || chunk.KeyDigest != view.Key || chunk.ContentRoot != view.Content ||
			chunk.Ordinal != view.Ordinal ||
			(scan.payloadChunkCount != 0 && (chunk.Ordinal != scan.payloadFirstOrdinal+scan.payloadChunkCount ||
				chunk.PreviousChain != scan.payloadChunkChain)) ||
			(scan.payloadChunkCount != 0 && (chunk.ContentRoot != scan.payloadChunkContent ||
				chunk.BuildDigest != scan.payloadChunkBuild)) ||
			scan.payloadChunkBytes > math.MaxUint64-rowBytes ||
			scan.payloadChunkDataBytes > math.MaxUint64-uint64(len(chunk.Data)) {
			err = errors.Join(openErr, ErrStateCorrupt)
			break
		}
		if scan.payloadChunkCount == 0 {
			scan.payloadFirstOrdinal = chunk.Ordinal
			scan.payloadChunkContent, scan.payloadChunkBuild = chunk.ContentRoot, chunk.BuildDigest
		}
		scan.payloadChunkCount++
		scan.payloadChunkBytes += rowBytes
		scan.payloadChunkDataBytes += uint64(len(chunk.Data))
		scan.payloadResident += rowBytes
		scan.payloadChunkChain = chunk.Chain
	case requestledger.StoragePayloadBuild:
		if scan.payloadBuildFound {
			return ErrStateCorrupt
		}
		scan.payloadBuild, err = requestledger.OpenPayloadBuild(value)
		if err == nil && scan.payloadBuild.KeyDigest != view.Key {
			err = ErrStateCorrupt
		}
		if err == nil {
			scan.payloadBuildFound = true
			if scan.payloadResident > math.MaxUint64-rowBytes {
				return ErrStateCorrupt
			}
			scan.payloadResident += rowBytes
		}
	case requestledger.StorageRoutePin:
		if scan.routePinFound {
			return ErrStateCorrupt
		}
		scan.routePin, err = requestledger.OpenRoutePin(value)
		if err == nil && scan.routePin.KeyDigest != view.Key {
			err = ErrStateCorrupt
		}
		scan.routePinBytes, scan.routePinFound = len(value), err == nil
		scan.routePin.Command, scan.routePin.Completion = nil, nil
	case requestledger.StoragePrepared:
		if scan.preparedFound {
			return ErrStateCorrupt
		}
		scan.prepared, err = requestledger.OpenPreparedTerminal(value)
		if err == nil && scan.prepared.KeyDigest != view.Key {
			err = ErrStateCorrupt
		}
		scan.preparedBytes, scan.preparedFound = len(value), err == nil
		scan.prepared.Result = nil
	case requestledger.StorageSchemaPin:
		if scan.schemaPinFound {
			return ErrStateCorrupt
		}
		scan.schemaPin, err = requestledger.OpenSchemaPinRelease(value)
		if err == nil && scan.schemaPin.KeyDigest != view.Key {
			err = ErrStateCorrupt
		}
		scan.schemaPinBytes, scan.schemaPinFound = len(value), err == nil
		scan.schemaPin.Command, scan.schemaPin.Completion = nil, nil
	default:
		err = ErrStateCorrupt
	}
	return err
}

func (scan *requestLedgerImageScanner) finishRequest() error {
	if scan == nil || !scan.current || scan.requestRows == 0 {
		return nil
	}
	if scan.ackFound {
		// A not-executed tombstone is written collected by the retire that
		// deleted its head: its request has no other row, and (checked against
		// the heads) no open-request row.
		if scan.ack.NotExecuted() && (!requestledger.ValidNotExecutedTombstone(scan.ack) ||
			scan.requestBytes != scan.ackRowBytes || scan.headFound) {
			return fmt.Errorf("%w: request ledger not-executed tombstone", ErrStateCorrupt)
		}
		if scan.requestBytes < scan.ackRowBytes ||
			scan.ack.PriorEncodedBytes < scan.ack.ReclaimedBytes ||
			scan.requestBytes-scan.ackRowBytes != scan.ack.PriorEncodedBytes-scan.ack.ReclaimedBytes ||
			(scan.ack.GCPhase == requestledger.AckGCComplete && scan.requestBytes != scan.ackRowBytes) {
			return fmt.Errorf("%w: request ledger ACK accounting", ErrStateCorrupt)
		}
		if scan.headFound && (scan.head.Key != scan.ack.Key || scan.head.RequestDigest != scan.ack.RequestDigest ||
			scan.head.PlanRoot != scan.ack.PlanRoot) {
			return fmt.Errorf("%w: request ledger ACK identity", ErrStateCorrupt)
		}
		if scan.pageCount != 0 && scan.pageRoot != scan.ack.PlanRoot ||
			scan.pendingFound && (scan.pending.KeyDigest != scan.ack.KeyDigest ||
				scan.pending.RequestDigest != scan.ack.RequestDigest || scan.pending.PlanRoot != scan.ack.PlanRoot) ||
			scan.continuationFound && (scan.continuation.KeyDigest != scan.ack.KeyDigest ||
				scan.continuation.RequestDigest != scan.ack.RequestDigest || scan.continuation.PlanRoot != scan.ack.PlanRoot) ||
			scan.terminalFound && (scan.terminal.KeyDigest != scan.ack.KeyDigest ||
				scan.terminal.RequestDigest != scan.ack.RequestDigest || scan.terminal.PlanRoot != scan.ack.PlanRoot ||
				scan.terminal.ResultDigest != scan.ack.ResultDigest) ||
			scan.payloadBuildFound && (scan.payloadBuild.KeyDigest != scan.ack.KeyDigest ||
				scan.payloadBuild.RequestDigest != scan.ack.RequestDigest || scan.payloadBuild.PlanRoot != scan.ack.PlanRoot) ||
			scan.routePinFound && (scan.routePin.KeyDigest != scan.ack.KeyDigest ||
				scan.routePin.RequestDigest != scan.ack.RequestDigest || scan.routePin.PlanRoot != scan.ack.PlanRoot) ||
			scan.preparedFound && (scan.prepared.KeyDigest != scan.ack.KeyDigest ||
				scan.prepared.RequestDigest != scan.ack.RequestDigest || scan.prepared.PlanRoot != scan.ack.PlanRoot ||
				scan.prepared.ResultDigest != scan.ack.ResultDigest) ||
			scan.schemaPinFound && (scan.schemaPin.KeyDigest != scan.ack.KeyDigest ||
				scan.schemaPin.RequestDigest != scan.ack.RequestDigest || scan.schemaPin.PlanRoot != scan.ack.PlanRoot) {
			return fmt.Errorf("%w: request ledger ACK child identity", ErrStateCorrupt)
		}
		return scan.expectIssuerSequence(scan.ack.Key, scan.ack.RequestDigest, &scan.ack)
	}
	// An Expired head mid-cleanup has deleted pages [0, ExpiredCleanupNextPage);
	// every earlier page is full-size, so the resident pages are the suffix.
	var cleanedPages, cleanedBytes uint64
	if scan.headFound {
		cleanedPages = scan.head.ExpiredCleanupNextPage
		if cleanedPages > scan.head.AppendedPageCount || cleanedPages > math.MaxUint64/requestledger.MaxPlanPageBytes ||
			cleanedPages*requestledger.MaxPlanPageBytes > scan.head.AppendedPlanBytes {
			return fmt.Errorf("%w: request ledger plan cleanup cursor", ErrStateCorrupt)
		}
		cleanedBytes = cleanedPages * requestledger.MaxPlanPageBytes
	}
	residentPagesMatch := scan.pageCount == scan.head.AppendedPageCount-cleanedPages &&
		scan.pageBytes == scan.head.AppendedPlanBytes-cleanedBytes && scan.pageChain == scan.head.PageChain &&
		(scan.pageCount == 0 || scan.pageFirstOrdinal == cleanedPages)
	if !scan.headFound || scan.head.KeyDigest != scan.key || !residentPagesMatch {
		// Inline plan bytes live in Head rather than page rows.
		if !scan.headFound || scan.head.PlanPageCount != 0 || scan.pageCount != 0 || scan.pageBytes != 0 ||
			scan.pageChain != (requestledger.Digest{}) {
			return fmt.Errorf("%w: request ledger plan image", ErrStateCorrupt)
		}
	}
	if scan.head.PlanPageCount != 0 && !residentPagesMatch {
		return fmt.Errorf("%w: request ledger page chain", ErrStateCorrupt)
	}
	if scan.pendingFound && (scan.pending.KeyDigest != scan.head.KeyDigest ||
		scan.pending.RequestDigest != scan.head.RequestDigest || scan.pending.PlanRoot != scan.head.PlanRoot ||
		scan.pending.Revision != scan.head.Revision || scan.pending.WaveOrdinal != scan.head.NextStepOrdinal ||
		scan.pending.PriorContinuationDigest != scan.head.ContinuationDigest) {
		return fmt.Errorf("%w: request ledger pending", ErrStateCorrupt)
	}
	if scan.continuationFound && (scan.continuation.KeyDigest != scan.head.KeyDigest ||
		scan.continuation.RequestDigest != scan.head.RequestDigest || scan.continuation.PlanRoot != scan.head.PlanRoot ||
		scan.continuation.ContinuationDigest != scan.head.ContinuationDigest) {
		return fmt.Errorf("%w: request ledger continuation", ErrStateCorrupt)
	}
	if scan.terminalFound != (scan.head.Phase == requestledger.PhaseTerminal) ||
		scan.terminalFound && (scan.terminal.KeyDigest != scan.head.KeyDigest ||
			scan.terminal.RequestDigest != scan.head.RequestDigest || scan.terminal.PlanRoot != scan.head.PlanRoot ||
			scan.terminal.Revision != scan.head.Revision || scan.pendingFound || !scan.continuationFound) {
		return fmt.Errorf("%w: request ledger terminal", ErrStateCorrupt)
	}
	if scan.head.Phase == requestledger.PhasePlanning &&
		(scan.pendingFound || scan.continuationFound || scan.terminalFound || scan.payloadBuildFound ||
			scan.routePinFound || scan.preparedFound || scan.schemaPinFound || scan.payloadChunkCount != 0) {
		return fmt.Errorf("%w: request ledger planning children", ErrStateCorrupt)
	}
	if scan.head.Phase == requestledger.PhasePlanning {
		expiry, expiryErr := requestledger.NewPlanningExpiryIndexRecord(scan.head)
		if expiryErr != nil || scan.expectedPlanningExpiry == math.MaxUint64 {
			return errors.Join(expiryErr, ErrStateCorrupt)
		}
		scan.expectedPlanningExpiry++
		xorRequestLedgerDigest(&scan.expectedPlanningExpiryDigest,
			requestledger.PlanningExpiryIndexDigest(expiry))
	}
	if requestledger.PhaseOpen(scan.head.Phase) {
		var openKey [requestledger.OpenRequestKeyBytes]byte
		if _, openErr := requestledger.AppendOpenRequestKey(openKey[:0], scan.head.Key); openErr != nil ||
			scan.expectedOpenRequests == math.MaxUint64 {
			return errors.Join(openErr, ErrStateCorrupt)
		}
		scan.expectedOpenRequests++
		xorRequestLedgerDigest(&scan.expectedOpenRequestDigest, requestledger.Digest(sha256.Sum256(openKey[:])))
	}
	if scan.payloadBuildFound {
		build := scan.payloadBuild
		if scan.head.Phase != requestledger.PhaseSealed || build.RequestDigest != scan.head.RequestDigest ||
			build.PlanRoot != scan.head.PlanRoot || build.StagedBytes > build.TotalBytes ||
			build.ContentRoot != scan.payloadChunkContent && scan.payloadChunkCount != 0 ||
			build.BuildDigest != scan.payloadChunkBuild && scan.payloadChunkCount != 0 ||
			build.Chain != scan.payloadChunkChain {
			return fmt.Errorf("%w: request ledger payload build", ErrStateCorrupt)
		}
		if scan.head.CleanupBuildDigest != (requestledger.Digest{}) {
			if build.Phase != requestledger.PayloadBuildSealed ||
				build.BuildDigest != scan.head.CleanupBuildDigest ||
				build.WaveOrdinal == ^uint64(0) || build.WaveOrdinal+1 != scan.head.NextStepOrdinal ||
				!scan.continuationFound ||
				build.PriorContinuationDigest != scan.continuation.PriorContinuationDigest ||
				scan.payloadFirstOrdinal != scan.head.CleanupNextChunk ||
				scan.payloadChunkCount != scan.head.CleanupChunkCount-scan.head.CleanupNextChunk ||
				scan.payloadResident != scan.head.CleanupPayloadBytes {
				return fmt.Errorf("%w: request ledger payload cleanup", ErrStateCorrupt)
			}
		} else if build.WaveOrdinal != scan.head.NextStepOrdinal ||
			build.PriorContinuationDigest != scan.head.ContinuationDigest ||
			scan.payloadFirstOrdinal != 0 || build.NextChunkOrdinal != scan.payloadChunkCount ||
			build.StagedBytes != scan.payloadChunkDataBytes {
			return fmt.Errorf("%w: request ledger payload staging", ErrStateCorrupt)
		}
	} else if scan.payloadChunkCount != 0 {
		return fmt.Errorf("%w: request ledger orphan payload chunks", ErrStateCorrupt)
	}
	if scan.routePinFound {
		pin := scan.routePin
		if scan.head.Phase != requestledger.PhaseSealed || pin.KeyDigest != scan.head.KeyDigest ||
			pin.RequestDigest != scan.head.RequestDigest || pin.PlanRoot != scan.head.PlanRoot {
			return fmt.Errorf("%w: request ledger route pin", ErrStateCorrupt)
		}
		switch pin.Phase {
		case requestledger.RoutePinAcquiring:
			if scan.pendingFound || pin.WaveOrdinal != scan.head.NextStepOrdinal ||
				pin.PriorContinuationDigest != scan.head.ContinuationDigest ||
				scan.head.OutstandingRoutePinDigest != (requestledger.Digest{}) {
				return fmt.Errorf("%w: request ledger acquiring route pin", ErrStateCorrupt)
			}
		case requestledger.RoutePinAcquired:
			beforeDispatch := pin.WaveOrdinal == scan.head.NextStepOrdinal &&
				pin.PriorContinuationDigest == scan.head.ContinuationDigest &&
				scan.head.OutstandingRoutePinDigest == (requestledger.Digest{})
			afterDispatch := pin.WaveOrdinal != ^uint64(0) && pin.WaveOrdinal+1 == scan.head.NextStepOrdinal &&
				scan.head.OutstandingRoutePinDigest == pin.AcquiredEvidenceDigest
			if !beforeDispatch && !afterDispatch || scan.pendingFound && !beforeDispatch ||
				scan.pendingFound && scan.pending.RoutePinDigest != pin.AcquiredEvidenceDigest {
				return fmt.Errorf("%w: request ledger acquired route pin", ErrStateCorrupt)
			}
		case requestledger.RoutePinReleasing:
			if scan.pendingFound || pin.WaveOrdinal == ^uint64(0) ||
				pin.WaveOrdinal+1 != scan.head.NextStepOrdinal ||
				scan.head.OutstandingRoutePinDigest != pin.AcquiredEvidenceDigest {
				return fmt.Errorf("%w: request ledger releasing route pin", ErrStateCorrupt)
			}
		case requestledger.RoutePinReleased:
			if scan.pendingFound || pin.WaveOrdinal == ^uint64(0) ||
				pin.WaveOrdinal+1 != scan.head.NextStepOrdinal ||
				scan.head.OutstandingRoutePinDigest != (requestledger.Digest{}) {
				return fmt.Errorf("%w: request ledger released route pin", ErrStateCorrupt)
			}
		default:
			return fmt.Errorf("%w: request ledger route pin phase", ErrStateCorrupt)
		}
	} else if scan.head.OutstandingRoutePinDigest != (requestledger.Digest{}) ||
		scan.pendingFound && scan.pending.RoutePinDigest != (requestledger.Digest{}) {
		// Without a route-pin row every wave is pinless: nothing is outstanding
		// and the pending wave names no pin.
		return fmt.Errorf("%w: request ledger pinless wave", ErrStateCorrupt)
	}
	if scan.preparedFound != (scan.head.Phase == requestledger.PhasePrepared) ||
		scan.preparedFound && (scan.prepared.KeyDigest != scan.head.KeyDigest ||
			scan.prepared.RequestDigest != scan.head.RequestDigest || scan.prepared.PlanRoot != scan.head.PlanRoot ||
			scan.prepared.TerminalContractDigest != scan.head.TerminalContractDigest ||
			scan.prepared.FinalContinuationDigest != scan.head.ContinuationDigest ||
			scan.prepared.CatalogGeneration != scan.head.CatalogGeneration ||
			scan.prepared.PinID != scan.head.PinID || scan.prepared.PinDigest != scan.head.PinDigest ||
			scan.prepared.RouteSchemaCertificateDigest != scan.head.RouteSchemaCertificateDigest ||
			scan.prepared.PreparedDigest != scan.head.PreparedTerminalDigest) {
		return fmt.Errorf("%w: request ledger prepared terminal", ErrStateCorrupt)
	}
	if scan.schemaPinFound && (!scan.preparedFound ||
		scan.schemaPin.KeyDigest != scan.head.KeyDigest ||
		scan.schemaPin.RequestDigest != scan.head.RequestDigest ||
		scan.schemaPin.PlanRoot != scan.head.PlanRoot ||
		scan.schemaPin.PreparedTerminalDigest != scan.prepared.PreparedDigest ||
		scan.schemaPin.CatalogGeneration != scan.head.CatalogGeneration ||
		scan.schemaPin.PinID != scan.head.PinID || scan.schemaPin.PinDigest != scan.head.PinDigest ||
		scan.schemaPin.RouteSchemaCertificateDigest != scan.head.RouteSchemaCertificateDigest ||
		scan.schemaPin.Revision != scan.head.Revision ||
		scan.schemaPin.Phase != requestledger.SchemaPinReleased ||
		scan.head.SchemaPinReleaseCertificateDigest != scan.schemaPin.CertificateDigest) {
		return fmt.Errorf("%w: request ledger schema pin", ErrStateCorrupt)
	}
	if scan.preparedFound && !scan.schemaPinFound &&
		(scan.prepared.Revision != scan.head.Revision ||
			scan.head.SchemaPinReleaseCertificateDigest != (requestledger.Digest{})) {
		return fmt.Errorf("%w: request ledger prepared revision", ErrStateCorrupt)
	}
	reserved, ok := requestLedgerReservedBytes(
		scan.head, requestLedgerMaterialized{
			pendingBytes: scan.pendingBytes, continuationBytes: scan.continuationBytes,
			routePinBytes: scan.routePinBytes, preparedBytes: scan.preparedBytes,
			schemaPinBytes: scan.schemaPinBytes, payloadResident: scan.payloadResident,
		},
	)
	if !ok || scan.reserved > math.MaxUint64-reserved {
		return fmt.Errorf("%w: request ledger reservation", ErrStateCorrupt)
	}
	scan.reserved += reserved
	return scan.expectIssuerSequence(scan.head.Key, scan.head.RequestDigest, nil)
}

func (scan *requestLedgerImageScanner) expectIssuerSequence(
	key requestledger.RequestKey,
	requestDigest requestledger.Digest,
	ack *requestledger.AckRecord,
) error {
	if key.IssuerEpoch == 0 {
		return nil
	}
	sequence, err := requestledger.NewIssuerSequence(key, requestDigest)
	if err != nil {
		return errors.Join(err, ErrStateCorrupt)
	}
	if ack != nil && ack.GCPhase == requestledger.AckGCComplete {
		sequence, err = requestledger.MarkIssuerSequenceGCComplete(sequence, *ack, sequence.Revision+1)
		if err != nil {
			return errors.Join(err, ErrStateCorrupt)
		}
	}
	if scan.expectedIssuerSequences == math.MaxUint64 {
		return ErrStateCorrupt
	}
	scan.expectedIssuerSequences++
	xorRequestLedgerDigest(&scan.expectedIssuerSequenceDigest, sequence.RecordDigest)
	return nil
}

func (scan *requestLedgerImageScanner) observeIssuerHighwater(key, value []byte) error {
	if scan == nil || !scan.authority.enabled() {
		return ErrStateCorrupt
	}
	if scan.current {
		if err := scan.finishRequest(); err != nil {
			return err
		}
		scan.resetRequest()
	}
	home, issuer, err := requestledger.OpenIssuerHighwaterKey(key)
	record, openErr := requestledger.OpenIssuerHighwater(value)
	if err != nil || openErr != nil || !scan.authority.contains(home) ||
		record.Home != home || record.IssuerDigest != issuer {
		return errors.Join(err, openErr, ErrStateCorrupt)
	}
	identity := requestLedgerIssuerScanKey{home: home, issuer: issuer}
	if scan.issuerHighwaters == nil {
		scan.issuerHighwaters = make(map[requestLedgerIssuerScanKey]requestledger.IssuerHighwaterRecord)
	}
	if _, duplicate := scan.issuerHighwaters[identity]; duplicate {
		return ErrStateCorrupt
	}
	scan.issuerHighwaters[identity] = record
	return scan.addIssuerRowBytes(key, value)
}

func (scan *requestLedgerImageScanner) observePlanningExpiry(key, value []byte) error {
	if scan == nil || !scan.authority.enabled() {
		return ErrStateCorrupt
	}
	if scan.current {
		if err := scan.finishRequest(); err != nil {
			return err
		}
		scan.resetRequest()
	}
	index, home, digest, keyErr := requestledger.OpenPlanningExpiryKey(key)
	record, openErr := requestledger.OpenPlanningExpiryIndex(value)
	if keyErr != nil || openErr != nil || !scan.authority.contains(home) ||
		record.ExpiryAppliedIndex != index || record.Home != home || record.KeyDigest != digest ||
		scan.actualPlanningExpiry == math.MaxUint64 {
		return errors.Join(keyErr, openErr, ErrStateCorrupt)
	}
	scan.actualPlanningExpiry++
	xorRequestLedgerDigest(&scan.actualPlanningExpiryDigest,
		requestledger.PlanningExpiryIndexDigest(record))
	return scan.addIssuerRowBytes(key, value)
}

// observeOpenRequest admits one open-request index row. Its home must be
// inside the authority range; finish proves the rows name exactly the open
// heads by count and order-independent digest, as for planning expiry.
func (scan *requestLedgerImageScanner) observeOpenRequest(key, value []byte) error {
	if scan == nil || !scan.authority.enabled() {
		return ErrStateCorrupt
	}
	if scan.current {
		if err := scan.finishRequest(); err != nil {
			return err
		}
		scan.resetRequest()
	}
	home, _, keyErr := requestledger.OpenOpenRequestKey(key)
	if keyErr != nil || !requestledger.ValidOpenRequestValue(value) || !scan.authority.contains(home) ||
		scan.actualOpenRequests == math.MaxUint64 {
		return errors.Join(keyErr, ErrStateCorrupt)
	}
	scan.actualOpenRequests++
	xorRequestLedgerDigest(&scan.actualOpenRequestDigest, requestledger.Digest(sha256.Sum256(key)))
	return scan.addIssuerRowBytes(key, value)
}

func (scan *requestLedgerImageScanner) observeIssuerSequence(key, value []byte) error {
	if scan == nil || !scan.authority.enabled() {
		return ErrStateCorrupt
	}
	if scan.current {
		if err := scan.finishRequest(); err != nil {
			return err
		}
		scan.resetRequest()
	}
	home, issuer, ordinal, err := requestledger.OpenIssuerSequenceKey(key)
	record, openErr := requestledger.OpenIssuerSequence(value)
	highwater, highwaterFound := scan.issuerHighwaters[requestLedgerIssuerScanKey{home: home, issuer: issuer}]
	if err != nil || openErr != nil || !scan.authority.contains(home) || !highwaterFound ||
		record.Home != home || record.IssuerDigest != issuer || record.Sequence != ordinal ||
		record.Identity != highwater.Identity || record.Sequence <= highwater.HighwaterSequence {
		return errors.Join(err, openErr, ErrStateCorrupt)
	}
	if scan.actualIssuerSequences == math.MaxUint64 {
		return ErrStateCorrupt
	}
	scan.actualIssuerSequences++
	xorRequestLedgerDigest(&scan.actualIssuerSequenceDigest, record.RecordDigest)
	return scan.addIssuerRowBytes(key, value)
}

func (scan *requestLedgerImageScanner) addIssuerRowBytes(key, value []byte) error {
	rowBytes := uint64(len(key) + len(value))
	if scan.rows == math.MaxUint64 || scan.resident > math.MaxUint64-rowBytes {
		return ErrStateCorrupt
	}
	scan.rows++
	scan.resident += rowBytes
	return nil
}

func xorRequestLedgerDigest(dst *requestledger.Digest, value requestledger.Digest) {
	for at := range dst {
		dst[at] ^= value[at]
	}
}

func (scan *requestLedgerImageScanner) resetRequest() {
	capacity, cleanup, authority := scan.capacity, scan.cleanup, scan.authority
	rows, resident, reserved := scan.rows, scan.resident, scan.reserved
	ackRows, ackBytes := scan.ackRows, scan.ackBytes
	issuerHighwaters := scan.issuerHighwaters
	inlinePlan := scan.inlinePlan[:0]
	expectedIssuerSequences, actualIssuerSequences := scan.expectedIssuerSequences, scan.actualIssuerSequences
	expectedIssuerSequenceDigest, actualIssuerSequenceDigest := scan.expectedIssuerSequenceDigest, scan.actualIssuerSequenceDigest
	expectedPlanningExpiry, actualPlanningExpiry := scan.expectedPlanningExpiry, scan.actualPlanningExpiry
	expectedPlanningExpiryDigest, actualPlanningExpiryDigest := scan.expectedPlanningExpiryDigest, scan.actualPlanningExpiryDigest
	expectedOpenRequests, actualOpenRequests := scan.expectedOpenRequests, scan.actualOpenRequests
	expectedOpenRequestDigest, actualOpenRequestDigest := scan.expectedOpenRequestDigest, scan.actualOpenRequestDigest
	*scan = requestLedgerImageScanner{capacity: capacity, cleanup: cleanup, authority: authority,
		inlinePlan: inlinePlan,
		rows:       rows, resident: resident, reserved: reserved, ackRows: ackRows, ackBytes: ackBytes,
		issuerHighwaters:        issuerHighwaters,
		expectedIssuerSequences: expectedIssuerSequences, actualIssuerSequences: actualIssuerSequences,
		expectedIssuerSequenceDigest: expectedIssuerSequenceDigest,
		actualIssuerSequenceDigest:   actualIssuerSequenceDigest,
		expectedPlanningExpiry:       expectedPlanningExpiry, actualPlanningExpiry: actualPlanningExpiry,
		expectedPlanningExpiryDigest: expectedPlanningExpiryDigest,
		actualPlanningExpiryDigest:   actualPlanningExpiryDigest,
		expectedOpenRequests:         expectedOpenRequests, actualOpenRequests: actualOpenRequests,
		expectedOpenRequestDigest: expectedOpenRequestDigest,
		actualOpenRequestDigest:   actualOpenRequestDigest}
}

func (scan *requestLedgerImageScanner) finish(state State) error {
	if scan == nil {
		return ErrStateCorrupt
	}
	if err := scan.finishRequest(); err != nil {
		return err
	}
	if scan.expectedIssuerSequences != scan.actualIssuerSequences ||
		scan.expectedIssuerSequenceDigest != scan.actualIssuerSequenceDigest {
		return fmt.Errorf("%w: request ledger issuer sequence image", ErrStateCorrupt)
	}
	if scan.expectedPlanningExpiry != scan.actualPlanningExpiry ||
		scan.expectedPlanningExpiryDigest != scan.actualPlanningExpiryDigest {
		return fmt.Errorf("%w: request ledger planning expiry image", ErrStateCorrupt)
	}
	if scan.expectedOpenRequests != scan.actualOpenRequests ||
		scan.expectedOpenRequestDigest != scan.actualOpenRequestDigest {
		return fmt.Errorf("%w: request ledger open-request index image", ErrStateCorrupt)
	}
	if scan.rows != state.RequestLedgerRows || scan.resident != state.RequestLedgerResidentBytes ||
		scan.reserved != state.RequestLedgerReservedBytes || scan.ackRows != state.RequestLedgerAckRows ||
		scan.ackBytes != state.RequestLedgerAckBytes {
		return fmt.Errorf("%w: request ledger image accounting rows=%d/%d resident=%d/%d reserved=%d/%d ack=%d/%d bytes=%d/%d",
			ErrStateCorrupt, scan.rows, state.RequestLedgerRows,
			scan.resident, state.RequestLedgerResidentBytes,
			scan.reserved, state.RequestLedgerReservedBytes,
			scan.ackRows, state.RequestLedgerAckRows, scan.ackBytes, state.RequestLedgerAckBytes)
	}
	if !scan.authority.enabled() {
		if scan.rows != 0 || scan.resident != 0 || scan.reserved != 0 || scan.ackRows != 0 || scan.ackBytes != 0 {
			return ErrStateCorrupt
		}
		return nil
	}
	if scan.capacity <= scan.cleanup || scan.resident > math.MaxUint64-scan.reserved ||
		scan.resident+scan.reserved > scan.capacity-scan.cleanup {
		return fmt.Errorf("%w: request ledger capacity image", ErrStateCorrupt)
	}
	return nil
}
