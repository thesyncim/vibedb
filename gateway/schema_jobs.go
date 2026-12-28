package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"errors"

	"github.com/thesyncim/vibedb/internal/dbjob"
)

var jobsID = []byte("schema/jobs")
var jobsKey = fixedControlPlaneKey(jobsID)

const jobsDocumentLimit = dbjob.MaxBytes*4/3 + 1024

func jobDocument(raw []byte) []byte {
	doc := make([]byte, 0, base64.StdEncoding.EncodedLen(len(raw))+64)
	doc = appendControlPlaneDocumentPrefix(doc, jobsID)
	doc = append(doc, '"')
	doc = base64.StdEncoding.AppendEncode(doc, raw)
	return append(doc, '"', '}')
}

// UseSchemaJobs binds native and wire sessions to the catalog's replicated
// directory. Configure before opening the first session. settle, when set,
// lets a job queued behind a failed predecessor on its table settle it inline.
func (b *PostgreSQLBackend) UseSchemaJobs(a *ReplicatedCatalogAuthority, settle dbjob.Settle) {
	if a != nil {
		b.jobs.Store = a
		b.jobs.Settle = settle
		b.ProcedureStore = a
		b.extensionCatalog = a
		b.propertyGraphCatalog = a
		// Views and ANALYZE statistics are catalog objects on a cluster.
		if b.ViewStore == nil {
			b.ViewStore = catalogViewStore{b: b}
		}
		if b.StatsStore == nil {
			b.StatsStore = catalogStatisticsStore{b: b}
		}
		b.jobs.Coordinator = hex.EncodeToString(a.authority.Node[:])
	}
}
func (a *ReplicatedCatalogAuthority) LoadJobs(ctx context.Context) ([]byte, error) {
	result, err := a.readRaw(ctx, jobsKey, jobsDocumentLimit)
	if err != nil || !result.Found {
		return nil, err
	}
	id, data, ok := openFixedControlPlaneDocument(result.Value, len(jobsID))
	if !ok || !bytes.Equal(id, jobsID) {
		return nil, ErrReplicatedCatalog
	}
	if len(data) < 2 || data[0] != '"' || data[len(data)-1] != '"' {
		return nil, ErrReplicatedCatalog
	}
	return base64.StdEncoding.AppendDecode(nil, data[1:len(data)-1])
}
func (a *ReplicatedCatalogAuthority) SwapJobs(ctx context.Context, old, next []byte) (bool, error) {
	if len(next) > dbjob.MaxBytes || len(next) == 0 {
		return false, ErrReplicatedCatalog
	}
	var prior []byte
	if len(old) != 0 {
		prior = jobDocument(old)
	}
	return a.swapCatalogDocument(ctx, jobsKey, prior, jobDocument(next))
}

func (a *ReplicatedCatalogAuthority) swapCatalogDocument(ctx context.Context, key, prior, doc []byte) (bool, error) {
	if a == nil || a.session == nil {
		return false, ErrReplicatedCatalog
	}
	swapped := false
	err := a.withMutation(ctx, true, func(ctx context.Context) error {
		var result NativeResult
		var err error
		if len(prior) == 0 {
			result, err = a.session.PutIfAbsentOrEqual(ctx, key, doc)
		} else {
			result, err = a.session.ComparePut(ctx, key, doc, uint64(len(prior)), scalingDigest(prior))
		}
		err = scalingMutationError(result, err, a.session)
		if errors.Is(err, ErrReplicatedCatalogConflict) {
			return nil
		}
		if err != nil {
			return err
		}
		swapped = true
		return nil
	})
	return swapped, err
}
