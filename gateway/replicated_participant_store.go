package gateway

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	vibejson "github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
)

const (
	defaultReplicatedKeyReaderMaxScanRows  = 100000
	defaultReplicatedKeyReaderMaxScanBytes = int64(shardservice.MaxReplicatedSQLResultBytes)
	// interactiveIntentReadRetries bounds how often one interactive read waits
	// out another transaction's in-flight intent before it reports a conflict.
	// Intents cover whole virtual buckets, so a read can also meet an intent on
	// a different key of the same bucket; the retry absorbs short commits and
	// the conflict (SQLSTATE 40001) reports a longer one.
	interactiveIntentReadRetries = 6
	interactiveIntentReadBackoff = 5 * time.Millisecond
)

// interactiveKey encodes one row identity of an interactive transaction: the
// table name, a zero byte, and the row's native ordered primary key. The
// ordered key carries the scalar kind, so routing at COMMIT is exact.
func interactiveKey(table string, orderedKey []byte) []byte {
	key := make([]byte, len(table)+1+len(orderedKey))
	copy(key, table)
	key[len(table)] = 0
	copy(key[len(table)+1:], orderedKey)
	return key
}

func decodeInteractiveKey(key []byte) (table string, orderedKey []byte, ok bool) {
	sep := bytes.IndexByte(key, 0)
	if sep <= 0 || sep+1 >= len(key) {
		return "", nil, false
	}
	return string(key[:sep]), key[sep+1:], true
}

func interactiveScalarKey(table string, scalar distribution.Scalar) ([]byte, error) {
	var buf [replication.MaxMutationKeyBytes]byte
	ordered, ok := appendReplicatedSQLScalarKey(buf[:0], scalar)
	if !ok || len(ordered) == 0 {
		return nil, ErrReplicatedSQLTransactionUnsupported
	}
	return interactiveKey(table, ordered), nil
}

// ReplicatedKeyReaderOptions configures the read side of interactive
// transactions on an RF3 cluster.
type ReplicatedKeyReaderOptions struct {
	Catalog      *CatalogHolder
	Executor     *ReplicatedExecutor
	Refresh      RefreshFunc
	Authority    serviceauthz.Authority
	MaxScanRows  int
	MaxScanBytes int64
}

// ReplicatedKeyReader reads the latest committed row of one key with a
// linearizable leader point read and lists a table's primary keys with a
// strong scan of each shard. It keeps no row state: every read goes to the
// owning RF3 group.
type ReplicatedKeyReader struct {
	catalog      *CatalogHolder
	executor     *ReplicatedExecutor
	refresh      RefreshFunc
	authority    serviceauthz.Authority
	maxScanRows  int
	maxScanBytes int64
}

// NewReplicatedKeyReader constructs the RF3 read side of interactive transactions.
func NewReplicatedKeyReader(opts ReplicatedKeyReaderOptions) (*ReplicatedKeyReader, error) {
	if opts.Catalog == nil || opts.Executor == nil {
		return nil, distributedtxn.ErrInvalidConfig
	}
	maxScanRows := opts.MaxScanRows
	if maxScanRows <= 0 {
		maxScanRows = defaultReplicatedKeyReaderMaxScanRows
	}
	maxScanBytes := opts.MaxScanBytes
	if maxScanBytes <= 0 {
		maxScanBytes = defaultReplicatedKeyReaderMaxScanBytes
	}
	return &ReplicatedKeyReader{
		catalog: opts.Catalog, executor: opts.Executor, refresh: opts.Refresh,
		authority: opts.Authority, maxScanRows: maxScanRows, maxScanBytes: maxScanBytes,
	}, nil
}

func (r *ReplicatedKeyReader) withAuthority(ctx context.Context) (context.Context, error) {
	if ctx == nil {
		return nil, ErrReplicatedUnauthorized
	}
	if _, ok := serviceauthz.FromContext(ctx); ok {
		return ctx, nil
	}
	if r.authority != (serviceauthz.Authority{}) {
		return serviceauthz.WithAuthority(ctx, r.authority)
	}
	return ctx, nil
}

func (r *ReplicatedKeyReader) maybeRefresh(ctx context.Context, staleSnap *Snapshot, err error) (*Snapshot, bool) {
	if r.refresh == nil || staleSnap == nil || !isStaleReplicatedFenceError(err) {
		return nil, false
	}
	next, refreshErr := r.refresh(ctx, staleSnap.Generation())
	if refreshErr != nil || next == nil || next.Generation() <= staleSnap.Generation() {
		return nil, false
	}
	return next, true
}

func isStaleReplicatedFenceError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrStaleGeneration) || errors.Is(err, raftservice.ErrServingFence) {
		return true
	}
	var refusal *ReplicatedRefusalError
	if errors.As(err, &refusal) {
		return refusal.Code == shardservice.ReplicatedRefusalStaleFence
	}
	return false
}

// waitIntent sleeps before the next attempt of a read that met an in-flight
// intent. It returns false once the attempts are spent or ctx is done.
func waitIntent(ctx context.Context, attempt int) bool {
	if attempt >= interactiveIntentReadRetries {
		return false
	}
	timer := time.NewTimer(interactiveIntentReadBackoff << min(attempt, 4))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func interactiveIntentConflict(key []byte, err error) error {
	return errors.Join(distributedtxn.ErrWriteConflict,
		fmt.Errorf("gateway: row %q is held by another transaction's in-flight commit: %w", key, err))
}

// ReadKey implements distributedtxn.KeyReader.
func (r *ReplicatedKeyReader) ReadKey(ctx context.Context, key []byte) ([]byte, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	table, ordered, ok := decodeInteractiveKey(key)
	if !ok {
		return nil, false, fmt.Errorf("gateway: invalid interactive key %q", key)
	}
	authCtx, err := r.withAuthority(ctx)
	if err != nil {
		return nil, false, err
	}
	snap := r.catalog.Current()
	if snap == nil {
		return nil, false, ErrNoCatalog
	}
	var scalar [replication.MaxMutationKeyBytes + 16]byte
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	intentWaits := 0
	for attempt := 0; attempt <= defaultMaxRetries; {
		resolved, resolvedOK := snap.ResolveReplicatedTableKey([]byte(table), ordered, scalar[:0], replicas[:0])
		if !resolvedOK {
			return nil, false, &CatalogError{Reason: fmt.Sprintf("table %q key does not resolve in catalog generation %d", table, snap.Generation())}
		}
		value, found, readErr := readReplicatedSQLDocument(r.executor, authCtx, resolved.Route, resolved.Profile, ordered)
		if readErr == nil {
			return value, found, nil
		}
		if errors.Is(readErr, ErrReplicatedReadIntentActive) {
			if waitIntent(authCtx, intentWaits) {
				intentWaits++
				continue
			}
			return nil, false, interactiveIntentConflict(key, readErr)
		}
		if next, refreshed := r.maybeRefresh(authCtx, snap, readErr); refreshed {
			snap = next
			attempt++
			continue
		}
		return nil, false, readErr
	}
	return nil, false, ErrStaleGeneration
}

// ScanTableKeys lists the primary keys of every row of table, as interactive
// keys, by a strong scan of each shard at the current catalog generation.
func (r *ReplicatedKeyReader) ScanTableKeys(ctx context.Context, table string) ([][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	authCtx, err := r.withAuthority(ctx)
	if err != nil {
		return nil, err
	}
	snap := r.catalog.Current()
	if snap == nil {
		return nil, ErrNoCatalog
	}
	for attempt := 0; attempt <= defaultMaxRetries; attempt++ {
		keys, scanErr := r.scanTableKeys(authCtx, snap, table)
		if scanErr == nil {
			return keys, nil
		}
		if next, refreshed := r.maybeRefresh(authCtx, snap, scanErr); refreshed {
			snap = next
			continue
		}
		return nil, scanErr
	}
	return nil, ErrStaleGeneration
}

func (r *ReplicatedKeyReader) scanTableKeys(ctx context.Context, snap *Snapshot, table string) ([][]byte, error) {
	placement, _, manifest, ok := snap.plannerTableFor(table)
	if !ok || manifest == nil {
		return nil, &CatalogError{Reason: fmt.Sprintf("table %q has no placement in catalog generation %d", table, snap.Generation())}
	}
	var profile ReplicatedTableProfile
	found := false
	for _, candidate := range snap.replicatedTableProfiles() {
		if candidate.Table == table {
			profile, found = candidate, true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("%w: table %q has no replicated profile", ErrReplicatedTableRoute, table)
	}
	pkCol := tablePrimaryKeyColumn(profile.PrimaryKey)
	query := "SELECT " + pkCol + " FROM " + table
	var keys [][]byte
	for i := 0; i < manifest.ShardCount(); i++ {
		shard, shardOK := manifest.ShardInfo(i)
		if !shardOK {
			continue
		}
		var replicas [ServingReplicaCount]ReplicatedEndpoint
		route, routeOK := snap.ResolveReplicatedRoute(placement.Distribution, shard.ID, replicas[:0])
		if !routeOK {
			return nil, fmt.Errorf("%w: %s/%s", ErrReplicatedRoute, placement.Distribution, shard.ID)
		}
		var resp *shardservice.ShardResponse
		for intentWaits := 0; ; intentWaits++ {
			req := &shardservice.ShardRequest{
				Distribution:         route.Distribution,
				Shard:                route.Shard,
				AllocationGeneration: distribution.ShardAllocationGeneration(route.AllocationGeneration),
				RoutingVersion:       distribution.RoutingVersion(route.Command.RoutingVersion),
				OwnershipEpoch:       distribution.OwnershipEpoch(route.Command.OwnershipEpoch),
				ExecutionMode:        shardservice.ExecutionReadOnly,
				ReadPolicy:           shardservice.ReadStrong,
				SQL:                  query,
				MaxRows:              uint64(r.maxScanRows),
				MaxResultBytes:       uint64(r.maxScanBytes),
			}
			var queryErr error
			resp, queryErr = r.executor.QuerySQL(ctx, route, req)
			if queryErr == nil {
				break
			}
			if errors.Is(queryErr, ErrReplicatedReadIntentActive) {
				if waitIntent(ctx, intentWaits) {
					continue
				}
				return nil, interactiveIntentConflict([]byte(table), queryErr)
			}
			return nil, queryErr
		}
		if resp == nil {
			return nil, ErrStaleGeneration
		}
		if resp.Kind == shardservice.ResponseError {
			return nil, shardError(resp)
		}
		for _, row := range resp.Rows {
			if len(row) == 0 || row[0].Null || len(row[0].Bytes) == 0 {
				continue
			}
			scalar, decErr := decodeJSONPrimaryKeyCell(row[0].Bytes)
			if decErr != nil {
				return nil, decErr
			}
			key, keyErr := interactiveScalarKey(table, scalar)
			if keyErr != nil {
				return nil, keyErr
			}
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func tablePrimaryKeyColumn(pkPointer string) string {
	if pkPointer == "" {
		return "id"
	}
	col := strings.TrimPrefix(pkPointer, "/")
	if strings.Contains(col, "~") {
		col = strings.ReplaceAll(strings.ReplaceAll(col, "~1", "/"), "~0", "~")
	}
	return col
}

func decodeJSONPrimaryKeyCell(raw []byte) (distribution.Scalar, error) {
	var entries [8]vibejson.IndexEntry
	idx, err := vibejson.BuildIndex(raw, entries[:])
	if err != nil {
		return distribution.Scalar{}, err
	}
	val := idx.Root().Raw()
	switch val.Kind() {
	case jsondoc.String:
		if b, ok := val.StringBytes(); ok {
			return distribution.NewString(string(b)), nil
		}
		decoded, ok, decErr := val.AppendText(nil)
		if decErr != nil || !ok {
			return distribution.Scalar{}, fmt.Errorf("gateway: invalid string primary key cell")
		}
		return distribution.NewString(string(decoded)), nil
	case jsondoc.Number:
		if text, ok := val.NumberText(); ok {
			return distribution.NewNumber(text)
		}
		return distribution.Scalar{}, fmt.Errorf("gateway: invalid numeric primary key cell")
	default:
		return distribution.Scalar{}, fmt.Errorf("gateway: unsupported primary key cell kind %v", val.Kind())
	}
}
