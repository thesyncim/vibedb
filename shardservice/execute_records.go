package shardservice

import (
	"errors"

	"github.com/thesyncim/vibedb/clusterdriver"
	sqlast "github.com/thesyncim/vibedb/sql"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

func initialRecordCapacity(maxRows int) int {
	if maxRows < 0 || maxRows > 256 {
		return 16
	}
	return maxRows
}

// executeGlobalIndexLookup serves the raw index lane after ordinary ownership,
// target-barrier, scoped-intent, and optional coherent-read-fence
// admission. The driver pins exactly one relation snapshot and performs one
// point lookup or prefix-seek scan per ordered finite-domain key; no SQL
// parsing or JSON re-encoding occurs on this path.
func (c *shardConn) executeGlobalIndexLookup(req *ShardRequest) *ShardResponse {
	lookup := req.GlobalIndexLookup
	if req.ExecutionMode != ExecutionReadOnly || req.SQL != "" ||
		len(req.Params) != 0 || req.PrimaryKeyRead.present() || req.mutationCapturePresent() ||
		req.DocumentScan.present() || !lookup.canonical() {
		return NewErrorResponse(ErrorMalformedRequest,
			"shardservice: invalid global-index lookup request")
	}
	ctx, cancel := c.server.requestContext(req)
	defer cancel()
	maxRows, maxBytes := c.server.resultLimits(req)
	rows := make([][]Cell, 0, initialRecordCapacity(maxRows))
	err := clusterdriver.LookupGlobalIndexKeys(c.sess,
		ctx, byteview.String(lookup.Relation), lookup.IndexID,
		lookup.Incarnation, lookup.KeyTuples, lookup.LocatorCount,
		lookup.Unique, maxRows, maxBytes,
		func(locator []byte) error {
			owned := append([]byte(nil), locator...)
			rows = append(rows, []Cell{{Bytes: owned}})
			return nil
		},
	)
	if err != nil {
		return classifyError(err)
	}
	return RecordsResponse(
		[]Column{{Name: "locator", TypeOID: pgOIDJSON}}, rows,
	)
}

var errMutationCaptureLimit = errors.New("shardservice: mutation capture exceeds result bound")

func captureFits(rows, maxRows int, retained, maxBytes int64, key, before, after []byte) bool {
	if maxRows >= 0 && rows >= maxRows {
		return false
	}
	if maxBytes < 0 {
		return true
	}
	// Check each field against the remaining allowance before adding sizes.
	left := maxBytes - retained
	return int64(len(key)) <= left &&
		int64(len(before)) <= left-int64(len(key)) &&
		int64(len(after)) <= left-int64(len(key))-int64(len(before))
}

func captureImageCell(image []byte) Cell {
	return Cell{Null: image == nil, Bytes: append([]byte(nil), image...)}
}

// executeMutationCapture runs one of the two read-only capture contracts. The
// legacy marker returns key/before rows; the additive image marker returns
// key/before/after rows, with a NULL after image for DELETE. Neither publishes.
func (c *shardConn) executeMutationCapture(req *ShardRequest) *ShardResponse {
	if req.ExecutionMode != ExecutionReadOnly || req.SQL == "" ||
		req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() ||
		req.DocumentScan.present() || !req.ReadFenceID.IsZero() ||
		req.MutationCapture == req.MutationImageCapture {
		return NewErrorResponse(ErrorMalformedRequest,
			"shardservice: invalid mutation capture request")
	}
	maxRows, maxBytes := c.server.resultLimits(req)
	if err := c.setExecutionLimits(maxRows, maxBytes); err != nil {
		return classifyError(err)
	}
	ctx, cancel := c.server.requestContext(req)
	defer cancel()
	prep, _, release, err := c.prepareCached(ctx, req.SQL, req.ParamTypes, false)
	if err != nil {
		return classifyError(err)
	}
	defer release()
	if prep.Kind() != sqlast.KindUpdate && prep.Kind() != sqlast.KindDelete &&
		!(req.MutationImageCapture && prep.Kind() == sqlast.KindInsert) {
		return NewErrorResponse(ErrorMalformedRequest,
			"shardservice: mutation capture requires UPDATE, DELETE, or INSERT ON CONFLICT")
	}
	rows := make([][]Cell, 0, initialRecordCapacity(maxRows))
	var retained int64
	columns := []Column{
		{Name: "primary_key", TypeOID: pgOIDJSON},
		{Name: "document", TypeOID: pgOIDJSON},
	}
	if req.MutationImageCapture {
		columns = []Column{
			{Name: "primary_key", TypeOID: pgOIDJSON},
			{Name: "before_document", TypeOID: pgOIDJSON},
			{Name: "after_document", TypeOID: pgOIDJSON},
		}
		err = prep.CaptureMutationImagesInto(ctx, runtimeArgs(req.Params), func(key, before, after []byte) error {
			if !captureFits(len(rows), maxRows, retained, maxBytes, key, before, after) {
				return errMutationCaptureLimit
			}
			rows = append(rows, []Cell{
				{Bytes: append([]byte(nil), key...)},
				captureImageCell(before),
				captureImageCell(after),
			})
			retained += int64(len(key))
			retained += int64(len(before))
			retained += int64(len(after))
			return nil
		})
	} else {
		err = prep.CaptureMutationInto(ctx, runtimeArgs(req.Params), func(key, before []byte) error {
			if !captureFits(len(rows), maxRows, retained, maxBytes, key, before, nil) {
				return errMutationCaptureLimit
			}
			rows = append(rows, []Cell{
				{Bytes: append([]byte(nil), key...)},
				{Bytes: append([]byte(nil), before...)},
			})
			retained += int64(len(key))
			retained += int64(len(before))
			return nil
		})
	}
	if errors.Is(err, errMutationCaptureLimit) {
		return NewErrorResponse(ErrorResourceLimit, err.Error())
	}
	if err != nil {
		return classifyError(err)
	}
	return RecordsResponse(columns, rows)
}

func (c *shardConn) executeDocumentScan(req *ShardRequest) *ShardResponse {
	if req.ExecutionMode != ExecutionReadOnly || req.SQL != "" || len(req.Params) != 0 ||
		req.GlobalIndexLookup.present() || req.PrimaryKeyRead.present() || req.mutationCapturePresent() ||
		!req.ReadFenceID.IsZero() || !req.DocumentScan.canonical() ||
		req.MaxRows == 0 || req.MaxResultBytes == 0 {
		return NewErrorResponse(ErrorMalformedRequest,
			"shardservice: invalid bounded document scan request")
	}
	maxRows, maxBytes := c.server.resultLimits(req)
	ctx, cancel := c.server.requestContext(req)
	defer cancel()
	capacity := maxRows
	if capacity > 256 {
		capacity = 256
	}
	rows := make([][]Cell, 0, capacity)
	next, complete, err := c.sess.ScanDocumentsAfter(
		ctx, byteview.String(req.DocumentScan.Relation), req.DocumentScan.After,
		maxRows, maxBytes, func(key, document []byte) error {
			rows = append(rows, []Cell{
				{Bytes: append([]byte(nil), key...)},
				{Bytes: append([]byte(nil), document...)},
			})
			return nil
		},
	)
	if err != nil {
		if errors.Is(err, sqldriver.ErrDocumentScanPageTooSmall) {
			return NewErrorResponse(ErrorResourceLimit, err.Error())
		}
		return classifyError(err)
	}
	resp := RecordsResponse([]Column{
		{Name: "primary_key", TypeOID: pgOIDJSON},
		{Name: "document", TypeOID: pgOIDJSON},
	}, rows)
	resp.DocumentScan = DocumentScanReply{
		Present: true, Complete: complete, Next: next,
	}
	return resp
}
