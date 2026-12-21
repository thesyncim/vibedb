package shardservice

import (
	"context"
	"encoding/binary"
	"github.com/thesyncim/vibedb/internal/colwire"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

// GraphReadResult holds a single packed row. A synchronous local caller owns
// the storage across calls and can reuse it once it has consumed the IDs.
type GraphReadResult struct {
	resp   ShardResponse
	column [1]Column
	row    [1]Cell
	rows   [1][]Cell
}

const graphColumn = "ids"
const graphOID = 17 // bytea

func (g *GraphReadResult) set(data []byte) *ShardResponse {
	g.column[0] = Column{Name: graphColumn, TypeOID: graphOID}
	g.row[0] = Cell{Bytes: data}
	g.rows[0] = g.row[:]
	g.resp = ShardResponse{Kind: ResponseRows, Columns: g.column[:], Rows: g.rows[:]}
	return &g.resp
}

// Trim releases unusually large batches when the statement ends.
func (g *GraphReadResult) Trim() {
	if cap(g.row[0].Bytes) > maxPooledPointReadScratchBytes {
		*g = GraphReadResult{}
	}
}

// GraphPage validates the entire packed response before the caller can use it.
func (r *ShardResponse) GraphPage() (graphwalk.Page, error) {
	if r == nil || r.Kind != ResponseRows || len(r.Columns) != 1 || r.Columns[0].Name != graphColumn || r.Columns[0].TypeOID != graphOID || len(r.Rows) != 1 || len(r.Rows[0]) != 1 || r.Rows[0][0].Null {
		return graphwalk.Page{}, errBadGraphRead
	}
	return graphwalk.DecodePage(r.Rows[0][0].Bytes)
}

type graphProbeSource interface {
	ReadGraphPageInto(context.Context, *replicatedstate.DataReadCut, graphwalk.Probe, *sqldriver.ReplicatedGraphProbe, []byte, int, int64) (graphwalk.Page, error)
}

func executeGraphProbe(ctx context.Context, source any, cut *replicatedstate.DataReadCut, req *ShardRequest, frame *replicatedSQLLease, limit int, work int64, direct bool) (fencedSQLResult, error) {
	reader, ok := source.(graphProbeSource)
	if !ok || !validGraphRead(req) || limit < 128 {
		return fencedSQLResult{}, errBadGraphRead
	}
	if frame.graph == nil {
		frame.graph = new(sqldriver.ReplicatedGraphProbe)
	}
	var dst []byte
	var result *GraphReadResult
	if direct {
		if frame.directSQL != nil {
			result = frame.directSQL.Graph
		}
		if result == nil {
			result = new(GraphReadResult)
		}
		dst = result.row[0].Bytes
	} else {
		dst = frame.pointBuf
	}
	payload := limit - 64
	if req.GraphRead.Source != 0 {
		payload -= replication.MaxMutationKeyBytes
	}
	if payload < 4 {
		return fencedSQLResult{}, errSQLReadFrameBound
	}
	page, err := reader.ReadGraphPageInto(ctx, cut, req.GraphRead, frame.graph, dst, payload, work)
	if err != nil {
		return fencedSQLResult{}, err
	}
	data := page.Finish()
	if direct {
		return fencedSQLResult{semantic: result.set(data)}, nil
	}
	frame.pointBuf = data
	frame.encodedBuf = encodeGraphRow(frame.encodedBuf[:0], data)
	return fencedSQLResult{encoded: frame.encodedBuf}, nil
}

// Same framing as EncodeResponse, with no row matrix or builder copy: the
// page is one opaque cell, written as the colwire v1 batch of one row and one
// CONST string column (header, kind byte, CONST encoding, length, bytes).
func encodeGraphRow(b, data []byte) []byte {
	b = append(b, tagResponse, 0, 0, 0, 0, wireVersion, uint8(ResponseRows))
	b = binary.AppendUvarint(b, 1)
	b = binary.AppendUvarint(b, uint64(len(graphColumn)))
	b = append(b, graphColumn...)
	b = binary.AppendUvarint(b, graphOID)
	b = append(b, rowFormOpaque)
	b = binary.AppendUvarint(b, uint64(len(data)))
	batchLen := 8 + 1 + 1 + uvarintWidth(uint64(len(data))) + len(data)
	b = binary.AppendUvarint(b, uint64(batchLen))
	b = append(b, 0)                                    // npad
	b = append(b, colwire.Version, 0, 1, 0, 1, 0, 0, 0) // version, flags, cols=1, rows=1
	b = append(b, 4, 0)                                 // kind STR without NULLs, CONST
	b = binary.AppendUvarint(b, uint64(len(data)))
	b = append(b, data...)
	b = append(b, 0)
	binary.BigEndian.PutUint32(b[1:5], uint32(len(b)-1))
	return b
}
