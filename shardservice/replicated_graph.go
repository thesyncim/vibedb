package shardservice

import (
	"context"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/graphwalk"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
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

// GraphIDs validates the entire packed response before the caller can use it.
func (r *ShardResponse) GraphIDs() ([]byte, error) {
	if r == nil || r.Kind != ResponseRows || len(r.Columns) != 1 || r.Columns[0].Name != graphColumn || r.Columns[0].TypeOID != graphOID || len(r.Rows) != 1 || len(r.Rows[0]) != 1 || r.Rows[0][0].Null || len(r.Rows[0][0].Bytes)%4 != 0 {
		return nil, errBadGraphRead
	}
	return r.Rows[0][0].Bytes, nil
}

type graphProbeSource interface {
	ReadGraphInto(context.Context, *replicatedstate.DataReadCut, graphwalk.Probe, *sqldriver.ReplicatedGraphProbe, []byte, int, int64) ([]byte, error)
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
	data, err := reader.ReadGraphInto(ctx, cut, req.GraphRead, frame.graph, dst, limit-64, work)
	if err != nil {
		return fencedSQLResult{}, err
	}
	if direct {
		return fencedSQLResult{semantic: result.set(data)}, nil
	}
	frame.pointBuf = data
	frame.encodedBuf = encodeGraphRow(frame.encodedBuf[:0], data)
	return fencedSQLResult{encoded: frame.encodedBuf}, nil
}

// Same framing as EncodeResponse, with no row matrix or per-ID cells.
func encodeGraphRow(b, data []byte) []byte {
	b = append(b, tagResponse, 0, 0, 0, 0, wireVersion, uint8(ResponseRows))
	b = binary.BigEndian.AppendUint32(b, 1)
	b = binary.BigEndian.AppendUint32(b, uint32(len(graphColumn)))
	b = append(b, graphColumn...)
	b = binary.BigEndian.AppendUint32(b, graphOID)
	b = binary.BigEndian.AppendUint32(b, 1)
	b = append(b, 0)
	b = binary.BigEndian.AppendUint32(b, uint32(len(data)))
	b = append(b, data...)
	b = append(b, 0)
	binary.BigEndian.PutUint32(b[1:5], uint32(len(b)-1))
	return b
}
