//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replstore"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

const replicatedConflictDepthLimit = replstore.ConflictDepthLimit

func encodeConflictTemplate(action *sqlast.InsertConflictUpdate, parameterTypes []query.ParameterType) ([]byte, []int, error) {
	return replstore.EncodeConflictTemplate(action, parameterTypes, validJSONNumber)
}

func decodeConflictTemplate(template []byte) (*sqlast.InsertConflictUpdate, []query.ParameterType, error) {
	return replstore.DecodeConflictTemplate(template, validJSONNumber)
}
