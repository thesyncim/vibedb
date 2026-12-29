package replread

import (
	"bytes"
	"errors"

	"github.com/thesyncim/vibedb/distribution"
)

// PointExecution holds the detached point-read value for a warm reuse slot.
// It carries no transaction, table map, snapshot, or second storage-key lookup.
type PointExecution struct {
	Key, Raw    []byte
	Found       bool
	Table       string
	Paths       [distribution.KeyspaceWidth]string
	PathCount   uint8
	MaxKeyBytes int
	Layout      any
}

// Reset scrubs retained point bytes and drops oversized backing arrays.
func (p *PointExecution) Reset(maxRetainedBytes int) {
	key, raw := p.Key, p.Raw
	clear(key[:cap(key)])
	clear(raw[:cap(raw)])
	if cap(key)+cap(raw) > maxRetainedBytes {
		key, raw = nil, nil
	}
	*p = PointExecution{Key: key[:0], Raw: raw[:0]}
}

// Bind copies the validated point result and metadata into p.
func (p *PointExecution) Bind(
	key, raw []byte,
	found bool,
	table string,
	userPrimaryKeys []string,
	maxKeyBytes int,
	layout any,
) {
	p.Key = append(p.Key[:0], key...)
	p.Raw = append(p.Raw[:0], raw...)
	p.Found = found
	p.Table = table
	p.Paths = [distribution.KeyspaceWidth]string{}
	p.PathCount = uint8(len(userPrimaryKeys))
	copy(p.Paths[:], userPrimaryKeys)
	p.MaxKeyBytes = maxKeyBytes
	p.Layout = layout
}

// ValidateCandidates verifies candidate paths and keys for a warm point execution
// and reports whether a single-key request matches p.Key.
func (p *PointExecution) ValidateCandidates(
	paths [][]byte,
	keys [][]byte,
	matchPaths func([][]byte, []string) bool,
) (found bool, err error) {
	found = p.Found
	if keys == nil {
		return found, nil
	}
	if !matchPaths(paths, p.Paths[:p.PathCount]) {
		return false, errors.New("vibedb: candidate primary path does not match the live table")
	}
	for _, key := range keys {
		if len(key) == 0 || len(key) > p.MaxKeyBytes {
			return false, errors.New("vibedb: candidate primary key exceeds the live table bound")
		}
	}
	if len(keys) == 1 {
		found = found && bytes.Equal(keys[0], p.Key)
	}
	return found, nil
}
