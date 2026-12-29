package hlc

import "encoding/binary"

// StatementTimesBytes is the size of [StatementTimes] everywhere it is stored
// or sent.
const StatementTimesBytes = 24

// StatementTimes are the instants a statement's SQL date/time functions
// report, in microseconds since the Unix epoch. A row whose table has a rule
// that reads the clock carries them in the log, so every replica judges the
// row alike however late it applies the entry. The type is its own encoding:
// a pointer may borrow a log frame or a staged-write arena.
type StatementTimes [StatementTimesBytes]byte

// NewStatementTimes packs now(), statement_timestamp() and the gateway's own
// clock reading, which clock_timestamp() reports.
func NewStatementTimes(transaction, statement, submitted int64) StatementTimes {
	var t StatementTimes
	binary.LittleEndian.PutUint64(t[0:], uint64(transaction))
	binary.LittleEndian.PutUint64(t[8:], uint64(statement))
	binary.LittleEndian.PutUint64(t[16:], uint64(submitted))
	return t
}

func (t *StatementTimes) Transaction() int64 { return int64(binary.LittleEndian.Uint64(t[0:])) }
func (t *StatementTimes) Statement() int64   { return int64(binary.LittleEndian.Uint64(t[8:])) }
func (t *StatementTimes) Submitted() int64   { return int64(binary.LittleEndian.Uint64(t[16:])) }

// Valid reports whether every instant is set.
func (t *StatementTimes) Valid() bool {
	return t.Transaction() != 0 && t.Statement() != 0 && t.Submitted() != 0
}

// EqualStatementTimes compares two optional values.
func EqualStatementTimes(a, b *StatementTimes) bool {
	return a == b || a != nil && b != nil && *a == *b
}
