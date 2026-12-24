//go:build !norepl

package pgwire

import (
	"fmt"
	"os"
	"syscall"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

func TestDistributedTxnErrorSQLStates(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"WriteConflict", distributedtxn.ErrWriteConflict, sqlstateSerializationFailure},
		{"WriteConflictWrapped", fmt.Errorf("shard 2: %w", &distributedtxn.WriteConflictError{GroupID: 2}), sqlstateSerializationFailure},
		{"SerializationFailure", distributedtxn.ErrSerializationFailure, sqlstateSerializationFailure},
		{"RestartRequired", &distributedtxn.RestartRequiredError{GroupID: 1}, sqlstateSerializationFailure},
		{"SavepointNotFound", distributedtxn.ErrSavepointNotFound, sqlstateInvalidSavepointSpecification},
		{"InvalidSavepoint", distributedtxn.ErrInvalidSavepoint, sqlstateInvalidSavepointSpecification},
		{"TxnLimitExceeded", distributedtxn.ErrTxnLimitExceeded, sqlstateProgramLimitExceeded},
		{"ScratchDiskFull", fmt.Errorf("spill: %w", &os.PathError{Op: "write", Path: "scratch", Err: syscall.ENOSPC}), sqlstateDiskFull},
		{"TxnClosed", distributedtxn.ErrTxnClosed, sqlstateNoActiveTransaction},
		{"TransactionExpired", distributedtxn.ErrTransactionExpired, sqlstateIdleInTransactionTimeout},
		{"TransactionExpiredWrapped", fmt.Errorf("reaped: %w", distributedtxn.ErrTransactionExpired), sqlstateIdleInTransactionTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pg := asPGErrorIn(tc.err, "")
			if pg == nil {
				t.Fatal("asPGErrorIn returned nil")
			}
			if pg.code != tc.want {
				t.Fatalf("SQLSTATE(%s) = %q, want %q", tc.name, pg.code, tc.want)
			}
		})
	}
}
