package gateway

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
		{"WriteConflict", distributedtxn.ErrWriteConflict, "40001"},
		{"WriteConflictWrapped", fmt.Errorf("shard 2: %w", &distributedtxn.WriteConflictError{GroupID: 2}), "40001"},
		{"SerializationFailure", distributedtxn.ErrSerializationFailure, "40001"},
		{"RestartRequired", &distributedtxn.RestartRequiredError{GroupID: 1}, "40001"},
		{"SavepointNotFound", distributedtxn.ErrSavepointNotFound, "3B001"},
		{"InvalidSavepoint", distributedtxn.ErrInvalidSavepoint, "3B001"},
		{"TxnLimitExceeded", distributedtxn.ErrTxnLimitExceeded, "54000"},
		{"TxnClosed", distributedtxn.ErrTxnClosed, "25P01"},
		{"TransactionExpired", distributedtxn.ErrTransactionExpired, "25P03"},
		{"TransactionExpiredWrapped", fmt.Errorf("reaped: %w", distributedtxn.ErrTransactionExpired), "25P03"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, _, ok := mapDistributedTxnPGWireError(tc.err)
			if !ok {
				t.Fatalf("mapDistributedTxnPGWireError(%s) returned ok=false", tc.name)
			}
			if code != tc.want {
				t.Fatalf("SQLSTATE(%s) = %q, want %q", tc.name, code, tc.want)
			}
		})
	}
	if _, _, ok := mapDistributedTxnPGWireError(fmt.Errorf("spill: %w", &os.PathError{Op: "write", Path: "scratch", Err: syscall.ENOSPC})); ok {
		t.Fatal("ScratchDiskFull should fall through to pgwire ENOSPC handling")
	}
}
