//go:build norepl

package pgwire

func isDistributedTxnUnknownOutcome(error) bool { return false }

func mapDistributedTxnError(error) *pgError { return nil }
