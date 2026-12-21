//go:build !linux && !darwin

package storeio

// Use atomic replacement on platforms without a checked append path.
func (*ImageSplit) AppendArchiveWindow(string, string, RecoveryJournalHeader) bool { return false }
