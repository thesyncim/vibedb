//go:build !linux

package spill

func (*fileHandle) openAnonymous(string) bool { return false }
