//go:build !linux

package spill

func (*File) openAnonymous(string) bool { return false }
