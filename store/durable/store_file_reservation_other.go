//go:build !darwin

package durable

func (*Table) releaseExcessReservation() error { return nil }
