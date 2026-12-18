//go:build (!linux && !darwin) || ios || android

package query

func anonymousPortalFile(string) (portalDisk, error) { return nil, nil }
