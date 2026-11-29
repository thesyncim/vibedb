//go:build race

package raftservice_test

// The race runtime randomly discards sync.Pool entries, so pooled-delivery
// allocation counts are meaningful only in the ordinary test build.
const raceDetectorEnabled = true
