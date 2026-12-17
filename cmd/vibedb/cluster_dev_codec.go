package main

import (
	"encoding/json"

	"github.com/thesyncim/vibejson"
)

// A node plan and control manifest both end with records that we also
// persist individually. Reuse those record codecs instead of compiling the
// whole graph again under each parent type. Raw messages come exclusively
// from the canonical encoder, never from unvalidated input.
func encodeDevRecords[T any](records []T) ([]json.RawMessage, error) {
	if records == nil {
		return nil, nil
	}
	out := make([]json.RawMessage, len(records))
	for i := range records {
		raw, err := vibejson.Marshal(&records[i])
		if err != nil {
			return nil, err
		}
		out[i] = raw
	}
	return out, nil
}

func encodeDevNodePlan(plan *devPrepareNodeManifest) ([]byte, error) {
	groups, err := encodeDevRecords(plan.Groups)
	if err != nil {
		return nil, err
	}
	return vibejson.Marshal(&struct {
		*devPrepareNodeManifest
		Groups []json.RawMessage `json:"groups"`
	}{plan, groups})
}

func encodeDevReplicaControl(plan *devReplicaControlManifest) ([]byte, error) {
	sources, err := encodeDevRecords(plan.SplitSources)
	if err != nil {
		return nil, err
	}
	return vibejson.Marshal(&struct {
		*devReplicaControlManifest
		SplitSources []json.RawMessage `json:"split_sources"`
	}{plan, sources})
}
