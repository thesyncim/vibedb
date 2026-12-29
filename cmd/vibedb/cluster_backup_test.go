//go:build !norepl

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

func TestClusterBackupCLIConsistentFlagsAndCanonicalWire(t *testing.T) {
	opSum := sha256.Sum256([]byte("cli-consistent-backup"))
	proofSum := sha256.Sum256([]byte("cli-consistent-proof"))
	opID := hex.EncodeToString(opSum[:])
	proof := hex.EncodeToString(proofSum[:])

	t.Run("create consistent auto-chosen timestamp", func(t *testing.T) {
		var sentLine string
		var stdout, stderr bytes.Buffer
		code := runClusterBackupWithWriters(
			[]string{"--profile", "/tmp/operator.vibejson", "--backup-id", opID},
			&stdout, &stderr,
			func(_ context.Context, profile string, req []byte) ([]byte, error) {
				if profile != "/tmp/operator.vibejson" {
					t.Fatalf("profile=%q", profile)
				}
				sentLine = string(req)
				return []byte(`{"backup_id":"` + opID + `","backup_stage":3,"backup_proof":"` + proof + `","consistent":true,"snapshot_timestamp":1700000000090000000,"snapshot_logical":4}` + "\n"), nil
			},
		)
		if code != 0 {
			t.Fatalf("code=%d stderr=%q", code, stderr.String())
		}
		// Consistent is the default: the request carries no opt-in.
		wantReq := `{"op":"backup","backup_id":"` + opID + `"}` + "\n"
		if sentLine != wantReq {
			t.Fatalf("request=%q want=%q", sentLine, wantReq)
		}
		for _, expected := range []string{
			"backup_id=" + opID,
			"backup_stage=3",
			"consistent=true",
			"snapshot_timestamp=1700000000090000000",
			"snapshot_logical=4",
		} {
			if !strings.Contains(stdout.String(), expected) {
				t.Fatalf("stdout=%q lacks %q", stdout.String(), expected)
			}
		}
	})

	t.Run("create consistent with explicit snapshot timestamp and logical json output", func(t *testing.T) {
		var sentLine string
		var stdout, stderr bytes.Buffer
		resp := `{"backup_id":"` + opID + `","backup_stage":3,"backup_proof":"` + proof + `","consistent":true,"snapshot_timestamp":1700000000050000000,"snapshot_logical":2}`
		code := runClusterBackupWithWriters(
			[]string{"create", "--profile", "/tmp/operator.vibejson", "--backup-id", opID, "--snapshot-timestamp", "1700000000050000000", "--snapshot-logical", "2", "--json"},
			&stdout, &stderr,
			func(_ context.Context, _ string, req []byte) ([]byte, error) {
				sentLine = string(req)
				return []byte(resp + "\n"), nil
			},
		)
		if code != 0 {
			t.Fatalf("code=%d stderr=%q", code, stderr.String())
		}
		wantReq := `{"op":"backup","backup_id":"` + opID + `","snapshot_timestamp":1700000000050000000,"snapshot_logical":2}` + "\n"
		if sentLine != wantReq {
			t.Fatalf("request=%q want=%q", sentLine, wantReq)
		}
		if strings.TrimSpace(stdout.String()) != resp {
			t.Fatalf("json stdout=%q want=%q", stdout.String(), resp)
		}
	})

	t.Run("create consistent auto-generates backup-id when omitted", func(t *testing.T) {
		var sentLine string
		var stdout, stderr bytes.Buffer
		code := runClusterBackupWithWriters(
			[]string{"--profile", "/tmp/operator.vibejson"},
			&stdout, &stderr,
			func(_ context.Context, _ string, req []byte) ([]byte, error) {
				sentLine = string(req)
				generated := strings.TrimSuffix(strings.TrimPrefix(sentLine, `{"op":"backup","backup_id":"`), `"}`+"\n")
				return []byte(`{"backup_id":"` + generated + `","backup_stage":3,"backup_proof":"` + proof + `","consistent":true,"snapshot_timestamp":1700000000000000001}` + "\n"), nil
			},
		)
		if code != 0 {
			t.Fatalf("code=%d stderr=%q", code, stderr.String())
		}
		if !strings.HasPrefix(sentLine, `{"op":"backup","backup_id":"`) || !strings.HasSuffix(sentLine, `"}`+"\n") || strings.Count(sentLine, ",") != 1 {
			t.Fatalf("unexpected generated request=%q", sentLine)
		}
	})

	t.Run("create with the explicit per-group opt-out", func(t *testing.T) {
		var sentLine string
		var stdout, stderr bytes.Buffer
		code := runClusterBackupWithWriters(
			[]string{"--profile", "/tmp/operator.vibejson", "--backup-id", opID, "--allow-partial-transactions"},
			&stdout, &stderr,
			func(_ context.Context, _ string, req []byte) ([]byte, error) {
				sentLine = string(req)
				return []byte(`{"backup_id":"` + opID + `","backup_stage":3,"backup_proof":"` + proof + `"}` + "\n"), nil
			},
		)
		if code != 0 {
			t.Fatalf("code=%d stderr=%q", code, stderr.String())
		}
		if want := `{"op":"backup","backup_id":"` + opID + `","allow_partial_transactions":true}` + "\n"; sentLine != want {
			t.Fatalf("request=%q want=%q", sentLine, want)
		}
		if !strings.Contains(stdout.String(), "consistent=false") {
			t.Fatalf("stdout=%q does not report the inconsistent cut", stdout.String())
		}
	})

	t.Run("reject downgraded or mismatched publication", func(t *testing.T) {
		base := `{"backup_id":"` + opID + `","backup_stage":3,"backup_proof":"` + proof + `"`
		cut := `,"consistent":true,"snapshot_timestamp":100,"snapshot_logical":2}`
		for _, reply := range []string{base + "}", base + `,"consistent":true}`, strings.Replace(base, opID, proof, 1) + cut, strings.Replace(base, proof, "", 1) + cut, strings.Replace(base, ":3", ":2", 1) + cut, base + strings.Replace(cut, ":2", ":1", 1), base + strings.Replace(cut, ":100", ":101", 1)} {
			var out, diagnostic bytes.Buffer
			code := runClusterBackupWithWriters([]string{"create", "--profile", "/tmp/operator.vibejson", "--backup-id", opID, "--snapshot-timestamp", "100", "--snapshot-logical", "2", "--json"}, &out, &diagnostic, func(context.Context, string, []byte) ([]byte, error) { return []byte(reply), nil })
			if code != 1 || out.Len() != 0 || !strings.Contains(diagnostic.String(), opID) {
				t.Fatalf("reply=%s code=%d stdout=%s stderr=%s", reply, code, &out, &diagnostic)
			}
		}
	})

	t.Run("list renders consistent and snapshot_timestamp metadata", func(t *testing.T) {
		var sentLine string
		var stdout, stderr bytes.Buffer
		code := runClusterBackupWithWriters(
			[]string{"list", "--profile", "/tmp/operator.vibejson"},
			&stdout, &stderr,
			func(_ context.Context, _ string, req []byte) ([]byte, error) {
				sentLine = string(req)
				return []byte(`{"backups":[{"backup_id":"` + opID + `","backup_proof":"` + proof + `","catalog_generation":9,"groups":2,"bytes":12345,"consistent":true,"snapshot_timestamp":1700000000090000000,"snapshot_logical":4}]}` + "\n"), nil
			},
		)
		if code != 0 || sentLine != `{"op":"backup_list"}`+"\n" {
			t.Fatalf("code=%d req=%q stderr=%q", code, sentLine, stderr.String())
		}
		if !strings.Contains(stdout.String(), "consistent=true snapshot_timestamp=1700000000090000000 snapshot_logical=4") {
			t.Fatalf("list stdout=%q", stdout.String())
		}
	})

	t.Run("invalid flag combinations return exit code 2", func(t *testing.T) {
		invalidCases := [][]string{
			{"--backup-id", opID},                             // missing --profile
			{"--profile", "/tmp/op.vibejson", "--consistent"}, // removed opt-in
			{"--profile", "/tmp/op.vibejson", "--allow-partial-transactions", "--snapshot-timestamp", "1700000000000000000"}, // timestamp names a consistent cut
			{"--profile", "/tmp/op.vibejson", "--snapshot-logical", "1"},                                                     // snapshot-logical without --snapshot-timestamp
			{"--profile", "/tmp/op.vibejson", "--backup-id", strings.ToUpper(opID)},                                          // uppercase hex
			{"list", "--profile", "/tmp/op.vibejson", "--allow-partial-transactions"},                                        // opt-out on list
			{"status", "--profile", "/tmp/op.vibejson", "--backup-id", opID, "--snapshot-timestamp", "1"},                    // timestamp on status
			{"release", "--profile", "/tmp/op.vibejson"},                                                                     // missing --backup-id on release
			{"bogus", "--profile", "/tmp/op.vibejson"},                                                                       // unknown action
		}
		for i, args := range invalidCases {
			var stdout, stderr bytes.Buffer
			code := runClusterBackupWithWriters(args, &stdout, &stderr, func(context.Context, string, []byte) ([]byte, error) {
				t.Fatalf("exchange called for invalid case %d: %v", i, args)
				return nil, nil
			})
			if code != 2 {
				t.Fatalf("case %d (%v) exit code=%d want=2", i, args, code)
			}
		}
	})
}

func BenchmarkBackupCreateReply(b *testing.B) {
	id := strings.Repeat("a", 64)
	opts := clusterBackupOptions{backupID: id}
	r := clusterBackupWireResponse{BackupID: id, BackupStage: 3, BackupProof: strings.Repeat("b", 64), Consistent: true, SnapshotTimestamp: 100}
	b.ReportAllocs()
	for b.Loop() {
		if err := validateCreateReply(opts, &r); err != nil {
			b.Fatal(err)
		}
	}
}
