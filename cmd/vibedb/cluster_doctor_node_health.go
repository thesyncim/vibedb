package main

import (
	"fmt"
	"strings"
	"time"
)

// --- Check 5: Memory & PageCache Pressure ---

func checkMemoryAndPageCache(p targetProbe, opts doctorOptions) DoctorFinding {
	var crits []string
	var warns []string
	var info []string

	if v, ok := metricWithLabel(p.metrics, "vibedb_resource_watermark_tripped", "kind", "memory"); ok && v >= 1 {
		crits = append(crits, "hard memory admission watermark tripped")
	}
	if v, ok := metricWithLabel(p.metrics, "vibedb_resource_watermark_tripped", "kind", "disk"); ok && v >= 1 {
		crits = append(crits, "hard free-disk watermark tripped")
	}
	if tier, ok := firstMetricValue(p.metrics, "vibedb_disk_guard_tier"); ok {
		freeBytes, hasFree := firstMetricValue(p.metrics, "vibedb_disk_guard_free_bytes")
		usedRatio, hasRatio := firstMetricValue(p.metrics, "vibedb_disk_guard_used_ratio")
		switch {
		case tier >= 2:
			crits = append(crits, formatDiskGuardFinding("disk guard hard_reserve (user writes rejected with SQLSTATE 53100)", freeBytes, hasFree, usedRatio, hasRatio))
		case tier >= 1:
			warns = append(warns, formatDiskGuardFinding("disk guard soft_pressure (bulk writes shed; reclamation triggered)", freeBytes, hasFree, usedRatio, hasRatio))
		default:
			if hasRatio {
				info = append(info, fmt.Sprintf("disk=%.1f%%", usedRatio*100))
			}
		}
	}
	var totalRej float64
	for i := range p.metrics {
		if p.metrics[i].name == "vibedb_disk_guard_rejections_total" {
			totalRej += p.metrics[i].value
		}
	}
	if totalRej > 0 {
		warns = append(warns, fmt.Sprintf("disk guard rejections=%.0f", totalRej))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_memory_shedding"); ok && v >= 1 {
		crits = append(crits, "node is actively shedding statements due to memory pressure")
	}

	memBytes, hasMem := firstMetricValue(p.metrics, "vibedb_resource_memory_bytes")
	memLimit, hasLimit := firstMetricValue(p.metrics,
		"vibedb_resource_memory_limit_bytes",
		"vibedb_resource_cgroup_memory_limit_bytes",
		"vibedb_memory_plan_bound_bytes",
	)
	if hasMem && hasLimit && memLimit > 0 {
		pct := (memBytes / memLimit) * 100
		info = append(info, fmt.Sprintf("mem=%.1f%% (%.0f/%.0f MiB)", pct, memBytes/(1<<20), memLimit/(1<<20)))
		if pct >= opts.memCritPct {
			crits = append(crits, fmt.Sprintf("memory utilization %.1f%% >= %.0f%%", pct, opts.memCritPct))
		} else if pct >= opts.memWarnPct {
			warns = append(warns, fmt.Sprintf("memory utilization %.1f%% >= %.0f%%", pct, opts.memWarnPct))
		}
	}

	// PageCache utilization & eviction pressure.
	pcUsed, hasPCUsed := metricWithLabel(p.metrics, "vibedb_memory_share_charged_bytes", "share", "page_cache")
	pcCap, hasPCCap := metricWithLabel(p.metrics, "vibedb_memory_share_bytes", "share", "page_cache")
	if !hasPCUsed || !hasPCCap {
		if u, okU := firstMetricValue(p.metrics, "vibedb_page_cache_used_bytes"); okU {
			if c, okC := firstMetricValue(p.metrics, "vibedb_page_cache_capacity_bytes"); okC {
				pcUsed, hasPCUsed = u, true
				pcCap, hasPCCap = c, true
			}
		}
	}
	if hasPCUsed && hasPCCap && pcCap > 0 {
		pct := (pcUsed / pcCap) * 100
		info = append(info, fmt.Sprintf("page_cache=%.1f%%", pct))
		if pct >= opts.memCritPct {
			warns = append(warns, fmt.Sprintf("page cache utilization %.1f%% >= %.0f%%", pct, opts.memCritPct))
		}
	}
	if v, ok := metricWithLabel(p.metrics, "vibedb_memory_share_refusals_total", "share", "page_cache"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("page_cache share refusals=%.0f", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_memory_page_cache_grants_over_share_bytes"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("page_cache over-share grants=%.0f bytes", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_page_cache_eviction_saturated"); ok && v >= 1 {
		crits = append(crits, "page cache eviction saturated")
	}
	if v, ok := metricWithLabel(p.metrics, "vibedb_resource_admission_rejections_total", "kind", "memory"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("memory admission rejections=%.0f", v))
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_memory_shed_statements_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("shed statements=%.0f", v))
	}

	// Open file descriptor headroom.
	if openFDs, okO := firstMetricValue(p.metrics, "vibedb_process_open_fds"); okO {
		if fdLimit, okL := firstMetricValue(p.metrics, "vibedb_process_fd_limit"); okL && fdLimit > 0 {
			fdPct := (openFDs / fdLimit) * 100
			if fdPct >= 95 {
				crits = append(crits, fmt.Sprintf("open FDs %.1f%% (%.0f/%.0f)", fdPct, openFDs, fdLimit))
			} else if fdPct >= 85 {
				warns = append(warns, fmt.Sprintf("open FDs %.1f%% (%.0f/%.0f)", fdPct, openFDs, fdLimit))
			}
		}
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "memory_pagecache",
			Target:      p.target.URL,
			Summary:     "critical memory or page-cache pressure",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "increase node memory budget (--node-max-memory-bytes), scale out shards, or terminate heavy queries",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "memory_pagecache",
			Target:      p.target.URL,
			Summary:     "elevated memory or page-cache pressure",
			Detail:      strings.Join(warns, "; "),
			Remediation: "monitor page-cache eviction rate and memory share headroom; consider scaling capacity",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "memory_pagecache",
		Target:  p.target.URL,
		Summary: "memory and page-cache utilization within thresholds",
		Detail:  strings.Join(info, ", "),
	}
}

func formatDiskGuardFinding(prefix string, freeBytes float64, hasFree bool, usedRatio float64, hasRatio bool) string {
	var parts []string
	if hasRatio {
		parts = append(parts, fmt.Sprintf("used=%.1f%%", usedRatio*100))
	}
	if hasFree {
		parts = append(parts, fmt.Sprintf("free=%.0f MiB", freeBytes/(1<<20)))
	}
	if len(parts) == 0 {
		return prefix
	}
	return fmt.Sprintf("%s (%s)", prefix, strings.Join(parts, ", "))
}

// --- Check 6: Replication / WAL Retention & Backup Freshness ---

func checkWALAndBackup(p targetProbe, opts doctorOptions, now time.Time) DoctorFinding {
	var crits []string
	var warns []string

	if v, ok := firstMetricValue(p.metrics, "vibedb_pitr_retention_ceiling_exceeded"); ok && v >= 1 {
		crits = append(crits, "PITR WAL retention ceiling exceeded (checkpoints released)")
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_pitr_gaps_total"); ok && v > 0 {
		crits = append(crits, fmt.Sprintf("PITR WAL archive has %.0f discontinuity gap(s)", v))
	}
	if lagSec, ok := firstMetricValue(p.metrics, "vibedb_pitr_archive_lag_seconds"); ok && lagSec > 0 {
		lag := time.Duration(lagSec * float64(time.Second))
		if lag >= opts.walLagCrit {
			crits = append(crits, fmt.Sprintf("WAL archive lag %s >= %s", lag.Truncate(time.Second), opts.walLagCrit))
		} else if lag >= opts.walLagWarn {
			warns = append(warns, fmt.Sprintf("WAL archive lag %s >= %s", lag.Truncate(time.Second), opts.walLagWarn))
		}
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_pitr_flush_failures_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("PITR archive flush failures=%.0f", v))
	}
	if ret, okR := firstMetricValue(p.metrics, "vibedb_pitr_retained_log_bytes"); okR {
		if ceil, okC := firstMetricValue(p.metrics, "vibedb_pitr_retention_ceiling_bytes"); okC && ceil > 0 {
			pct := (ret / ceil) * 100
			if pct >= 90 {
				crits = append(crits, fmt.Sprintf("retained WAL log %.1f%% of ceiling", pct))
			} else if pct >= 75 {
				warns = append(warns, fmt.Sprintf("retained WAL log %.1f%% of ceiling", pct))
			}
		}
	}

	// Backup freshness from Prometheus metric or /status JSON.
	if tsSec, ok := firstMetricValue(p.metrics, "vibedb_backup_last_success_timestamp_seconds"); ok && tsSec > 0 {
		lastBackup := time.Unix(int64(tsSec), 0)
		age := now.Sub(lastBackup)
		if age > 2*opts.backupMaxAge {
			crits = append(crits, fmt.Sprintf("last backup stale (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		} else if age > opts.backupMaxAge {
			warns = append(warns, fmt.Sprintf("last backup aging (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		}
	} else if p.status != nil && p.status.LastBackupTime != nil && !p.status.LastBackupTime.IsZero() {
		age := now.Sub(*p.status.LastBackupTime)
		if age > 2*opts.backupMaxAge {
			crits = append(crits, fmt.Sprintf("last backup stale (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		} else if age > opts.backupMaxAge {
			warns = append(warns, fmt.Sprintf("last backup aging (%s ago, max=%s)", age.Truncate(time.Minute), opts.backupMaxAge))
		}
	}
	if v, ok := firstMetricValue(p.metrics, "vibedb_backup_faults_total"); ok && v > 0 {
		warns = append(warns, fmt.Sprintf("backup_faults_total=%.0f", v))
	}
	if p.status != nil && p.status.LastBackupError != "" {
		warns = append(warns, fmt.Sprintf("last backup error: %s", p.status.LastBackupError))
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "wal_backup",
			Target:      p.target.URL,
			Summary:     "WAL archive or backup freshness critical",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "inspect PITR archive storage with 'vibedb cluster pitr status' and take a fresh consistent backup via 'vibedb cluster backup create'",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "wal_backup",
			Target:      p.target.URL,
			Summary:     "WAL retention or backup freshness warning",
			Detail:      strings.Join(warns, "; "),
			Remediation: "verify archive sink health and schedule a cluster backup soon",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "wal_backup",
		Target:  p.target.URL,
		Summary: "WAL retention and backup freshness OK",
	}
}

// --- Check 7: TLS Certificate Expiry ---

func checkTLSCertExpiry(p targetProbe, opts doctorOptions, now time.Time) DoctorFinding {
	type certExpiry struct {
		source              string
		notBefore, notAfter time.Time // notBefore is zero when unknown
	}
	var expiries []certExpiry

	// 1. Live TLS handshake peer certificate chain (leaf + intermediates).
	for idx, cert := range p.peerCerts {
		role := "leaf"
		if idx > 0 {
			role = fmt.Sprintf("chain[%d]", idx)
		}
		cn := cert.Subject.CommonName
		if cn == "" {
			cn = role
		}
		expiries = append(expiries, certExpiry{
			source:    fmt.Sprintf("tls:%s(%s)", role, cn),
			notBefore: cert.NotBefore,
			notAfter:  cert.NotAfter,
		})
	}

	// 2. Exported Prometheus TLS expiry gauges (vibedb_tls_cert_not_after_seconds).
	for i := range p.metrics {
		s := &p.metrics[i]
		if s.name != "vibedb_tls_cert_not_after_seconds" || s.value <= 0 {
			continue
		}
		profile := s.labels.get("profile")
		cert := s.labels.get("certificate")
		src := fmt.Sprintf("metric:%s/%s", profile, cert)
		e := certExpiry{source: src, notAfter: time.Unix(int64(s.value), 0).UTC()}
		// A node older than vibedb_tls_cert_not_before_seconds leaves the
		// lifetime unknown; the absolute thresholds then apply.
		// The last matching positive gauge wins.
		for j := len(p.metrics) - 1; j >= 0; j-- {
			b := &p.metrics[j]
			if b.name == "vibedb_tls_cert_not_before_seconds" && b.value > 0 &&
				b.labels.equal("profile", profile) && b.labels.equal("certificate", cert) {
				e.notBefore = time.Unix(int64(b.value), 0).UTC()
				break
			}
		}
		expiries = append(expiries, e)
	}

	if len(expiries) == 0 {
		if p.isHTTPS {
			detail := "unable to inspect TLS peer certificate chain"
			if p.tlsDialErr != nil {
				detail = p.tlsDialErr.Error()
			}
			return DoctorFinding{
				Status:      DoctorCRIT,
				Check:       "tls_cert_expiry",
				Target:      p.target.URL,
				Summary:     "TLS certificate inspection failed",
				Detail:      detail,
				Remediation: "verify TLS listener configuration and network connectivity",
			}
		}
		if !p.isLoopback {
			return DoctorFinding{
				Status:      DoctorWARN,
				Check:       "tls_cert_expiry",
				Target:      p.target.URL,
				Summary:     "non-loopback endpoint using plaintext HTTP without TLS telemetry",
				Remediation: "enable TLS/mTLS on non-loopback observability endpoints",
			}
		}
		return DoctorFinding{
			Status:  DoctorOK,
			Check:   "tls_cert_expiry",
			Target:  p.target.URL,
			Summary: "loopback plaintext endpoint (no TLS certificates to verify)",
		}
	}

	earliest := expiries[0]
	for _, e := range expiries[1:] {
		if e.notAfter.Before(earliest.notAfter) {
			earliest = e
		}
	}

	remaining := earliest.notAfter.Sub(now)
	critWindow, warnWindow := tlsExpiryWindows(earliest.notBefore, earliest.notAfter, opts)

	if remaining <= 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "tls_cert_expiry",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("TLS certificate EXPIRED (%s ago)", (-remaining).Truncate(time.Minute)),
			Detail:      fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
			Remediation: "rotate certificate immediately with 'vibedb cluster rotate-cert --reuse-key' and send SIGHUP to reload",
		}
	}
	if remaining < critWindow {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "tls_cert_expiry",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("TLS certificate expires in %.1f days (< %s)", remaining.Hours()/24, formatDoctorDays(critWindow)),
			Detail:      fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
			Remediation: "rotate certificate urgently with 'vibedb cluster rotate-cert --reuse-key' and reload via SIGHUP",
		}
	}
	if remaining < warnWindow {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "tls_cert_expiry",
			Target:      p.target.URL,
			Summary:     fmt.Sprintf("TLS certificate expires in %.1f days (< %s)", remaining.Hours()/24, formatDoctorDays(warnWindow)),
			Detail:      fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
			Remediation: "schedule certificate rotation with 'vibedb cluster rotate-cert --reuse-key' and SIGHUP reload",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "tls_cert_expiry",
		Target:  p.target.URL,
		Summary: fmt.Sprintf("TLS certificate valid for %.1f days", remaining.Hours()/24),
		Detail:  fmt.Sprintf("%s not_after=%s", earliest.source, earliest.notAfter.Format(time.RFC3339)),
	}
}

// tlsExpiryWindows returns the CRIT and WARN windows before notAfter. The
// --tls-crit-days and --tls-warn-days thresholds suit long-lived
// certificates; a short-lived one would sit inside them from the moment it
// was issued (the local development cluster and init-node issue 30-day
// certificates, the default WARN threshold). When the lifetime is known the
// windows are capped at the final third (WARN) and final tenth (CRIT) of it,
// the renewal point ACME clients and cert-manager use, so a certificate is
// healthy for the first two thirds of its life.
func tlsExpiryWindows(notBefore, notAfter time.Time, opts doctorOptions) (crit, warn time.Duration) {
	crit = time.Duration(opts.tlsCritDays) * 24 * time.Hour
	warn = time.Duration(opts.tlsWarnDays) * 24 * time.Hour
	if notBefore.IsZero() || !notAfter.After(notBefore) {
		return crit, warn
	}
	lifetime := notAfter.Sub(notBefore)
	return min(crit, lifetime/10), min(warn, lifetime/3)
}

func formatDoctorDays(d time.Duration) string {
	days := d.Hours() / 24
	if days == float64(int64(days)) {
		return fmt.Sprintf("%dd", int64(days))
	}
	return fmt.Sprintf("%.1fd", days)
}

// --- Check 8: Slow / Long-Running Queries & Error Rate ---

func checkQueryHealth(p targetProbe, opts doctorOptions) DoctorFinding {
	var crits []string
	var warns []string

	// Inspect active & idle-in-transaction sessions from /debug/v1/stat_activity.
	if p.activityAvail {
		for _, a := range p.activity {
			if a.State == "idle" {
				continue
			}
			ageMs := max(a.TxAgeMs, a.QueryAgeMs)
			age := time.Duration(ageMs) * time.Millisecond
			if age >= opts.slowTxCrit {
				crits = append(crits, fmt.Sprintf("pid=%d user=%s state=%q age=%s query=%q",
					a.PID, a.User, a.State, age.Truncate(time.Millisecond), truncateSnippet(a.Query, 60)))
			} else if age >= opts.slowTxWarn {
				warns = append(warns, fmt.Sprintf("pid=%d user=%s state=%q age=%s query=%q",
					a.PID, a.User, a.State, age.Truncate(time.Millisecond), truncateSnippet(a.Query, 60)))
			}
		}
	}

	// Inspect statement error rates & slow mean latency from /debug/v1/stat_statements.
	var totalCalls, totalErrors uint64
	if p.statementsAvail {
		for _, s := range p.statements {
			totalCalls += s.Calls
			totalErrors += s.Errors
			meanDur := time.Duration(s.MeanExecTimeNs)
			if s.Calls > 0 && meanDur >= opts.slowTxWarn {
				warns = append(warns, fmt.Sprintf("slow fingerprint query_id=%d mean=%s query=%q",
					s.QueryID, meanDur.Truncate(time.Millisecond), truncateSnippet(s.NormalizedQuery, 60)))
			}
		}
	} else {
		// Fallback to Prometheus statement counters when debug JSON endpoint is not mounted.
		if calls, okC := firstMetricValue(p.metrics, "vibedb_stat_statements_calls_total"); okC {
			totalCalls = uint64(calls)
		}
		if errs, okE := firstMetricValue(p.metrics, "vibedb_stat_statements_errors_total"); okE {
			totalErrors = uint64(errs)
		}
	}

	if totalCalls >= 10 {
		rate := float64(totalErrors) / float64(totalCalls)
		if rate >= opts.errorRateCrit {
			crits = append(crits, fmt.Sprintf("query error rate %.1f%% (%d/%d) >= %.0f%%", rate*100, totalErrors, totalCalls, opts.errorRateCrit*100))
		} else if rate >= opts.errorRateWarn {
			warns = append(warns, fmt.Sprintf("query error rate %.1f%% (%d/%d) >= %.0f%%", rate*100, totalErrors, totalCalls, opts.errorRateWarn*100))
		}
	}

	if aborted, ok := metricWithLabel(p.metrics, "vibedb_pgwire_sessions", "state", "idle_in_transaction_aborted"); ok && aborted > 0 {
		warns = append(warns, fmt.Sprintf("%.0f idle_in_transaction_aborted session(s)", aborted))
	}
	if dropped, ok := firstMetricValue(p.metrics, "vibedb_otel_spans_dropped_total"); ok && dropped > 0 {
		warns = append(warns, fmt.Sprintf("OTel exporter dropped %.0f span(s)", dropped))
	}

	if len(crits) > 0 {
		return DoctorFinding{
			Status:      DoctorCRIT,
			Check:       "query_health",
			Target:      p.target.URL,
			Summary:     "stuck transactions or critical query error rate detected",
			Detail:      strings.Join(append(crits, warns...), "; "),
			Remediation: "inspect '/debug/v1/stat_activity?cluster=true' and '/debug/v1/stat_statements?cluster=true'; cancel stuck sessions or address failing queries",
		}
	}
	if len(warns) > 0 {
		return DoctorFinding{
			Status:      DoctorWARN,
			Check:       "query_health",
			Target:      p.target.URL,
			Summary:     "slow queries or elevated query error rate detected",
			Detail:      strings.Join(warns, "; "),
			Remediation: "review top slow/failing fingerprints via '/debug/v1/stat_statements?sort=total_time'",
		}
	}
	return DoctorFinding{
		Status:  DoctorOK,
		Check:   "query_health",
		Target:  p.target.URL,
		Summary: "query latency, active transactions, and error rates healthy",
	}
}

func truncateSnippet(s string, maxLen int) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) <= maxLen {
		return s
	}
	return s[:maxLen-3] + "..."
}
