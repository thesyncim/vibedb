# Runtime counters include scheduler activity. Require two clean samples
# and reject missing, malformed or duplicate measurements.
$1 == name || $1 ~ ("^" name "-[0-9]+$") {
    if ($2 != iterations) bad = 1
    bytes = allocs = 0
    for (i = 3; i <= NF; i++) {
        if ($i != "bytes/batch" && $i != "allocs/batch") continue
        if ($(i-1) !~ /^[0-9]+(\.[0-9]+)?$/) bad = 1
        if ($i == "bytes/batch") { bytes++; size = $(i-1) }
        else { allocs++; count = $(i-1) }
    }
    if (bytes != 1 || allocs != 1) bad = 1
    if (size == 0 && count == 0) clean++
    runs++
}
END {
    if (bad || runs != 3 || clean < 2) {
        print name ": expected three valid samples with at least two heap-free batches"
        exit 1
    }
}
