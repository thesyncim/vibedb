package main

import (
	"bufio"
	"bytes"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// The index stores offsets into the sample's own unescaped label bytes.
// A missing label has the zero span and compares equal to an empty value.
type promLabels struct {
	index bytemap.Table[[2]uint32]
	vals  []byte
}

func (l *promLabels) get(key string) string {
	span, _ := l.index.GetString(key)
	return string(l.vals[span[0]:span[1]])
}

func (l *promLabels) equal(key, val string) bool {
	span, _ := l.index.GetString(key)
	return string(l.vals[span[0]:span[1]]) == val
}

type promSample struct {
	name   string
	labels promLabels
	value  float64
}

func parsePrometheusText(body []byte) []promSample {
	var samples []promSample
	scanner := bufio.NewScanner(bytes.NewReader(body))
	scanner.Buffer(make([]byte, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || line[0] == '#' {
			continue
		}
		if sample, ok := parsePrometheusLine(line); ok {
			samples = append(samples, sample)
		}
	}
	return samples
}

func parsePrometheusLine(line string) (promSample, bool) {
	var name string
	var labels promLabels
	var fields []string
	if brace := strings.IndexByte(line, '{'); brace >= 0 {
		name = strings.TrimSpace(line[:brace])
		closeBrace := findClosingLabelBrace(line, brace+1)
		if closeBrace < 0 {
			return promSample{}, false
		}
		appendPrometheusLabels(&labels, line[brace+1:closeBrace])
		fields = strings.Fields(line[closeBrace+1:])
	} else {
		fields = strings.Fields(line)
		if len(fields) < 2 {
			return promSample{}, false
		}
		name, fields = fields[0], fields[1:]
	}

	if name == "" || len(fields) == 0 {
		return promSample{}, false
	}
	val, err := strconv.ParseFloat(fields[0], 64)
	if err != nil {
		return promSample{}, false
	}
	return promSample{name: name, labels: labels, value: val}, true
}

func findClosingLabelBrace(line string, start int) int {
	inQuote := false
	escaped := false
	for i := start; i < len(line); i++ {
		c := line[i]
		if escaped {
			escaped = false
			continue
		}
		if c == '\\' && inQuote {
			escaped = true
			continue
		}
		if c == '"' {
			inQuote = !inQuote
			continue
		}
		if c == '}' && !inQuote {
			return i
		}
	}
	return -1
}

func appendPrometheusLabels(labels *promLabels, raw string) {
	i := 0
	n := len(raw)
	for i < n {
		for i < n && (raw[i] == ' ' || raw[i] == '\t' || raw[i] == ',') {
			i++
		}
		if i >= n {
			break
		}
		eq := strings.IndexByte(raw[i:], '=')
		if eq <= 0 {
			break
		}
		key := strings.TrimSpace(raw[i : i+eq])
		i += eq + 1
		for i < n && (raw[i] == ' ' || raw[i] == '\t') {
			i++
		}
		if i >= n || raw[i] != '"' {
			break
		}
		i++ // skip opening "
		start := uint32(len(labels.vals))
		for i < n {
			segment := i
			for i < n && raw[i] != '"' && raw[i] != '\\' {
				i++
			}
			labels.vals = append(labels.vals, raw[segment:i]...)
			if i == n {
				break
			}
			if raw[i] == '"' {
				i++
				break
			}
			if i+1 < n {
				i++
			}
			c := raw[i]
			if c == 'n' {
				c = '\n'
			}
			labels.vals = append(labels.vals, c)
			i++
		}
		labels.index.PutString(key, [2]uint32{start, uint32(len(labels.vals))})
	}
}

// Return an index into the probe's slice. Callers need only one sample
// for a lookup and can sum repeated gauges directly in the original slice.
func metricIndex(samples []promSample, name string) int {
	for i := range samples {
		if samples[i].name == name {
			return i
		}
	}
	return -1
}

func firstMetricValue(samples []promSample, names ...string) (float64, bool) {
	for _, name := range names {
		if i := metricIndex(samples, name); i >= 0 {
			return samples[i].value, true
		}
	}
	return 0, false
}

func metricWithLabel(samples []promSample, name, labelKey, labelVal string) (float64, bool) {
	for i := range samples {
		s := &samples[i]
		if s.name == name && s.labels.equal(labelKey, labelVal) {
			return s.value, true
		}
	}
	return 0, false
}
