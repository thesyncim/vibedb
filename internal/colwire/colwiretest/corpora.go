package colwiretest

import (
	"fmt"
	"math/rand/v2"
	"strings"
)

// Corpus is one realistic document shape, generated deterministically.
type Corpus struct {
	Name string
	Docs []string
	// Path is a representative lookup: object keys, and array indexes as
	// decimal text.
	Path []string
}

var (
	levels   = []string{"info", "info", "info", "warn", "error", "debug"}
	services = []string{"api", "auth", "billing", "search", "gateway"}
	methods  = []string{"GET", "GET", "POST", "PUT", "DELETE"}
	logWords = []string{"request", "completed", "user", "cache", "miss", "timeout", "retry", "ok", "upstream", "db"}
)

// Corpora generates n documents of each shape: request logs, a nested API
// event, a wide flat object and number arrays.
func Corpora(n int) []Corpus {
	r := rand.New(rand.NewPCG(7, 11))
	logs := make([]string, n)
	for i := range logs {
		logs[i] = fmt.Sprintf(`{"ts":"2026-12-%02dT%02d:%02d:%02d.%03dZ","level":%q,"service":%q,"host":"web-%02d","method":%q,"path":"/v1/items/%d","status":%d,"latency_ms":%d.%d,"user_id":%d,"msg":"%s %s %s"}`,
			1+r.IntN(28), r.IntN(24), r.IntN(60), r.IntN(60), r.IntN(1000), levels[r.IntN(len(levels))],
			services[r.IntN(len(services))], r.IntN(40), methods[r.IntN(len(methods))], r.IntN(100000),
			[]int{200, 200, 200, 201, 204, 304, 404, 500}[r.IntN(8)], r.IntN(900), r.IntN(10), 1000+r.IntN(90000),
			logWords[r.IntN(len(logWords))], logWords[r.IntN(len(logWords))], logWords[r.IntN(len(logWords))])
	}
	api := make([]string, n)
	for i := range api {
		api[i] = fmt.Sprintf(`{"id":%d,"type":"PushEvent","actor":{"id":%d,"login":"user%d","display_login":"user%d","avatar_url":"https://avatars.example.com/u/%d?"},"repo":{"id":%d,"name":"org%d/repo%d","url":"https://api.example.com/repos/org%d/repo%d"},"payload":{"push_id":%d,"size":%d,"distinct_size":%d,"ref":"refs/heads/main","head":"%016x%016x","commits":[{"sha":"%016x","author":{"name":"Dev %d","email":"dev%d@example.com"},"message":"fix %s in %s","distinct":true}]},"public":true,"created_at":"2026-12-%02dT%02d:%02d:%02dZ"}`,
			int64(20000000000)+r.Int64N(1000000), r.IntN(5000000), i%997, i%997, r.IntN(5000000), r.IntN(90000000), r.IntN(500), r.IntN(5000), r.IntN(500), r.IntN(5000),
			r.Int64N(1e10), 1+r.IntN(5), 1+r.IntN(5), r.Uint64(), r.Uint64(), r.Uint64(), r.IntN(300), r.IntN(300),
			logWords[r.IntN(len(logWords))], logWords[r.IntN(len(logWords))], 1+r.IntN(28), r.IntN(24), r.IntN(60), r.IntN(60))
	}
	wide := make([]string, n)
	for i := range wide {
		var b strings.Builder
		b.WriteByte('{')
		for k := 0; k < 50; k++ {
			if k > 0 {
				b.WriteByte(',')
			}
			switch k % 4 {
			case 0:
				fmt.Fprintf(&b, `"metric_%02d":%d`, k, r.IntN(100000))
			case 1:
				fmt.Fprintf(&b, `"attr_%02d":%q`, k, logWords[r.IntN(len(logWords))])
			case 2:
				fmt.Fprintf(&b, `"ratio_%02d":0.%03d`, k, r.IntN(1000))
			default:
				fmt.Fprintf(&b, `"flag_%02d":%t`, k, r.IntN(2) == 0)
			}
		}
		b.WriteByte('}')
		wide[i] = b.String()
	}
	nums := make([]string, n)
	for i := range nums {
		var b strings.Builder
		fmt.Fprintf(&b, `{"sensor":%d,"readings":[`, r.IntN(1000))
		for k := 0; k < 64; k++ {
			if k > 0 {
				b.WriteByte(',')
			}
			if k%2 == 0 {
				fmt.Fprintf(&b, "%d", r.IntN(5000))
			} else {
				fmt.Fprintf(&b, "%d.%02d", r.IntN(100), r.IntN(100))
			}
		}
		b.WriteString("]}")
		nums[i] = b.String()
	}
	return []Corpus{
		{Name: "logs", Docs: logs, Path: []string{"status"}},
		{Name: "api", Docs: api, Path: []string{"payload", "commits", "0", "author", "name"}},
		{Name: "wide", Docs: wide, Path: []string{"attr_33"}},
		{Name: "numbers", Docs: nums, Path: []string{"readings", "40"}},
	}
}
