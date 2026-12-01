package resourceguard

import (
	"errors"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/nodemem"
)

func TestParseCgroupLimit(t *testing.T) {
	for _, test := range []struct {
		text   string
		value  uint64
		finite bool
	}{
		{"max\n", 0, false},
		{"", 0, false},
		{"0", 0, false},
		{"garbage", 0, false},
		{"-1", 0, false},
		{"9223372036854771712\n", 0, false}, // cgroup v1 "unlimited"
		{"1152921504606846976", 0, false},   // 1 EiB floor
		{"1073741824\n", 1 << 30, true},
		{"  536870912  ", 512 << 20, true},
	} {
		value, finite := parseCgroupLimit(test.text)
		if value != test.value || finite != test.finite {
			t.Errorf("parseCgroupLimit(%q) = (%d, %v), want (%d, %v)", test.text, value, finite, test.value, test.finite)
		}
	}
}

func TestParseProcSelfCgroup(t *testing.T) {
	for _, test := range []struct {
		name    string
		content string
		v2      string
		v2OK    bool
		v1      string
		v1OK    bool
	}{
		{"v2 namespaced", "0::/\n", "/", true, "", false},
		{"v2 nested", "0::/kubepods.slice/pod1/ctr\n", "/kubepods.slice/pod1/ctr", true, "", false},
		{"v1", "12:pids:/docker/abc\n4:memory:/docker/abc\n3:cpu,cpuacct:/docker/abc\n", "", false, "/docker/abc", true},
		{"v1 joined controllers", "5:memory,hugetlb:/a\n", "", false, "/a", true},
		{"hybrid", "4:memory:/user.slice\n0::/user.slice/session-1.scope\n", "/user.slice/session-1.scope", true, "/user.slice", true},
		{"malformed", "nonsense\n1:name=systemd\n", "", false, "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			v2, v2OK, v1, v1OK := parseProcSelfCgroup(test.content)
			if v2 != test.v2 || v2OK != test.v2OK || v1 != test.v1 || v1OK != test.v1OK {
				t.Fatalf("got (%q,%v,%q,%v), want (%q,%v,%q,%v)", v2, v2OK, v1, v1OK, test.v2, test.v2OK, test.v1, test.v1OK)
			}
		})
	}
}

func TestParseCgroupMounts(t *testing.T) {
	const mountInfo = `22 1 0:21 / /proc rw,nosuid - proc proc rw
30 25 0:26 / /sys/fs/cgroup rw,nosuid shared:4 - cgroup2 cgroup2 rw,nsdelegate
31 25 0:27 /docker/abc /sys/fs/cgroup/memory\040v1 rw - cgroup cgroup rw,memory
32 25 0:28 / /sys/fs/cgroup/cpu rw - cgroup cgroup rw,cpu,cpuacct
bad line
`
	v2, v2OK, v1, v1OK := parseCgroupMounts(mountInfo)
	if !v2OK || v2 != (cgroupMount{Root: "/", Point: "/sys/fs/cgroup"}) {
		t.Fatalf("v2 mount = %+v %v", v2, v2OK)
	}
	if !v1OK || v1 != (cgroupMount{Root: "/docker/abc", Point: "/sys/fs/cgroup/memory v1"}) {
		t.Fatalf("v1 mount = %+v %v", v1, v1OK)
	}
}

// writeCgroupFixture creates root/<relative>/<file> = value for each entry.
func writeCgroupFixture(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for relative, value := range files {
		path := filepath.Join(root, filepath.FromSlash(relative))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(value), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCgroupMemoryLimitFromFixtures(t *testing.T) {
	for _, test := range []struct {
		name       string
		procCgroup string
		mountRoot  string // mountinfo root field
		v1         bool
		files      map[string]string
		want       uint64
	}{
		{
			name: "v2 namespaced root limit", procCgroup: "0::/\n", mountRoot: "/",
			files: map[string]string{"memory.max": "1073741824\n"}, want: 1 << 30,
		},
		{
			name: "v2 ancestor minimum", procCgroup: "0::/a/b/c\n", mountRoot: "/",
			files: map[string]string{
				"a/memory.max": "2147483648", "a/b/memory.max": "max", "a/b/c/memory.max": "4294967296",
			},
			want: 2 << 30,
		},
		{
			name: "v2 unlimited everywhere", procCgroup: "0::/a\n", mountRoot: "/",
			files: map[string]string{"a/memory.max": "max"}, want: 0,
		},
		{
			name: "v2 missing leaf falls back to mount point", procCgroup: "0::/host/view/ctr\n", mountRoot: "/ns",
			files: map[string]string{"memory.max": "805306368"}, want: 768 << 20,
		},
		{
			name: "v2 mount root prefix stripped", procCgroup: "0::/pod/ctr\n", mountRoot: "/pod",
			files: map[string]string{"ctr/memory.max": "max", "memory.max": "1610612736"}, want: 1536 << 20,
		},
		{
			name: "v1 limit and unlimited sentinel", procCgroup: "4:memory:/docker/abc\n", mountRoot: "/", v1: true,
			files: map[string]string{
				"memory.limit_in_bytes": "9223372036854771712", "docker/abc/memory.limit_in_bytes": "536870912",
			},
			want: 512 << 20,
		},
		{
			name: "no cgroup line", procCgroup: "", mountRoot: "/",
			files: map[string]string{"memory.max": "1073741824"}, want: 0,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			point := filepath.Join(t.TempDir(), "cgroup")
			writeCgroupFixture(t, point, test.files)
			// The fixture mount point lives under a platform temp path; the
			// mountinfo grammar is whitespace-separated, so escape spaces.
			escaped := strings.ReplaceAll(point, " ", `\040`)
			mountInfo := "30 25 0:26 " + test.mountRoot + " " + escaped + " rw - cgroup2 cgroup2 rw\n"
			if test.v1 {
				mountInfo = "31 25 0:27 " + test.mountRoot + " " + escaped + " rw - cgroup cgroup rw,memory\n"
			}
			if got := cgroupMemoryLimitFrom(test.procCgroup, mountInfo, os.ReadFile); got != test.want {
				t.Fatalf("limit = %d, want %d", got, test.want)
			}
		})
	}
}

func TestCgroupMemoryLimitOffLinux(t *testing.T) {
	if runtime.GOOS != "linux" && CgroupMemoryLimit() != 0 {
		t.Fatalf("CgroupMemoryLimit on %s = %d, want 0", runtime.GOOS, CgroupMemoryLimit())
	}
}

func TestPlanProcessMemory(t *testing.T) {
	const gib = uint64(1 << 30)
	node := func(bound uint64) nodemem.Plan { return nodemem.PlanFor(bound) }
	goLimit := func(bound uint64) int64 { return int64(nodemem.PlanFor(bound).GoHeapBytes()) }
	for _, test := range []struct {
		name          string
		configured    uint64
		configuredSet bool
		cgroup        uint64
		envSet        bool
		want          MemoryPlan
	}{
		{name: "no bound: no plan, runtime untouched", want: MemoryPlan{}},
		{
			name: "cgroup derives watermark, plan, and Go limit", cgroup: 10 * gib,
			want: MemoryPlan{CgroupLimitBytes: 10 * gib, MaxMemoryBytes: 9 * gib, Derived: true,
				GoMemoryLimitBytes: goLimit(9 * gib), GoMemoryLimitSet: true, Node: node(9 * gib)},
		},
		{
			name: "GOMEMLIMIT set keeps runtime limit untouched but still plans", cgroup: 10 * gib, envSet: true,
			want: MemoryPlan{CgroupLimitBytes: 10 * gib, MaxMemoryBytes: 9 * gib, Derived: true, Node: node(9 * gib)},
		},
		{
			name: "explicit watermark is authoritative and bounds the plan", configured: 5 * gib, configuredSet: true, cgroup: 10 * gib,
			want: MemoryPlan{CgroupLimitBytes: 10 * gib, MaxMemoryBytes: 5 * gib,
				GoMemoryLimitBytes: goLimit(5 * gib), GoMemoryLimitSet: true, Node: node(5 * gib)},
		},
		{
			name: "explicit zero disables admission and the plan but cgroup bounds GC", configuredSet: true, cgroup: 10 * gib,
			want: MemoryPlan{CgroupLimitBytes: 10 * gib, GoMemoryLimitBytes: int64(8 * gib), GoMemoryLimitSet: true},
		},
		{
			name: "explicit without cgroup (flag bound)", configured: 10 * gib, configuredSet: true,
			want: MemoryPlan{MaxMemoryBytes: 10 * gib, GoMemoryLimitBytes: goLimit(10 * gib), GoMemoryLimitSet: true, Node: node(10 * gib)},
		},
		{
			name: "flag bound with GOMEMLIMIT set", configured: 10 * gib, configuredSet: true, envSet: true,
			want: MemoryPlan{MaxMemoryBytes: 10 * gib, Node: node(10 * gib)},
		},
		{
			name: "cgroup below explicit caps the plan at the derived watermark", configured: 20 * gib, configuredSet: true, cgroup: 10 * gib,
			want: MemoryPlan{CgroupLimitBytes: 10 * gib, MaxMemoryBytes: 20 * gib,
				GoMemoryLimitBytes: goLimit(9 * gib), GoMemoryLimitSet: true, Node: node(9 * gib)},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			got := planProcessMemory(test.configured, test.configuredSet, test.cgroup, test.envSet)
			if got != test.want {
				t.Fatalf("plan = %+v, want %+v", got, test.want)
			}
			if got.Node.Finite() && got.GoMemoryLimitSet && uint64(got.GoMemoryLimitBytes)+got.Node.Bytes(nodemem.SharePageCache) != got.Node.BoundBytes {
				t.Fatalf("Go limit %d plus page-cache share %d is not the bound %d",
					got.GoMemoryLimitBytes, got.Node.Bytes(nodemem.SharePageCache), got.Node.BoundBytes)
			}
		})
	}
	if limit, ok := GoMemoryLimitFor(false, math.MaxUint64, 0); !ok || limit != math.MaxInt64 {
		t.Fatalf("GoMemoryLimitFor(max) = (%d, %v), want clamp to MaxInt64", limit, ok)
	}
}

func TestCheckFDBudget(t *testing.T) {
	demands := []FDDemand{{Name: "client", Count: 1024}, {Name: "pg", Count: 16}}
	if err := checkFDBudget(0, false, demands); err != nil {
		t.Fatalf("unknown limit rejected: %v", err)
	}
	if err := checkFDBudget(1024+16+FDReserve, true, demands); err != nil {
		t.Fatalf("exact fit rejected: %v", err)
	}
	err := checkFDBudget(1024+16+FDReserve-1, true, demands)
	if !errors.Is(err, ErrFDBudgetExceeded) {
		t.Fatalf("over budget = %v, want ErrFDBudgetExceeded", err)
	}
	for _, fragment := range []string{"need 2064", "client 1024 + pg 16 + reserve 1024", "soft limit is 2063", "at least 2064"} {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("error %q lacks %q", err, fragment)
		}
	}
}

func TestHostFDSampling(t *testing.T) {
	limit, limitOK := FDSoftLimit()
	count, countOK := OpenFDCount()
	switch runtime.GOOS {
	case "linux", "darwin":
		if !countOK || count < 3 {
			t.Fatalf("OpenFDCount = (%d, %v), want at least stdio", count, countOK)
		}
		if limitOK && limit < count {
			t.Fatalf("soft limit %d below open count %d", limit, count)
		}
		if err := CheckFDBudget(); err != nil && limitOK && limit >= FDReserve {
			t.Fatalf("empty budget rejected: %v", err)
		}
	case "windows":
		if limitOK || countOK {
			t.Fatal("windows reported descriptor limits")
		}
	}
}
