package pgcompare

import (
	"os/exec"
	"strconv"
	"syscall"
	"testing"
	"time"
)

func TestServerMemoryCountsChildren(t *testing.T) {
	server := exec.Command("sh", "-c", "sleep 60 & wait")
	server.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := server.Start(); err != nil {
		t.Skip(err)
	}
	defer func() {
		_ = syscall.Kill(-server.Process.Pid, syscall.SIGKILL)
		_ = server.Wait()
	}()
	pid := server.Process.Pid
	if readPSSKB(strconv.Itoa(pid)) == 0 {
		t.Skip("no smaps_rollup")
	}
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
		if all, one := readServerMemoryKB(pid), readPSSKB(strconv.Itoa(pid)); all > one+one/10 {
			return
		}
	}
	t.Fatal("the memory of a child is not counted")
}
