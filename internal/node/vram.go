package node

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
)

// VRAMProbe samples how much GPU memory each container is using.
type VRAMProbe interface {
	// ContainerVRAM returns the MiB of GPU memory in use per container ID
	// (the runtime's full 64-hex ID). Containers using no GPU memory are
	// absent.
	ContainerVRAM(ctx context.Context) (map[string]int, error)
}

// NvidiaSMI is a VRAMProbe over `nvidia-smi --query-compute-apps`. It reports
// every compute process by host PID; a PID's cgroup path names the container
// it runs in (libpod-<id>.scope under Podman, docker-<id>.scope or
// /docker/<id> under Docker).
type NvidiaSMI struct {
	// Bin is the nvidia-smi executable; empty uses "nvidia-smi" from PATH.
	Bin string
	// cgroup reads /proc/<pid>/cgroup; nil reads the real file.
	cgroup func(pid int) ([]byte, error)
}

var _ VRAMProbe = NvidiaSMI{}

func (n NvidiaSMI) ContainerVRAM(ctx context.Context) (map[string]int, error) {
	bin := n.Bin
	if bin == "" {
		bin = "nvidia-smi"
	}
	out, err := exec.CommandContext(ctx, bin,
		"--query-compute-apps=pid,used_memory", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return nil, fmt.Errorf("nvidia-smi: %w", err)
	}
	read := n.cgroup
	if read == nil {
		read = func(pid int) ([]byte, error) { return os.ReadFile("/proc/" + strconv.Itoa(pid) + "/cgroup") }
	}
	return containerUsage(out, read)
}

// containerID matches a full container ID inside a cgroup path.
var containerID = regexp.MustCompile(`[0-9a-f]{64}`)

// containerUsage sums nvidia-smi's per-process rows ("pid, MiB") by the
// container each PID belongs to. Processes outside containers, and processes
// that exited between the query and the cgroup read, are skipped.
func containerUsage(csv []byte, cgroup func(pid int) ([]byte, error)) (map[string]int, error) {
	usage := make(map[string]int)
	sc := bufio.NewScanner(bytes.NewReader(csv))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "No running") {
			continue
		}
		pidStr, memStr, ok := strings.Cut(line, ",")
		if !ok {
			return nil, fmt.Errorf("nvidia-smi: unexpected line %q", line)
		}
		pid, err := strconv.Atoi(strings.TrimSpace(pidStr))
		if err != nil {
			return nil, fmt.Errorf("nvidia-smi: unexpected line %q", line)
		}
		mib, err := strconv.Atoi(strings.TrimSpace(memStr))
		if err != nil {
			// "[N/A]" when the driver cannot attribute memory to the process.
			continue
		}
		cg, err := cgroup(pid)
		if err != nil {
			continue
		}
		if id := containerID.Find(cg); id != nil {
			usage[string(id)] += mib
		}
	}
	return usage, sc.Err()
}
