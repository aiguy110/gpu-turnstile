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

	"github.com/aiguy110/gpu-turnstile/internal/types"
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

var _ types.GPUMemoryProbe = NvidiaSMI{}

func (n NvidiaSMI) bin() string {
	if n.Bin == "" {
		return "nvidia-smi"
	}
	return n.Bin
}

// GPUMemory samples the first GPU's total and used memory and how much of it
// containers hold. Containers are read first, so memory a job allocates
// between the two queries counts as resident (the safe direction).
func (n NvidiaSMI) GPUMemory(ctx context.Context) (types.GPUMemory, error) {
	usage, err := n.ContainerVRAM(ctx)
	if err != nil {
		return types.GPUMemory{}, err
	}
	out, err := exec.CommandContext(ctx, n.bin(),
		"--query-gpu=memory.total,memory.used", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return types.GPUMemory{}, fmt.Errorf("nvidia-smi: %w", err)
	}
	m, err := parseGPUMemory(out)
	if err != nil {
		return types.GPUMemory{}, err
	}
	for _, mib := range usage {
		m.ContainerMB += mib
	}
	return m, nil
}

// Describe names the GPUs for people: "<name>, <total> MiB, driver
// <version>" per GPU, joined by "; ".
func (n NvidiaSMI) Describe(ctx context.Context) (string, error) {
	out, err := exec.CommandContext(ctx, n.bin(),
		"--query-gpu=name,memory.total,driver_version", "--format=csv,noheader,nounits").Output()
	if err != nil {
		return "", fmt.Errorf("nvidia-smi: %w", err)
	}
	var gpus []string
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Split(line, ",")
		if len(f) != 3 {
			return "", fmt.Errorf("nvidia-smi: unexpected GPU line %q", line)
		}
		gpus = append(gpus, fmt.Sprintf("%s, %s MiB, driver %s",
			strings.TrimSpace(f[0]), strings.TrimSpace(f[1]), strings.TrimSpace(f[2])))
	}
	return strings.Join(gpus, "; "), nil
}

// parseGPUMemory reads the first "total, used" row.
func parseGPUMemory(csv []byte) (types.GPUMemory, error) {
	line, _, _ := strings.Cut(strings.TrimSpace(string(csv)), "\n")
	totalStr, usedStr, ok := strings.Cut(line, ",")
	total, err1 := strconv.Atoi(strings.TrimSpace(totalStr))
	used, err2 := strconv.Atoi(strings.TrimSpace(usedStr))
	if !ok || err1 != nil || err2 != nil || total <= 0 {
		return types.GPUMemory{}, fmt.Errorf("nvidia-smi: unexpected memory line %q", line)
	}
	return types.GPUMemory{TotalMB: total, UsedMB: used}, nil
}

func (n NvidiaSMI) ContainerVRAM(ctx context.Context) (map[string]int, error) {
	out, err := exec.CommandContext(ctx, n.bin(),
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
