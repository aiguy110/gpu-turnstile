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
	var m types.GPUMemory
	m.TotalMB, m.UsedMB, err = n.DeviceMemory(ctx)
	if err != nil {
		return types.GPUMemory{}, err
	}
	for _, mib := range usage {
		m.ContainerMB += mib
	}
	return m, nil
}

// DeviceMemory returns the first GPU's total and used memory in MiB.
func (n NvidiaSMI) DeviceMemory(ctx context.Context) (total, used int, err error) {
	out, err := n.query(ctx, "--query-gpu=memory.total,memory.used")
	if err != nil {
		return 0, 0, err
	}
	return parseGPUMemory(out)
}

// Describe names the GPUs for people: "<name>, <total> MiB, driver
// <version>" per GPU, joined by "; ".
func (n NvidiaSMI) Describe(ctx context.Context) (string, error) {
	out, err := n.query(ctx, "--query-gpu=name,memory.total,driver_version")
	if err != nil {
		return "", err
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

// query runs one CSV query. nvidia-smi prints why it failed (e.g. "Failed to
// initialize NVML: Driver/library version mismatch" after a driver upgrade
// without a reboot) on stdout, so a failure carries that text, not just the
// exit status.
func (n NvidiaSMI) query(ctx context.Context, q string) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, n.bin(), q, "--format=csv,noheader,nounits")
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		if msg := strings.TrimSpace(stderr.String() + "\n" + stdout.String()); msg != "" {
			return nil, fmt.Errorf("nvidia-smi: %w: %s", err, strings.Join(strings.Fields(msg), " "))
		}
		return nil, fmt.Errorf("nvidia-smi: %w", err)
	}
	return stdout.Bytes(), nil
}

// parseGPUMemory reads the first "total, used" row.
func parseGPUMemory(csv []byte) (total, used int, err error) {
	line, _, _ := strings.Cut(strings.TrimSpace(string(csv)), "\n")
	totalStr, usedStr, ok := strings.Cut(line, ",")
	total, err1 := strconv.Atoi(strings.TrimSpace(totalStr))
	used, err2 := strconv.Atoi(strings.TrimSpace(usedStr))
	if !ok || err1 != nil || err2 != nil || total <= 0 {
		return 0, 0, fmt.Errorf("nvidia-smi: unexpected memory line %q", line)
	}
	return total, used, nil
}

func (n NvidiaSMI) ContainerVRAM(ctx context.Context) (map[string]int, error) {
	out, err := n.query(ctx, "--query-compute-apps=pid,used_memory")
	if err != nil {
		return nil, err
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
