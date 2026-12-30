package node

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
)

// GPUInfo describes one NVIDIA GPU. UUID identifies the device across driver
// enumeration changes; FreeMiB is a point-in-time sample, not a reservation.
type GPUInfo struct {
	UUID string `json:"uuid"`
	Name string `json:"name"`
	// Index is the GPU's number in nvidia-smi and in CDI device names.
	Index         int    `json:"index"`
	DriverVersion string `json:"driver_version"`
	// ComputeCapability is the CUDA compute capability, e.g. 8.6; 0 = unknown.
	ComputeCapability float64 `json:"compute_capability,omitempty"`
	TotalMiB          int     `json:"total_mib"`
	FreeMiB           int     `json:"free_mib"`
	// NotForJobs marks a GPU that job containers on the machine do not get.
	NotForJobs bool `json:"not_for_jobs,omitempty"`
}

// inventoryFields are what every supported nvidia-smi can report.
const inventoryFields = "uuid,name,driver_version,memory.total,memory.free,index"

// Inventory queries every NVIDIA GPU. A failed probe is not an empty inventory.
func (n NvidiaSMI) Inventory(ctx context.Context) ([]GPUInfo, error) {
	out, err := n.query(ctx, "--query-gpu="+inventoryFields+",compute_cap")
	fields := 7
	if err != nil && strings.Contains(err.Error(), `"compute_cap" is not a valid field`) {
		// An older nvidia-smi: the compute capability stays unknown.
		out, err = n.query(ctx, "--query-gpu="+inventoryFields)
		fields = 6
	}
	if err != nil {
		return nil, err
	}
	return parseGPUInventory(out, fields)
}

func parseGPUInventory(out []byte, fields int) ([]GPUInfo, error) {
	r := csv.NewReader(bytes.NewReader(out))
	r.FieldsPerRecord = fields
	r.TrimLeadingSpace = true
	r.ReuseRecord = true
	gpus := []GPUInfo{}
	seen := make(map[string]struct{})
	for {
		f, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("nvidia-smi inventory: %w", err)
		}
		for i := range f {
			f[i] = strings.TrimSpace(f[i])
		}
		total, totalErr := strconv.Atoi(f[3])
		free, freeErr := strconv.Atoi(f[4])
		index, indexErr := strconv.Atoi(f[5])
		if f[0] == "" || f[1] == "" || f[2] == "" || totalErr != nil || freeErr != nil || indexErr != nil || total <= 0 || free < 0 || free > total || index < 0 {
			return nil, fmt.Errorf("nvidia-smi: invalid inventory row %q", f)
		}
		if _, ok := seen[f[0]]; ok {
			return nil, fmt.Errorf("nvidia-smi: duplicate GPU UUID %q", f[0])
		}
		seen[f[0]] = struct{}{}
		g := GPUInfo{UUID: f[0], Name: f[1], Index: index, DriverVersion: f[2], TotalMiB: total, FreeMiB: free}
		if fields > 6 {
			// "[N/A]" and the like leave it unknown.
			if c, err := strconv.ParseFloat(f[6], 64); err == nil && c > 0 && !math.IsInf(c, 0) {
				g.ComputeCapability = c
			}
		}
		gpus = append(gpus, g)
	}
	return gpus, nil
}

// MarkForJobs sets NotForJobs on the GPUs that job containers given devices do
// not get. A GPU device name it cannot resolve may be any GPU, so then all of
// them count as given.
func MarkForJobs(gpus []GPUInfo, devices []string) {
	all := false
	given := make(map[string]bool)
	for _, d := range devices {
		name, ok := strings.CutPrefix(d, "nvidia.com/gpu=")
		if !ok {
			all = all || strings.Contains(d, "nvidia")
			continue
		}
		known := false
		for _, g := range gpus {
			if name == g.UUID || name == strconv.Itoa(g.Index) {
				given[g.UUID], known = true, true
			}
		}
		all = all || !known
	}
	for i := range gpus {
		gpus[i].NotForJobs = !all && !given[gpus[i].UUID]
	}
}
