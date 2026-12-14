package node

import (
	"bytes"
	"context"
	"encoding/csv"
	"fmt"
	"io"
	"os/exec"
	"strconv"
	"strings"
)

// GPUInfo describes one NVIDIA GPU. UUID identifies the device across driver
// enumeration changes; FreeMiB is a point-in-time sample, not a reservation.
type GPUInfo struct {
	UUID          string `json:"uuid"`
	Name          string `json:"name"`
	DriverVersion string `json:"driver_version"`
	TotalMiB      int    `json:"total_mib"`
	FreeMiB       int    `json:"free_mib"`
}

// Inventory queries every NVIDIA GPU. A failed probe is not an empty inventory.
func (n NvidiaSMI) Inventory(ctx context.Context) ([]GPUInfo, error) {
	out, err := exec.CommandContext(ctx, n.bin(),
		"--query-gpu=uuid,name,driver_version,memory.total,memory.free",
		"--format=csv,noheader,nounits").Output()
	if err != nil {
		return nil, fmt.Errorf("nvidia-smi inventory: %w", err)
	}
	return parseGPUInventory(out)
}

func parseGPUInventory(out []byte) ([]GPUInfo, error) {
	r := csv.NewReader(bytes.NewReader(out))
	r.FieldsPerRecord = 5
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
		if f[0] == "" || f[1] == "" || f[2] == "" || totalErr != nil || freeErr != nil || total <= 0 || free < 0 || free > total {
			return nil, fmt.Errorf("nvidia-smi: invalid inventory row %q", f)
		}
		if _, ok := seen[f[0]]; ok {
			return nil, fmt.Errorf("nvidia-smi: duplicate GPU UUID %q", f[0])
		}
		seen[f[0]] = struct{}{}
		gpus = append(gpus, GPUInfo{UUID: f[0], Name: f[1], DriverVersion: f[2], TotalMiB: total, FreeMiB: free})
	}
	return gpus, nil
}
