package node

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestInventoryReportsNVMLFailure(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "nvidia-smi")
	script := "#!/bin/sh\necho 'Failed to initialize NVML: Driver/library version mismatch'\necho 'NVML library version: 595.112'\nexit 18\n"
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	gpus, err := (NvidiaSMI{Bin: bin}).Inventory(context.Background())
	if err == nil || gpus != nil {
		t.Fatalf("inventory = %+v, error = %v; want failure", gpus, err)
	}
	if !strings.Contains(err.Error(), "Driver/library version mismatch") {
		t.Fatalf("error %q does not say why nvidia-smi failed", err)
	}
}

func TestParseGPUInventory(t *testing.T) {
	input := " GPU-123 , NVIDIA RTX 3080 , 550.90.07 , 10240 , 8192 \nGPU-456,\"NVIDIA, Test GPU\", 555.42, 24576, 0\n"
	got, err := parseGPUInventory([]byte(input))
	if err != nil {
		t.Fatal(err)
	}
	want := []GPUInfo{
		{UUID: "GPU-123", Name: "NVIDIA RTX 3080", DriverVersion: "550.90.07", TotalMiB: 10240, FreeMiB: 8192},
		{UUID: "GPU-456", Name: "NVIDIA, Test GPU", DriverVersion: "555.42", TotalMiB: 24576, FreeMiB: 0},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("inventory = %+v, want %+v", got, want)
	}
}

func TestParseGPUInventoryEmpty(t *testing.T) {
	got, err := parseGPUInventory(nil)
	if err != nil || len(got) != 0 {
		t.Fatalf("inventory = %+v, error = %v; want empty inventory and no error", got, err)
	}
}

func TestParseGPUInventoryInvalid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"missing field", "GPU-1, GPU, 550, 1024\n"},
		{"extra field", "GPU-1, GPU, 550, 1024, 512, extra\n"},
		{"malformed CSV", "GPU-1, \"GPU, 550, 1024, 512\n"},
		{"missing UUID", " , GPU, 550, 1024, 512\n"},
		{"missing name", "GPU-1, , 550, 1024, 512\n"},
		{"missing driver", "GPU-1, GPU, , 1024, 512\n"},
		{"unavailable total", "GPU-1, GPU, 550, N/A, 512\n"},
		{"unavailable free", "GPU-1, GPU, 550, 1024, [N/A]\n"},
		{"non-numeric memory", "GPU-1, GPU, 550, 1024, unknown\n"},
		{"zero total", "GPU-1, GPU, 550, 0, 0\n"},
		{"negative total", "GPU-1, GPU, 550, -1, 0\n"},
		{"negative free", "GPU-1, GPU, 550, 1024, -1\n"},
		{"free exceeds total", "GPU-1, GPU, 550, 1024, 1025\n"},
		{"duplicate UUID", "GPU-1, GPU A, 550, 1024, 512\n GPU-1 , GPU B, 550, 2048, 1024\n"},
		{"invalid later row", "GPU-1, GPU, 550, 1024, 512\nGPU-2, GPU, 550, N/A, 0\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseGPUInventory([]byte(tc.input)); err == nil {
				t.Errorf("parseGPUInventory(%q) succeeded, want error", tc.input)
			}
		})
	}
}
