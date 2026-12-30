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

// An nvidia-smi that cannot report the compute capability still gives the rest.
func TestInventoryWithoutComputeCapability(t *testing.T) {
	bin := filepath.Join(t.TempDir(), "nvidia-smi")
	script := `#!/bin/sh
case "$*" in *compute_cap*) echo 'Field "compute_cap" is not a valid field to query.'; exit 2;; esac
echo 'GPU-1, Old GPU, 470.1, 1024, 512, 0'
`
	if err := os.WriteFile(bin, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	got, err := (NvidiaSMI{Bin: bin}).Inventory(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := []GPUInfo{{UUID: "GPU-1", Name: "Old GPU", DriverVersion: "470.1", TotalMiB: 1024, FreeMiB: 512}}; !reflect.DeepEqual(got, want) {
		t.Errorf("inventory = %+v, want %+v", got, want)
	}
}

func TestMarkForJobs(t *testing.T) {
	for _, tc := range []struct {
		devices string
		given   []bool // GPU 0, GPU 1
	}{
		{"nvidia.com/gpu=all", []bool{true, true}},
		{"nvidia.com/gpu=1", []bool{false, true}},
		{"nvidia.com/gpu=GPU-a", []bool{true, false}},
		{"nvidia.com/gpu=GPU-a /dev/kvm", []bool{true, false}},
		{"nvidia.com/gpu=0 nvidia.com/gpu=1", []bool{true, true}},
		{"nvidia.com/gpu=0:1", []bool{true, true}}, // cannot tell
		{"/dev/nvidia0", []bool{true, true}},
		{"", []bool{false, false}},
	} {
		gpus := []GPUInfo{{UUID: "GPU-a", Index: 0}, {UUID: "GPU-b", Index: 1}}
		MarkForJobs(gpus, strings.Fields(tc.devices))
		if gpus[0].NotForJobs == tc.given[0] || gpus[1].NotForJobs == tc.given[1] {
			t.Errorf("%q: %+v", tc.devices, gpus)
		}
	}
}

func TestParseGPUInventory(t *testing.T) {
	input := " GPU-123 , NVIDIA RTX 3080 , 550.90.07 , 10240 , 8192 , 0 , 8.6 \nGPU-456,\"NVIDIA, Test GPU\", 555.42, 24576, 0, 1, [N/A]\n"
	got, err := parseGPUInventory([]byte(input), 7)
	if err != nil {
		t.Fatal(err)
	}
	want := []GPUInfo{
		{UUID: "GPU-123", Name: "NVIDIA RTX 3080", DriverVersion: "550.90.07", ComputeCapability: 8.6, TotalMiB: 10240, FreeMiB: 8192},
		{UUID: "GPU-456", Name: "NVIDIA, Test GPU", Index: 1, DriverVersion: "555.42", TotalMiB: 24576, FreeMiB: 0},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("inventory = %+v, want %+v", got, want)
	}
}

func TestParseGPUInventoryEmpty(t *testing.T) {
	got, err := parseGPUInventory(nil, 6)
	if err != nil || len(got) != 0 {
		t.Fatalf("inventory = %+v, error = %v; want empty inventory and no error", got, err)
	}
}

func TestParseGPUInventoryInvalid(t *testing.T) {
	for _, tc := range []struct {
		name  string
		input string
	}{
		{"missing field", "GPU-1, GPU, 550, 1024, 512\n"},
		{"extra field", "GPU-1, GPU, 550, 1024, 512, 0, extra\n"},
		{"malformed CSV", "GPU-1, \"GPU, 550, 1024, 512, 0\n"},
		{"missing UUID", " , GPU, 550, 1024, 512, 0\n"},
		{"missing name", "GPU-1, , 550, 1024, 512, 0\n"},
		{"missing driver", "GPU-1, GPU, , 1024, 512, 0\n"},
		{"unavailable total", "GPU-1, GPU, 550, N/A, 512, 0\n"},
		{"unavailable free", "GPU-1, GPU, 550, 1024, [N/A], 0\n"},
		{"non-numeric memory", "GPU-1, GPU, 550, 1024, unknown, 0\n"},
		{"zero total", "GPU-1, GPU, 550, 0, 0, 0\n"},
		{"negative total", "GPU-1, GPU, 550, -1, 0, 0\n"},
		{"negative free", "GPU-1, GPU, 550, 1024, -1, 0\n"},
		{"free exceeds total", "GPU-1, GPU, 550, 1024, 1025, 0\n"},
		{"bad index", "GPU-1, GPU, 550, 1024, 512, x\n"},
		{"duplicate UUID", "GPU-1, GPU A, 550, 1024, 512, 0\n GPU-1 , GPU B, 550, 2048, 1024, 1\n"},
		{"invalid later row", "GPU-1, GPU, 550, 1024, 512, 0\nGPU-2, GPU, 550, N/A, 0, 1\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseGPUInventory([]byte(tc.input), 6); err == nil {
				t.Errorf("parseGPUInventory(%q) succeeded, want error", tc.input)
			}
		})
	}
}
