package node

import (
	"errors"
	"testing"
)

func TestContainerUsage(t *testing.T) {
	const podmanID = "a4d4da1fbed1f3b087112baef3de44f261af38d1b176d66f2c7f1621faf05c95"
	const dockerID = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cgroups := map[int]string{
		// Two processes in one rootless Podman container.
		10: "0::/user.slice/user-1000.slice/user@1000.service/user.slice/libpod-" + podmanID + ".scope/container\n",
		11: "0::/user.slice/user-1000.slice/user@1000.service/user.slice/libpod-" + podmanID + ".scope/container\n",
		20: "0::/system.slice/docker-" + dockerID + ".scope\n",
		30: "0::/system.slice/llama-swap.service\n", // not a container
	}
	read := func(pid int) ([]byte, error) {
		if cg, ok := cgroups[pid]; ok {
			return []byte(cg), nil
		}
		return nil, errors.New("no such process") // exited since the query
	}
	csv := "10, 1240\n11, 300\n20, 512\n30, 7000\n40, 100\n50, [N/A]\n"
	got, err := containerUsage([]byte(csv), read)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[podmanID] != 1540 || got[dockerID] != 512 {
		t.Fatalf("usage = %v", got)
	}
	if _, err := containerUsage([]byte("garbage\n"), read); err == nil {
		t.Fatal("malformed nvidia-smi output accepted")
	}
}

func TestParseGPUMemory(t *testing.T) {
	total, used, err := parseGPUMemory([]byte("10240, 268\n8192, 1\n"))
	if err != nil || total != 10240 || used != 268 {
		t.Fatalf("got %d, %d, %v", total, used, err)
	}
	for _, bad := range []string{"", "[N/A], 3", "10240"} {
		if _, _, err := parseGPUMemory([]byte(bad)); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}
