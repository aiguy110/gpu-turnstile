package nodes

import (
	"context"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

type fakeGPU struct {
	usage map[string]int
	used  int
	err   error
}

func (g *fakeGPU) ContainerVRAM(context.Context) (map[string]int, error) { return g.usage, g.err }
func (g *fakeGPU) DeviceMemory(context.Context) (int, int, error)        { return 8192, g.used, g.err }

// The controller gets a sample from a node that it cannot reach. Only the
// node's current jobs count as job containers.
func TestGPUMemorySample(t *testing.T) {
	h, _ := newTestHandler(t, filepath.Join(t.TempDir(), "nodes.db"))
	url := serve(t, h)
	sample := func(wait time.Duration) (types.GPUMemory, error) {
		ctx, cancel := context.WithTimeout(t.Context(), wait)
		defer cancel()
		return h.GPU("desk").GPUMemory(ctx)
	}
	refused := func(want string) {
		t.Helper()
		if _, err := sample(20 * time.Millisecond); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("error %v, want %q", err, want)
		}
	}
	refused("not online")
	put(t, h, "desk", "desk-token", Report{GPUs: []node.GPUInfo{gpu}})
	refused("does not measure")
	put(t, h, "desk", "desk-token", Report{GPUs: []node.GPUInfo{gpu, gpu}, SharesGPU: true})
	refused("2 GPUs")
	put(t, h, "desk", "desk-token", Report{GPUs: []node.GPUInfo{gpu}, SharesGPU: true})
	refused("no GPU memory sample")
	if len(h.samples) != 0 {
		t.Errorf("still pending: %v", h.samples)
	}

	probe := &fakeGPU{used: 7000, usage: map[string]int{"mine": 3000, "leaving": 1000, "other": 2000}}
	r, err := NewReconciler(ReconcilerConfig{Node: "desk", Exec: newFakeRuntime(), Dir: t.TempDir(), VRAM: probe,
		Results: &Results{Controller: url, Name: "desk", Token: "desk-token"}, Log: quiet})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"mine", "leaving"} {
		u := r.newRunner(DesiredJob{ID: id})
		u.st.ContainerID = id
		r.runners[id] = u
	}
	close(r.runners["leaving"].drop)
	w := &Watcher{Controller: url, Name: "desk", Token: "desk-token", Log: quiet, Apply: func(Desired) {}, Sample: r.SendGPUMemory}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); w.Run(ctx) }()
	defer func() { cancel(); <-done }()
	for range 2 {
		if m, err := sample(5 * time.Second); err != nil || m != (types.GPUMemory{TotalMB: 8192, UsedMB: 7000, ContainerMB: 3000}) {
			t.Errorf("sample = %+v, %v", m, err)
		}
	}
	probe.err = errors.New("driver mismatch")
	if _, err := sample(5 * time.Second); err == nil || !strings.Contains(err.Error(), "node desk: driver mismatch") {
		t.Errorf("failed sample: %v", err)
	}

	for token, want := range map[string]int{"laptop-token": http.StatusUnauthorized, "desk-token": http.StatusGone} {
		req, _ := http.NewRequest(http.MethodPut, url+"/nodes/desk/gpu-memory/1", strings.NewReader(`{"total_mb":1}`))
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("%s: %d, want %d", token, resp.StatusCode, want)
		}
	}
}
