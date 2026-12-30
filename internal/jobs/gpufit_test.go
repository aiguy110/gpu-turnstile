package jobs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

func TestDriverAtLeast(t *testing.T) {
	for _, tc := range []struct {
		have, want string
		ok         bool
	}{
		{"580.95.05", "580.95.05", true},
		{"580.196.07", "580.95.05", true}, // not a string comparison
		{"595.10", "580.95.05", true},
		{"580.95", "580.95.05", false},
		{"580", "580.0", true},
		{"99.1", "580", false},
		{"[N/A]", "1", false},
		{"", "1", false},
	} {
		if got := driverAtLeast(tc.have, tc.want); got != tc.ok {
			t.Errorf("driverAtLeast(%q, %q) = %v", tc.have, tc.want, got)
		}
	}
}

func TestGPURequirementsSpec(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	for _, r := range []string{`"min_nvidia_driver":"580.x"`, `"min_nvidia_driver":"580."`, `"min_nvidia_driver":580.95`, `"min_compute_capability":-1`} {
		if resp, b := h.do("POST", "/jobs", aliceKey, `{"image":"i","time":{"max_s":60},"resources":{`+r+`}}`); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %d %s, want 400", r, resp.StatusCode, b)
		}
	}
}

// gpu is a GPU with a compute capability and driver.
func gpu(uuid string, cc float64, driver string, mib int) node.GPUInfo {
	return node.GPUInfo{UUID: uuid, Name: "Test GPU", ComputeCapability: cc, DriverVersion: driver, TotalMiB: mib}
}

func localGPU(g ...node.GPUInfo) func(*Config) {
	return func(cfg *Config) { cfg.Devices, cfg.LocalGPUs = []string{"gpu"}, g }
}

// gpuWorker is a worker whose GPUs are what probe says.
func (c *cluster) gpuWorker(name string, w *worker, probe func() ([]node.GPUInfo, error)) *worker {
	if w == nil {
		w = &worker{exec: newFakeExec(nil), vram: &fakeVRAM{usage: map[string]int{}}, dir: c.t.TempDir()}
		w.exec.behaviour = httpService(c.t, &w.exec, 0)
	}
	return c.startWorker(name, w, func(a *nodes.Agent) {
		a.Probe = func(context.Context) ([]node.GPUInfo, error) { return probe() }
	})
}

func has(g ...node.GPUInfo) func() ([]node.GPUInfo, error) {
	return func() ([]node.GPUInfo, error) { return g, nil }
}

func (f *fakeExec) runs() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.started)
}

const needs9 = `,"resources":{"min_compute_capability":9.0}`

// Only n2 fits, whatever is idle; with n2 busy the jobs wait for it.
func TestGPUPlacement(t *testing.T) {
	fastPortChecks(t)
	specs := writeSpecs(t, map[string]string{"m.yaml": llmSpec + "resources: {min_compute_capability: 9.0, min_nvidia_driver: \"580.95.05\"}\n"})
	c := newCluster(t, newFakeExec(runUntilStopped), localGPU(gpu("GPU-local", 7.5, "580.95.05", 10000)), func(cfg *Config) { cfg.Specs = specs })
	n1 := c.gpuWorker("n1", nil, has(gpu("GPU-n1", 8.6, "595.10", 24000)))
	n2 := c.gpuWorker("n2", nil, has(gpu("GPU-n2", 9.0, "580.196.07", 24000)))

	batch := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}`+needs9+`}`)
	if j := c.waitStarted(batch.ID); j.Node != "n2" {
		t.Errorf("batch job ran on %q", j.Node)
	}
	service := c.submit(aliceKey, fmt.Sprintf(serviceBody, "", needs9))
	model := c.start("m")
	time.Sleep(1500 * time.Millisecond) // past a look at the idle machines
	for _, id := range []string{service.ID, model.ID} {
		if j, _, _ := c.store.Get(id); j.State != StateQueued {
			t.Errorf("job for a busy GPU is %s (%s)", j.State, j.Reason)
		}
	}
	c.do("DELETE", "/jobs/"+batch.ID, aliceKey, "")
	if j := c.waitStarted(service.ID); j.Node != "n2" {
		t.Errorf("service ran on %q", j.Node)
	}
	c.do("DELETE", "/jobs/"+service.ID, aliceKey, "")
	if j := c.waitStarted(model.ID); j.Node != "n2" {
		t.Errorf("model job ran on %q", j.Node)
	}
	if c.local.runs() != 0 || len(n1.runs()) != 0 || len(n2.runs()) != 3 {
		t.Errorf("runs: here %d, n1 %d, n2 %d", c.local.runs(), len(n1.runs()), len(n2.runs()))
	}
	// Without requirements the first free machine still takes it.
	if j := c.waitStarted(c.submit(aliceKey, `{"image":"i","time":{"max_s":60}}`).ID); j.Node != "" {
		t.Errorf("unconstrained job ran on %q", j.Node)
	}
}

// The controller's own GPU serves when it is the one that fits, for jobs that
// may not move as well.
func TestGPUPlacementHere(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped), localGPU(gpu("GPU-local", 9.0, "580.95.05", 10000)))
	hold := c.occupy()
	n1 := c.gpuWorker("n1", nil, has(gpu("GPU-n1", 0, "580.95.05", 24000))) // an older agent
	moves := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}`+needs9+`}`)
	stays := c.submit(aliceKey, `{"image":"localhost/i","time":{"max_s":60}`+needs9+`}`)
	time.Sleep(1200 * time.Millisecond)
	hold.Release()
	for _, j := range []Job{moves, stays} {
		if got := c.waitStarted(j.ID); got.Node != "" {
			t.Errorf("ran on %q", got.Node)
		}
		c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	}
	if len(n1.runs()) != 0 {
		t.Error("a GPU of unknown compute capability took the job")
	}
}

func TestNoCompatibleGPU(t *testing.T) {
	specs := writeSpecs(t, map[string]string{"m.yaml": llmSpec + "resources: {min_compute_capability: 9.0}\n"})
	spare := gpu("GPU-b", 7.5, "580.95.05", 10000)
	hidden := spare
	hidden.NotForJobs = true
	fits := gpu("GPU-a", 9.0, "580.95.05", 10000)
	pulled := errors.New("pulled")
	post := func(do func(method, path, key, body string) (*http.Response, []byte), body string, want ...string) {
		t.Helper()
		resp, b := do("POST", "/jobs", aliceKey, body)
		if resp.StatusCode != http.StatusConflict {
			t.Errorf("%s: %d %s, want 409", body, resp.StatusCode, b)
		}
		for _, w := range want {
			if !strings.Contains(string(b), w) {
				t.Errorf("%s: %s does not say %q", body, b, w)
			}
		}
	}
	job := func(res string) string { return `{"image":"i","time":{"max_s":60},"resources":{` + res + `}}` }

	// One machine: no nodes, each job judged by the GPUs jobs get.
	for name, tc := range map[string]struct {
		cfg func(*Config)
		res string
		why string // "" = accepted
	}{
		"fits":            {localGPU(fits), `"min_compute_capability":9,"min_nvidia_driver":"580.95"`, ""},
		"unlisted GPU":    {localGPU(fits, hidden), `"min_compute_capability":9`, ""},
		"any given GPU":   {localGPU(fits, spare), `"min_compute_capability":9`, "compute capability 7.5"},
		"old driver":      {localGPU(fits), `"min_nvidia_driver":"595"`, "NVIDIA driver 580.95.05"},
		"small":           {localGPU(fits), `"min_compute_capability":9,"vram_mb":20000`, "no GPU with 20000 MiB"},
		"unknown":         {localGPU(), `"min_compute_capability":9`, "GPUs are unknown"},
		"without devices": {func(*Config) {}, `"min_compute_capability":9`, "gives jobs no GPU"},
	} {
		t.Run(name, func(t *testing.T) {
			exec := newFakeExec(runUntilStopped)
			h := newHarness(t, exec, tc.cfg)
			if tc.why == "" {
				h.waitState(h.submit(aliceKey, job(tc.res)).ID, StateRunning)
				return
			}
			exec.pullErr = pulled
			post(h.do, job(tc.res), "no compatible GPU", tc.why)
			if js, _ := h.store.List(10); len(js) != 0 {
				t.Errorf("recorded %d jobs", len(js))
			}
		})
	}

	c := newCluster(t, newFakeExec(runUntilStopped), localGPU(spare), func(cfg *Config) { cfg.Specs = specs })
	c.local.pullErr = pulled
	c.gpuWorker("n1", nil, has(gpu("GPU-n1", 8.6, "580.95.05", 24000)))
	post(c.do, job(`"min_compute_capability":9`), "needs compute capability 9.0 or newer",
		"this machine: its Test GPU has compute capability 7.5", "node n1: its Test GPU has compute capability 8.6", "node n2: it has never reported")
	post(c.do, `{"image":"i","placement":"local_only","time":{"max_s":60},"resources":{"min_compute_capability":8}}`, "placement is local_only")
	if _, _, err := c.mgr.Submit(types.KeyInfo{Name: "turnstile"}, Spec{Named: "m"}); !errors.Is(err, ErrNoCompatibleGPU) {
		t.Errorf("model job: %v", err)
	}
	if js, _ := c.store.List(10); len(js) != 0 {
		t.Errorf("recorded %d jobs", len(js))
	}
}

// The only machine that fits is changed while a job waits for it.
func TestCompatibleGPUGoesAway(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped), localGPU(gpu("GPU-local", 7.5, "580", 10000)),
		func(cfg *Config) { cfg.NoMatchGrace = 1500 * time.Millisecond })
	n1 := c.gpuWorker("n1", nil, has(gpu("GPU-n1", 9.0, "580", 24000)))
	hold := c.queues["n1"].Acquire(types.AcquireSpec{ID: "hold", Kind: types.KindJob, StartBy: time.Now().Add(time.Hour)})
	defer hold.Release()
	j := c.submit(aliceKey, `{"image":"i","retries":3,"time":{"max_s":60}`+needs9+`}`)
	c.waitState(j.ID, StateQueued)

	n1.stop()
	time.Sleep(2 * time.Second) // away, but it may come back
	if got, _, _ := c.store.Get(j.ID); got.State != StateQueued {
		t.Fatalf("job is %s (%s) while its machine is away", got.State, got.Reason)
	}
	c.gpuWorker("n1", n1, has(gpu("GPU-n1b", 8.6, "580", 24000)))
	got := c.waitState(j.ID, StateFailed)
	if got.ReasonCode != ReasonNoCompatibleGPU || got.Attempt != 1 || !strings.Contains(got.Reason, "compute capability 8.6") {
		t.Errorf("job = %+v", got)
	}
	if c.local.runs()+len(n1.runs()) != 0 {
		t.Error("the job ran")
	}
}

// A probe that fails for a moment does not fail the job, and a restarted
// controller that cannot list its GPUs yet does not pull or run anything.
func TestGPUsKnownLater(t *testing.T) {
	probed := make(chan struct{})
	exec := newFakeExec(runUntilStopped)
	exec.pullErr = errors.New("pulled")
	h := newHarness(t, exec, localGPU(), func(cfg *Config) {
		cfg.ProbeGPUs = func(ctx context.Context) ([]node.GPUInfo, error) {
			select {
			case <-probed:
				return []node.GPUInfo{gpu("GPU-local", 9.0, "580", 10000)}, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	})
	res := Resources{GPUs: 1, MinComputeCapability: 9}
	pending := Job{ID: "job-p", Owner: "alice", State: StatePending, Attempt: 1, CreatedAt: time.Now(),
		Spec: Spec{Image: "i", Resources: res, Time: TimeLimits{MaxS: 60}, MaxWait: 60}}
	queued := pending
	queued.ID, queued.State, queued.ImageRef = "job-q", StateQueued, "i@sha256:feed"
	for _, j := range []Job{pending, queued} {
		if _, _, err := h.store.Create(j); err != nil {
			t.Fatal(err)
		}
	}
	if err := h.mgr.Recover(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(200 * time.Millisecond)
	for _, j := range []Job{pending, queued} {
		if got, _, _ := h.store.Get(j.ID); got.State != j.State {
			t.Errorf("%s is %s (%s) before the GPUs are known", j.ID, got.State, got.Reason)
		}
	}
	close(probed)
	h.waitState("job-q", StateRunning)
	if got := h.waitState("job-p", StateFailed); got.ReasonCode != ReasonImage {
		t.Errorf("pending job = %+v, want it to go on to its pull", got)
	}
}

// A recovered job whose requirements nothing meets fails before its pull.
func TestRecoveredJobWithoutMatch(t *testing.T) {
	exec := newFakeExec(runUntilStopped)
	exec.pullErr = errors.New("pulled")
	h := newHarness(t, exec, localGPU(gpu("GPU-local", 7.5, "580", 10000)), func(cfg *Config) { cfg.NoMatchGrace = time.Millisecond })
	if _, _, err := h.store.Create(Job{ID: "job-p", State: StatePending, Attempt: 1, CreatedAt: time.Now(),
		Spec: Spec{Image: "i", Resources: Resources{MinComputeCapability: 9}, Time: TimeLimits{MaxS: 60}, Retries: 2}}); err != nil {
		t.Fatal(err)
	}
	h.mgr.Recover()
	if got := h.waitState("job-p", StateFailed); got.ReasonCode != ReasonNoCompatibleGPU || got.Attempt != 1 {
		t.Errorf("job = %+v", got)
	}
}

// A job due to run again where its files are goes elsewhere, with the files,
// once this machine no longer fits.
func TestRerunAfterGPUChange(t *testing.T) {
	fail := make(chan struct{})
	c := newCluster(t, newFakeExec(func(s node.RunSpec, stop <-chan struct{}) int {
		<-fail
		writeOutput(s, stop)
		return 1
	}), localGPU(gpu("GPU-local", 9.0, "580", 10000)))
	restored := make(chan bool, 1)
	w := c.worker("n1", nil)
	w.stop()
	w.exec.behaviour = func(s node.RunSpec, stop <-chan struct{}) int {
		m, _ := filepath.Glob(filepath.Join(s.Mounts[0].Host, "sub", "result.txt"))
		restored <- len(m) == 1
		return 0
	}
	c.gpuWorker("n1", w, has(gpu("GPU-n1", 9.0, "580", 24000)))
	hold := c.queues["n1"].Acquire(types.AcquireSpec{ID: "hold", Kind: types.KindJob, StartBy: time.Now().Add(time.Hour)})
	j := c.submit(aliceKey, `{"image":"i","retries":1,"outputs":[{"container":"/out"}],"time":{"max_s":60}`+needs9+`}`)
	c.waitStarted(j.ID)
	next := c.occupy() // takes this machine's GPU between the attempts
	defer next.Release()
	close(fail)
	c.eventually("the retry to wait", func() bool {
		got, _, _ := c.store.Get(j.ID)
		return got.Attempt == 2 && got.State == StateQueued && got.Placed
	})
	c.mgr.Shutdown()
	hold.Release()
	cfg := c.mgr.cfg
	cfg.VRAM, cfg.NoMatchGrace = nil, time.Millisecond
	cfg.LocalGPUs = []node.GPUInfo{gpu("GPU-new", 7.5, "580", 10000)}
	cfg.NodeQueues = map[string]types.Scheduler{"n1": queue.New(types.SchedulerConfig{}, quiet)}
	defer cfg.NodeQueues["n1"].Shutdown(context.Background())
	c.mgr = NewManager(c.store, c.sched, c.local, cfg, quiet)
	defer c.mgr.Shutdown()
	if err := c.mgr.Recover(); err != nil {
		t.Fatal(err)
	}
	if got := c.waitState(j.ID, StateSucceeded); got.Node != "n1" {
		t.Errorf("rerun on %q", got.Node)
	}
	if !<-restored {
		t.Error("the node did not get the first attempt's files")
	}
}
