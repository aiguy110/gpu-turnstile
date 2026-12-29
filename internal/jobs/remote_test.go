package jobs

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

// cluster is a controller whose nodes run the real agent over HTTP, each with
// its own fake container runtime.
type cluster struct {
	*harness
	nodes  *nodes.Handler
	blobs  *blobs.Store
	url    string
	queues map[string]types.Scheduler
	local  *fakeExec
}

const clusterTimeout = 3 * time.Second

func newCluster(t *testing.T, local *fakeExec, opts ...func(*Config)) *cluster {
	t.Helper()
	reg, err := nodes.Open(filepath.Join(t.TempDir(), "nodes.db"))
	if err != nil {
		t.Fatal(err)
	}
	c := &cluster{local: local, queues: map[string]types.Scheduler{}}
	c.nodes = nodes.NewHandler(reg, []types.NodeCfg{{Name: "n1", Token: "t1"}, {Name: "n2", Token: "t2"}}, clusterTimeout, quiet)
	if c.blobs, err = blobs.Open(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	mux.Handle("/", c.nodes)
	mux.Handle("/blobs/", blobs.NewHandler(c.blobs, func(string) bool { return false }, c.nodes.IsNodeToken, quiet))
	srv := httptest.NewServer(mux)
	c.url = srv.URL
	for _, n := range []string{"n1", "n2"} {
		c.queues[n] = queue.New(types.SchedulerConfig{
			Preemption: types.PreemptionCfg{GraceSeconds: 1}, GPU: c.nodes.GPU(n), VRAMPoll: 50 * time.Millisecond,
		}, quiet)
	}
	t.Cleanup(func() {
		c.nodes.Close()
		srv.Close()
		for _, q := range c.queues {
			q.Shutdown(context.Background())
		}
		reg.Close()
	})
	c.harness = newHarness(t, local, append([]func(*Config){func(cfg *Config) {
		cfg.Devices = []string{"gpu"}
		cfg.LocalGPUs = []node.GPUInfo{{UUID: "GPU-local", TotalMiB: 10000}}
		cfg.Nodes, cfg.NodeQueues, cfg.Blobs = c.nodes, c.queues, c.blobs
	}}, opts...)...)
	return c
}

type worker struct {
	exec *fakeExec
	vram *fakeVRAM
	dir  string
	stop func()
	// noInputs makes it a node from before job inputs.
	noInputs bool
	// power makes it a volatile node.
	power *nodes.Availability
}

// startWorker runs a node agent until stopped and waits until it can be given
// jobs. Pass the previous worker to restart it.
func (c *cluster) startWorker(name string, w *worker, change ...func(*nodes.Agent)) *worker {
	c.t.Helper()
	var store *blobs.Store
	if !w.noInputs {
		var err error
		if store, err = blobs.Open(c.t.TempDir()); err != nil {
			c.t.Fatal(err)
		}
	}
	r, err := nodes.NewReconciler(nodes.ReconcilerConfig{
		Node: name, Exec: w.exec, Dir: w.dir, VRAM: w.vram, VRAMInterval: 5 * time.Millisecond, Blobs: store, Volatile: w.power != nil,
		Caches:  map[string]types.CacheCfg{"hf": {Path: "/caches/hf"}},
		Results: &nodes.Results{Controller: c.url, Name: name, Token: "t" + name[1:]}, Log: quiet,
	})
	if err != nil {
		c.t.Fatal(err)
	}
	a := &nodes.Agent{
		Controller: c.url, Name: name, Token: "t" + name[1:], Hostname: name + "-host", Runtime: "podman", Jobs: r, Availability: w.power, Log: quiet,
		Probe: func(context.Context) ([]node.GPUInfo, error) {
			return []node.GPUInfo{{UUID: "GPU-" + name, TotalMiB: 24000}}, nil
		},
	}
	for _, f := range change {
		f(a)
	}
	watcher := &nodes.Watcher{Controller: c.url, Name: name, Token: a.Token, Apply: r.Apply, Connect: r.Connect, Sample: r.SendGPUMemory, Log: quiet}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { r.Run(ctx) })
	wg.Go(func() { a.Run(ctx) })
	wg.Go(func() { watcher.Run(ctx) })
	w.stop = func() { cancel(); wg.Wait() }
	c.t.Cleanup(w.stop)
	c.eventually("worker "+name, func() bool {
		_, ready, _ := c.nodes.Workers()
		return slices.ContainsFunc(ready, func(r nodes.Record) bool { return r.Name == name })
	})
	return w
}

func (c *cluster) worker(name string, b func(node.RunSpec, <-chan struct{}) int) *worker {
	return c.startWorker(name, &worker{exec: newFakeExec(b), vram: &fakeVRAM{usage: map[string]int{}}, dir: c.t.TempDir()})
}

func (c *cluster) eventually(what string, ok func() bool) {
	c.t.Helper()
	for deadline := time.Now().Add(10 * time.Second); !ok(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			c.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// occupy holds this machine's GPU so jobs look for a node.
func (c *cluster) occupy() types.Ticket {
	t := c.sched.Acquire(types.AcquireSpec{ID: "hold", Kind: types.KindJob, StartBy: time.Now().Add(time.Hour)})
	c.t.Cleanup(t.Release)
	return t
}

func (c *cluster) waitStarted(id string) Job {
	c.t.Helper()
	c.eventually("start of "+id, func() bool {
		j, _, _ := c.store.Get(id)
		return j.State == StateRunning && !j.Deadline.IsZero()
	})
	j, _, _ := c.store.Get(id)
	return j
}

func (w *worker) runs() []node.RunSpec {
	w.exec.mu.Lock()
	defer w.exec.mu.Unlock()
	return slices.Clone(w.exec.started)
}

const nodeName = "turnstile-node-"

func TestRemoteJob(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) {
		cfg.Caches = map[string]types.CacheCfg{"hf": {Path: "/here/hf"}}
	})
	c.occupy()
	release := make(chan struct{})
	w := c.worker("n1", func(s node.RunSpec, stop <-chan struct{}) int { <-release; return writeOutput(s, stop) })
	j := c.submit(aliceKey, `{"image":"busybox","command":["x"],"env":{"A":"b"},"time":{"max_s":60},"resources":{"vram_mb":2000},
		"outputs":[{"container":"/out"}],"caches":[{"name":"hf","container":"/hf","read_only":true}]}`)
	name := nodeName + j.ID + "-1"
	w.vram.set("cid-"+name, 1500)
	started := c.waitStarted(j.ID)
	if started.Node != "n1" || started.ContainerID != "cid-"+name {
		t.Errorf("running job = %+v", started)
	}
	c.eventually("live log", func() bool {
		_, b := c.do("GET", "/jobs/"+j.ID+"/logs", "", "")
		return string(b) == "log of "+name+"\n"
	})
	time.Sleep(50 * time.Millisecond) // several VRAM samples
	close(release)
	done := c.waitState(j.ID, StateSucceeded)
	if *done.ExitCode != 0 || done.PeakVRAMMB != 1500 || done.ReasonCode != ReasonExited || done.Reason != "exited 0" {
		t.Errorf("finished job = %+v", done)
	}
	if _, b := c.do("GET", "/jobs/"+j.ID+"/logs?follow=1", "", ""); string(b) != "log of "+name+"\n" {
		t.Errorf("logs = %q", b)
	}
	if _, b := c.do("GET", "/jobs/"+j.ID+"/artifacts/out/sub/result.txt", "", ""); string(b) != "42\n" {
		t.Errorf("artifact = %q", b)
	}
	if list, err := listArtifacts(c.mgr.ArtifactsDir(j.ID)); err != nil || len(list) != 1 {
		t.Errorf("artifacts = %v, %v", list, err)
	}
	spec := w.runs()[0]
	if spec.Env["A"] != "b" || spec.Env["TURNSTILE_JOB_ID"] != j.ID || !strings.HasPrefix(spec.Image, "busybox@sha256:feed") ||
		spec.Mounts[1] != (node.Mount{Host: "/caches/hf", Container: "/hf", ReadOnly: true}) {
		t.Errorf("container = %+v", spec)
	}
	c.eventually("the node to clean up", func() bool {
		left, _ := os.ReadDir(w.dir)
		ok, _ := w.exec.Exists(context.Background(), name)
		return len(left) == 0 && !ok
	})
	if st, ok, _ := c.store.ImageStats("busybox"); !ok || st.Runs != 1 || st.PeakVRAMMB != 1500 {
		t.Errorf("learned = %+v", st)
	}
}

func TestRemoteStops(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.worker("n1", runUntilStopped)

	j := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}}`)
	c.waitStarted(j.ID)
	c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	if got := c.waitState(j.ID, StateCancelled); got.ReasonCode != ReasonCancelled || got.Stopping != "" {
		t.Errorf("cancelled job = %+v", got)
	}
	if _, b := c.do("GET", "/jobs/"+j.ID+"/logs", "", ""); !strings.HasPrefix(string(b), "log of") {
		t.Errorf("a cancelled job keeps its log, got %q", b)
	}

	j = c.submit(aliceKey, `{"image":"i","time":{"max_s":1}}`)
	if got := c.waitState(j.ID, StateTimedOut); got.ReasonCode != ReasonMaxS {
		t.Errorf("timed out job = %+v", got)
	}

	j = c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"resources":{"vram_mb":1000}}`)
	c.waitStarted(j.ID)
	name := nodeName + j.ID + "-1"
	w.vram.set("cid-"+name, 1050) // within tolerance
	time.Sleep(50 * time.Millisecond)
	w.vram.set("cid-"+name, 1200)
	if got := c.waitState(j.ID, StateFailed); got.ReasonCode != ReasonVRAMExceeded || !strings.Contains(got.Reason, "used 1200 MiB") {
		t.Errorf("job over its limit = %+v", got)
	}
	if g, _ := w.exec.stopGrace(name); g != 0 {
		t.Errorf("grace over the VRAM limit = %s", g)
	}
}

// A retry goes back to the node that has the job's files, even with this
// machine free again; so does a preempted job.
func TestRemoteRerunKeepsNode(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	hold := c.occupy()
	first := make(chan struct{})
	w := c.worker("n1", func(s node.RunSpec, stop <-chan struct{}) int {
		ckpt := filepath.Join(s.Mounts[1].Host, "progress")
		switch s.Env["TURNSTILE_ATTEMPT"] {
		case "1":
			<-first
			os.WriteFile(ckpt, nil, 0o644)
			return 1
		case "2":
			<-stop
			return 143
		}
		if _, err := os.Stat(ckpt); err != nil {
			return 2
		}
		return 0
	})
	c.worker("n2", runUntilStopped)
	j := c.submit(bobKey, `{"image":"i","time":{"max_s":60},"retries":1,"outputs":[{"container":"/out"}],
		"preemption":{"mode":"signal","grace_s":7,"checkpoint_dir":"/ckpt"}}`)
	c.waitStarted(j.ID)
	hold.Release()
	close(first)
	c.eventually("second attempt", func() bool { return len(w.runs()) == 2 })
	c.waitStarted(j.ID)
	urgent := c.queues["n1"].Acquire(types.AcquireSpec{ID: "urgent", Priority: 99, Kind: types.KindJob, StartBy: time.Now()})
	<-urgent.Granted()
	if g, _ := w.exec.stopGrace(nodeName + j.ID + "-2"); g != 7*time.Second {
		t.Errorf("preemption grace = %s", g)
	}
	c.waitState(j.ID, StateQueued)
	urgent.Release()
	done := c.waitState(j.ID, StateSucceeded)
	if done.Node != "n1" || done.Attempt != 3 || done.Preemptions != 1 {
		t.Errorf("job = %+v", done)
	}
	_, logs := c.do("GET", "/jobs/"+j.ID+"/logs", "", "")
	for _, want := range []string{"--- attempt 1 ---\nlog of", "--- attempt 2 ---\nlog of", "--- attempt 3 ---\nlog of"} {
		if !strings.Contains(string(logs), want) {
			t.Errorf("logs lack %q: %s", want, logs)
		}
	}
}

func TestRemoteNodeLost(t *testing.T) {
	local := newFakeExec(func(node.RunSpec, <-chan struct{}) int { return 0 })
	c := newCluster(t, local)
	hold := c.occupy()
	n1, n2 := c.worker("n1", runUntilStopped), c.worker("n2", runUntilStopped)
	retried := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"retries":1}`)
	if j := c.waitStarted(retried.ID); j.Node != "n1" {
		t.Fatalf("node = %q", j.Node)
	}
	final := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}}`)
	if j := c.waitStarted(final.ID); j.Node != "n2" {
		t.Fatalf("node = %q", j.Node)
	}
	hold.Release()
	n1.stop()
	n2.stop()
	if j := c.waitState(final.ID, StateFailed); j.ReasonCode != ReasonRuntime || !strings.Contains(j.Reason, "n2: node lost") {
		t.Errorf("job without retries = %+v", j)
	}
	if j := c.waitState(retried.ID, StateSucceeded); j.Node != "" || j.Attempt != 2 {
		t.Errorf("retried job = %+v", j)
	}
	// Back again, the node stops the attempt that was given up.
	c.startWorker("n1", n1)
	c.eventually("the old attempt to go", func() bool {
		ok, _ := n1.exec.Exists(context.Background(), nodeName+retried.ID+"-1")
		return !ok
	})
}

// A controller restart leaves the job running and picks up its result, also
// when it ended meanwhile; a cancel in progress stays one.
func TestRemoteControllerRestart(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	release := make(chan struct{})
	w := c.worker("n1", func(s node.RunSpec, stop <-chan struct{}) int {
		select {
		case <-release:
			return writeOutput(s, stop)
		case <-stop:
			return 143
		}
	})
	j := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"outputs":[{"container":"/out"}]}`)
	c.waitStarted(j.ID)
	c.mgr.Shutdown()
	close(release)
	time.Sleep(50 * time.Millisecond)
	restart := func() {
		cfg := c.mgr.cfg
		cfg.VRAM = nil
		// The queues restart with it.
		cfg.NodeQueues = map[string]types.Scheduler{"n1": queue.New(types.SchedulerConfig{}, quiet)}
		t.Cleanup(func() { cfg.NodeQueues["n1"].Shutdown(context.Background()) })
		c.mgr = NewManager(c.store, c.sched, c.local, cfg, quiet)
		if err := c.mgr.Recover(); err != nil {
			t.Fatal(err)
		}
	}
	restart()
	c.waitState(j.ID, StateSucceeded)
	if list, _ := listArtifacts(c.mgr.ArtifactsDir(j.ID)); len(list) != 1 || len(w.runs()) != 1 {
		t.Errorf("artifacts %v, runs %d", list, len(w.runs()))
	}

	release = make(chan struct{})
	j, _, err := c.mgr.Submit(types.KeyInfo{Name: "alice"}, Spec{Image: "i", Time: TimeLimits{MaxS: 60}, Retries: 2})
	if err != nil {
		t.Fatal(err)
	}
	stopping := c.waitStarted(j.ID)
	c.mgr.Shutdown()
	stopping.Stopping = stopCancelled
	c.store.Update(stopping)
	restart()
	c.waitState(j.ID, StateCancelled)
	c.mgr.Shutdown()
}

func TestPlacement(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	self, _ := os.Hostname()
	// An agent beside the controller has the same GPU.
	beside := &worker{exec: newFakeExec(runUntilStopped), vram: &fakeVRAM{}, dir: t.TempDir()}
	c.startWorker("n1", beside, func(a *nodes.Agent) { a.Hostname = self })
	busy := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}}`)
	if j := c.waitStarted(busy.ID); j.Node != "" {
		t.Errorf("a job left the free machine for %q", j.Node)
	}
	stay := []Job{
		c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"placement":"local_only"}`),
		c.submit(aliceKey, `{"image":"localhost/i","time":{"max_s":60}}`),
	}
	late := c.submit(bobKey, `{"image":"i","time":{"max_s":60},"max_wait":3000}`)
	soon := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"max_wait":2000}`)
	time.Sleep(1200 * time.Millisecond)
	if n := len(beside.runs()); n != 0 {
		t.Fatalf("%d jobs ran on this machine's GPU behind its queue's back", n)
	}
	// A node that turns up takes the waiting job that is due first.
	w := c.worker("n2", runUntilStopped)
	if j := c.waitStarted(soon.ID); j.Node != "n2" {
		t.Errorf("node = %q", j.Node)
	}
	// Too big for the GPU here, so it waits for one that has room.
	big := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"resources":{"vram_mb":20000}}`)
	c.do("DELETE", "/jobs/"+soon.ID, aliceKey, "")
	if j := c.waitStarted(big.ID); j.Node != "n2" {
		t.Errorf("node = %q", j.Node)
	}
	c.do("DELETE", "/jobs/"+big.ID, aliceKey, "")
	if j := c.waitStarted(late.ID); j.Node != "n2" {
		t.Errorf("node = %q", j.Node)
	}
	for _, j := range stay {
		if got, _, _ := c.store.Get(j.ID); got.State != StateQueued || got.Node != "" {
			t.Errorf("%s: state %s on %q", got.Spec.Image, got.State, got.Node)
		}
	}
	if len(w.runs()) != 3 {
		t.Errorf("runs on n2 = %d", len(w.runs()))
	}
}
