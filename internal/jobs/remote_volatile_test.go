package jobs

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
)

func (c *cluster) volatileWorker(name string, b func(node.RunSpec, <-chan struct{}) int) *worker {
	return c.startWorker(name, &worker{exec: newFakeExec(b), vram: &fakeVRAM{usage: map[string]int{}}, dir: c.t.TempDir(),
		power: nodes.NewAvailability()})
}

// mountOf is the host directory behind a container path.
func mountOf(s node.RunSpec, container string) string {
	for _, m := range s.Mounts {
		if m.Container == container {
			return m.Host
		}
	}
	return ""
}

// saves writes a checkpoint and an output before it stops, and reports what an
// earlier attempt left.
func saves(found chan<- string) func(node.RunSpec, <-chan struct{}) int {
	return func(s node.RunSpec, stop <-chan struct{}) int {
		ckpt, out := mountOf(s, "/ckpt"), mountOf(s, "/out")
		step, _ := os.ReadFile(filepath.Join(ckpt, "epoch", "step"))
		result, _ := os.ReadFile(filepath.Join(out, "part"))
		found <- s.Env["TURNSTILE_ATTEMPT"] + ":" + string(step) + string(result)
		<-stop
		os.MkdirAll(filepath.Join(ckpt, "epoch"), 0o755)
		os.WriteFile(filepath.Join(ckpt, "epoch", "step"), append(step, 'c'), 0o600)
		os.WriteFile(filepath.Join(out, "part"), append(result, 'o'), 0o600)
		return 143
	}
}

const savingJob = `{"image":"i","time":{"max_s":60},"outputs":[{"container":"/out"}],
	"preemption":{"mode":"signal","grace_s":7,"checkpoint_dir":"/ckpt"}}`

func TestVolatileNodeTakesOnlyTolerantJobs(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	c.volatileWorker("n1", runUntilStopped)
	fragile := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}}`)
	time.Sleep(1200 * time.Millisecond)
	if got := c.stateOf(fragile); got != StateQueued {
		t.Fatalf("a job that must not be interrupted is %s", got)
	}
	retries := c.submit(aliceKey, vramJob(1000, `,"retries":1`))
	preemptible := c.submit(aliceKey, vramJob(1000, `,"preemption":{"mode":"kill"}`))
	for _, j := range []Job{retries, preemptible} {
		if got := c.waitStarted(j.ID); got.Node != "n1" {
			t.Errorf("tolerant job on %q", got.Node)
		}
	}
}

// Without a GPU here, a job too fragile for the only node waits for another.
func TestFragileJobWaitsForStableNode(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) { cfg.Devices, cfg.LocalGPUs = nil, nil })
	c.volatileWorker("n1", runUntilStopped)
	j := c.submit(aliceKey, `{"image":"i","time":{"max_s":60}}`)
	time.Sleep(1200 * time.Millisecond)
	if got := c.stateOf(j); got != StateQueued {
		t.Fatalf("job is %s", got)
	}
	c.worker("n2", runUntilStopped)
	if got := c.waitStarted(j.ID); got.Node != "n2" {
		t.Errorf("job on %q", got.Node)
	}
}

// Jobs leave a node that goes on battery with their checkpoint and outputs, to
// another node and to the controller's machine, and it costs no retry.
func TestDrainMovesFiles(t *testing.T) {
	found := make(chan string, 9)
	c := newCluster(t, newFakeExec(saves(found)))
	hold := c.occupy()
	n1 := c.volatileWorker("n1", saves(found))
	expect := func(want string) {
		t.Helper()
		select {
		case got := <-found:
			if got != want {
				t.Fatalf("attempt found %q, want %q", got, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("no attempt %q", want)
		}
	}
	j := c.submit(aliceKey, savingJob)
	expect("1:")
	c.waitStarted(j.ID)

	n2 := c.volatileWorker("n2", saves(found))
	n1.power.SetBattery(true)
	expect("2:co")
	if got := c.waitStarted(j.ID); got.Node != "n2" || got.Preemptions != 1 || got.Placed {
		t.Errorf("after the first drain = %+v", got)
	}
	if g, _ := n1.exec.stopGrace(nodeName + j.ID + "-1"); g != 7*time.Second {
		t.Errorf("grace = %s", g)
	}
	c.eventually("n1 to clean up", func() bool {
		left, _ := os.ReadDir(n1.dir)
		return len(left) == 0
	})

	// Nothing is free: it waits here, not on a node without power.
	n2.power.SetBattery(true)
	c.waitState(j.ID, StateQueued)
	time.Sleep(1200 * time.Millisecond)
	if got := c.stateOf(j); got != StateQueued {
		t.Fatalf("job is %s with no machine available", got)
	}
	hold.Release()
	expect("3:ccoo")
	if got, _, _ := c.store.Get(j.ID); got.Node != "" {
		t.Errorf("third attempt on %q", got.Node)
	}

	// With power again it takes jobs again.
	n1.power.SetBattery(false)
	next := c.submit(aliceKey, savingJob)
	expect("1:")
	if got := c.waitStarted(next.ID); got.Node != "n1" {
		t.Errorf("next job on %q", got.Node)
	}
}

func TestDrainBeforeSleep(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.volatileWorker("n1", runUntilStopped)
	j := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"retries":1}`)
	c.waitStarted(j.ID)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	w.power.Leave(ctx, nodes.GoingToSleep)
	if ctx.Err() != nil {
		t.Fatal("the machine was held up")
	}
	got := c.waitState(j.ID, StateQueued)
	if got.Attempt != 2 || got.retriesUsed() != 0 {
		t.Errorf("job = %+v", got)
	}
	if _, why := c.nodes.Volatile("n1"); why != nodes.GoingToSleep {
		t.Errorf("unavailable = %q", why)
	}
	w.power.Stay()
	if got := c.waitStarted(j.ID); got.Node != "n1" {
		t.Errorf("job on %q", got.Node)
	}
}

// Vanishing is an interruption that a preemptible job opted in to; its last
// checkpoint is the one the controller has.
func TestVolatileNodeVanishes(t *testing.T) {
	found := make(chan string, 9)
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.volatileWorker("n1", saves(found))
	j := c.submit(aliceKey, savingJob)
	c.waitStarted(j.ID)
	w.power.SetBattery(true)
	c.waitState(j.ID, StateQueued)
	w.power.SetBattery(false)
	c.waitStarted(j.ID)
	w.stop()
	if got := c.waitState(j.ID, StateQueued); got.Preemptions != 2 {
		t.Errorf("job = %+v", got)
	}
	c.startWorker("n1", w)
	c.eventually("the third attempt", func() bool { return len(found) == 3 })
	<-found
	<-found
	if got := <-found; got != "3:co" {
		t.Errorf("third attempt found %q", got)
	}
}

func TestCancelWhileDraining(t *testing.T) {
	stopped := make(chan struct{})
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.volatileWorker("n1", func(_ node.RunSpec, stop <-chan struct{}) int { <-stop; <-stopped; return 143 })
	j := c.submit(aliceKey, savingJob)
	c.waitStarted(j.ID)
	w.power.SetBattery(true)
	c.eventually("the drain", func() bool { got, _, _ := c.store.Get(j.ID); return got.Stopping == stopDrained })
	c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	c.eventually("the cancel", func() bool { got, _, _ := c.store.Get(j.ID); return got.Stopping == stopCancelled })
	close(stopped)
	c.waitState(j.ID, StateCancelled)
	if _, err := os.Stat(c.mgr.CheckpointDir(j.ID)); err == nil {
		t.Error("the checkpoint of a cancelled job was sent")
	}
}

// A model on a node without power first answers the requests it has.
func TestModelDrained(t *testing.T) {
	c := newModelCluster(t)
	c.mgr.cfg.Specs = writeSpecs(t, map[string]string{"a.yaml": "retries: 1" + llmSpec, "b.yaml": llmSpec})
	c.occupy()
	w := &worker{exec: newFakeExec(nil), vram: &fakeVRAM{usage: map[string]int{}}, dir: t.TempDir(), power: nodes.NewAvailability()}
	w.exec.behaviour = httpService(t, &w.exec, 0)
	c.startWorker("n1", w)
	fragile, j := c.start("b"), c.start("a")
	if got := c.waitReady(j.ID); got.Node != "n1" {
		t.Fatalf("model on %q", got.Node)
	}
	if got := c.stateOf(fragile); got != StateQueued {
		t.Errorf("a model without retries is %s", got)
	}
	r := c.request("r", "a", 0)
	c.waitGranted("a slot", r)
	w.power.SetBattery(true)
	time.Sleep(1500 * time.Millisecond)
	if got := c.stateOf(j); got != StateRunning {
		t.Fatalf("the model is %s while it serves", got)
	}
	r.Release()
	if got := c.waitState(j.ID, StateSucceeded); got.ReasonCode != ReasonEvicted || !strings.Contains(got.Reason, "unavailable") {
		t.Errorf("model job = %+v", got)
	}
}
