package jobs

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

func vramJob(vram int, more string) string {
	return fmt.Sprintf(`{"image":"i","time":{"max_s":60},"resources":{"vram_mb":%d}%s}`, vram, more)
}

func (f *fakeVRAM) sampled() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.samples
}

func (c *cluster) stateOf(j Job) State {
	got, _, _ := c.store.Get(j.ID)
	return got.State
}

func TestJobsShareNode(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.worker("n1", runUntilStopped)
	w.vram.resident = 1000
	a := c.submit(aliceKey, vramJob(8000, ""))
	c.waitStarted(a.ID)
	time.Sleep(200 * time.Millisecond)
	if n := w.vram.sampled(); n != 0 {
		t.Errorf("the GPU was sampled %d times with nobody waiting", n)
	}
	b := c.submit(aliceKey, vramJob(8000, ""))
	if got := c.waitStarted(b.ID); got.Node != "n1" {
		t.Errorf("second job on %q", got.Node)
	}
	third := c.submit(aliceKey, vramJob(8000, "")) // 7000 MiB are left
	time.Sleep(1200 * time.Millisecond)
	if got := c.stateOf(third); got != StateQueued {
		t.Fatalf("the job that does not fit is %s", got)
	}

	w.vram.set("cid-"+nodeName+a.ID+"-1", 9000)
	if got := c.waitState(a.ID, StateFailed); got.ReasonCode != ReasonVRAMExceeded {
		t.Errorf("job over its limit = %+v", got)
	}
	w.vram.set("cid-"+nodeName+a.ID+"-1", 0)
	c.waitStarted(third.ID)
	if got := c.stateOf(b); got != StateRunning {
		t.Errorf("its neighbour is %s", got)
	}

	c.do("DELETE", "/jobs/"+b.ID, aliceKey, "")
	c.do("DELETE", "/jobs/"+third.ID, aliceKey, "")
	c.waitState(b.ID, StateCancelled)
	c.waitState(third.ID, StateCancelled)
	n := w.vram.sampled()
	c.submit(aliceKey, vramJob(8000, `,"placement":"local_only"`))
	time.Sleep(300 * time.Millisecond)
	if got := w.vram.sampled(); got != n {
		t.Errorf("an idle GPU was sampled %d times", got-n)
	}
}

// Jobs spread over free GPUs before they share one, and sharing keeps to the
// reservation of a job that is due first, wherever that waits.
func TestSharingSpreadsAndReserves(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	c.worker("n1", runUntilStopped)
	c.worker("n2", runUntilStopped)
	holder := `{"image":"h","time":{"max_s":60,"expected_s":50},"resources":{"vram_mb":8000}}`
	first, second := c.submit(aliceKey, holder), c.submit(aliceKey, holder)
	if a, b := c.waitStarted(first.ID), c.waitStarted(second.ID); a.Node == b.Node {
		t.Errorf("both jobs on %q with a node free", a.Node)
	}
	big := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"max_wait":400}`)
	long := c.submit(aliceKey, vramJob(4000, `,"max_wait":3000`))
	time.Sleep(1500 * time.Millisecond)
	if c.stateOf(big) != StateQueued || c.stateOf(long) != StateQueued {
		t.Fatalf("big is %s, a job without an estimate %s", c.stateOf(big), c.stateOf(long))
	}
	short := c.submit(aliceKey, `{"image":"i","time":{"max_s":60,"expected_s":5},"resources":{"vram_mb":4000},"max_wait":3000}`)
	if got := c.waitStarted(short.ID); got.Node == "" {
		t.Error("the short job is not on a node")
	}
}

// Without a view of its GPU memory, a node runs one job at a time.
func TestNodeThatCannotShare(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := &worker{exec: newFakeExec(runUntilStopped), vram: &fakeVRAM{usage: map[string]int{}}, dir: t.TempDir()}
	c.startWorker("n1", w, func(a *nodes.Agent) {
		a.Probe = func(context.Context) ([]node.GPUInfo, error) {
			return []node.GPUInfo{{UUID: "GPU-1", TotalMiB: 24000}, {UUID: "GPU-2", TotalMiB: 24000}}, nil
		}
	})
	a := c.submit(aliceKey, vramJob(1000, ""))
	c.waitStarted(a.ID)
	b := c.submit(aliceKey, vramJob(1000, ""))
	time.Sleep(1500 * time.Millisecond)
	if got := c.stateOf(b); got != StateQueued {
		t.Errorf("second job is %s", got)
	}
	c.do("DELETE", "/jobs/"+a.ID, aliceKey, "")
	if got := c.waitStarted(b.ID); got.Node != "n1" {
		t.Errorf("then on %q", got.Node)
	}
}

// A model on a node serves beside a job, and makes room for one that needs it
// only when idle.
func TestModelSharesNode(t *testing.T) {
	c := newModelCluster(t)
	c.mgr.cfg.Specs = writeSpecs(t, map[string]string{"a.yaml": "resources: { vram_mb: 10000 }" + llmSpec})
	c.occupy()
	c.serviceWorker("n1", 0)
	service := fmt.Sprintf(serviceBody, "", `,"resources":{"vram_mb":6000}`)
	s := c.submit(aliceKey, service)
	c.waitReady(s.ID)
	m := c.start("a")
	r := c.request("r", "a", 0)
	c.waitGranted("a slot beside the service", r)
	if got := c.waitReady(m.ID); got.Node != "n1" {
		t.Fatalf("model on %q", got.Node)
	}
	next := c.submit(aliceKey, service)
	c.waitReady(next.ID) // 2000 MiB are left
	last := c.submit(aliceKey, service)
	time.Sleep(1200 * time.Millisecond)
	if got := c.stateOf(last); got != StateQueued {
		t.Fatalf("a job is %s in the place of a model that serves", got)
	}
	r.Release()
	if got := c.waitState(m.ID, StateSucceeded); got.ReasonCode != ReasonEvicted {
		t.Errorf("model job = %+v", got)
	}
	c.waitReady(last.ID)
	for _, j := range []Job{s, next} {
		if got := c.stateOf(j); got != StateRunning {
			t.Errorf("a neighbour is %s", got)
		}
	}
}

// Jobs that share a node keep their GPU memory through a controller restart.
func TestSharedNodeAdopted(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	c.worker("n1", runUntilStopped)
	var running []Job
	for range 2 {
		j := c.submit(aliceKey, vramJob(10000, ""))
		c.waitStarted(j.ID)
		running = append(running, j)
	}
	waiting := c.submit(aliceKey, vramJob(10000, ""))
	c.eventually("the third job to wait", func() bool { return c.stateOf(waiting) == StateQueued })
	c.mgr.Shutdown()
	cfg := c.mgr.cfg
	cfg.VRAM = nil
	q := queue.New(types.SchedulerConfig{GPU: c.nodes.GPU("n1"), VRAMPoll: 50 * time.Millisecond}, quiet)
	t.Cleanup(func() { q.Shutdown(context.Background()) })
	cfg.NodeQueues = map[string]types.Scheduler{"n1": q}
	c.mgr = NewManager(c.store, c.sched, c.local, cfg, quiet)
	if err := c.mgr.Recover(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	for _, j := range running {
		if !holds(q, j.ID) || c.stateOf(j) != StateRunning {
			t.Errorf("%s is %s and holds: %v", j.ID, c.stateOf(j), holds(q, j.ID))
		}
	}
	if got := c.stateOf(waiting); got != StateQueued {
		t.Errorf("the third job is %s", got)
	}
	c.mgr.Cancel(running[0].ID)
	if got := c.waitStarted(waiting.ID); got.Node != "n1" {
		t.Errorf("the third job on %q", got.Node)
	}
}
