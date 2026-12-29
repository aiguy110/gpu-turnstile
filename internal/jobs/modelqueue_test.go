package jobs

import (
	"context"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// newModelCluster is a cluster with model specs a, b and here, which must stay
// on the controller's machine.
func newModelCluster(t *testing.T, opts ...func(*Config)) *cluster {
	fastPortChecks(t)
	specs := writeSpecs(t, map[string]string{
		"a.yaml": llmSpec, "b.yaml": llmSpec, "here.yaml": "placement: local_only" + llmSpec,
	})
	var local *fakeExec
	local = newFakeExec(nil)
	local.behaviour = httpService(t, &local, 0)
	return newCluster(t, local, append([]func(*Config){func(cfg *Config) { cfg.Specs = specs }}, opts...)...)
}

// start submits model's job as the router does.
func (c *cluster) start(model string) Job {
	c.t.Helper()
	j, _, err := c.mgr.Submit(types.KeyInfo{Name: "turnstile", MinMaxWaitSeconds: 1}, Spec{Named: model})
	if err != nil {
		c.t.Fatal(err)
	}
	return j
}

func (c *cluster) request(id, model string, prio types.Priority) types.Ticket {
	t := c.mgr.ModelQueue().Acquire(types.AcquireSpec{ID: id, Kind: types.KindLLM, Model: types.Model(model), Priority: prio, CtxTokens: 1000})
	c.t.Cleanup(t.Release)
	return t
}

func (c *cluster) waitGranted(what string, t types.Ticket) {
	c.t.Helper()
	c.eventually(what, func() bool { return granted(t) })
}

func holds(q types.Scheduler, id string) bool {
	for _, h := range q.Snapshot().Holders {
		if h.ID == id {
			return true
		}
	}
	return false
}

func TestModelOnNode(t *testing.T) {
	c := newModelCluster(t)
	c.occupy()
	c.serviceWorker("n1", 1)
	j := c.start("a")
	r1 := c.request("r1", "a", 0)
	c.waitGranted("a slot", r1)
	if !holds(c.queues["n1"], "r1") || len(c.sched.Snapshot().Pending) != 0 {
		t.Error("the request is not in the node's queue alone")
	}
	if ready := c.waitReady(j.ID); ready.Node != "n1" || !hello(ready.Endpoints["api"]) {
		t.Fatalf("model on %q at %v does not answer", ready.Node, ready.Endpoints)
	}

	// Slots are the node's: two, one of them taken.
	r2, r3 := c.request("r2", "a", 0), c.request("r3", "a", 0)
	c.waitGranted("the second slot", r2)
	if granted(r3) {
		t.Error("three requests on two slots")
	}

	// While it serves, it stays; once idle, waiting work takes its place.
	batch := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"ports":[{"name":"ui","container":8080}]}`)
	r3.Release()
	r1.Release()
	time.Sleep(1200 * time.Millisecond)
	if got, _, _ := c.store.Get(batch.ID); got.State != StateQueued {
		t.Fatalf("batch job is %s while the model serves", got.State)
	}
	r2.Release()
	if got := c.waitState(j.ID, StateSucceeded); got.ReasonCode != ReasonEvicted {
		t.Errorf("model job = %+v", got)
	}
	if got := c.waitStarted(batch.ID); got.Node != "n1" {
		t.Errorf("batch job on %q", got.Node)
	}
}

// Requests move with their model's job, and make it as urgent as they are.
func TestModelRequestsMoveWithJob(t *testing.T) {
	c := newModelCluster(t)
	c.occupy()
	busy := c.queues["n1"].Acquire(types.AcquireSpec{ID: "busy", Kind: types.KindJob})
	c.serviceWorker("n1", 0)
	batch := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"max_wait":600}`)
	c.start("a")
	r := c.mgr.ModelQueue().Acquire(types.AcquireSpec{ID: "r", Kind: types.KindLLM, Model: "a", StartBy: time.Now().Add(time.Minute)})
	gone := c.request("gone", "a", 0)
	gone.Release()
	c.eventually("the job to wait here", func() bool { return len(c.sched.Snapshot().Pending) == 3 })
	busy.Release()
	c.waitGranted("a slot", r)
	if s := c.queues["n1"].Snapshot(); len(s.Holders) != 2 || len(s.Pending) != 0 {
		t.Errorf("node queue = %+v", s)
	}
	if got, _, _ := c.store.Get(batch.ID); got.State != StateQueued {
		t.Errorf("the job due later is %s", got.State)
	}
	r.Release()
}

// A model goes to a free machine before it takes another's place, and one that
// must stay here evicts here.
func TestModelPlacement(t *testing.T) {
	c := newModelCluster(t)
	c.serviceWorker("n1", 0)
	first := c.start("a")
	if got := c.waitReady(first.ID); got.Node != "" {
		t.Fatalf("first model on %q with this machine free", got.Node)
	}
	second := c.start("b")
	if got := c.waitReady(second.ID); got.Node != "n1" {
		t.Fatalf("second model on %q", got.Node)
	}
	if got, _, _ := c.store.Get(first.ID); got.State != StateRunning {
		t.Errorf("first model is %s", got.State)
	}
	c.waitReady(c.start("here").ID)
	if got := c.waitState(first.ID, StateSucceeded); got.ReasonCode != ReasonEvicted {
		t.Errorf("first model = %+v", got)
	}
	if got, _, _ := c.store.Get(second.ID); got.State != StateRunning {
		t.Errorf("second model is %s", got.State)
	}
}

func TestModelsWithoutLocalGPU(t *testing.T) {
	c := newModelCluster(t, func(cfg *Config) { cfg.Devices, cfg.LocalGPUs = nil, nil })
	q := c.mgr.ModelQueue()
	cold := types.AcquireSpec{Kind: types.KindJob, Model: "a"}
	n1 := c.serviceWorker("n1", 0)
	if at, known := q.EstimateStart(cold); !known || time.Until(at) > time.Second {
		t.Errorf("estimate on a free node = %v, %v", at, known)
	}
	a := c.start("a")
	ra := c.request("ra", "a", 0)
	c.waitGranted("a slot", ra)
	c.waitReady(a.ID)
	spare := types.AcquireSpec{Kind: types.KindJob, Model: "b", Spare: true}
	if _, fits := q.EstimateStart(spare); fits {
		t.Error("a spare model fits on a busy node")
	}
	b := c.start("b")
	rb := c.request("rb", "b", 0)
	time.Sleep(100 * time.Millisecond)
	if granted(rb) {
		t.Fatal("both models on one node")
	}
	ra.Release()
	c.waitGranted("a slot once the first model is idle", rb)
	c.waitReady(b.ID)

	// Losing the node ends the model's job; the next one goes elsewhere.
	n1.stop()
	if got := c.waitState(b.ID, StateFailed); got.ReasonCode != ReasonRuntime {
		t.Errorf("model job on a lost node = %+v", got)
	}
	c.serviceWorker("n2", 0)
	again := c.start("b")
	if got := c.waitReady(again.ID); got.Node != "n2" {
		t.Errorf("model on %q", got.Node)
	}
	c.waitGranted("a slot on the other node", c.request("rc", "b", 0))
}

// Requests keep finding a model on a node after the controller restarts.
func TestModelOnNodeAdopted(t *testing.T) {
	c := newModelCluster(t)
	c.occupy()
	c.serviceWorker("n1", 0)
	j := c.start("a")
	c.waitReady(j.ID)
	c.mgr.Shutdown()
	cfg := c.mgr.cfg
	cfg.VRAM = nil
	cfg.NodeQueues = map[string]types.Scheduler{"n1": queue.New(types.SchedulerConfig{}, quiet)}
	t.Cleanup(func() { cfg.NodeQueues["n1"].Shutdown(context.Background()) })
	c.mgr = NewManager(c.store, c.sched, c.local, cfg, quiet)
	defer c.mgr.Shutdown()
	if err := c.mgr.Recover(); err != nil {
		t.Fatal(err)
	}
	r := c.request("r", "a", 0)
	if !granted(r) || !holds(cfg.NodeQueues["n1"], "r") {
		t.Error("no slot at once beside the adopted model job")
	}
	c.waitReady(j.ID)
}
