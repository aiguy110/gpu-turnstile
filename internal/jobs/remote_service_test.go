package jobs

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// serviceWorker is a node whose containers are httpServices.
func (c *cluster) serviceWorker(name string, notReady int32) *worker {
	w := &worker{exec: newFakeExec(nil), vram: &fakeVRAM{usage: map[string]int{}}, dir: c.t.TempDir()}
	w.exec.behaviour = httpService(c.t, &w.exec, notReady)
	return c.startWorker(name, w)
}

// hello reports whether an httpService answers at addr.
func hello(addr string) bool {
	client := &http.Client{Timeout: time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get("http://" + addr + "/x")
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return string(b) == "hello"
}

const serviceBody = `{"image":"llm","kind":"service","time":{"max_s":60%s},"ports":[{"name":"api","container":8080}],"ready":{"http":"/health"}%s}`

func TestRemoteService(t *testing.T) {
	fastPortChecks(t)
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.serviceWorker("n1", 1)
	j := c.submit(aliceKey, fmt.Sprintf(serviceBody, `,"max_idle_s":2`, ""))
	if started := c.waitStarted(j.ID); started.Node != "n1" || len(started.Endpoints) != 0 {
		t.Fatalf("started = node %q endpoints %v", started.Node, started.Endpoints)
	}
	ready := c.waitReady(j.ID)
	addr := ready.Endpoints["api"]
	if ready.ReadyAt.IsZero() || !hello(addr) {
		t.Fatalf("no answer at %q, ready_at %v", addr, ready.ReadyAt)
	}

	// Another node gets there through the controller.
	controller, _ := url.Parse(c.srv.URL)
	conn, err := DialPort(t.Context(), http.DefaultTransport, controller, "t2", j.ID, "api")
	if err != nil {
		t.Fatal(err)
	}
	fmt.Fprint(conn, "GET /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
	if reply, err := io.ReadAll(conn); err != nil || !strings.HasSuffix(string(reply), "hello") {
		t.Errorf("reply = %q, %v", reply, err)
	}
	conn.Close()

	// The node agent restarts.
	w.stop()
	c.startWorker("n1", w)
	c.eventually("an answer after the node restarted", func() bool { return hello(addr) })

	// The controller restarts.
	c.mgr.Shutdown()
	if hello(addr) {
		t.Error("the endpoint works without the controller")
	}
	cfg := c.mgr.cfg
	cfg.VRAM = nil
	cfg.NodeQueues = map[string]types.Scheduler{"n1": queue.New(types.SchedulerConfig{}, quiet)}
	t.Cleanup(func() { cfg.NodeQueues["n1"].Shutdown(context.Background()) })
	mgr := NewManager(c.store, c.sched, c.local, cfg, quiet)
	defer mgr.Shutdown()
	if err := mgr.Recover(); err != nil {
		t.Fatal(err)
	}
	c.eventually("an answer after the controller restarted", func() bool { return hello(addr) })

	// An open connection is traffic.
	held, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2500 * time.Millisecond)
	if got, _, _ := c.store.Get(j.ID); got.State != StateRunning {
		t.Fatalf("stopped while a connection was open: %s (%s)", got.State, got.Reason)
	}
	held.Close()
	done := c.waitState(j.ID, StateSucceeded)
	if done.ReasonCode != ReasonIdle || len(done.Endpoints) != 0 || done.Stopping != "" {
		t.Errorf("finished = %+v", done)
	}
	if n := len(w.runs()); n != 1 {
		t.Errorf("the service was started %d times", n)
	}
	if _, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		t.Error("the endpoint still accepts after the job ended")
	}
}

// A service that moves to another machine because its node was lost keeps its
// address.
func TestRemoteServiceNodeLost(t *testing.T) {
	fastPortChecks(t)
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	n1 := c.serviceWorker("n1", 0)
	j := c.submit(aliceKey, fmt.Sprintf(serviceBody, "", `,"retries":1`))
	addr := c.waitReady(j.ID).Endpoints["api"]
	c.serviceWorker("n2", 0)
	n1.stop()
	c.eventually("the service on n2", func() bool {
		got, _, _ := c.store.Get(j.ID)
		return got.Node == "n2" && len(got.Endpoints) > 0
	})
	if got, _, _ := c.store.Get(j.ID); got.Endpoints["api"] != addr || got.Attempt != 2 {
		t.Errorf("attempt %d at %v, was at %s", got.Attempt, got.Endpoints, addr)
	}
	if !hello(addr) {
		t.Error("no answer")
	}
	c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	if got := c.waitState(j.ID, StateCancelled); len(got.Endpoints) != 0 {
		t.Errorf("cancelled job has endpoints %v", got.Endpoints)
	}
}

// Ports work on batch jobs; one that cannot be found fails the attempt.
func TestRemotePorts(t *testing.T) {
	fastPortChecks(t)
	c := newCluster(t, newFakeExec(runUntilStopped))
	c.occupy()
	w := c.serviceWorker("n1", 0)
	batch := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"ports":[{"name":"ui","container":8080}]}`)
	if addr := c.waitReady(batch.ID).Endpoints["ui"]; !hello(addr) {
		t.Errorf("no answer at %s", addr)
	}
	c.do("DELETE", "/jobs/"+batch.ID, aliceKey, "")
	bad := c.submit(aliceKey, `{"image":"i","time":{"max_s":60},"ports":[{"name":"ui","container":9000}]}`)
	if got := c.waitState(bad.ID, StateFailed); got.ReasonCode != ReasonRuntime || got.Node != "n1" || !strings.Contains(got.Reason, "port ui") {
		t.Errorf("job without its port = %+v", got)
	}
	if n := len(w.runs()); n != 2 {
		t.Errorf("runs = %d", n)
	}
}

func TestPortsNeedANodeThatServesThem(t *testing.T) {
	m := &Manager{}
	w := nodes.Record{Report: nodes.Report{DiskFreeMB: 1000, GPUs: []node.GPUInfo{{TotalMiB: 1000}}}}
	j := Job{Spec: Spec{Kind: KindService, Ports: []Port{{Name: "a", Container: 1}}}}
	old := m.fitsNode(j, w)
	w.Ports = true
	if old || !m.fitsNode(j, w) {
		t.Errorf("fits an old node: %v, a new one: %v", old, m.fitsNode(j, w))
	}
	if j.Model = (&Model{}); !(Job{Spec: j.Spec}).movable() || j.movable() {
		t.Error("a service may move, a model job may not")
	}
}
