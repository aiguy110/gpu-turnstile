package jobs

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
)

func fastPortChecks(t *testing.T) {
	ri, ii := readyInterval, idleInterval
	readyInterval, idleInterval = 10*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { readyInterval, idleInterval = ri, ii })
}

// httpService is a container behaviour serving HTTP on its published port
// 8080: /health answers 503 for the first notReady checks, then 200; any
// other path answers "hello". It runs until stopped.
func httpService(t *testing.T, exec **fakeExec, notReady int32) func(node.RunSpec, <-chan struct{}) int {
	return func(s node.RunSpec, stop <-chan struct{}) int {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Error(err)
			return 1
		}
		var checks atomic.Int32
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/health" {
				if checks.Add(1) <= notReady {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
				return
			}
			io.WriteString(w, "hello")
		})}
		go srv.Serve(ln)
		(*exec).publish(s.Name, 8080, ln.Addr().String())
		<-stop
		srv.Close()
		return 0
	}
}

func (h *harness) getJob(id string) Job {
	h.t.Helper()
	_, b := h.do("GET", "/jobs/"+id, "", "")
	var j Job
	if err := json.Unmarshal(b, &j); err != nil {
		h.t.Fatal(err)
	}
	return j
}

// waitReady polls until the job lists its endpoints.
func (h *harness) waitReady(id string) Job {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		j := h.getJob(id)
		if len(j.Endpoints) > 0 {
			return j
		}
		if j.State.Terminal() || time.Now().After(deadline) {
			h.t.Fatalf("job %s never ready: state %s (%s)", id, j.State, j.Reason)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestServiceReadyForwardsAndStopsWhenIdle(t *testing.T) {
	fastPortChecks(t)
	var exec *fakeExec
	exec = newFakeExec(httpService(t, &exec, 3))
	h := newHarness(t, exec)
	j := h.submit(aliceKey, `{"image":"llm","kind":"service","time":{"max_s":60,"max_idle_s":1},
		"ports":[{"name":"api","container":8080,"proto":"http"}],"ready":{"http":"/health"}}`)
	if j.Spec.Ready.Port != "api" {
		t.Fatalf("ready.port not defaulted to the only port: %+v", j.Spec.Ready)
	}
	if started := h.waitState(j.ID, StateRunning); len(started.Endpoints) != 0 {
		t.Fatalf("endpoints listed before ready: %v", started.Endpoints)
	}

	ready := h.waitReady(j.ID)
	addr := ready.Endpoints["api"]
	if ready.ReadyAt.IsZero() || !strings.HasPrefix(addr, "127.0.0.1:") {
		t.Fatalf("ready job = endpoints %v ready_at %v", ready.Endpoints, ready.ReadyAt)
	}
	// A pooled keep-alive connection would count as traffic and keep the
	// service up.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Get("http://" + addr + "/x")
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "hello" {
		t.Fatalf("forwarded response = %q", body)
	}

	// An open connection is traffic, however quiet: no idle stop while held.
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	if got := h.getJob(j.ID); got.State != StateRunning {
		t.Fatalf("stopped while a connection was open: %s (%s)", got.State, got.Reason)
	}
	// The connection still works through the forwarder.
	fmt.Fprintf(conn, "GET /x HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")
	if line, err := bufio.NewReader(conn).ReadString('\n'); err != nil || !strings.Contains(line, "200") {
		t.Fatalf("held connection: %q %v", line, err)
	}
	conn.Close()

	done := h.waitState(j.ID, StateSucceeded)
	if done.ReasonCode != ReasonIdle || len(done.Endpoints) != 0 {
		t.Fatalf("finished = %s %q endpoints %v", done.ReasonCode, done.Reason, done.Endpoints)
	}
	if _, ok := exec.stopGrace("turnstile-" + j.ID); !ok {
		t.Fatal("idle service was not stopped")
	}
	if _, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		t.Fatal("endpoint still accepts after the job ended")
	}
}

// A port that cannot be found fails the attempt instead of leaving the job
// running with no endpoints.
func TestServiceUnpublishedPortFails(t *testing.T) {
	fastPortChecks(t)
	h := newHarness(t, newFakeExec(runUntilStopped))
	j := h.submit(aliceKey, `{"image":"x","kind":"service","time":{"max_s":60},"ports":[{"name":"a","container":9000}]}`)
	done := h.waitState(j.ID, StateFailed)
	if done.ReasonCode != ReasonRuntime || !strings.Contains(done.Reason, "port a") {
		t.Fatalf("finished = %s %q", done.ReasonCode, done.Reason)
	}
}

func TestTCPProbeNeedsAListener(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	var hold atomic.Bool
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			if !hold.Load() {
				c.Close() // what a rootless runtime does with nothing listening inside
				continue
			}
			defer c.Close()
		}
	}()
	r := &Ready{TCP: true}
	if probe(t.Context(), ln.Addr().String(), r) {
		t.Fatal("ready although the connection was closed at once")
	}
	hold.Store(true)
	if !probe(t.Context(), ln.Addr().String(), r) {
		t.Fatal("not ready although the connection stayed open")
	}
}

// After a controller restart a service keeps its endpoint when the port is
// free, so clients that cached it keep working.
func TestForwarderRebindsPreviousEndpoint(t *testing.T) {
	f, err := portfwd.Listen("", nil)
	if err != nil {
		t.Fatal(err)
	}
	addr := f.Addr()
	f.Close()
	g, err := portfwd.Listen(addr, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	if got := g.Addr(); got != addr {
		t.Fatalf("rebound %s, want %s", got, addr)
	}
}
