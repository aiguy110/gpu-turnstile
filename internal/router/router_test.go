package router_test

import (
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/router"
	"github.com/aiguy110/gpu-turnstile/internal/router/routertest"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

const addr = "127.0.0.1:40123"

func newRouter(t *testing.T, f *routertest.Jobs) *router.Router {
	t.Helper()
	r, err := router.New(f, f.Specs, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(r.Close)
	return r
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(2 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func closed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

func stateIs(r *router.Router, model types.Model, want string, wantIn *int) func() bool {
	return func() bool {
		s, in := r.State(model)
		return s == want && (in == nil) == (wantIn == nil) && (in == nil || *in == *wantIn)
	}
}

func TestEnsureSubmitsOnceAndReuses(t *testing.T) {
	f := routertest.New(routertest.WriteSpecs(t, map[string]string{"m": routertest.ModelSpec + "  slots: 2\n"}), addr)
	r := newRouter(t, f)

	run, err := r.Ensure("m", 4, time.Now().Add(90*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	again, err := r.Ensure("m", 9, time.Time{})
	if err != nil || again != run || f.Submits() != 1 {
		t.Fatalf("second Ensure = %p, %v after %d submits; want the first run %p", again, err, f.Submits(), run)
	}
	j, _, _ := f.Get(run.JobID())
	if j.Owner != router.Owner || j.Priority != 4 || j.Spec.Named != "m" || j.Spec.Labels[router.ModelLabel] != "m" ||
		j.Spec.MaxWait < 89 || j.Spec.MaxWait > 90 {
		t.Fatalf("submitted job = %+v", j)
	}
	waitFor(t, "ready", func() bool { return closed(run.Ready()) })
	if run.Addr() != addr || run.Err() != nil {
		t.Fatalf("addr %q err %v", run.Addr(), run.Err())
	}
	waitFor(t, "state ready", stateIs(r, "m", "ready", new(0)))
}

func TestEndedRunIsReplaced(t *testing.T) {
	f := routertest.New(routertest.WriteSpecs(t, map[string]string{"m": routertest.ModelSpec + "  slots: 2\n"}), addr)
	f.ToReady = 5 * time.Second
	r := newRouter(t, f)

	run, err := r.Ensure("m", 1, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "ready", func() bool { return closed(run.Ready()) })
	f.End(run.JobID(), jobs.StateSucceeded, jobs.ReasonEvicted)
	waitFor(t, "done", func() bool { return closed(run.Done()) })
	var end *router.EndError
	if !errors.As(run.Err(), &end) || !end.Stopped() || end.JobID != run.JobID() {
		t.Fatalf("Err = %v, want a stopped EndError", run.Err())
	}
	// Cold now, and it learned how long the model takes to become ready.
	waitFor(t, "state cold", stateIs(r, "m", "cold", new(5)))

	next, err := r.Ensure("m", 1, time.Time{})
	if err != nil || next == run || next.JobID() == run.JobID() || f.Submits() != 2 {
		t.Fatalf("Ensure after end = %v, %v (%d submits); want a new job", next, err, f.Submits())
	}

	// A failed job is not "stopped": the proxy must not restart it.
	f.End(next.JobID(), jobs.StateFailed, jobs.ReasonRuntime)
	waitFor(t, "done", func() bool { return closed(next.Done()) })
	if !errors.As(next.Err(), &end) || end.Stopped() {
		t.Fatalf("Err = %v, want an EndError that is not stopped", next.Err())
	}
}

func TestStateFollowsJob(t *testing.T) {
	f := routertest.New(routertest.WriteSpecs(t, map[string]string{"m": routertest.ModelSpec}), "")
	r := newRouter(t, f)
	if s, in := r.State("m"); s != "cold" || in != nil {
		t.Fatalf("state %q %v, want cold with no estimate", s, in)
	}
	run, err := r.Ensure("m", 1, time.Time{})
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "queued", stateIs(r, "m", "queued", nil))

	j, _, _ := f.Get(run.JobID())
	j.State, j.StartedAt = jobs.StateRunning, time.Now()
	f.Set(j)
	waitFor(t, "loading", stateIs(r, "m", "loading", nil))
	if closed(run.Ready()) {
		t.Fatal("ready before the job's port is")
	}

	j.ReadyAt, j.Endpoints = j.StartedAt.Add(3*time.Second), map[string]string{"api": addr}
	f.Set(j)
	waitFor(t, "ready", func() bool { return closed(run.Ready()) })
	waitFor(t, "state ready", stateIs(r, "m", "ready", new(0)))
	if run.Addr() != addr {
		t.Fatalf("addr %q", run.Addr())
	}
}

func TestUnknownModels(t *testing.T) {
	f := routertest.New(routertest.WriteSpecs(t, map[string]string{
		"m":      routertest.ModelSpec,
		"batchy": "image: busybox\ncommand: [\"true\"]\ntime: {max_s: 60}\n",
		"broken": "kind: service\n",
	}), addr)
	r := newRouter(t, f)
	for _, name := range []types.Model{"nope", "batchy", "../m", ""} {
		if _, err := r.Ensure(name, 1, time.Time{}); !errors.Is(err, router.ErrUnknownModel) {
			t.Errorf("Ensure(%q) = %v, want ErrUnknownModel", name, err)
		}
	}
	if _, err := r.Ensure("broken", 1, time.Time{}); err == nil || errors.Is(err, router.ErrUnknownModel) {
		t.Errorf("Ensure(broken) = %v, want the spec's validation error", err)
	}
	if f.Submits() != 0 {
		t.Errorf("%d submits, want 0", f.Submits())
	}
	models, err := r.Models()
	if err != nil || len(models) != 1 || models[0].Name != "m" {
		t.Fatalf("Models = %+v, %v; want only m", models, err)
	}
}

func TestNewAdoptsUnfinishedJobsAndLearnsReadyTime(t *testing.T) {
	specs := routertest.WriteSpecs(t, map[string]string{"m": routertest.ModelSpec, "n": routertest.ModelSpec})
	f := routertest.New(specs, "")
	model := &jobs.Model{ServedName: "m", Port: "api"}
	start := time.Now().Add(-time.Hour)
	// Two finished runs of m, newest last: the newest one's time counts.
	f.Set(jobs.Job{ID: "old", Spec: jobs.Spec{Named: "m"}, Model: model, State: jobs.StateSucceeded,
		StartedAt: start, ReadyAt: start.Add(30 * time.Second)})
	f.Set(jobs.Job{ID: "new", Spec: jobs.Spec{Named: "m"}, Model: model, State: jobs.StateSucceeded,
		StartedAt: start, ReadyAt: start.Add(7 * time.Second)})
	// n is still running from before a restart; a plain job is not a model.
	f.Set(jobs.Job{ID: "live", Spec: jobs.Spec{Named: "n"}, Model: &jobs.Model{ServedName: "n", Port: "api"},
		State: jobs.StateRunning, StartedAt: start, ReadyAt: start.Add(time.Second),
		Endpoints: map[string]string{"api": addr}})
	f.Set(jobs.Job{ID: "batch", Spec: jobs.Spec{Image: "busybox"}, State: jobs.StateRunning})

	r := newRouter(t, f)
	if s, in := r.State("m"); s != "cold" || in == nil || *in != 7 {
		t.Fatalf("m state %q %v, want cold, 7s to ready", s, in)
	}
	waitFor(t, "n ready", stateIs(r, "n", "ready", new(0)))
	run, err := r.Ensure("n", 1, time.Time{})
	if err != nil || run.JobID() != "live" || run.Addr() != addr || f.Submits() != 0 {
		t.Fatalf("Ensure(n) = %v, %v; want the adopted job", run, err)
	}
}

// A job that has not started is cancelled when the last request leaves
// without wanting it kept, and only then.
func TestLeaveCancelsUnwantedJob(t *testing.T) {
	for _, c := range []struct {
		name      string
		keep      bool // by the first of two requests
		running   bool
		cancelled bool
	}{
		{"unwanted", false, false, true},
		{"kept", true, false, false},
		{"already running", false, true, false},
	} {
		f := routertest.New(routertest.WriteSpecs(t, map[string]string{"m": routertest.ModelSpec}), "")
		r := newRouter(t, f)
		run, err := r.Ensure("m", 1, time.Time{})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.Ensure("m", 1, time.Time{}); err != nil {
			t.Fatal(err)
		}
		if c.running {
			j, _, _ := f.Get(run.JobID())
			j.State = jobs.StateRunning
			f.Set(j)
		}
		r.Leave(run, c.keep)
		if j, _, _ := f.Get(run.JobID()); j.State.Terminal() {
			t.Errorf("%s: cancelled while another request waits", c.name)
		}
		r.Leave(run, false)
		if j, _, _ := f.Get(run.JobID()); (j.State == jobs.StateCancelled) != c.cancelled {
			t.Errorf("%s: job is %s, want cancelled %v", c.name, j.State, c.cancelled)
		}
		if next, err := r.Ensure("m", 1, time.Time{}); err != nil || (next != run) != c.cancelled {
			t.Errorf("%s: next Ensure reused the job: %v, err %v", c.name, next == run, err)
		}
	}
}

// A spare job is submitted once, survives requests that leave, and may be
// started again when it found no room.
func TestStartSpare(t *testing.T) {
	f := routertest.New(routertest.WriteSpecs(t, map[string]string{"m": routertest.ModelSpec}), "")
	r := newRouter(t, f)
	for range 2 {
		if err := r.StartSpare("m", 0); err != nil {
			t.Fatal(err)
		}
	}
	run, err := r.Ensure("m", 1, time.Time{})
	if err != nil || f.Submits() != 1 {
		t.Fatalf("Ensure: %v after %d submits, want the spare job", err, f.Submits())
	}
	j, _, _ := f.Get(run.JobID())
	if !j.Spec.Spare || j.Spec.OnMiss != jobs.OnMissFail || j.Spec.MaxWait <= 0 {
		t.Fatalf("spec = %+v, want a spare job that gives up", j.Spec)
	}
	r.Leave(run, false)
	if j, _, _ := f.Get(run.JobID()); j.State.Terminal() {
		t.Fatal("a spare job must outlive the request that joined it")
	}
	f.End(run.JobID(), jobs.StateFailed, jobs.ReasonMaxWaitExceeded)
	waitFor(t, "done", func() bool { return closed(run.Done()) })
	var end *router.EndError
	if !errors.As(run.Err(), &end) || !end.Stopped() {
		t.Fatalf("Err = %v, want a stopped EndError", run.Err())
	}
}
