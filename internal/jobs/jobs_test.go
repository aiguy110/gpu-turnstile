package jobs

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/keys"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/queue"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// fakeExec is an in-memory container runtime. Each started container runs
// behaviour(spec, stop) in a goroutine; its return value is the exit code.
type fakeExec struct {
	mu         sync.Mutex
	containers map[string]*fakeContainer
	behaviour  func(spec node.RunSpec, stop <-chan struct{}) int
	pullErr    error
}

type fakeContainer struct {
	spec     node.RunSpec
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	code     int
}

func newFakeExec(b func(node.RunSpec, <-chan struct{}) int) *fakeExec {
	return &fakeExec{containers: map[string]*fakeContainer{}, behaviour: b}
}

func (f *fakeExec) Pull(ctx context.Context, image string) (node.PullResult, error) {
	if f.pullErr != nil {
		return node.PullResult{}, f.pullErr
	}
	return node.PullResult{Ref: image + "@sha256:feed"}, nil
}

func (f *fakeExec) Start(ctx context.Context, s node.RunSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.containers[s.Name]; ok {
		return "", fmt.Errorf("name %s in use", s.Name)
	}
	c := &fakeContainer{spec: s, stop: make(chan struct{}), done: make(chan struct{})}
	f.containers[s.Name] = c
	go func() {
		c.code = f.behaviour(s, c.stop)
		close(c.done)
	}()
	return "cid-" + s.Name, nil
}

func (f *fakeExec) get(name string) (*fakeContainer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.containers[name]
	if !ok {
		return nil, errors.New("no such container")
	}
	return c, nil
}

func (f *fakeExec) Wait(ctx context.Context, name string) (int, error) {
	c, err := f.get(name)
	if err != nil {
		return 0, err
	}
	select {
	case <-c.done:
		return c.code, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (f *fakeExec) Stop(ctx context.Context, name string, grace time.Duration) error {
	c, err := f.get(name)
	if err != nil {
		return err
	}
	c.stopOnce.Do(func() { close(c.stop) })
	return nil
}

func (f *fakeExec) Logs(ctx context.Context, name string, follow bool, w io.Writer) error {
	_, err := fmt.Fprintf(w, "log of %s\n", name)
	return err
}

func (f *fakeExec) Remove(ctx context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.containers, name)
	return nil
}

func (f *fakeExec) Exists(ctx context.Context, name string) (bool, error) {
	_, err := f.get(name)
	return err == nil, nil
}

type nopEvictor struct{}

func (nopEvictor) Unload(context.Context, types.Model) error      { return nil }
func (nopEvictor) Running(context.Context) ([]types.Model, error) { return nil, nil }

type harness struct {
	t     *testing.T
	sched types.Scheduler
	store *SQLite
	exec  *fakeExec
	mgr   *Manager
	srv   *httptest.Server
	dir   string
}

const (
	aliceKey = "sk-alice"
	bobKey   = "sk-bob"
)

func newHarness(t *testing.T, exec *fakeExec) *harness {
	t.Helper()
	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := queue.New(types.SchedulerConfig{Lease: types.LeaseCfg{HeartbeatTimeoutSeconds: 30}}, nopEvictor{}, log)
	store, err := OpenSQLite(filepath.Join(dir, "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	ks, err := keys.New([]types.KeyInfo{{Name: "alice", Priority: 50, Key: aliceKey}, {Name: "bob", Priority: 10, Key: bobKey}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, sched: sched, store: store, exec: exec, dir: dir}
	h.mgr = NewManager(store, sched, exec, Config{DataDir: filepath.Join(dir, "data"), StopGrace: time.Second}, log)
	h.srv = httptest.NewServer(NewHandler(h.mgr, ks, log))
	t.Cleanup(func() {
		h.srv.Close()
		h.mgr.Shutdown()
		sched.Shutdown(context.Background())
		store.Close()
	})
	return h
}

func (h *harness) do(method, path, key, body string) (*http.Response, []byte) {
	h.t.Helper()
	req, err := http.NewRequest(method, h.srv.URL+path, strings.NewReader(body))
	if err != nil {
		h.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func (h *harness) submit(key, body string) Job {
	h.t.Helper()
	resp, b := h.do("POST", "/jobs", key, body)
	if resp.StatusCode != http.StatusCreated {
		h.t.Fatalf("submit: %d %s", resp.StatusCode, b)
	}
	var j Job
	if err := json.Unmarshal(b, &j); err != nil {
		h.t.Fatal(err)
	}
	return j
}

// waitState polls until the job reaches want.
func (h *harness) waitState(id string, want State) Job {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		j, ok, err := h.store.Get(id)
		if err != nil || !ok {
			h.t.Fatalf("get %s: ok=%v err=%v", id, ok, err)
		}
		if j.State == want {
			return j
		}
		if j.State.Terminal() || time.Now().After(deadline) {
			h.t.Fatalf("job %s: state %s (%s), want %s", id, j.State, j.Reason, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// writeOutput is a container behaviour that writes a file (and a symlink
// pointing outside) into its first output mount, if any, and exits 0.
func writeOutput(s node.RunSpec, stop <-chan struct{}) int {
	if len(s.Mounts) == 0 {
		return 0
	}
	os.MkdirAll(filepath.Join(s.Mounts[0].Host, "sub"), 0o755)
	os.WriteFile(filepath.Join(s.Mounts[0].Host, "sub", "result.txt"), []byte("42\n"), 0o644)
	os.Symlink("/etc/passwd", filepath.Join(s.Mounts[0].Host, "escape"))
	return 0
}

func runUntilStopped(s node.RunSpec, stop <-chan struct{}) int {
	<-stop
	return 143
}

func TestBatchJobArtifactsAndLogs(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	j := h.submit(aliceKey, `{"image":"busybox","command":["sh","-c","true"],"time":{"max_s":60},"outputs":[{"container":"/out"}]}`)
	done := h.waitState(j.ID, StateSucceeded)
	if done.ExitCode == nil || *done.ExitCode != 0 || done.ImageRef != "busybox@sha256:feed" {
		t.Fatalf("finished job = %+v", done)
	}

	resp, b := h.do("GET", "/jobs/"+j.ID+"/artifacts", "", "")
	var list []Artifact
	json.Unmarshal(b, &list)
	if resp.StatusCode != 200 || len(list) != 1 || list[0].Path != "out/sub/result.txt" || list[0].Size != 3 {
		t.Fatalf("artifact list: %d %s", resp.StatusCode, b)
	}

	resp, b = h.do("GET", "/jobs/"+j.ID+"/artifacts/out/sub/result.txt", "", "")
	if resp.StatusCode != 200 || string(b) != "42\n" {
		t.Fatalf("artifact file: %d %q", resp.StatusCode, b)
	}
	// Symlinks planted by the container are never followed.
	if resp, _ := h.do("GET", "/jobs/"+j.ID+"/artifacts/out/escape", "", ""); resp.StatusCode != 404 {
		t.Fatalf("symlink artifact served: %d", resp.StatusCode)
	}

	resp, b = h.do("GET", "/jobs/"+j.ID+"/artifacts.tar", "", "")
	tr := tar.NewReader(bytes.NewReader(b))
	hdr, err := tr.Next()
	if resp.StatusCode != 200 || err != nil || hdr.Name != "out/sub/result.txt" {
		t.Fatalf("tar: %d %v %+v", resp.StatusCode, err, hdr)
	}
	if _, err := tr.Next(); err != io.EOF {
		t.Fatalf("tar has extra entries: %v", err)
	}

	resp, b = h.do("GET", "/jobs/"+j.ID+"/logs", "", "")
	if resp.StatusCode != 200 || string(b) != "log of turnstile-"+j.ID+"\n" {
		t.Fatalf("logs: %d %q", resp.StatusCode, b)
	}
	if _, err := h.exec.get("turnstile-" + j.ID); err == nil {
		t.Fatal("container not removed after exit")
	}
}

func TestMaxSStopsJob(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	j := h.submit(aliceKey, `{"image":"busybox","time":{"max_s":1}}`)
	start := time.Now()
	done := h.waitState(j.ID, StateTimedOut)
	if el := time.Since(start); el < 900*time.Millisecond {
		t.Fatalf("stopped after %v, before max_s", el)
	}
	if done.ExitCode == nil || *done.ExitCode != 143 {
		t.Fatalf("exit code = %v", done.ExitCode)
	}
	// The GPU is free again afterwards.
	if snap := h.sched.Snapshot(); len(snap.Holders) != 0 {
		t.Fatalf("holders after timeout: %+v", snap.Holders)
	}
}

func TestJobWaitsForLeaseAndCancelsWhileQueued(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	lease := h.sched.Acquire(types.AcquireSpec{ID: "lease-1", Name: "slam", Priority: 100, Kind: types.KindLease})
	<-lease.Granted()

	j := h.submit(aliceKey, `{"image":"busybox","time":{"max_s":60}}`)
	h.waitState(j.ID, StateQueued)
	if resp, _ := h.do("DELETE", "/jobs/"+j.ID, bobKey, ""); resp.StatusCode != http.StatusForbidden {
		t.Fatalf("non-owner cancel: %d", resp.StatusCode)
	}
	if resp, _ := h.do("DELETE", "/jobs/"+j.ID, aliceKey, ""); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("cancel: %d", resp.StatusCode)
	}
	h.waitState(j.ID, StateCancelled)
	if snap := h.sched.Snapshot(); len(snap.Pending) != 0 {
		t.Fatalf("cancelled job still queued: %+v", snap.Pending)
	}
	lease.Release()
}

func TestCancelRunningJob(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	j := h.submit(aliceKey, `{"image":"busybox","time":{"max_s":60}}`)
	h.waitState(j.ID, StateRunning)
	if snap := h.sched.Snapshot(); len(snap.Holders) != 1 || snap.Holders[0].Kind != types.KindJob {
		t.Fatalf("running job does not hold the GPU: %+v", snap.Holders)
	}
	h.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	h.waitState(j.ID, StateCancelled)
}

func TestEventsStreamToTerminalState(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	j := h.submit(aliceKey, `{"image":"busybox","time":{"max_s":60}}`)
	resp, b := h.do("GET", "/jobs/"+j.ID+"/events", "", "")
	if resp.StatusCode != 200 {
		t.Fatalf("events: %d", resp.StatusCode)
	}
	var states []string
	for _, line := range strings.Split(string(b), "\n") {
		if s, ok := strings.CutPrefix(line, "event: "); ok {
			states = append(states, s)
		}
	}
	want := "pending,queued,running,succeeded"
	if got := strings.Join(states, ","); got != want {
		t.Fatalf("event states = %s, want %s", got, want)
	}
}

func TestSubmitValidationAndIdempotency(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	if resp, _ := h.do("POST", "/jobs", "", `{"image":"x","time":{"max_s":1}}`); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous submit: %d", resp.StatusCode)
	}
	for _, body := range []string{
		`{"image":"x"}`, // no max_s
		`{"image":"x","time":{"max_s":1},"bogus":1}`,                            // unknown field
		`{"image":"x","time":{"max_s":1},"ports":[{"name":"a","container":1}]}`, // not yet
		`{"image":"x","time":{"max_s":1},"env":{"TURNSTILE_JOB_ID":"x"}}`,       // reserved
		`{"image":"x","time":{"max_s":1},"outputs":[{"container":"/a/b"},{"container":"/a_b"}]}`,
	} {
		if resp, b := h.do("POST", "/jobs", aliceKey, body); resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", body, resp.StatusCode, b)
		}
	}

	body := `{"image":"x","time":{"max_s":60},"idempotency_key":"k1"}`
	first := h.submit(aliceKey, body)
	resp, b := h.do("POST", "/jobs", aliceKey, body)
	var again Job
	json.Unmarshal(b, &again)
	if resp.StatusCode != http.StatusOK || again.ID != first.ID {
		t.Fatalf("repeat submit: %d id=%s want %s", resp.StatusCode, again.ID, first.ID)
	}
	// The key is per owner.
	if other := h.submit(bobKey, body); other.ID == first.ID {
		t.Fatal("idempotency key shared across owners")
	}
}

func TestPullFailureFailsJob(t *testing.T) {
	exec := newFakeExec(writeOutput)
	exec.pullErr = errors.New("manifest unknown")
	h := newHarness(t, exec)
	j := h.submit(aliceKey, `{"image":"nope","time":{"max_s":60}}`)
	done := h.waitState(j.ID, StateFailed)
	if !strings.Contains(done.Reason, "manifest unknown") {
		t.Fatalf("reason = %q", done.Reason)
	}
}

// A job that was running when turnstile stopped is adopted on restart: it gets
// the GPU before queued work and is waited on to completion.
func TestRecoverAdoptsRunningJob(t *testing.T) {
	exec := newFakeExec(runUntilStopped)
	h := newHarness(t, exec)
	j := h.submit(aliceKey, `{"image":"busybox","time":{"max_s":60}}`)
	h.waitState(j.ID, StateRunning)

	// Simulate a controller restart: drivers stop, the container keeps going.
	h.mgr.Shutdown()
	h.sched.Shutdown(context.Background())
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := queue.New(types.SchedulerConfig{Lease: types.LeaseCfg{HeartbeatTimeoutSeconds: 30}}, nopEvictor{}, log)
	defer sched.Shutdown(context.Background())
	mgr := NewManager(h.store, sched, exec, Config{DataDir: filepath.Join(h.dir, "data"), StopGrace: time.Second}, log)
	defer mgr.Shutdown()
	if err := mgr.Recover(); err != nil {
		t.Fatal(err)
	}
	if snap := sched.Snapshot(); len(snap.Holders) != 1 || snap.Holders[0].ID != j.ID {
		t.Fatalf("adopted job does not hold the GPU: %+v", snap.Holders)
	}
	c, err := exec.get("turnstile-" + j.ID)
	if err != nil {
		t.Fatal(err)
	}
	c.stopOnce.Do(func() { close(c.stop) }) // the container exits on its own
	h.waitState(j.ID, StateFailed)
	if snap := sched.Snapshot(); len(snap.Holders) != 0 {
		t.Fatalf("GPU still held after adopted job finished: %+v", snap.Holders)
	}
}
