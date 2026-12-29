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
	stops      map[string]time.Duration // grace of each Stop, by container name
	started    []node.RunSpec           // every container started, in order
	hostPorts  map[string]string        // "name/port" -> address, set by behaviours
}

type fakeContainer struct {
	spec     node.RunSpec
	stop     chan struct{}
	stopOnce sync.Once
	done     chan struct{}
	code     int
}

func newFakeExec(b func(node.RunSpec, <-chan struct{}) int) *fakeExec {
	return &fakeExec{containers: map[string]*fakeContainer{}, behaviour: b, stops: map[string]time.Duration{}, hostPorts: map[string]string{}}
}

// publish makes a container's port reachable at addr, as the runtime would.
func (f *fakeExec) publish(name string, container int, addr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hostPorts[fmt.Sprintf("%s/%d", name, container)] = addr
}

// HostPort waits briefly for the behaviour goroutine to publish: a real
// runtime has the mapping as soon as Start returns.
func (f *fakeExec) HostPort(ctx context.Context, name string, container int) (string, error) {
	for deadline := time.Now().Add(500 * time.Millisecond); ; time.Sleep(5 * time.Millisecond) {
		f.mu.Lock()
		addr, ok := f.hostPorts[fmt.Sprintf("%s/%d", name, container)]
		f.mu.Unlock()
		if ok {
			return addr, nil
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("no published port %d on %s", container, name)
		}
	}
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
	f.started = append(f.started, s)
	behaviour := f.behaviour
	go func() {
		c.code = behaviour(s, c.stop)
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
	f.mu.Lock()
	f.stops[name] = grace
	f.mu.Unlock()
	c.stopOnce.Do(func() { close(c.stop) })
	return nil
}

func (f *fakeExec) stopGrace(name string) (time.Duration, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, ok := f.stops[name]
	return g, ok
}

// fakeVRAM is a VRAM probe reporting whatever usage the test sets, on a GPU of
// 24000 MiB with resident in use outside containers.
type fakeVRAM struct {
	mu       sync.Mutex
	usage    map[string]int
	resident int
	samples  int // times DeviceMemory was called
}

func (f *fakeVRAM) DeviceMemory(context.Context) (total, used int, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.samples++
	used = f.resident
	for _, mib := range f.usage {
		used += mib
	}
	return 24000, used, nil
}

func (f *fakeVRAM) set(containerID string, mib int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.usage[containerID] = mib
}

func (f *fakeVRAM) ContainerVRAM(context.Context) (map[string]int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int, len(f.usage))
	for k, v := range f.usage {
		out[k] = v
	}
	return out, nil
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

func (f *fakeExec) List(ctx context.Context, key, value string) (map[string]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]bool{}
	for name, c := range f.containers {
		if c.spec.Labels[key] == value {
			select {
			case <-c.done:
				out[name] = false
			default:
				out[name] = true
			}
		}
	}
	return out, nil
}

type harness struct {
	t     *testing.T
	sched types.Scheduler
	store *SQLite
	exec  *fakeExec
	vram  *fakeVRAM
	mgr   *Manager
	srv   *httptest.Server
	dir   string
}

const (
	aliceKey = "sk-alice"
	bobKey   = "sk-bob"
	daveKey  = "sk-dave"
)

func newHarness(t *testing.T, exec *fakeExec, opts ...func(*Config)) *harness {
	t.Helper()
	dir := t.TempDir()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	sched := queue.New(types.SchedulerConfig{Lease: types.LeaseCfg{HeartbeatTimeoutSeconds: 30}}, log)
	store, err := OpenSQLite(filepath.Join(dir, "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	ks, err := keys.Open(filepath.Join(dir, "keys.db"), []types.KeyInfo{
		{Name: "alice", Priority: 50, Key: aliceKey},
		{Name: "bob", Priority: 10, Key: bobKey},
		{Name: "dave", Priority: 10, Key: daveKey, MaxWaitSeconds: 600, MinMaxWaitSeconds: 1},
	}, 0, log)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ks.Close() })
	h := &harness{t: t, sched: sched, store: store, exec: exec, vram: &fakeVRAM{usage: map[string]int{}}, dir: dir}
	cfg := Config{
		DataDir:         filepath.Join(dir, "data"),
		StopGrace:       time.Second,
		VRAM:            h.vram,
		VRAMInterval:    5 * time.Millisecond,
		VRAMToleranceMB: 100,
		DefaultMaxWait:  300 * time.Second,
	}
	for _, o := range opts {
		o(&cfg)
	}
	h.mgr = NewManager(store, sched, exec, cfg, log)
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

func TestMaxWaitClampedToKeyMinimum(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	lease := h.sched.Acquire(types.AcquireSpec{ID: "lease-1", Name: "slam", Priority: 100, Kind: types.KindLease})
	<-lease.Granted()
	defer lease.Release()
	for _, c := range []struct {
		key, body string
		want      int
	}{
		{aliceKey, `{"image":"busybox","time":{"max_s":60}}`, 300},              // global default
		{aliceKey, `{"image":"busybox","time":{"max_s":60},"max_wait":5}`, 300}, // cannot undercut it
		{daveKey, `{"image":"busybox","time":{"max_s":60}}`, 600},               // key default
		{daveKey, `{"image":"busybox","time":{"max_s":60},"max_wait":30}`, 30},  // key minimum is 1
	} {
		j := h.submit(c.key, c.body)
		if j.Spec.MaxWait != c.want {
			t.Errorf("%s: max_wait %d, want %d", c.body, j.Spec.MaxWait, c.want)
		}
		if want := j.CreatedAt.Add(time.Duration(c.want) * time.Second); !j.StartBy.Equal(want) {
			t.Errorf("start_by %v, want %v", j.StartBy, want)
		}
	}
}

func TestOnMissFailEndsQueuedJob(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	lease := h.sched.Acquire(types.AcquireSpec{ID: "lease-1", Name: "slam", Priority: 100, Kind: types.KindLease})
	<-lease.Granted()
	defer lease.Release()

	j := h.submit(daveKey, `{"image":"busybox","time":{"max_s":60},"max_wait":1,"on_miss":"fail"}`)
	h.waitState(j.ID, StateQueued)
	// The ticket is enqueued just after the queued event is recorded.
	for i := 0; ; i++ {
		_, b := h.do("GET", "/jobs/"+j.ID, daveKey, "")
		var got Job
		if err := json.Unmarshal(b, &got); err != nil {
			t.Fatal(err)
		}
		if got.Queue != nil && !got.Queue.EstStartAt.IsZero() && got.Queue.StartBy.Equal(got.StartBy) {
			break
		}
		if i == 50 {
			t.Fatalf("queued job must report its queue place: %s", b)
		}
		time.Sleep(10 * time.Millisecond)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		f, _, _ := h.store.Get(j.ID)
		if f.State.Terminal() {
			if f.State != StateFailed || f.ReasonCode != ReasonMaxWaitExceeded {
				t.Fatalf("state %s/%s, want failed/max_wait_exceeded", f.State, f.ReasonCode)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("job still %s after its start-by", f.State)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if snap := h.sched.Snapshot(); len(snap.Pending) != 0 {
		t.Fatalf("failed job still queued: %+v", snap.Pending)
	}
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

func TestVRAMOverLimitKillsJobAndReportsReason(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	j := h.submit(aliceKey, `{"image":"busybox","resources":{"vram_mb":1000},"time":{"max_s":60}}`)
	run := h.waitState(j.ID, StateRunning)

	// Within limit + tolerance: keeps running, peak is visible live.
	h.vram.set(run.ContainerID, 1100)
	deadline := time.Now().Add(5 * time.Second)
	for {
		var live Job
		_, b := h.do("GET", "/jobs/"+j.ID, "", "")
		json.Unmarshal(b, &live)
		if live.State != StateRunning {
			t.Fatalf("job within limit+tolerance ended: %s %s", live.State, live.Reason)
		}
		if live.PeakVRAMMB == 1100 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("live peak_vram_mb = %d, want 1100", live.PeakVRAMMB)
		}
		time.Sleep(5 * time.Millisecond)
	}

	h.vram.set(run.ContainerID, 1101)
	done := h.waitState(j.ID, StateFailed)
	if done.ReasonCode != ReasonVRAMExceeded {
		t.Fatalf("reason_code = %q (%s)", done.ReasonCode, done.Reason)
	}
	if !strings.Contains(done.Reason, "used 1101 MiB") || !strings.Contains(done.Reason, "limit of 1000 MiB") || !strings.Contains(done.Reason, "100 MiB tolerance") {
		t.Fatalf("reason = %q", done.Reason)
	}
	if done.PeakVRAMMB != 1101 {
		t.Fatalf("peak_vram_mb = %d", done.PeakVRAMMB)
	}
	if g, ok := h.exec.stopGrace("turnstile-" + j.ID); !ok || g != 0 {
		t.Fatalf("stop grace = %v (stopped=%v), want an immediate kill", g, ok)
	}
	if snap := h.sched.Snapshot(); len(snap.Holders) != 0 {
		t.Fatalf("GPU still held: %+v", snap.Holders)
	}
	// Clients following the event stream get the code on the terminal event.
	_, b := h.do("GET", "/jobs/"+j.ID+"/events", "", "")
	if !strings.Contains(string(b), `"reason_code":"vram_exceeded"`) {
		t.Fatalf("events lack the reason code:\n%s", b)
	}
}

func TestJobWithoutVRAMLimitIsNotKilled(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	j := h.submit(aliceKey, `{"image":"busybox","time":{"max_s":60}}`)
	run := h.waitState(j.ID, StateRunning)
	h.vram.set(run.ContainerID, 9000)
	time.Sleep(50 * time.Millisecond) // many sampling intervals
	h.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	done := h.waitState(j.ID, StateCancelled)
	if done.ReasonCode != ReasonCancelled || done.PeakVRAMMB != 9000 {
		t.Fatalf("reason_code = %q, peak_vram_mb = %d", done.ReasonCode, done.PeakVRAMMB)
	}
}

func TestOpenSQLiteAddsReasonCodeColumn(t *testing.T) {
	path := filepath.Join(t.TempDir(), "jobs.db")
	// The M1 schema, without job_events.reason_code.
	old, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.db.Exec(`ALTER TABLE job_events DROP COLUMN reason_code`); err != nil {
		t.Fatal(err)
	}
	if _, err := old.db.Exec(`INSERT INTO job_events (job_id, at, state, message) VALUES ('j1', 1, 'succeeded', 'exited 0')`); err != nil {
		t.Fatal(err)
	}
	old.Close()

	s, err := OpenSQLite(path)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if _, err := s.AppendEvent(Event{JobID: "j1", At: time.Now(), State: StateFailed, ReasonCode: ReasonVRAMExceeded}); err != nil {
		t.Fatal(err)
	}
	evs, err := s.Events("j1", 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(evs) != 2 || evs[0].ReasonCode != "" || evs[1].ReasonCode != ReasonVRAMExceeded {
		t.Fatalf("events = %+v", evs)
	}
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
		`{"image":"x","time":{"max_s":1},"bogus":1}`,                                                                            // unknown field
		`{"image":"x","time":{"max_s":1},"ports":[{"name":"a","container":1,"proto":"udp"}]}`,                                   // not yet
		`{"image":"x","time":{"max_s":1},"ports":[{"name":"a","container":1},{"name":"a","container":2}]}`,                      // duplicate name
		`{"image":"x","time":{"max_s":1},"ready":{"tcp":true}}`,                                                                 // ready without ports
		`{"image":"x","time":{"max_s":1},"ports":[{"name":"a","container":1},{"name":"b","container":2}],"ready":{"tcp":true}}`, // which port?
		`{"image":"x","time":{"max_s":1},"ports":[{"name":"a","container":1}],"ready":{"http":"/h","tcp":true}}`,                // both checks
		`{"image":"x","time":{"max_s":1,"max_idle_s":5},"ports":[{"name":"a","container":1}]}`,                                  // idle needs a service
		`{"image":"x","kind":"service","time":{"max_s":1,"max_idle_s":5}}`,                                                      // idle needs ports
		`{"image":"x","time":{"max_s":1},"env":{"TURNSTILE_JOB_ID":"x"}}`,                                                       // reserved
		`{"image":"x","time":{"max_s":1},"outputs":[{"container":"/a/b"},{"container":"/a_b"}]}`,
		`{"image":"x","time":{"max_s":1},"sharing":"shareable"}`, // packing needs vram_mb
	} {
		if resp, b := h.do("POST", "/jobs", aliceKey, body); resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("%s: %d %s", body, resp.StatusCode, b)
		}
	}

	if j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"resources":{"vram_mb":900}}`); j.Spec.Sharing != SharingShareable {
		t.Fatalf("a job with vram_mb should default to shareable, got %q", j.Spec.Sharing)
	}
	if j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60}}`); j.Spec.Sharing != SharingExclusive {
		t.Fatalf("a job without vram_mb should default to exclusive, got %q", j.Spec.Sharing)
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
	sched := queue.New(types.SchedulerConfig{Lease: types.LeaseCfg{HeartbeatTimeoutSeconds: 30}}, log)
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
