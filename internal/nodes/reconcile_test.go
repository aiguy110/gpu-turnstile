package nodes

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// fakeRuntime is an in-memory container runtime that outlives reconcilers.
type fakeRuntime struct {
	mu         sync.Mutex
	containers map[string]*fakeContainer
	started    []node.RunSpec
	log        []string // "start NAME", "stop NAME", "remove NAME"
	pulling    chan struct{}
	stopErrs   int // fail this many Stops
}

type fakeContainer struct {
	spec node.RunSpec
	done chan struct{}
	code int
}

func newFakeRuntime() *fakeRuntime { return &fakeRuntime{containers: map[string]*fakeContainer{}} }

func (f *fakeRuntime) Pull(ctx context.Context, image string) (node.PullResult, error) {
	if image == "missing" {
		return node.PullResult{}, errors.New("no such image")
	}
	if image == "slow" {
		close(f.pulling)
		<-ctx.Done()
		return node.PullResult{}, ctx.Err()
	}
	return node.PullResult{Ref: image + "@sha256:feed"}, nil
}

func (f *fakeRuntime) Start(ctx context.Context, s node.RunSpec) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.containers[s.Name] != nil {
		return "", errors.New("name in use")
	}
	f.containers[s.Name] = &fakeContainer{spec: s, done: make(chan struct{})}
	f.started = append(f.started, s)
	f.log = append(f.log, "start "+s.Name)
	return s.Name, nil
}

func (f *fakeRuntime) get(name string) *fakeContainer {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.containers[name]
}

// exit ends a container as if its process had returned code.
func (f *fakeRuntime) exit(name string, code int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c := f.containers[name]; !closed(c.done) {
		c.code = code
		close(c.done)
	}
}

func (f *fakeRuntime) Wait(ctx context.Context, name string) (int, error) {
	c := f.get(name)
	if c == nil {
		return 0, errors.New("no such container")
	}
	select {
	case <-c.done:
		return c.code, nil
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (f *fakeRuntime) Stop(ctx context.Context, name string, grace time.Duration) error {
	f.mu.Lock()
	f.log = append(f.log, "stop "+name+" "+grace.String())
	fail := f.stopErrs > 0
	f.stopErrs--
	f.mu.Unlock()
	if fail {
		return errors.New("runtime busy")
	}
	f.exit(name, 143)
	return nil
}

func (f *fakeRuntime) Remove(ctx context.Context, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.containers, name)
	f.log = append(f.log, "remove "+name)
	return nil
}

func (f *fakeRuntime) Exists(ctx context.Context, name string) (bool, error) {
	return f.get(name) != nil, nil
}

func (f *fakeRuntime) List(ctx context.Context, key, value string) (map[string]bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := map[string]bool{}
	for name, c := range f.containers {
		if c.spec.Labels[key] == value {
			out[name] = !closed(c.done)
		}
	}
	return out, nil
}

func (f *fakeRuntime) Logs(context.Context, string, bool, io.Writer) error { return nil }
func (f *fakeRuntime) HostPort(context.Context, string, int) (string, error) {
	return "127.0.0.1:1", nil
}

func (f *fakeRuntime) events() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.log)
}

// startNode runs a node over dir until the returned function stops it.
func startNode(t *testing.T, f *fakeRuntime, dir string, boot string) (*Reconciler, func()) {
	t.Helper()
	r, err := NewReconciler(ReconcilerConfig{
		Node: "desk", Exec: f, Dir: dir, Devices: []string{"gpu"},
		Caches: map[string]types.CacheCfg{"hf": {Path: "/caches/hf", ReadOnly: true}}, Log: quiet,
	})
	if err != nil {
		t.Fatal(err)
	}
	r.retry = 5 * time.Millisecond
	if boot != "" {
		r.bootID = boot
		for _, u := range r.runners {
			u.lost = true
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); r.Run(ctx) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	return r, stop
}

// waitJobs waits until the node's status satisfies ok.
func waitJobs(t *testing.T, r *Reconciler, what string, ok func(rev int64, jobs []JobStatus) bool) []JobStatus {
	t.Helper()
	deadline := time.After(5 * time.Second)
	for {
		rev, jobs := r.Status()
		if ok(rev, jobs) {
			return jobs
		}
		select {
		case <-time.After(2 * time.Millisecond):
		case <-deadline:
			t.Fatalf("timed out waiting for %s; revision %d jobs %+v", what, rev, jobs)
		}
	}
}

func waitState(t *testing.T, r *Reconciler, want JobState) JobStatus {
	t.Helper()
	return waitJobs(t, r, string(want), func(_ int64, jobs []JobStatus) bool {
		return len(jobs) == 1 && jobs[0].State == want
	})[0]
}

func waitGone(t *testing.T, r *Reconciler) {
	t.Helper()
	waitJobs(t, r, "no jobs", func(_ int64, jobs []JobStatus) bool { return len(jobs) == 0 })
}

func snapshot(rev int64, jobs ...DesiredJob) Desired { return Desired{Revision: rev, Jobs: jobs} }

const aName = "turnstile-node-a-1"

var jobA = DesiredJob{ID: "a", Attempt: 1, Image: "img", MaxS: 600, StopGraceS: 7}

func TestReconcileLifecycle(t *testing.T) {
	f, dir := newFakeRuntime(), t.TempDir()
	r, _ := startNode(t, f, dir, "")
	job := jobA
	job.Command, job.Env = []string{"run"}, map[string]string{"K": "v"}
	job.Labels = map[string]string{"mine": "1", labelNode: "spoof"}
	job.Dirs = []JobDir{{Name: "out", Container: "/out"}}
	job.Caches = []JobCache{{Name: "hf", Container: "/hf"}}
	job.Ports = []node.Port{{Name: "api", Container: 8080}}
	r.Apply(snapshot(1, job))
	st := waitState(t, r, JobRunning)
	if d := st.Deadline.Sub(st.StartedAt); d != 600*time.Second || st.ImageRef != "img@sha256:feed" {
		t.Errorf("status = %+v", st)
	}
	out := filepath.Join(dir, "a", "dirs", "out")
	want := node.RunSpec{
		Name: aName, Image: "img@sha256:feed", Command: job.Command, Env: job.Env,
		Labels:  map[string]string{"mine": "1", labelNode: "desk", node.LabelJobID: "a"},
		Mounts:  []node.Mount{{Host: out, Container: "/out"}, {Host: "/caches/hf", Container: "/hf", ReadOnly: true}},
		Devices: []string{"gpu"}, Publish: []int{8080},
	}
	if !reflect.DeepEqual(f.started[0], want) {
		t.Errorf("run spec = %+v\nwant %+v", f.started[0], want)
	}

	// An exited job keeps its container and is not run again.
	f.exit(aName, 3)
	st = waitState(t, r, JobExited)
	if st.ReasonCode != ReasonExited || st.ExitCode == nil || *st.ExitCode != 3 {
		t.Errorf("status = %+v", st)
	}
	r.Apply(snapshot(2, job))
	waitJobs(t, r, "revision 2", func(rev int64, _ []JobStatus) bool { return rev == 2 })

	// The next attempt starts once the last one is gone and keeps its files.
	os.WriteFile(filepath.Join(out, "f"), nil, 0o644)
	job.Attempt = 2
	r.Apply(snapshot(3, job))
	waitState(t, r, JobRunning)
	if _, err := os.Stat(filepath.Join(out, "f")); err != nil {
		t.Error(err)
	}
	// Dropping a running job stops it with its grace, then removes everything.
	r.Apply(snapshot(4))
	waitGone(t, r)
	if _, err := os.Stat(filepath.Join(dir, "a")); !os.IsNotExist(err) {
		t.Errorf("job directory left: %v", err)
	}
	const second = "turnstile-node-a-2"
	log := []string{"start " + aName, "remove " + aName, "start " + second, "stop " + second + " 7s", "remove " + second}
	if got := f.events(); !slices.Equal(got, log) {
		t.Errorf("runtime calls = %v\nwant %v", got, log)
	}
}

func TestReconcileStop(t *testing.T) {
	f := newFakeRuntime()
	f.stopErrs = 2 // a failed stop is repeated
	r, _ := startNode(t, f, t.TempDir(), "")
	r.Apply(snapshot(1, jobA))
	waitState(t, r, JobRunning)
	job := jobA
	job.Stop, job.StopGraceS = true, 0
	r.Apply(snapshot(2, job))
	if st := waitState(t, r, JobExited); st.ReasonCode != ReasonStopped || *st.ExitCode != 143 {
		t.Errorf("status = %+v", st)
	}
	stop := "stop " + aName + " 0s"
	if got, want := f.events(), []string{"start " + aName, stop, stop, stop}; !slices.Equal(got, want) {
		t.Errorf("runtime calls = %v, want %v: the container must stay for its logs", got, want)
	}
}

func TestReconcileNeverStarted(t *testing.T) {
	f := newFakeRuntime()
	f.pulling = make(chan struct{})
	r, _ := startNode(t, f, t.TempDir(), "")
	slow, missing, cache := jobA, jobA, jobA
	slow.Image = "slow"
	missing.ID, missing.Image = "b", "missing"
	cache.ID, cache.Caches = "c", []JobCache{{Name: "nope", Container: "/x"}}
	r.Apply(snapshot(1, slow, missing, cache))
	<-f.pulling
	slow.Stop = true
	r.Apply(snapshot(2, slow, missing, cache))
	jobs := waitJobs(t, r, "three final jobs", func(_ int64, jobs []JobStatus) bool {
		return len(jobs) == 3 && !slices.ContainsFunc(jobs, func(s JobStatus) bool { return !s.State.Final() })
	})
	for i, want := range []struct {
		state JobState
		code  string
	}{{JobExited, ReasonStopped}, {JobFailed, ReasonImage}, {JobFailed, ReasonStart}} {
		if s := jobs[i]; s.State != want.state || s.ReasonCode != want.code || s.ExitCode != nil {
			t.Errorf("job %s = %+v, want %+v", s.ID, s, want)
		}
	}
	if len(f.events()) != 0 {
		t.Errorf("runtime calls = %v", f.events())
	}
}

// A node restarted while the controller is away goes on with what it has:
// running containers are watched up to their deadline, finished jobs stay
// finished, and nothing is removed before the controller has spoken.
func TestReconcileNodeRestart(t *testing.T) {
	f, dir := newFakeRuntime(), t.TempDir()
	job := jobA
	job.MaxS = 1
	r, stop := startNode(t, f, dir, "")
	r.Apply(snapshot(1, job))
	waitState(t, r, JobRunning)
	stop()
	orphan := "turnstile-node-x-1"
	f.Start(context.Background(), node.RunSpec{Name: orphan, Labels: map[string]string{labelNode: "desk"}})
	other := "turnstile-b"
	f.Start(context.Background(), node.RunSpec{Name: other, Labels: map[string]string{node.LabelJobID: "b"}})
	before := f.events()

	r, stop = startNode(t, f, dir, "")
	if rev, jobs := r.Status(); rev != 0 || len(jobs) != 1 || jobs[0].State != JobRunning {
		t.Fatalf("status before the first snapshot = %d %+v", rev, jobs)
	}
	if st := waitState(t, r, JobExited); st.ReasonCode != ReasonMaxS {
		t.Errorf("status = %+v", st)
	}
	stop()

	r, _ = startNode(t, f, dir, "")
	if st := waitState(t, r, JobExited); st.ReasonCode != ReasonMaxS {
		t.Errorf("status after another restart = %+v", st)
	}
	if got, want := f.events()[len(before):], []string{"stop " + aName + " 7s"}; !slices.Equal(got, want) {
		t.Errorf("calls without a snapshot = %v, want %v", got, want)
	}
	r.Apply(snapshot(1, job))
	waitJobs(t, r, "revision 1", func(rev int64, _ []JobStatus) bool { return rev == 1 })
	if f.get(orphan) != nil || f.get(other) == nil || f.get(aName) == nil {
		t.Errorf("after the snapshot: calls %v", f.events())
	}
	if len(f.started) != 3 {
		t.Errorf("a finished job ran again: %v", f.events())
	}
}

func TestReconcileEndedWhileNodeWasDown(t *testing.T) {
	for _, c := range []struct {
		name  string
		boot  string
		away  func(f *fakeRuntime)
		state JobState
		code  string
	}{
		{"exited, deadline since passed", "", func(f *fakeRuntime) { f.exit(aName, 0); time.Sleep(1100 * time.Millisecond) }, JobExited, ReasonExited},
		{"container removed", "", func(f *fakeRuntime) { f.Remove(context.Background(), aName) }, JobFailed, ReasonRuntime},
		// The runtime reports exit code 0 for a container a reboot killed.
		{"rebooted", "other-boot", func(f *fakeRuntime) { f.exit(aName, 0) }, JobFailed, ReasonRuntime},
	} {
		t.Run(c.name, func(t *testing.T) {
			f, dir := newFakeRuntime(), t.TempDir()
			job := jobA
			job.MaxS = 1
			r, stop := startNode(t, f, dir, "")
			r.Apply(snapshot(1, job))
			waitState(t, r, JobRunning)
			stop()
			c.away(f)
			r, _ = startNode(t, f, dir, c.boot)
			if st := waitState(t, r, c.state); st.ReasonCode != c.code {
				t.Errorf("status = %+v, want reason %s", st, c.code)
			}
		})
	}
}

// The controller learns of a status change without waiting for a heartbeat,
// and keeps it, also in a registry created before nodes ran jobs.
func TestJobStatusReachesController(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nodes.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE nodes (name TEXT PRIMARY KEY, hostname TEXT NOT NULL, version TEXT NOT NULL,
		gpus TEXT NOT NULL, probe_error TEXT NOT NULL, first_seen INTEGER NOT NULL, last_seen INTEGER NOT NULL);
		INSERT INTO nodes VALUES ('desk','h','v','[]','',1,1)`); err != nil {
		t.Fatal(err)
	}
	db.Close()
	h, _ := newTestHandler(t, path) // asks for a heartbeat every 20 s
	if n := list(t, h)["desk"]; n.Runtime != "" || n.Jobs == nil || len(n.Jobs) != 0 {
		t.Errorf("migrated node = %+v", n)
	}
	url := serve(t, h)
	f := newFakeRuntime()
	r, _ := startNode(t, f, t.TempDir(), "")
	a := &Agent{
		Controller: url, Name: "desk", Token: "desk-token", Runtime: "podman", Jobs: r, Log: quiet,
		Probe: func(context.Context) ([]node.GPUInfo, error) { return nil, nil },
	}
	w := &Watcher{Controller: url, Name: "desk", Token: "desk-token", Log: quiet, Apply: r.Apply}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { a.Run(ctx) })
	wg.Go(func() { w.Run(ctx) })
	t.Cleanup(func() { cancel(); wg.Wait() })

	reported := func(what string, ok func(NodeStatus) bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			n := list(t, h)["desk"]
			if ok(n) {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s not reported: %+v", what, n)
			}
		}
	}
	set(t, h, "desk", jobA)
	reported("running job", func(n NodeStatus) bool {
		return n.Runtime == "podman" && n.DesiredRevision == 1 && len(n.Jobs) == 1 && n.Jobs[0].State == JobRunning
	})
	f.exit(aName, 5)
	reported("exit", func(n NodeStatus) bool {
		return len(n.Jobs) == 1 && n.Jobs[0].State == JobExited && *n.Jobs[0].ExitCode == 5
	})
	set(t, h, "desk")
	reported("removal", func(n NodeStatus) bool { return n.DesiredRevision == 2 && len(n.Jobs) == 0 })
}
