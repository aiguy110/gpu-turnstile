package jobs

import (
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// startedSpecs returns a copy of every container spec started so far.
func (f *fakeExec) startedSpecs() []node.RunSpec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]node.RunSpec(nil), f.started...)
}

// mountAt returns the mount of s at container path ctr.
func mountAt(s node.RunSpec, ctr string) (node.Mount, bool) {
	for _, m := range s.Mounts {
		if m.Container == ctr {
			return m, true
		}
	}
	return node.Mount{}, false
}

// waitJob polls the store until cond holds for the job.
func (h *harness) waitJob(id string, what string, cond func(Job) bool) Job {
	h.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		j, ok, err := h.store.Get(id)
		if err != nil || !ok {
			h.t.Fatalf("get %s: ok=%v err=%v", id, ok, err)
		}
		if cond(j) {
			return j
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("job %s never %s: %+v", id, what, j)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// exitByAttempt is a container behaviour that exits with codes[attempt-1]
// (0 once the list runs out).
func exitByAttempt(codes ...int) func(node.RunSpec, <-chan struct{}) int {
	return func(s node.RunSpec, stop <-chan struct{}) int {
		n, _ := strconv.Atoi(s.Env["TURNSTILE_ATTEMPT"])
		if n >= 1 && n <= len(codes) {
			return codes[n-1]
		}
		return 0
	}
}

func TestCachesMountedAndValidated(t *testing.T) {
	exec := newFakeExec(exitByAttempt())
	base := t.TempDir()
	h := newHarness(t, exec, func(c *Config) {
		c.Caches = map[string]types.CacheCfg{
			"hf":     {Path: filepath.Join(base, "hf")},
			"models": {Path: filepath.Join(base, "models"), ReadOnly: true},
		}
	})

	resp, b := h.do("GET", "/jobs/caches", "", "")
	if resp.StatusCode != 200 || string(b) != `[{"name":"hf","read_only":false},{"name":"models","read_only":true}]`+"\n" {
		t.Fatalf("GET /jobs/caches: %d %s", resp.StatusCode, b)
	}

	for _, c := range []struct{ body, want string }{
		{`"caches":[{"name":"torch","container":"/c"}]`, "available: hf, models"},
		{`"caches":[{"name":"hf","container":"relative"}]`, "absolute"},
		{`"caches":[{"name":"hf","container":"/"}]`, "absolute"},
		{`"caches":[{"name":"hf","container":"/out/"}],"outputs":[{"container":"/out"}]`, "collides"},
		{`"caches":[{"name":"hf","container":"/c"},{"name":"models","container":"/c"}]`, "collides"},
		{`"caches":[{"name":"hf","container":"/ck"}],"preemption":{"checkpoint_dir":"/ck"}`, "collides"},
	} {
		resp, b := h.do("POST", "/jobs", aliceKey, `{"image":"x","time":{"max_s":60},`+c.body+`}`)
		if resp.StatusCode != http.StatusBadRequest || !strings.Contains(string(b), c.want) {
			t.Errorf("%s: %d %s, want 400 mentioning %q", c.body, resp.StatusCode, b, c.want)
		}
	}

	j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"caches":[
		{"name":"hf","container":"/root/.cache/huggingface"},
		{"name":"models","container":"/models"}]}`)
	// A read-only node cache stays read-only even when the job asks for rw.
	if !j.Spec.Caches[1].ReadOnly || j.Spec.Caches[0].ReadOnly {
		t.Fatalf("recorded caches = %+v", j.Spec.Caches)
	}
	h.waitState(j.ID, StateSucceeded)
	specs := exec.startedSpecs()
	if len(specs) != 1 {
		t.Fatalf("%d containers started", len(specs))
	}
	hf, ok1 := mountAt(specs[0], "/root/.cache/huggingface")
	models, ok2 := mountAt(specs[0], "/models")
	if !ok1 || !ok2 || hf.Host != filepath.Join(base, "hf") || hf.ReadOnly || models.Host != filepath.Join(base, "models") || !models.ReadOnly {
		t.Fatalf("mounts = %+v", specs[0].Mounts)
	}
}

func TestDiskGBCheckedAtSubmit(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	resp, b := h.do("POST", "/jobs", aliceKey, `{"image":"x","time":{"max_s":60},"resources":{"disk_gb":1073741824}}`)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(b), "disk_gb") {
		t.Fatalf("1 EiB disk_gb: %d %s, want 409", resp.StatusCode, b)
	}
	if resp, b := h.do("POST", "/jobs", aliceKey, `{"image":"x","time":{"max_s":60},"resources":{"disk_gb":-1}}`); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("negative disk_gb: %d %s", resp.StatusCode, b)
	}
	h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"resources":{"disk_gb":1}}`)
}

func TestM2SpecValidation(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	for _, body := range []string{
		`{"image":"x","time":{"max_s":1},"retries":6}`,
		`{"image":"x","time":{"max_s":1},"retries":-1}`,
		`{"image":"x","time":{"max_s":1},"preemption":{"mode":"kill","grace_s":5}}`,
		`{"image":"x","time":{"max_s":1},"preemption":{"mode":"signal","grace_s":301}}`,
		`{"image":"x","time":{"max_s":1},"preemption":{"mode":"signal","checkpoint_dir":"ckpt"}}`,
	} {
		if resp, b := h.do("POST", "/jobs", aliceKey, body); resp.StatusCode != http.StatusBadRequest {
			t.Errorf("%s: %d %s, want 400", body, resp.StatusCode, b)
		}
	}
	// signal defaults its grace to the node's stop grace.
	if j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"preemption":{"mode":"signal"}}`); j.Spec.Preemption.GraceS != 1 {
		t.Fatalf("grace_s = %d, want the 1s stop grace", j.Spec.Preemption.GraceS)
	}
}

func TestRetriesRerunFailedJob(t *testing.T) {
	exec := newFakeExec(exitByAttempt(3, 4))
	h := newHarness(t, exec)
	j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"retries":2,"outputs":[{"container":"/out"}]}`)
	done := h.waitState(j.ID, StateSucceeded)
	if done.Attempt != 3 || done.Preemptions != 0 || done.ExitCode == nil || *done.ExitCode != 0 {
		t.Fatalf("attempt %d, preemptions %d, exit %v", done.Attempt, done.Preemptions, done.ExitCode)
	}
	specs := exec.startedSpecs()
	if len(specs) != 3 {
		t.Fatalf("%d containers started, want 3", len(specs))
	}
	for i, s := range specs {
		if s.Env["TURNSTILE_ATTEMPT"] != strconv.Itoa(i+1) {
			t.Errorf("container %d: TURNSTILE_ATTEMPT=%q", i, s.Env["TURNSTILE_ATTEMPT"])
		}
		if m, _ := mountAt(s, "/out"); m.Host != filepath.Join(h.mgr.ArtifactsDir(j.ID), "out") {
			t.Errorf("container %d: output mount %+v", i, m)
		}
	}
	logs, err := os.ReadFile(h.mgr.LogPath(j.ID))
	name := "turnstile-" + j.ID
	want := "--- attempt 1 ---\nlog of " + name + "\n--- attempt 2 ---\nlog of " + name + "\n--- attempt 3 ---\nlog of " + name + "\n"
	if err != nil || string(logs) != want {
		t.Fatalf("logs.txt = %q (%v), want %q", logs, err, want)
	}
	_, b := h.do("GET", "/jobs/"+j.ID+"/events", "", "")
	if n := strings.Count(string(b), "retrying"); n != 2 || !strings.Contains(string(b), "attempt 1 failed (exited: exited 3)") {
		t.Fatalf("want 2 retry events:\n%s", b)
	}

	// Out of retries: the last failure is final.
	exec.mu.Lock()
	exec.behaviour = exitByAttempt(5, 6)
	exec.mu.Unlock()
	j = h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"retries":1}`)
	done = h.waitState(j.ID, StateFailed)
	if done.Attempt != 2 || done.ReasonCode != ReasonExited || done.Reason != "exited 6" {
		t.Fatalf("attempt %d, %s %q", done.Attempt, done.ReasonCode, done.Reason)
	}
}

func TestRetriesSkipVRAMExceeded(t *testing.T) {
	exec := newFakeExec(runUntilStopped)
	h := newHarness(t, exec)
	j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"retries":2,"resources":{"vram_mb":1000}}`)
	run := h.waitState(j.ID, StateRunning)
	h.vram.set(run.ContainerID, 5000)
	done := h.waitState(j.ID, StateFailed)
	if done.ReasonCode != ReasonVRAMExceeded || done.Attempt != 1 || len(exec.startedSpecs()) != 1 {
		t.Fatalf("%s after attempt %d (%d starts), want vram_exceeded without retry", done.ReasonCode, done.Attempt, len(exec.startedSpecs()))
	}
}

func TestPreemptedJobRequeuedWithCheckpoint(t *testing.T) {
	exec := newFakeExec(func(s node.RunSpec, stop <-chan struct{}) int {
		ckpt, ok := mountAt(s, "/ckpt")
		if !ok || s.Env["TURNSTILE_CHECKPOINT_DIR"] != "/ckpt" {
			return 2
		}
		if s.Env["TURNSTILE_ATTEMPT"] == "1" {
			os.WriteFile(filepath.Join(ckpt.Host, "step"), []byte("7"), 0o644)
			<-stop
			return 143
		}
		if b, err := os.ReadFile(filepath.Join(ckpt.Host, "step")); err != nil || string(b) != "7" {
			return 1
		}
		return 0
	})
	h := newHarness(t, exec)
	j := h.submit(aliceKey, `{"image":"x","time":{"max_s":60},"preemption":{"mode":"signal","grace_s":5,"checkpoint_dir":"/ckpt"}}`)
	h.waitState(j.ID, StateRunning)
	if snap := h.sched.Snapshot(); len(snap.Holders) != 1 || !snap.Holders[0].Preemptible {
		t.Fatalf("running job is not a preemptible holder: %+v", snap.Holders)
	}

	// A higher-priority lease that is due takes the GPU.
	lease := h.sched.Acquire(types.AcquireSpec{ID: "lease-1", Name: "slam", Priority: 100, Kind: types.KindLease, StartBy: time.Now()})
	select {
	case <-lease.Granted():
	case <-time.After(5 * time.Second):
		t.Fatal("lease not granted after the job was preempted")
	}
	q := h.waitJob(j.ID, "requeued", func(j Job) bool { return j.State == StateQueued && j.Preemptions == 1 })
	if q.Attempt != 2 {
		t.Fatalf("attempt = %d after preemption", q.Attempt)
	}
	if g, ok := exec.stopGrace("turnstile-" + j.ID); !ok || g != 5*time.Second {
		t.Fatalf("preemption stop grace = %v (stopped=%v), want grace_s", g, ok)
	}

	lease.Release()
	done := h.waitState(j.ID, StateSucceeded)
	if done.Attempt != 2 || done.Preemptions != 1 {
		t.Fatalf("attempt %d, preemptions %d", done.Attempt, done.Preemptions)
	}
	specs := exec.startedSpecs()
	if len(specs) != 2 {
		t.Fatalf("%d containers started, want 2", len(specs))
	}
	a, _ := mountAt(specs[0], "/ckpt")
	b, _ := mountAt(specs[1], "/ckpt")
	if a.Host != h.mgr.CheckpointDir(j.ID) || b.Host != a.Host {
		t.Fatalf("checkpoint mounts %q and %q, want both %q", a.Host, b.Host, h.mgr.CheckpointDir(j.ID))
	}
	_, ev := h.do("GET", "/jobs/"+j.ID+"/events", "", "")
	if !strings.Contains(string(ev), "preempted by higher-priority work; requeued") {
		t.Fatalf("no preemption event:\n%s", ev)
	}
}

func TestLearnedImageStatsFillExpectedS(t *testing.T) {
	release := make(chan struct{})
	h := newHarness(t, newFakeExec(func(s node.RunSpec, stop <-chan struct{}) int {
		select {
		case <-release:
			return 0
		case <-stop:
			return 143
		}
	}))
	j := h.submit(aliceKey, `{"image":"learn:v1","time":{"max_s":60}}`)
	run := h.waitState(j.ID, StateRunning)
	h.vram.set(run.ContainerID, 800)
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, _, _ := h.mgr.Get(j.ID)
		if got.PeakVRAMMB == 800 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("peak VRAM never sampled")
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(release)
	h.waitState(j.ID, StateSucceeded)

	resp, b := h.do("GET", "/jobs/images", "", "")
	var stats []ImageStats
	if err := json.Unmarshal(b, &stats); err != nil || resp.StatusCode != 200 || len(stats) != 1 {
		t.Fatalf("GET /jobs/images: %d %s", resp.StatusCode, b)
	}
	if s := stats[0]; s.Image != "learn:v1" || s.Runs != 1 || s.PeakVRAMMB != 800 || s.SuggestedVRAMMB != 960 || s.RuntimeMaxS <= 0 {
		t.Fatalf("stats = %+v", s)
	}

	// A new job of the image without expected_s gets the learned runtime.
	next := h.submit(aliceKey, `{"image":"learn:v1","time":{"max_s":60}}`)
	if !next.ExpectedSLearned || next.Spec.Time.ExpectedS < 1 {
		t.Fatalf("expected_s = %d (learned=%v)", next.Spec.Time.ExpectedS, next.ExpectedSLearned)
	}
	_, b = h.do("GET", "/jobs/"+next.ID, "", "")
	var got Job
	json.Unmarshal(b, &got)
	if got.Learned == nil || got.Learned.Runs != 1 || got.Learned.PeakVRAMMB != 800 {
		t.Fatalf("GET /jobs/{id} learned = %+v", got.Learned)
	}
	// A stated expected_s is kept.
	if j := h.submit(aliceKey, `{"image":"learn:v1","time":{"max_s":60,"expected_s":42}}`); j.ExpectedSLearned || j.Spec.Time.ExpectedS != 42 {
		t.Fatalf("expected_s = %d (learned=%v)", j.Spec.Time.ExpectedS, j.ExpectedSLearned)
	}
}

func TestImageStatsWindow(t *testing.T) {
	s, err := OpenSQLite(filepath.Join(t.TempDir(), "jobs.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	at := time.Now()
	// Five old runs with a high peak fall out of the 20-run window.
	for range 5 {
		s.RecordRun("img", at, 5000, 500*time.Second)
	}
	for i := 1; i <= 20; i++ {
		s.RecordRun("img", at, 1000, time.Duration(i)*time.Second)
	}
	st, ok, err := s.ImageStats("img")
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
	if st.Runs != 25 || st.PeakVRAMMB != 1000 || st.SuggestedVRAMMB != 1200 || st.RuntimeMaxS != 20 || st.RuntimeP50S != 10.5 {
		t.Fatalf("stats = %+v", st)
	}
	if _, ok, _ := s.ImageStats("other"); ok {
		t.Fatal("unknown image has stats")
	}
}

func TestOnMissFailRejectedWhenEstimateMisses(t *testing.T) {
	h := newHarness(t, newFakeExec(writeOutput))
	lease := h.sched.Acquire(types.AcquireSpec{ID: "lease-1", Name: "slam", Priority: 100, Kind: types.KindLease, EstSeconds: 3600})
	<-lease.Granted()
	defer lease.Release()

	resp, b := h.do("POST", "/jobs", daveKey, `{"image":"x","time":{"max_s":60},"max_wait":1,"on_miss":"fail"}`)
	if resp.StatusCode != http.StatusConflict || !strings.Contains(string(b), "start_by") {
		t.Fatalf("submit behind a 1h holder with max_wait 1: %d %s, want 409", resp.StatusCode, b)
	}
	// on_miss "run" just queues; a start-by after the estimate is accepted.
	h.submit(daveKey, `{"image":"x","time":{"max_s":60},"max_wait":1}`)
	h.submit(daveKey, `{"image":"x","time":{"max_s":60},"max_wait":7200,"on_miss":"fail"}`)
}
