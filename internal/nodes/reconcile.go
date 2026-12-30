package nodes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/portfwd"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// labelNode marks a container as run by the node of that name, which tells it
// apart from the containers of a controller sharing the same runtime.
const labelNode = "turnstile.node"

const (
	stateFile = "state.json"
	// runtimeRetry is the pause before repeating a runtime command that must
	// succeed eventually, such as stopping a container.
	runtimeRetry = 5 * time.Second
)

// JobState is where a job attempt is on its node.
type JobState string

const (
	JobStarting JobState = "starting" // pulling its image, fetching its inputs or creating its container
	JobRunning  JobState = "running"
	JobStopping JobState = "stopping" // told to stop; ReasonCode says why
	JobExited   JobState = "exited"   // final; ReasonCode says why
	JobFailed   JobState = "failed"   // final: the node could not run it, or lost it
)

// Final reports whether the attempt is over.
func (s JobState) Final() bool { return s == JobExited || s == JobFailed }

// Reason codes of JobStatus. Those that also exist for local jobs have the
// same names there.
const (
	ReasonExited  = "exited"  // the container exited by itself
	ReasonMaxS    = "max_s"   // stopped at its deadline
	ReasonStopped = "stopped" // stopped because the desired state said so
	ReasonImage   = "image"   // the image could not be pulled
	ReasonStart   = "start"   // an input could not be fetched or the container not started
	ReasonRuntime = "runtime" // the container was lost, e.g. to a reboot, or a port not published
	// ReasonVRAMExceeded: killed for exceeding DesiredJob.VRAMLimitMB.
	ReasonVRAMExceeded = "vram_exceeded"
)

// JobStatus is what a node reports about one job attempt.
type JobStatus struct {
	ID         string   `json:"id"`
	Attempt    int      `json:"attempt"`
	State      JobState `json:"state"`
	ReasonCode string   `json:"reason_code,omitempty"`
	Reason     string   `json:"reason,omitempty"`
	// ExitCode is set once the container exited; not when it never ran.
	ExitCode *int `json:"exit_code,omitempty"`
	// ImageRef is the image pinned to its content.
	ImageRef string `json:"image_ref,omitempty"`
	// Warning says why a local image was used instead of a fresh pull, or that
	// output files could not be read.
	Warning string `json:"warning,omitempty"`
	// Slow says why the attempt's files take long to transfer, once they did.
	Slow        string `json:"slow,omitempty"`
	ContainerID string `json:"container_id,omitempty"`
	// PeakVRAMMB is the most GPU memory the container was seen using.
	PeakVRAMMB int `json:"peak_vram_mb,omitempty"`
	// Collected is set once the attempt ended and the controller has its log
	// and outputs, or wants neither.
	Collected bool `json:"collected,omitempty"`
	// CheckpointSent is set with Collected when the controller also has the
	// job's checkpoint, so the next attempt can run anywhere. A volatile node
	// sends it unless the job succeeded.
	CheckpointSent bool      `json:"checkpoint_sent,omitempty"`
	StartedAt      time.Time `json:"started_at,omitzero"`
	// ReadyAt is when a job with ports first passed its ready check.
	ReadyAt    time.Time `json:"ready_at,omitzero"`
	Deadline   time.Time `json:"deadline,omitzero"`
	FinishedAt time.Time `json:"finished_at,omitzero"`
}

// ReconcilerConfig configures a Reconciler.
type ReconcilerConfig struct {
	Node string // this node's name
	Exec node.Executor
	// Dir holds one directory per job: its state file and the directories
	// it mounts (DesiredJob.Dirs).
	Dir string
	// Devices are passed to every job container (the GPU's CDI name).
	Devices []string
	// Caches are the node's shared named caches; their directories must exist.
	Caches map[string]types.CacheCfg
	// VRAM samples GPU memory while a job runs, for its limit, and when the
	// controller asks; nil turns VRAM limits and sharing the GPU off.
	VRAM GPUProbe
	// VRAMInterval is how often it samples running jobs (default 2s).
	VRAMInterval time.Duration
	// Results receives job logs and outputs; nil sends none.
	Results *Results
	// Blobs keeps job inputs, fetched from Results.Controller; without it or
	// Results, jobs with inputs fail.
	Blobs *blobs.Store
	// Volatile leaves no checkpoint behind on this node (JobStatus.CheckpointSent).
	Volatile bool
	Log      *slog.Logger
}

// Reconciler runs a node's job containers to match its desired state. What it
// knows about each job is on disk, so a restarted node goes on watching the
// containers it left running, enforces their deadlines, and never runs a
// finished attempt again, even before it has reached the controller. Until the
// first snapshot arrives it starts and removes nothing.
type Reconciler struct {
	cfg    ReconcilerConfig
	bootID string
	retry  time.Duration
	kick   chan struct{} // reconcile is due
	wake   chan struct{} // a status changed
	synced chan struct{} // closed once the first snapshot was reconciled
	// fetching is held while fetching an input.
	fetching chan struct{}
	tunnels  http.RoundTripper // for connections to job ports

	usageMu sync.Mutex // guards the last sample of containerVRAM
	usage   map[string]int
	usageAt time.Time

	mu       sync.Mutex
	desired  *Desired // newest snapshot; nil before the first
	revision int64    // revision last reconciled
	swept    bool     // unknown containers were removed
	runners  map[string]*runner
}

// runner takes one job attempt from start to removal. Its goroutine is the
// only writer of st, under Reconciler.mu.
type runner struct {
	r   *Reconciler
	job DesiredJob
	st  JobStatus
	// adopted is set when an earlier run of this node started the attempt,
	// lost when the machine also rebooted since.
	adopted, lost bool
	blind         bool // the last VRAM sample failed

	// Closed at most once each, by reconcile. grace is set before stop closes.
	stop  chan struct{}
	drop  chan struct{}
	grace time.Duration

	// addrs are the host addresses of the job's ports, by name, set before
	// published closes.
	addrs     map[string]string
	published chan struct{}
}

// record is a job's state file.
type record struct {
	Job    DesiredJob `json:"job"`
	Status JobStatus  `json:"status"`
	BootID string     `json:"boot_id"`
}

// NewReconciler loads the jobs left by the last run from cfg.Dir, creating it
// if needed. Call Run to act on them.
func NewReconciler(cfg ReconcilerConfig) (*Reconciler, error) {
	if cfg.VRAMInterval <= 0 {
		cfg.VRAMInterval = 2 * time.Second
	}
	r := &Reconciler{
		cfg: cfg, bootID: bootID(), retry: runtimeRetry,
		kick: make(chan struct{}, 1), wake: make(chan struct{}, 1), synced: make(chan struct{}), fetching: make(chan struct{}, 1),
		runners: make(map[string]*runner), tunnels: portfwd.TunnelTransport(connectTimeout),
	}
	if cfg.Results != nil && cfg.Results.Tunnels != nil {
		r.tunnels = cfg.Results.Tunnels
	}
	// Job environments can hold credentials.
	if err := os.MkdirAll(cfg.Dir, 0o700); err != nil {
		return nil, err
	}
	entries, err := os.ReadDir(cfg.Dir)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		raw, err := os.ReadFile(filepath.Join(cfg.Dir, e.Name(), stateFile))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		var rec record
		if err == nil {
			err = json.Unmarshal(raw, &rec)
		}
		if err != nil {
			cfg.Log.Error("read job state; its container will be removed", "id", e.Name(), "err", err)
			continue
		}
		u := r.newRunner(rec.Job)
		u.st = rec.Status
		u.adopted, u.lost = true, rec.BootID != r.bootID
		r.runners[rec.Job.ID] = u
	}
	return r, nil
}

// bootID identifies the current boot, or is empty where the system has none.
// The runtime cannot tell a container that a reboot killed from one that
// exited 0.
func bootID() string {
	raw, _ := os.ReadFile("/proc/sys/kernel/random/boot_id")
	return strings.TrimSpace(string(raw))
}

func (r *Reconciler) newRunner(j DesiredJob) *runner {
	return &runner{
		r: r, job: j, st: JobStatus{ID: j.ID, Attempt: j.Attempt, State: JobStarting},
		stop: make(chan struct{}), drop: make(chan struct{}), published: make(chan struct{}),
	}
}

// Apply makes d the state to converge to. It does not block.
func (r *Reconciler) Apply(d Desired) {
	r.mu.Lock()
	r.desired = &d
	r.mu.Unlock()
	notify(r.kick)
}

// Wake receives after every status change.
func (r *Reconciler) Wake() <-chan struct{} { return r.wake }

// Status returns the newest revision acted on (0 before the first snapshot)
// and the status of every job the node has, sorted by ID. A job leaves the
// list once its container is gone after the desired state dropped it.
func (r *Reconciler) Status() (revision int64, jobs []JobStatus) {
	r.mu.Lock()
	defer r.mu.Unlock()
	jobs = make([]JobStatus, 0, len(r.runners))
	for _, u := range r.runners {
		jobs = append(jobs, u.st)
	}
	slices.SortFunc(jobs, func(a, b JobStatus) int { return strings.Compare(a.ID, b.ID) })
	return r.revision, jobs
}

// Capacity returns the names of the node's caches and the free space for job
// output.
func (r *Reconciler) Capacity() (caches []string, diskFreeMB int) {
	free, err := node.DiskFree(r.cfg.Dir)
	if err != nil {
		r.cfg.Log.Warn("check free disk", "dir", r.cfg.Dir, "err", err)
	}
	return slices.Sorted(maps.Keys(r.cfg.Caches)), int(free >> 20)
}

// Run converges until ctx is done, then returns with the containers left
// running.
func (r *Reconciler) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() { r.sweepInputs(ctx) })
	r.mu.Lock()
	for _, u := range r.runners {
		r.cfg.Log.Info("resuming job", "id", u.job.ID, "attempt", u.job.Attempt, "state", u.st.State)
		wg.Go(func() { r.drive(ctx, u) })
	}
	r.mu.Unlock()
	for {
		select {
		case <-r.kick:
			r.sweep(ctx)
			for _, u := range r.reconcile() {
				r.cfg.Log.Info("starting job", "id", u.job.ID, "attempt", u.job.Attempt, "image", u.job.Image)
				wg.Go(func() { r.drive(ctx, u) })
			}
			notify(r.wake)
		case <-ctx.Done():
			return
		}
	}
}

// sweep removes, once, containers of this node that no known job owns: their
// state file is gone, so nothing would ever stop them.
func (r *Reconciler) sweep(ctx context.Context) {
	if r.swept {
		return
	}
	running, err := r.cfg.Exec.List(ctx, labelNode, r.cfg.Node)
	if err != nil {
		r.cfg.Log.Warn("list this node's containers", "err", err)
		return
	}
	known := make(map[string]bool)
	r.mu.Lock()
	for _, u := range r.runners {
		known[u.container()] = true
	}
	r.mu.Unlock()
	r.swept = true
	for name := range running {
		if known[name] {
			continue
		}
		r.cfg.Log.Warn("removing container without a known job", "container", name)
		if err := r.cfg.Exec.Remove(ctx, name); err != nil {
			r.cfg.Log.Warn("remove container", "container", name, "err", err)
			r.swept = false
		}
	}
}

// reconcile compares the jobs the node has with the desired state, tells
// runners to stop or go, and returns the new runners to drive. An attempt
// starts only after the job's previous one is gone.
func (r *Reconciler) reconcile() (started []*runner) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.desired == nil {
		return nil
	}
	want := make(map[string]DesiredJob, len(r.desired.Jobs))
	for _, j := range r.desired.Jobs {
		want[j.ID] = j
	}
	for id, u := range r.runners {
		j, ok := want[id]
		dropped := !ok || j.Attempt != u.job.Attempt
		if (dropped || j.Stop) && !closed(u.stop) {
			u.grace = u.job.grace()
			if !dropped {
				u.grace = j.grace()
			}
			close(u.stop)
		}
		if dropped && !closed(u.drop) {
			close(u.drop)
		}
	}
	for _, j := range r.desired.Jobs {
		if r.runners[j.ID] != nil {
			continue
		}
		u := r.newRunner(j)
		if j.Stop {
			close(u.stop)
		}
		r.runners[j.ID] = u
		started = append(started, u)
	}
	r.revision = r.desired.Revision
	if !closed(r.synced) {
		close(r.synced)
	}
	return started
}

// drive runs u until its job is dropped and its container gone, then forgets
// it. It returns early, leaving everything as it is, when ctx is done.
func (r *Reconciler) drive(ctx context.Context, u *runner) {
	if u.st.State == JobStarting {
		u.start(ctx)
	}
	collected := func() {}
	if r.cfg.Results != nil && !u.st.Collected && ctx.Err() == nil {
		collected = u.collect(ctx)
	}
	if u.st.State == JobRunning || u.st.State == JobStopping {
		u.await(ctx)
	}
	collected()
	select {
	case <-u.drop:
	case <-ctx.Done():
		return
	}
	for {
		err := u.remove(ctx)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return
		}
		r.cfg.Log.Warn("remove container", "container", u.container(), "err", err, "retry_in", r.retry)
		if sleepCtx(ctx, r.retry) != nil {
			return
		}
	}
	hasNext := func() bool {
		return slices.ContainsFunc(r.desired.Jobs, func(j DesiredJob) bool { return j.ID == u.job.ID })
	}
	r.mu.Lock()
	next := hasNext()
	r.mu.Unlock()
	if !next { // another attempt keeps the directories
		if err := os.RemoveAll(u.dir()); err != nil {
			r.cfg.Log.Warn("remove job directory", "id", u.job.ID, "err", err)
		}
	}
	r.mu.Lock()
	delete(r.runners, u.job.ID)
	if hasNext() {
		// Until reconcile adds it, the next attempt must not look missing.
		r.revision = 0
	}
	r.mu.Unlock()
	r.cfg.Log.Info("job removed", "id", u.job.ID, "attempt", u.job.Attempt)
	notify(r.kick)
}

// collect sends the attempt's log to the controller from now on. The returned
// function, called when the attempt is over, sends the rest and the files.
// Both give up when the job is dropped.
func (u *runner) collect(ctx context.Context) (finish func()) {
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-u.drop:
			cancel()
		case <-ctx.Done():
		}
	}()
	ended, sent := make(chan struct{}), make(chan struct{})
	st := u.st
	go func() {
		defer close(sent)
		if !st.StartedAt.IsZero() {
			u.shipLog(ctx, st, ended)
		}
	}()
	return func() {
		defer cancel()
		close(ended)
		if !st.StartedAt.IsZero() && len(u.job.Dirs) > 0 {
			u.noteSlow()
		}
		<-sent
		if ctx.Err() != nil {
			return
		}
		var warning string
		sent := u.r.cfg.Volatile && !(u.st.ReasonCode == ReasonExited && *u.st.ExitCode == 0)
		// Without a container the directories hold at most what the controller has.
		if !st.StartedAt.IsZero() {
			warning = u.shipDir(ctx, st, OutputsDir)
			if sent && ctx.Err() == nil {
				if w := u.shipDir(ctx, st, CheckpointDir); w != "" {
					warning = "checkpoint: " + w
				}
			}
		}
		if ctx.Err() != nil {
			return
		}
		u.set(func(st *JobStatus) {
			st.Collected, st.CheckpointSent = true, sent
			if warning != "" {
				st.Warning = warning
			}
		})
	}
}

// noteSlow records why the transfer about to begin is slow, if it is.
func (u *runner) noteSlow() {
	s := u.r.cfg.Results
	if s == nil || s.Slow == nil {
		return
	}
	if why := s.Slow(); why != "" {
		u.set(func(st *JobStatus) { st.Slow = why })
	}
}

// container is the attempt's container name. It never equals the name of a
// controller's own job container ("turnstile-<id>").
func (u *runner) container() string {
	return "turnstile-node-" + u.job.ID + "-" + strconv.Itoa(u.job.Attempt)
}

func (u *runner) dir() string { return filepath.Join(u.r.cfg.Dir, u.job.ID) }

// set changes the job's status, on disk first.
func (u *runner) set(change func(*JobStatus)) error {
	next := u.st
	change(&next)
	err := u.save(next)
	if err != nil {
		u.r.cfg.Log.Error("save job state", "id", u.job.ID, "err", err)
	}
	if reflect.DeepEqual(next, u.st) {
		return err
	}
	u.r.mu.Lock()
	u.st = next
	u.r.mu.Unlock()
	notify(u.r.wake)
	return err
}

func (u *runner) save(st JobStatus) error {
	raw, err := json.Marshal(record{Job: u.job, Status: st, BootID: u.r.bootID})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(u.dir(), 0o700); err != nil {
		return err
	}
	path := filepath.Join(u.dir(), stateFile)
	f, err := os.OpenFile(path+".tmp", os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = f.Write(raw)
	if err == nil {
		err = f.Sync()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func (u *runner) finish(state JobState, code, reason string, exit *int) {
	u.r.cfg.Log.Info("job ended", "id", u.job.ID, "attempt", u.job.Attempt, "state", state, "reason_code", code, "reason", reason)
	u.set(func(st *JobStatus) {
		st.State, st.ReasonCode, st.Reason, st.ExitCode = state, code, reason, exit
		st.FinishedAt = time.Now().UTC()
	})
}

// start pulls the image, fetches the job's files and starts the container. It
// leaves the status running or final, or still starting when ctx is done; a node restarted in
// that state starts over.
func (u *runner) start(ctx context.Context) {
	select {
	case <-u.r.synced:
	case <-u.stop:
	case <-ctx.Done():
		return
	}
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-u.stop:
			cancel()
		case <-pctx.Done():
		}
	}()
	var img node.PullResult
	var err error
	code := ReasonImage
	if !closed(u.stop) {
		img, err = u.r.cfg.Exec.Pull(pctx, u.job.Image)
		if err == nil {
			if len(u.job.Inputs) > 0 || u.job.Restore {
				u.noteSlow()
			}
			code, err = ReasonStart, u.fetchInputs(pctx)
		}
		if err == nil && u.job.Restore {
			err = u.restore(pctx)
		}
	}
	switch {
	case u.interrupted(ctx, err):
		return
	case closed(u.stop):
		u.finish(JobExited, ReasonStopped, "stopped before it started", nil)
		return
	case err != nil:
		u.finish(JobFailed, code, err.Error(), nil)
		return
	}
	// On disk before the container exists, so it is never without an owner.
	err = u.set(func(st *JobStatus) { st.ImageRef, st.Warning = img.Ref, img.Warning })
	var spec node.RunSpec
	if err == nil {
		spec, err = u.runSpec()
	}
	if err == nil {
		// Left by a node that stopped between creating it and saving that.
		err = u.remove(ctx)
	}
	var cid string
	if err == nil {
		cid, err = u.r.cfg.Exec.Start(ctx, spec)
	}
	if err != nil {
		if !u.interrupted(ctx, err) {
			u.finish(JobFailed, ReasonStart, err.Error(), nil)
		}
		return
	}
	u.set(func(st *JobStatus) {
		st.State, st.ContainerID = JobRunning, cid
		st.StartedAt = time.Now().UTC()
		st.Deadline = st.StartedAt.Add(time.Duration(u.job.MaxS) * time.Second)
	})
}

// interrupted reports whether err came from this node shutting down rather
// than from the job. A service manager signals the runtime command and this
// process together, so ctx may be done only a moment after the command failed.
func (u *runner) interrupted(ctx context.Context, err error) bool {
	if err == nil || closed(u.stop) {
		return ctx.Err() != nil
	}
	return sleepCtx(ctx, u.r.retry/5) != nil
}

func (u *runner) runSpec() (node.RunSpec, error) {
	labels := make(map[string]string, len(u.job.Labels)+2)
	for k, v := range u.job.Labels {
		labels[k] = v
	}
	labels[node.LabelJobID] = u.job.ID
	labels[labelNode] = u.r.cfg.Node
	var mounts []node.Mount
	for _, d := range u.job.Dirs {
		host := filepath.Join(u.dir(), "dirs", d.Name)
		if err := node.WritableDir(host); err != nil {
			return node.RunSpec{}, fmt.Errorf("create job directory: %w", err)
		}
		mounts = append(mounts, node.Mount{Host: host, Container: d.Container})
	}
	for _, c := range u.job.Caches {
		cfg, ok := u.r.cfg.Caches[c.Name]
		if !ok {
			return node.RunSpec{}, fmt.Errorf("cache %q is not configured on this node", c.Name)
		}
		mounts = append(mounts, node.Mount{Host: cfg.Path, Container: c.Container, ReadOnly: c.ReadOnly || cfg.ReadOnly})
	}
	for _, in := range u.job.Inputs {
		mounts = append(mounts, node.Mount{Host: u.r.cfg.Blobs.Path(in.Digest), Container: in.Container, ReadOnly: true})
	}
	var publish []int
	for _, p := range u.job.Ports {
		publish = append(publish, p.Container)
	}
	return node.RunSpec{
		Name:     u.container(),
		Image:    u.st.ImageRef,
		Command:  u.job.Command,
		Env:      u.job.Env,
		Labels:   labels,
		Mounts:   mounts,
		CPUs:     u.job.CPU,
		MemoryMB: u.job.MemMB,
		Devices:  u.r.cfg.Devices,
		Publish:  publish,
	}, nil
}

type exit struct {
	code int
	err  error // the container is gone
}

// await watches the running container until it exits, stopping it at its
// deadline or on request. The exited container stays, with its logs, until
// the job is dropped.
func (u *runner) await(ctx context.Context) {
	if u.lost {
		u.finish(JobFailed, ReasonRuntime, "the node rebooted while the job ran", nil)
		return
	}
	exited := make(chan exit, 1)
	go func() { exited <- u.wait(ctx) }()
	deadline := time.NewTimer(time.Until(u.st.Deadline))
	defer deadline.Stop()

	code, reason, grace := u.st.ReasonCode, u.st.Reason, u.job.grace()
	if u.adopted && u.st.State == JobRunning {
		// A job that ended by itself meanwhile did so before its deadline,
		// even if that has passed by now.
		running, err := u.r.cfg.Exec.List(ctx, node.LabelJobID, u.job.ID)
		if err != nil && ctx.Err() == nil {
			u.r.cfg.Log.Warn("inspect adopted container", "container", u.container(), "err", err)
		}
		if err == nil && !running[u.container()] {
			if e := <-exited; ctx.Err() == nil {
				u.exited(e, ReasonExited, "")
			}
			return
		}
	}
	if u.st.State == JobRunning {
		var sample <-chan time.Time
		if u.r.cfg.VRAM != nil {
			tick := time.NewTicker(u.r.cfg.VRAMInterval)
			defer tick.Stop()
			sample = tick.C
		}
		var ready <-chan error
		if len(u.job.Ports) > 0 {
			pctx, cancel := context.WithCancel(ctx)
			defer cancel()
			ready = u.openPorts(pctx)
		}
		for code == "" {
			select {
			case e := <-exited:
				if ctx.Err() == nil {
					u.exited(e, ReasonExited, "")
				}
				return
			case <-deadline.C:
				code, reason = ReasonMaxS, fmt.Sprintf("stopped at max_s (%ds)", u.job.MaxS)
			case <-u.stop:
				code, reason, grace = ReasonStopped, "stopped by the controller", u.grace
			case err := <-ready:
				ready = nil
				if err != nil {
					code, reason = ReasonRuntime, err.Error()
				} else if u.st.ReadyAt.IsZero() {
					u.r.cfg.Log.Info("job ready", "id", u.job.ID, "attempt", u.job.Attempt)
					u.set(func(st *JobStatus) { st.ReadyAt = time.Now().UTC() })
				}
			case <-sample:
				if used := u.sampleVRAM(ctx); u.job.VRAMLimitMB > 0 && used > u.job.VRAMLimitMB {
					code, grace = ReasonVRAMExceeded, 0
					reason = fmt.Sprintf("used %d MiB of GPU memory, over its limit of %d MiB", used, u.job.VRAMLimitMB)
				}
			case <-ctx.Done():
				return
			}
		}
		u.set(func(st *JobStatus) { st.State, st.ReasonCode, st.Reason = JobStopping, code, reason })
	}
	for {
		err := u.r.cfg.Exec.Stop(ctx, u.container(), grace)
		if err != nil && ctx.Err() == nil {
			u.r.cfg.Log.Warn("stop container", "container", u.container(), "err", err, "retry_in", u.r.retry)
		}
		select {
		case e := <-exited:
			if ctx.Err() == nil {
				u.exited(e, code, reason)
			}
			return
		case <-time.After(u.r.retry):
		case <-ctx.Done():
			return
		}
	}
}

// sampleVRAM returns the container's GPU memory use and records its peak,
// which goes out with the next heartbeat.
func (u *runner) sampleVRAM(ctx context.Context) int {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	usage, err := u.r.containerVRAM(ctx)
	if err != nil {
		if !u.blind && !errors.Is(err, context.Canceled) {
			u.r.cfg.Log.Warn("sample job VRAM; its limit is not enforced until that works", "id", u.job.ID, "err", err)
		}
		u.blind = true
		return 0
	}
	u.blind = false
	used := usage[u.st.ContainerID]
	if used > u.st.PeakVRAMMB {
		u.r.mu.Lock()
		u.st.PeakVRAMMB = used
		u.r.mu.Unlock()
	}
	return used
}

func (u *runner) exited(e exit, code, reason string) {
	if e.err != nil {
		u.finish(JobFailed, ReasonRuntime, e.err.Error(), nil)
		return
	}
	if reason == "" {
		reason = "exited " + strconv.Itoa(e.code)
	}
	u.finish(JobExited, code, reason, &e.code)
}

// wait blocks until the container exited, is gone, or ctx is done.
func (u *runner) wait(ctx context.Context) exit {
	for {
		code, err := u.r.cfg.Exec.Wait(ctx, u.container())
		if err == nil || ctx.Err() != nil {
			return exit{code: code, err: err}
		}
		if ok, eerr := u.r.cfg.Exec.Exists(ctx, u.container()); eerr == nil && !ok {
			return exit{err: errors.New("container disappeared")}
		}
		u.r.cfg.Log.Warn("wait for container", "container", u.container(), "err", err, "retry_in", u.r.retry)
		if sleepCtx(ctx, u.r.retry) != nil {
			return exit{err: ctx.Err()}
		}
	}
}

// remove deletes the attempt's container if there is one.
func (u *runner) remove(ctx context.Context) error {
	ok, err := u.r.cfg.Exec.Exists(ctx, u.container())
	if err != nil || !ok {
		return err
	}
	return u.r.cfg.Exec.Remove(ctx, u.container())
}

func notify(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default: // already pending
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
