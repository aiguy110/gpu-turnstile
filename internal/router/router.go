// Package router runs the model jobs behind /v1 (ROADMAP.md §2.2): a model is
// a named job spec with a model block. When a request needs a model and no
// copy is running, the router submits its spec as a job, follows the job to
// ready, and reports each model's state for GET /v1/models. The GPU queue
// admits requests beside their model's job and evicts it when idle.
package router

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Owner is the job owner of the model jobs the router submits.
const Owner = "turnstile"

// ModelLabel labels a router-submitted job with the model it serves.
const ModelLabel = "turnstile.model"

// ErrUnknownModel is returned for a name no named spec with a model block has.
var ErrUnknownModel = errors.New("unknown model")

// Jobs is the part of the job manager the router uses; *jobs.Manager
// implements it.
type Jobs interface {
	Submit(owner types.KeyInfo, spec jobs.Spec) (jobs.Job, bool, error)
	Get(id string) (jobs.Job, bool, error)
	Subscribe(id string) (<-chan jobs.Event, func())
	Unfinished() ([]jobs.Job, error)
	List(limit int) ([]jobs.Job, error)
	Cancel(id string) error
}

// spareWaitS is how long a job from StartSpare may wait for room.
const spareWaitS = 30

// learnWindow is how many recent jobs New reads time-to-ready from.
const learnWindow = 200

// pollInterval re-reads a followed job in case an event was dropped.
var pollInterval = 2 * time.Second

// Router starts and follows model jobs. Safe for concurrent use.
type Router struct {
	jobs  Jobs
	specs *jobs.Specs
	log   *slog.Logger
	ctx   context.Context
	stop  context.CancelFunc
	wg    sync.WaitGroup

	mu   sync.Mutex
	runs map[types.Model]*Run // the current job per model
	// toReady is the latest observed time from container start to ready,
	// per model (in memory; seeded from recent jobs).
	toReady map[types.Model]time.Duration
}

// New builds a router and adopts the unfinished model jobs (after a restart,
// the job manager has already re-attached to their containers). With nil j
// and specs (no job API) no model serves.
func New(j Jobs, specs *jobs.Specs, log *slog.Logger) (*Router, error) {
	ctx, stop := context.WithCancel(context.Background())
	r := &Router{jobs: j, specs: specs, log: log, ctx: ctx, stop: stop,
		runs: map[types.Model]*Run{}, toReady: map[types.Model]time.Duration{}}
	if j == nil {
		return r, nil
	}
	recent, err := j.List(learnWindow)
	if err != nil {
		return nil, fmt.Errorf("read recent jobs: %w", err)
	}
	for _, jb := range recent { // newest first: keep the first seen
		m := types.Model(jb.Spec.Named)
		if _, seen := r.toReady[m]; !seen && jb.Model != nil && !jb.ReadyAt.IsZero() && !jb.StartedAt.IsZero() {
			r.toReady[m] = jb.ReadyAt.Sub(jb.StartedAt)
		}
	}
	unfinished, err := j.Unfinished()
	if err != nil {
		return nil, fmt.Errorf("read unfinished jobs: %w", err)
	}
	for _, jb := range unfinished {
		if jb.Model != nil {
			r.mu.Lock()
			r.follow(jb).kept = true
			r.mu.Unlock()
		}
	}
	return r, nil
}

// Close stops following jobs; the jobs themselves keep running.
func (r *Router) Close() {
	r.stop()
	r.wg.Wait()
}

// Spec returns the named spec serving model name: ErrUnknownModel when there
// is none or it has no model block, another error when the file is invalid.
func (r *Router) Spec(name types.Model) (jobs.NamedSpec, error) {
	if !jobs.ValidSpecName(string(name)) {
		return jobs.NamedSpec{}, fmt.Errorf("%w: %q", ErrUnknownModel, name)
	}
	ns, err := r.specs.Get(string(name))
	switch {
	case errors.Is(err, jobs.ErrNoSpec):
		return ns, fmt.Errorf("%w: %s", ErrUnknownModel, name)
	case err != nil:
		return ns, err
	case ns.Model == nil:
		return ns, fmt.Errorf("%w: spec %s has no model block", ErrUnknownModel, name)
	}
	return ns, nil
}

// Models lists the valid named specs that serve a model, by name.
func (r *Router) Models() ([]jobs.NamedSpec, error) {
	all, err := r.specs.List()
	out := all[:0]
	for _, ns := range all {
		if ns.Error == "" && ns.Model != nil {
			out = append(out, ns)
		}
	}
	return out, err
}

// Ensure returns the running or queued job for model name, submitting its
// spec when there is none. prio and startBy are the requester's: the queue
// raises the job to its most urgent waiter anyway. The caller must call Leave
// when it no longer waits for the job or uses it.
func (r *Router) Ensure(name types.Model, prio types.Priority, startBy time.Time) (*Run, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run := r.current(name)
	if run == nil {
		wait := 0
		if !startBy.IsZero() {
			wait = max(1, int(math.Ceil(time.Until(startBy).Seconds())))
		}
		var err error
		if run, err = r.submit(name, prio, jobs.Spec{MaxWait: wait}); err != nil {
			return nil, err
		}
	}
	run.waiting++
	return run, nil
}

// StartSpare submits model name's job, if it has none, for requests to come:
// the job starts only if there is room for it within spareWaitS, without
// evicting or delaying anything.
func (r *Router) StartSpare(name types.Model, prio types.Priority) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.current(name) != nil {
		return nil
	}
	run, err := r.submit(name, prio, jobs.Spec{MaxWait: spareWaitS, OnMiss: jobs.OnMissFail, Spare: true})
	if err != nil {
		return err
	}
	run.kept, run.spare = true, true
	return nil
}

// Leave ends one Ensure. With keep, the job goes on starting for the requests
// to come. Without, it is cancelled if it has not started and nobody else
// waits for it or kept it.
func (r *Router) Leave(run *Run, keep bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	run.waiting--
	run.kept = run.kept || keep
	if run.waiting > 0 || run.kept || r.runs[run.model] != run {
		return
	}
	// run's own copy of the job may be behind.
	j, ok, err := r.jobs.Get(run.id)
	if err != nil || !ok || j.State != jobs.StatePending && j.State != jobs.StateQueued {
		return
	}
	if err := r.jobs.Cancel(run.id); err != nil {
		r.log.Warn("model job: cancel failed", "model", run.model, "job", run.id, "err", err)
		return
	}
	delete(r.runs, run.model)
}

// current returns model name's job unless it has ended. Callers hold r.mu.
func (r *Router) current(name types.Model) *Run {
	run := r.runs[name]
	if run != nil {
		select {
		case <-run.done:
			return nil
		default:
		}
	}
	return run
}

// submit runs model name's spec with the submission options in opts and
// follows the job. Callers hold r.mu.
func (r *Router) submit(name types.Model, prio types.Priority, opts jobs.Spec) (*Run, error) {
	if _, err := r.Spec(name); err != nil {
		return nil, err
	}
	opts.Named, opts.Labels = string(name), map[string]string{ModelLabel: string(name)}
	j, _, err := r.jobs.Submit(types.KeyInfo{Name: Owner, Priority: prio, MinMaxWaitSeconds: 1}, opts)
	if err != nil {
		return nil, fmt.Errorf("start model %s: %w", name, err)
	}
	if j.Model == nil {
		return nil, fmt.Errorf("start model %s: job %s has no model block", name, j.ID)
	}
	r.log.Info("model job submitted", "model", name, "job", j.ID, "priority", prio, "spare", opts.Spare)
	return r.follow(j), nil
}

// follow tracks j as model's current job until it ends. Callers hold r.mu.
func (r *Router) follow(j jobs.Job) *Run {
	run := &Run{model: types.Model(j.Spec.Named), id: j.ID, port: j.Model.Port, job: j,
		ready: make(chan struct{}), done: make(chan struct{})}
	r.runs[run.model] = run
	r.wg.Add(1)
	go r.watch(run)
	return run
}

func (r *Router) watch(run *Run) {
	defer r.wg.Done()
	events, unsubscribe := r.jobs.Subscribe(run.id)
	defer unsubscribe()
	tick := time.NewTicker(pollInterval)
	defer tick.Stop()
	for {
		j, ok, err := r.jobs.Get(run.id)
		switch {
		case err != nil:
			r.log.Warn("model job: read failed", "model", run.model, "job", run.id, "err", err)
		case !ok:
			j = run.snapshot()
			j.State, j.ReasonCode, j.Reason = jobs.StateFailed, jobs.ReasonRuntime, "job record disappeared"
			fallthrough
		default:
			if r.update(run, j) {
				return
			}
		}
		select {
		case <-events:
		case <-tick.C:
		case <-r.ctx.Done():
			return
		}
	}
}

// update records j on run; it reports true once the job has ended.
func (r *Router) update(run *Run, j jobs.Job) bool {
	run.mu.Lock()
	run.job = j
	if addr := j.Endpoints[run.port]; addr != "" && run.addr == "" && j.State == jobs.StateRunning {
		run.addr = addr
		close(run.ready)
		if !j.ReadyAt.IsZero() && !j.StartedAt.IsZero() {
			r.mu.Lock()
			r.toReady[run.model] = j.ReadyAt.Sub(j.StartedAt)
			r.mu.Unlock()
		}
	}
	ended := j.State.Terminal()
	if ended {
		close(run.done)
	}
	run.mu.Unlock()
	if !ended {
		return false
	}
	r.mu.Lock()
	if r.runs[run.model] == run {
		delete(r.runs, run.model)
	}
	r.mu.Unlock()
	r.log.Info("model job ended", "model", run.model, "job", run.id, "state", j.State, "reason", j.Reason)
	return true
}

// State is a model's place on the GPU for the catalog: "cold" (no job),
// "queued" (job waiting for the GPU or its image), "loading" (running, not
// yet ready) or "ready". ReadyIn estimates the seconds until ready from the
// last observed start-to-ready time (0 when ready, nil when unknown); it
// leaves out the wait for the GPU and image pulls.
func (r *Router) State(name types.Model) (state string, readyIn *int) {
	r.mu.Lock()
	run := r.runs[name]
	ttr, known := r.toReady[name]
	r.mu.Unlock()
	secs := func(d time.Duration) *int { return new(int(math.Ceil(max(d, 0).Seconds()))) }
	if run == nil {
		if known {
			return "cold", secs(ttr)
		}
		return "cold", nil
	}
	j, addr := run.snapshot(), run.Addr()
	switch {
	case addr != "":
		return "ready", new(0)
	case j.State == jobs.StateRunning && !j.StartedAt.IsZero():
		if known {
			return "loading", secs(ttr - time.Since(j.StartedAt))
		}
		return "loading", nil
	case known:
		return "queued", secs(ttr)
	}
	return "queued", nil
}

// Run is one model job, followed from submission to its end.
type Run struct {
	model types.Model
	id    string
	port  string
	ready chan struct{}
	done  chan struct{}

	// Guarded by Router.mu: waiting counts the Ensure calls without a Leave;
	// kept means the job is wanted without any. spare: from StartSpare.
	waiting     int
	kept, spare bool

	mu   sync.Mutex
	job  jobs.Job
	addr string
}

// JobID is the model job's ID.
func (r *Run) JobID() string { return r.id }

// Ready is closed once the job serves; Addr is then set.
func (r *Run) Ready() <-chan struct{} { return r.ready }

// Done is closed when the job has ended; Err then says how.
func (r *Run) Done() <-chan struct{} { return r.done }

// Addr is the host:port the model serves on, once ready.
func (r *Run) Addr() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.addr
}

func (r *Run) snapshot() jobs.Job {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.job
}

// Err describes how the job ended (nil while it runs). An *EndError.
func (r *Run) Err() error {
	select {
	case <-r.done:
	default:
		return nil
	}
	j := r.snapshot()
	return &EndError{Model: r.model, JobID: r.id, State: j.State, Code: j.ReasonCode, Reason: j.Reason, spare: r.spare}
}

// EndError is how a model job ended.
type EndError struct {
	Model  types.Model
	JobID  string
	State  jobs.State
	Code   jobs.ReasonCode
	Reason string
	spare  bool
}

func (e *EndError) Error() string {
	return fmt.Sprintf("model %s: job %s %s: %s", e.Model, e.JobID, e.State, e.Reason)
}

// Retryable reports whether the job failed in a way that its spec's retries
// cover: its server or container failed, or its node was lost. Model jobs are
// not rerun; whoever still needs one starts another.
func (e *EndError) Retryable() bool {
	return e.State == jobs.StateFailed &&
		(e.Code == jobs.ReasonExited || e.Code == jobs.ReasonRuntime || e.Code == jobs.ReasonStart)
}

// Stopped reports whether the job ended by being stopped while idle
// (evicted, or time.max_idle_s), or found no spare room: a new job for the
// model may serve instead.
func (e *EndError) Stopped() bool {
	return e.Code == jobs.ReasonEvicted || e.Code == jobs.ReasonIdle ||
		e.spare && e.Code == jobs.ReasonMaxWaitExceeded
}
