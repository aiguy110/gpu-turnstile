package jobs

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Config configures a Manager.
type Config struct {
	// DataDir holds one directory per job: logs.txt and artifacts/.
	DataDir string
	// Devices are passed to every job container (the GPU's CDI name).
	Devices []string
	// StopGrace is the SIGTERM-to-SIGKILL grace for cancel and max_s.
	StopGrace time.Duration
}

// Label keys put on every job container so the runtime's view can be
// reconciled with the job store.
const LabelJobID = "turnstile.job"

// ErrInvalidSpec wraps spec validation failures.
var ErrInvalidSpec = errors.New("invalid job spec")

// Manager owns the lifecycle of every job: pin the image, wait for the GPU in
// the shared queue, run the container to completion or deadline, keep its
// logs and artifacts. One goroutine (a driver) per unfinished job is the only
// writer of that job's record.
type Manager struct {
	store Store
	sched types.Scheduler
	exec  node.Executor
	cfg   Config
	log   *slog.Logger

	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	mu      sync.Mutex
	cancels map[string]chan struct{}       // driver's cancel-request channel
	subs    map[string]map[chan Event]bool // live event subscribers per job
}

// NewManager builds a Manager. Call Recover before serving requests.
func NewManager(store Store, sched types.Scheduler, exec node.Executor, cfg Config, log *slog.Logger) *Manager {
	if cfg.StopGrace <= 0 {
		cfg.StopGrace = 10 * time.Second
	}
	ctx, stop := context.WithCancel(context.Background())
	return &Manager{
		store:   store,
		sched:   sched,
		exec:    exec,
		cfg:     cfg,
		log:     log,
		ctx:     ctx,
		stop:    stop,
		cancels: make(map[string]chan struct{}),
		subs:    make(map[string]map[chan Event]bool),
	}
}

// Recover resumes every unfinished job after a restart. A job that was running
// re-acquires the GPU before anything else can, then is waited on again; its
// container kept running while turnstile was down.
func (m *Manager) Recover() error {
	jobs, err := m.store.Unfinished()
	if err != nil {
		return err
	}
	// Running jobs first: the queue is empty at startup, so their Acquire is
	// granted synchronously before any other job is enqueued.
	for _, j := range jobs {
		if j.State == StateRunning {
			t := m.acquire(j)
			m.log.Info("adopting running job", "id", j.ID, "container", j.ContainerID)
			m.startDriver(j, t)
		}
	}
	for _, j := range jobs {
		if j.State != StateRunning {
			m.log.Info("resuming job", "id", j.ID, "state", j.State)
			m.startDriver(j, nil)
		}
	}
	return nil
}

// Shutdown stops all drivers. Containers keep running; Recover adopts them on
// the next start. GPU tickets are left for the scheduler's own shutdown.
func (m *Manager) Shutdown() {
	m.stop()
	m.wg.Wait()
}

// Submit validates and records a job, then starts it. A repeated idempotency
// key from the same owner returns the existing job with created=false.
func (m *Manager) Submit(owner types.KeyInfo, spec Spec) (Job, bool, error) {
	if err := spec.normalize(); err != nil {
		return Job{}, false, fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	id, err := newJobID()
	if err != nil {
		return Job{}, false, err
	}
	j := Job{
		ID:        id,
		Owner:     owner.Name,
		Priority:  owner.Priority,
		Spec:      spec,
		State:     StatePending,
		CreatedAt: time.Now().UTC(),
	}
	stored, created, err := m.store.Create(j)
	if err != nil || !created {
		return stored, false, err
	}
	m.event(&j, "submitted by "+owner.Name)
	m.startDriver(j, nil)
	return j, true, nil
}

// Get returns a job by ID.
func (m *Manager) Get(id string) (Job, bool, error) { return m.store.Get(id) }

// List returns the most recent jobs, newest first.
func (m *Manager) List(limit int) ([]Job, error) { return m.store.List(limit) }

// Events returns a job's events after seq.
func (m *Manager) Events(id string, after int64) ([]Event, error) { return m.store.Events(id, after) }

// Cancel asks the job's driver to stop it. It returns once the request is
// registered; the job reaches StateCancelled asynchronously. Cancelling a
// finished job is a no-op.
func (m *Manager) Cancel(id string) error {
	m.mu.Lock()
	ch, ok := m.cancels[id]
	if ok {
		select {
		case <-ch:
		default:
			close(ch)
		}
	}
	m.mu.Unlock()
	return nil
}

// Subscribe delivers the job's future events until the returned func is
// called. Events published while the subscriber is slow are dropped; callers
// re-read Events from the store to fill gaps.
func (m *Manager) Subscribe(id string) (<-chan Event, func()) {
	ch := make(chan Event, 32)
	m.mu.Lock()
	if m.subs[id] == nil {
		m.subs[id] = make(map[chan Event]bool)
	}
	m.subs[id][ch] = true
	m.mu.Unlock()
	return ch, func() {
		m.mu.Lock()
		delete(m.subs[id], ch)
		if len(m.subs[id]) == 0 {
			delete(m.subs, id)
		}
		m.mu.Unlock()
	}
}

// JobDir is the job's directory: logs.txt and artifacts/.
func (m *Manager) JobDir(id string) string { return filepath.Join(m.cfg.DataDir, id) }

// ArtifactsDir is the root of the job's artifact tree.
func (m *Manager) ArtifactsDir(id string) string { return filepath.Join(m.JobDir(id), "artifacts") }

// LogPath is where a finished job's logs are kept.
func (m *Manager) LogPath(id string) string { return filepath.Join(m.JobDir(id), "logs.txt") }

// Executor exposes the node executor for live log streaming.
func (m *Manager) Executor() node.Executor { return m.exec }

func containerName(id string) string { return "turnstile-" + id }

func newJobID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "job-" + hex.EncodeToString(b[:]), nil
}

func (m *Manager) acquire(j Job) types.Ticket {
	return m.sched.Acquire(types.AcquireSpec{
		ID:         j.ID,
		Name:       j.Owner,
		Priority:   j.Priority,
		Kind:       types.KindJob,
		EstSeconds: j.Spec.Time.ExpectedS,
	})
}

func (m *Manager) startDriver(j Job, t types.Ticket) {
	cancel := make(chan struct{})
	m.mu.Lock()
	m.cancels[j.ID] = cancel
	m.mu.Unlock()
	m.wg.Add(1)
	go func() {
		defer m.wg.Done()
		defer func() {
			m.mu.Lock()
			delete(m.cancels, j.ID)
			m.mu.Unlock()
		}()
		m.drive(j, t, cancel)
	}()
}

// event records the job's current state with a message, persists the job and
// publishes the event.
func (m *Manager) event(j *Job, msg string) {
	if err := m.store.Update(*j); err != nil {
		m.log.Error("persist job", "id", j.ID, "err", err)
	}
	e, err := m.store.AppendEvent(Event{JobID: j.ID, At: time.Now().UTC(), State: j.State, Message: msg})
	if err != nil {
		m.log.Error("persist job event", "id", j.ID, "err", err)
		return
	}
	m.log.Info("job "+string(j.State), "id", j.ID, "owner", j.Owner, "msg", msg)
	m.mu.Lock()
	for ch := range m.subs[j.ID] {
		select {
		case ch <- e:
		default:
		}
	}
	m.mu.Unlock()
}

// finish releases the job's GPU ticket (t may be nil), then moves the job to a
// terminal state, so a finished job is never still holding or queued.
func (m *Manager) finish(j *Job, t types.Ticket, state State, reason string) {
	if t != nil {
		t.Release()
	}
	j.State = state
	j.Reason = reason
	j.FinishedAt = time.Now().UTC()
	m.event(j, reason)
}

// withCancel derives a context that is also cancelled by a cancel request.
func (m *Manager) withCancel(cancel <-chan struct{}) (context.Context, context.CancelFunc) {
	ctx, stop := context.WithCancel(m.ctx)
	go func() {
		select {
		case <-cancel:
			stop()
		case <-ctx.Done():
		}
	}()
	return ctx, stop
}

func cancelled(cancel <-chan struct{}) bool {
	select {
	case <-cancel:
		return true
	default:
		return false
	}
}

// drive runs one job from its current state to a terminal one. It returns
// early, leaving state as is, when the manager shuts down.
func (m *Manager) drive(j Job, t types.Ticket, cancel <-chan struct{}) {
	// Release on every exit except shutdown, where the container keeps running
	// and must keep the GPU until the scheduler itself stops.
	defer func() {
		if t != nil && m.ctx.Err() == nil {
			t.Release()
		}
	}()
	if j.State == StateRunning {
		m.await(&j, t, cancel)
		return
	}

	// Pin the image. Repeated after a restart: pulling is idempotent.
	pctx, pstop := m.withCancel(cancel)
	res, err := m.exec.Pull(pctx, j.Spec.Image)
	pstop()
	switch {
	case m.ctx.Err() != nil:
		return
	case cancelled(cancel):
		m.finish(&j, t, StateCancelled, "cancelled while pulling the image")
		return
	case err != nil:
		m.finish(&j, t, StateFailed, "image: "+err.Error())
		return
	}
	j.ImageRef = res.Ref
	j.State = StateQueued
	msg := "image pinned to " + res.Ref + "; waiting for the GPU"
	if res.Warning != "" {
		msg = res.Warning + "; waiting for the GPU"
	}
	m.event(&j, msg)

	// Wait for the GPU.
	t = m.acquire(j)
	select {
	case <-t.Granted():
	case <-cancel:
		m.finish(&j, t, StateCancelled, "cancelled while queued")
		return
	case <-m.ctx.Done():
		return
	}

	// Start the container. A container left over from a crash between start
	// and persisting the running state is replaced.
	name := containerName(j.ID)
	if ok, err := m.exec.Exists(m.ctx, name); err == nil && ok {
		if err := m.exec.Remove(m.ctx, name); err != nil {
			m.finish(&j, t, StateFailed, "remove stale container: "+err.Error())
			return
		}
	}
	spec, err := m.runSpec(j)
	if err != nil {
		m.finish(&j, t, StateFailed, err.Error())
		return
	}
	cid, err := m.exec.Start(m.ctx, spec)
	if err != nil {
		if m.ctx.Err() == nil {
			m.finish(&j, t, StateFailed, "start: "+err.Error())
		}
		return
	}
	now := time.Now().UTC()
	j.ContainerID = cid
	j.StartedAt = now
	j.Deadline = now.Add(time.Duration(j.Spec.Time.MaxS) * time.Second)
	j.State = StateRunning
	m.event(&j, "container started")
	m.await(&j, t, cancel)
}

// runSpec builds the container for j and creates its artifact directories.
func (m *Manager) runSpec(j Job) (node.RunSpec, error) {
	env := make(map[string]string, len(j.Spec.Env)+3)
	for k, v := range j.Spec.Env {
		env[k] = v
	}
	env["TURNSTILE_JOB_ID"] = j.ID
	env["TURNSTILE_MAX_S"] = strconv.Itoa(j.Spec.Time.MaxS)
	labels := map[string]string{LabelJobID: j.ID}
	for k, v := range j.Spec.Labels {
		if k != LabelJobID {
			labels[k] = v
		}
	}
	var mounts []node.Mount
	for _, o := range j.Spec.Outputs {
		dir := filepath.Join(m.ArtifactsDir(j.ID), o.Name())
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return node.RunSpec{}, fmt.Errorf("create artifact dir: %w", err)
		}
		// World-writable so a non-root container user can write it.
		if err := os.Chmod(dir, 0o777); err != nil {
			return node.RunSpec{}, fmt.Errorf("create artifact dir: %w", err)
		}
		mounts = append(mounts, node.Mount{Host: dir, Container: o.Container})
	}
	return node.RunSpec{
		Name:     containerName(j.ID),
		Image:    j.ImageRef,
		Command:  j.Spec.Command,
		Env:      env,
		Labels:   labels,
		Mounts:   mounts,
		CPUs:     j.Spec.Resources.CPU,
		MemoryMB: j.Spec.Resources.MemMB,
		Devices:  m.cfg.Devices,
	}, nil
}

type waitResult struct {
	code int
	err  error
}

// await waits for the running container to exit, stopping it at its deadline
// or on cancel, then keeps its logs and removes it.
func (m *Manager) await(j *Job, t types.Ticket, cancel <-chan struct{}) {
	name := containerName(j.ID)
	if t != nil {
		// Adopted after a restart: the ticket was acquired first in Recover.
		select {
		case <-t.Granted():
		case <-m.ctx.Done():
			return
		}
	}
	if ok, err := m.exec.Exists(m.ctx, name); err != nil {
		if m.ctx.Err() == nil {
			m.finish(j, t, StateFailed, "inspect container: "+err.Error())
		}
		return
	} else if !ok {
		m.finish(j, t, StateFailed, "container disappeared while turnstile was not watching it")
		return
	}

	waitCh := make(chan waitResult, 1)
	go func() {
		code, err := m.exec.Wait(m.ctx, name)
		waitCh <- waitResult{code, err}
	}()
	deadline := time.NewTimer(time.Until(j.Deadline))
	defer deadline.Stop()

	var final State
	var reason string
	var res waitResult
	select {
	case res = <-waitCh:
		if res.err != nil {
			if m.ctx.Err() != nil {
				return
			}
			m.finish(j, t, StateFailed, "wait: "+res.err.Error())
			m.cleanup(j)
			return
		}
		if res.code == 0 {
			final, reason = StateSucceeded, "exited 0"
		} else {
			final, reason = StateFailed, "exited "+strconv.Itoa(res.code)
		}
	case <-deadline.C:
		final, reason = StateTimedOut, fmt.Sprintf("stopped at max_s (%ds)", j.Spec.Time.MaxS)
		res = m.stopAndWait(name, waitCh)
	case <-cancel:
		final, reason = StateCancelled, "cancelled while running"
		res = m.stopAndWait(name, waitCh)
	case <-m.ctx.Done():
		return
	}
	if m.ctx.Err() != nil {
		return
	}
	if res.err == nil {
		code := res.code
		j.ExitCode = &code
	}
	m.cleanup(j)
	m.finish(j, t, final, reason)
}

func (m *Manager) stopAndWait(name string, waitCh <-chan waitResult) waitResult {
	if err := m.exec.Stop(m.ctx, name, m.cfg.StopGrace); err != nil {
		m.log.Warn("stop container", "container", name, "err", err)
	}
	return <-waitCh
}

// cleanup saves the container's logs to the job directory and removes it.
func (m *Manager) cleanup(j *Job) {
	name := containerName(j.ID)
	if err := m.saveLogs(j.ID, name); err != nil {
		m.log.Warn("save job logs", "id", j.ID, "err", err)
	}
	if err := m.exec.Remove(m.ctx, name); err != nil {
		m.log.Warn("remove container", "id", j.ID, "err", err)
	}
}

func (m *Manager) saveLogs(id, name string) error {
	if err := os.MkdirAll(m.JobDir(id), 0o755); err != nil {
		return err
	}
	tmp := m.LogPath(id) + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	err = m.exec.Logs(m.ctx, name, false, f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, m.LogPath(id))
}
