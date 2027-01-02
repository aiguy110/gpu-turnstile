package jobs

import (
	"cmp"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/hf"
	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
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
	// VRAM samples per-container GPU memory; nil disables VRAM tracking and
	// enforcement.
	VRAM node.VRAMProbe
	// VRAMInterval is how often VRAM is sampled while jobs run (default 2s).
	VRAMInterval time.Duration
	// VRAMToleranceMB is how far over resources.vram_mb a job may go before
	// it is killed.
	VRAMToleranceMB int
	// DefaultMaxWait is the max_wait of jobs whose key sets none.
	DefaultMaxWait time.Duration
	// Caches are the node's shared named caches; their host directories must
	// exist.
	Caches map[string]types.CacheCfg
	// Blobs holds the files jobs name as inputs.
	Blobs *blobs.Store
	// Specs are the named specs a submission can refer to; nil = none.
	Specs *Specs
	// Nodes assigns jobs to the cluster's nodes, each through its own GPU queue
	// in NodeQueues. Without NodeQueues every job runs on this machine.
	Nodes      *nodes.Handler
	NodeQueues map[string]types.Scheduler
	// LocalGPUs are this machine's GPUs, if known. They matter beside nodes
	// and for jobs with GPU requirements.
	LocalGPUs []node.GPUInfo
	// ProbeGPUs lists them later, when they are not known yet; nil = never.
	ProbeGPUs func(context.Context) ([]node.GPUInfo, error)
	// NoMatchGrace is how long a waiting job may go without a machine that
	// meets its GPU requirements before it fails (default 1 min).
	NoMatchGrace time.Duration
	// Rent rents machines for jobs with placement rented_only; nil = off.
	// Those machines join Nodes.
	Rent Renter
	// HF reads the hf: inputs of rented jobs; nil = they are refused.
	HF *hf.Client
	// PinImage checks that a rented machine can pull an image and returns it
	// by digest; nil takes any image as written.
	PinImage func(ctx context.Context, image string) (string, error)
}

// Submit errors the API maps to status codes.
var (
	// ErrInvalidSpec wraps spec validation failures (400).
	ErrInvalidSpec = errors.New("invalid job spec")
	// ErrInsufficientDisk: resources.disk_gb exceeds the free space of the
	// jobs.dataDir filesystem at submit (409).
	ErrInsufficientDisk = errors.New("insufficient disk space")
	// ErrWouldMiss: on_miss is "fail" and the queue's rough start estimate is
	// already past the job's start-by (409).
	ErrWouldMiss = errors.New("job would miss its start-by")
	// ErrNoCompatibleGPU: no machine meets the job's GPU requirements (409).
	ErrNoCompatibleGPU = errors.New("no compatible GPU")
	// ErrMayNotRent: the caller's key may not rent machines (403).
	ErrMayNotRent = errors.New("this key may not rent machines")
)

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
	// hostname recognizes a node agent on this machine.
	hostname string

	ctx  context.Context
	stop context.CancelFunc
	wg   sync.WaitGroup

	mu      sync.Mutex
	cancels map[string]chan struct{}       // driver's cancel-request channel
	tickets map[string]types.Ticket        // GPU tickets of queued jobs
	subs    map[string]map[chan Event]bool // live event subscribers per job
	watches map[string]*vramWatch          // running containers by container ID

	// placeMu makes choosing a queue and joining it one step. It is taken
	// before mu.
	placeMu sync.Mutex
	waiting map[string]Job // queued jobs that may run on a node
	// models is each model's current job once it is in a queue, and requests
	// the LLM requests in the queues (modelqueue.go). Guarded by placeMu.
	models   map[types.Model]modelPlace
	requests map[types.Model]map[*modelTicket]bool
}

// vramWatch tracks one running container's GPU memory. Guarded by Manager.mu.
type vramWatch struct {
	limit int // MiB including tolerance; 0 = unlimited
	peak  int
	// over is closed, with used set, the first time usage exceeds limit.
	over chan struct{}
	used int
}

// NewManager builds a Manager. Call Recover before serving requests.
func NewManager(store Store, sched types.Scheduler, exec node.Executor, cfg Config, log *slog.Logger) *Manager {
	if cfg.StopGrace <= 0 {
		cfg.StopGrace = 10 * time.Second
	}
	if cfg.VRAMInterval <= 0 {
		cfg.VRAMInterval = 2 * time.Second
	}
	if cfg.NoMatchGrace <= 0 {
		cfg.NoMatchGrace = time.Minute
	}
	ctx, stop := context.WithCancel(context.Background())
	m := &Manager{
		store:   store,
		sched:   sched,
		exec:    exec,
		cfg:     cfg,
		log:     log,
		ctx:     ctx,
		stop:    stop,
		cancels: make(map[string]chan struct{}),
		tickets: make(map[string]types.Ticket),
		subs:    make(map[string]map[chan Event]bool),
		watches: make(map[string]*vramWatch),
		waiting: make(map[string]Job),

		models:   make(map[types.Model]modelPlace),
		requests: make(map[types.Model]map[*modelTicket]bool),
	}
	if m.clustered() {
		m.hostname, _ = os.Hostname()
	}
	if m.clustered() || cfg.Rent != nil {
		cfg.Nodes.SetJobFiles(m.jobFiles)
	}
	if cfg.VRAM != nil {
		m.wg.Add(1)
		go m.monitorVRAM()
	}
	if cfg.Blobs != nil {
		m.wg.Add(1)
		go m.sweepBlobs()
	}
	if cfg.LocalGPUs == nil && cfg.ProbeGPUs != nil {
		m.wg.Add(1)
		go m.probeLocal()
	}
	return m
}

// Recover resumes every unfinished job after a restart. A job that was running
// re-acquires the GPU before anything else can, then is waited on again; its
// container kept running while turnstile was down. A queued job (including
// one requeued by a retry or preemption) keeps its pinned image and waits
// again; a pending one pins its image first.
func (m *Manager) Recover() error {
	jobs, err := m.store.Unfinished()
	if err != nil {
		return err
	}
	if err := m.dropStale(jobs); err != nil {
		return err
	}
	// Running jobs first, so that no other job is given their GPU.
	for _, j := range jobs {
		if j.State == StateRunning {
			t := m.adopt(j)
			m.log.Info("adopting running job", "id", j.ID, "container", j.ContainerID, "node", j.Node)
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
	return m.submit(owner, spec, true)
}

func (m *Manager) submit(owner types.KeyInfo, spec Spec, allowModel bool) (Job, bool, error) {
	if key := spec.IdempotencyKey; key != "" {
		if prior, ok, err := m.store.ByIdempotencyKey(owner.Name, key); err != nil || ok {
			if ok {
				m.live(&prior)
			}
			return prior, false, err
		}
	}
	var model *Model
	if spec.Named != "" {
		ns, err := m.cfg.Specs.Get(spec.Named)
		if err == nil {
			spec, err = ns.submission(spec)
		}
		if err != nil {
			return Job{}, false, fmt.Errorf("%w: %v", ErrInvalidSpec, err)
		}
		model = ns.Model
		if model != nil && !allowModel {
			return Job{}, false, fmt.Errorf("%w: model spec %q is started on demand through /v1", ErrInvalidSpec, spec.Named)
		}
	}
	if err := spec.normalize(m.cfg.Caches); err != nil {
		return Job{}, false, fmt.Errorf("%w: %v", ErrInvalidSpec, err)
	}
	if spec.Preemption.Mode == PreemptSignal && spec.Preemption.GraceS == 0 {
		spec.Preemption.GraceS = min(int(m.cfg.StopGrace/time.Second), MaxPreemptGraceS)
	}
	if spec.Placement == PlacementRentedOnly {
		// This machine's disk and GPU do not matter.
		if err := m.checkRent(owner, spec, model); err != nil {
			return Job{}, false, err
		}
	} else {
		if err := m.checkDisk(spec.Resources.DiskGB); err != nil {
			return Job{}, false, err
		}
		if err := m.checkGPU(Job{Spec: spec}); err != nil {
			return Job{}, false, err
		}
	}
	var imageRef string
	if spec.Placement == PlacementRentedOnly {
		// Nothing is rented for what would fail on the machine.
		var err error
		if imageRef, err = m.prepareRented(context.Background(), &spec); err != nil {
			return Job{}, false, err
		}
	}
	for i, in := range spec.Inputs {
		if strings.HasPrefix(in.Src, hf.Prefix) {
			continue
		}
		// Kept from now on, and by sweepBlobs until the job has ended.
		if ok, err := m.cfg.Blobs.Use(in.Src); err != nil {
			return Job{}, false, err
		} else if !ok {
			return Job{}, false, fmt.Errorf("%w: inputs[%d].src: the server has no blob %s; upload it with POST /blobs", ErrInvalidSpec, i, in.Src)
		}
	}
	learned := false
	// A service's runtime is how long it was wanted, not an estimate.
	if spec.Time.ExpectedS == 0 && spec.Kind == KindBatch {
		// The slowest recent run, so a backfilled job rarely overruns the
		// reservation it was admitted under.
		st, ok, err := m.store.ImageStats(spec.Image)
		if err != nil {
			return Job{}, false, err
		}
		if ok && st.RuntimeMaxS > 0 {
			spec.Time.ExpectedS = int(math.Ceil(st.RuntimeMaxS))
			learned = true
		}
	}
	wait := owner.ClampMaxWait(time.Duration(spec.MaxWait)*time.Second, m.cfg.DefaultMaxWait)
	spec.MaxWait = int(wait / time.Second)
	id, err := newJobID()
	if err != nil {
		return Job{}, false, err
	}
	j := Job{
		ID:               id,
		Owner:            owner.Name,
		Priority:         owner.Priority,
		Spec:             spec,
		Model:            model,
		ImageRef:         imageRef,
		State:            StatePending,
		Attempt:          1,
		ExpectedSLearned: learned,
		CreatedAt:        time.Now().UTC(),
	}
	if spec.OnMiss == OnMissFail {
		// Rough: holders' and earlier waiters' estimates, not the image pull.
		// An estimate of "now" (immediate admission) never rejects.
		est := m.estimateStart(j)
		if est.After(j.startBy()) && est.After(time.Now()) {
			return Job{}, false, fmt.Errorf("%w: the queue estimates it starts at %s, after its start_by %s, and on_miss is %q",
				ErrWouldMiss, est.UTC().Format(time.RFC3339), j.startBy().Format(time.RFC3339), OnMissFail)
		}
	}
	stored, created, err := m.store.Create(j)
	if err != nil || !created {
		return stored, false, err
	}
	m.event(&j, fmt.Sprintf("submitted by %s; start by %s (max_wait %ds)",
		owner.Name, j.startBy().Format(time.RFC3339), spec.MaxWait))
	m.startDriver(j, nil)
	m.live(&j)
	return j, true, nil
}

// checkDisk fails with ErrInsufficientDisk when the jobs.dataDir filesystem
// has less than gb GiB free. Checked at submit only.
func (m *Manager) checkDisk(gb int) error {
	if gb <= 0 {
		return nil
	}
	if err := os.MkdirAll(m.cfg.DataDir, 0o755); err != nil {
		return fmt.Errorf("check free disk: %w", err)
	}
	free, err := node.DiskFree(m.cfg.DataDir)
	if err != nil {
		return fmt.Errorf("check free disk: %w", err)
	}
	if free < uint64(gb)<<30 {
		return fmt.Errorf("%w: resources.disk_gb is %d but the node has %.1f GiB free", ErrInsufficientDisk, gb, float64(free)/(1<<30))
	}
	return nil
}

// sweepBlobs deletes blobs that no unfinished job names and nobody has used
// for blobs.Retention, now and then.
func (m *Manager) sweepBlobs() {
	defer m.wg.Done()
	tick := time.NewTicker(blobs.SweepInterval)
	defer tick.Stop()
	for {
		unfinished, err := m.store.Unfinished()
		if err == nil {
			used := make(map[string]bool)
			for _, j := range unfinished {
				for _, in := range j.Spec.Inputs {
					used[in.Blob()] = true
				}
			}
			var n int
			n, err = m.cfg.Blobs.Sweep(time.Now().Add(-blobs.Retention), func(d string) bool { return used[d] })
			if n > 0 {
				m.log.Info("deleted unused blobs", "count", n)
			}
		}
		if err != nil {
			m.log.Warn("delete unused blobs", "err", err)
		}
		select {
		case <-tick.C:
		case <-m.ctx.Done():
			return
		}
	}
}

// Get returns a job by ID with its live fields (peak VRAM, queue place) and
// what is learned about its image.
func (m *Manager) Get(id string) (Job, bool, error) {
	j, ok, err := m.store.Get(id)
	if !ok {
		return j, ok, err
	}
	m.live(&j)
	st, known, err := m.store.ImageStats(j.Spec.Image)
	if err != nil {
		return Job{}, false, err
	}
	if known {
		st.Image = ""
		j.Learned = &st
	}
	return j, true, nil
}

// CacheInfo describes one shared cache for GET /jobs/caches.
type CacheInfo struct {
	Name     string `json:"name"`
	ReadOnly bool   `json:"read_only"`
}

// Caches lists the node's shared caches by name.
func (m *Manager) Caches() []CacheInfo {
	out := make([]CacheInfo, 0, len(m.cfg.Caches))
	for name, c := range m.cfg.Caches {
		out = append(out, CacheInfo{Name: name, ReadOnly: c.ReadOnly})
	}
	slices.SortFunc(out, func(a, b CacheInfo) int { return cmp.Compare(a.Name, b.Name) })
	return out
}

// ImageStats lists what succeeded runs have shown per image.
func (m *Manager) ImageStats() ([]ImageStats, error) { return m.store.AllImageStats() }

// List returns the most recent jobs, newest first.
func (m *Manager) List(limit int) ([]Job, error) {
	js, err := m.store.List(limit)
	for i := range js {
		m.live(&js[i])
	}
	return js, err
}

// Unfinished returns the jobs not yet in a terminal state, oldest first.
func (m *Manager) Unfinished() ([]Job, error) {
	js, err := m.store.Unfinished()
	for i := range js {
		m.live(&js[i])
	}
	return js, err
}

// live fills the derived and live fields: StartBy, the running container's
// peak VRAM, and a queued job's place in the GPU queue.
func (m *Manager) live(j *Job) {
	j.StartBy = j.startBy()
	m.mu.Lock()
	if w := m.watches[j.ContainerID]; j.State == StateRunning && w != nil {
		j.PeakVRAMMB = max(j.PeakVRAMMB, w.peak)
	}
	t := m.tickets[j.ID]
	m.mu.Unlock()
	if t != nil {
		if st := t.Status(); st.State == types.StateQueued {
			j.Queue = &st
		}
	}
}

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

// LogPath is where the logs of a job's finished attempts are kept.
func (m *Manager) LogPath(id string) string { return filepath.Join(m.JobDir(id), "logs.txt") }

// CheckpointDir is the host directory behind preemption.checkpoint_dir,
// kept across the job's attempts.
func (m *Manager) CheckpointDir(id string) string { return filepath.Join(m.JobDir(id), "checkpoint") }

// Executor exposes the node executor for live log streaming.
func (m *Manager) Executor() node.Executor { return m.exec }

// granted reports whether t has been granted the GPU.
func granted(t types.Ticket) bool {
	select {
	case <-t.Granted():
		return true
	default:
		return false
	}
}

func containerName(id string) string { return "turnstile-" + id }

func newJobID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "job-" + hex.EncodeToString(b[:]), nil
}

// acquireSpec is the GPU queue request for j.
func (m *Manager) acquireSpec(j Job) types.AcquireSpec {
	vram := 0
	if j.Spec.Sharing == SharingShareable {
		vram = j.Spec.Resources.VRAMMB
	}
	a := types.AcquireSpec{
		ID:          j.ID,
		Name:        j.Owner,
		Priority:    j.Priority,
		Kind:        types.KindJob,
		EstSeconds:  j.Spec.Time.ExpectedS,
		StartBy:     j.startBy(),
		VRAMMB:      vram,
		Preemptible: j.Spec.Preemption.Mode != PreemptNone,
	}
	if j.Model != nil {
		// A model job: the queue admits LLM requests for the model beside it
		// and evicts it (revoke) when idle and another waiter needs the GPU.
		a.Model, a.Slots, a.CtxPool = types.Model(j.Spec.Named), j.Model.Slots, j.Model.CtxPool
		a.Spare = j.Spec.Spare
	}
	return a
}

// adopt has j, which is running, hold the GPU of the machine it is on; nil when
// that node is no longer configured.
func (m *Manager) adopt(j Job) types.Ticket {
	q := m.queueOf(j.Node)
	if q == nil {
		return nil
	}
	if j.Model != nil {
		m.placeMu.Lock()
		m.models[types.Model(j.Spec.Named)] = modelPlace{job: j.ID, node: j.Node}
		m.placeMu.Unlock()
	}
	spec := m.acquireSpec(j)
	spec.Adopted = true
	return q.Acquire(spec)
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
			if j.Model != nil {
				m.forgetModel(j)
			}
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
	ev := Event{JobID: j.ID, At: time.Now().UTC(), State: j.State, Message: msg}
	if j.State.Terminal() {
		ev.ReasonCode = j.ReasonCode
	}
	e, err := m.store.AppendEvent(ev)
	if err != nil {
		m.log.Error("persist job event", "id", j.ID, "err", err)
		return
	}
	m.log.Info("job "+string(j.State), "id", j.ID, "owner", j.Owner, "code", ev.ReasonCode, "msg", msg)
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
func (m *Manager) finish(j *Job, t types.Ticket, state State, code ReasonCode, reason string) {
	if t != nil {
		t.Release()
	}
	j.State = state
	j.ReasonCode = code
	j.Reason = reason
	j.FinishedAt = time.Now().UTC()
	j.Stopping = ""
	m.event(j, reason)
	switch {
	case j.rented():
		if m.cfg.Rent != nil {
			m.cfg.Rent.Release(j.ID, "the job is over")
		}
	case j.Node != "":
		m.dropRemote(j)
	}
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

// attemptEnd is how one run of a job's container ended.
type attemptEnd struct {
	state  State
	code   ReasonCode
	reason string
	// preempted: interrupted through no fault of its own; requeue, not finish.
	// reason says why.
	preempted bool
	// lost: the job's node is gone and its output and checkpoint files with it.
	lost bool
	// filesHere: the controller has the job's output and checkpoint files.
	filesHere bool
	// ran is how long the container ran, when a node measured it.
	ran time.Duration
}

// retryable reports whether a failed attempt may be retried under
// spec.retries: the container exited non-zero, or the runtime or the
// container start failed. Limits, cancellation and image errors are final.
func (e attemptEnd) retryable() bool {
	if e.state != StateFailed {
		return false
	}
	switch e.code {
	case ReasonExited, ReasonRuntime, ReasonStart:
		return true
	}
	return false
}

// drive runs one job from its current state to a terminal one, through as
// many attempts as retries and preemptions take. A model job has one attempt:
// the requests that need it start another job. It returns early, leaving
// state as is, when the manager shuts down.
func (m *Manager) drive(j Job, t types.Ticket, cancel <-chan struct{}) {
	// Release on every exit except shutdown, where the container keeps running
	// and must keep the GPU until the scheduler itself stops.
	defer func() {
		if t != nil && m.ctx.Err() == nil {
			t.Release()
		}
	}()
	if j.Attempt == 0 {
		j.Attempt = 1 // recorded before attempts were counted
	}
	if j.State == StatePending {
		if j.rented() {
			// This machine does not run it, so it needs no copy of the image.
			j.State = StateQueued
			if j.ImageRef == "" {
				j.ImageRef = j.Spec.Image
			}
			m.event(&j, "waiting for a machine to rent")
		} else if !(m.awaitMatch(&j, cancel) && m.pin(&j, cancel)) {
			return
		}
	}
	for {
		if j.State != StateRunning {
			if j.rented() {
				if !m.rentMachine(&j, cancel) {
					return
				}
			} else if t = m.waitForGPU(&j, cancel); t == nil {
				return
			}
		}
		run := m.run
		if j.Node != "" {
			run = m.runRemote
		}
		end, ok := run(&j, t, cancel)
		if !ok {
			return
		}
		switch {
		case end.preempted:
			release(t)
			t = nil
			j.Preemptions++
			m.requeue(&j, end, fmt.Sprintf("%s; requeued (preemption %d)", end.reason, j.Preemptions))
			continue
		case j.Model == nil && end.retryable() && j.retriesUsed() < j.Spec.Retries:
			release(t)
			t = nil
			m.requeue(&j, end, fmt.Sprintf("attempt %d failed (%s: %s); retrying (retry %d of %d)",
				j.Attempt, end.code, end.reason, j.retriesUsed()+1, j.Spec.Retries))
			continue
		}
		m.finish(&j, t, end.state, end.code, end.reason)
		t = nil
		if j.State == StateSucceeded {
			m.learn(j, end.ran)
		}
		return
	}
}

// pin resolves the pending job's image to a pinned reference and moves it to
// StateQueued. It reports false when the job finished or the manager is
// shutting down. Repeated after a restart: pulling is idempotent.
func (m *Manager) pin(j *Job, cancel <-chan struct{}) bool {
	pctx, pstop := m.withCancel(cancel)
	res, err := m.exec.Pull(pctx, j.Spec.Image)
	pstop()
	switch {
	case m.ctx.Err() != nil:
		return false
	case cancelled(cancel):
		m.finish(j, nil, StateCancelled, ReasonCancelled, "cancelled while pulling the image")
		return false
	case err != nil:
		m.finish(j, nil, StateFailed, ReasonImage, "image: "+err.Error())
		return false
	}
	j.ImageRef = res.Ref
	j.State = StateQueued
	j.LocalImage = res.Warning != "" || !strings.Contains(res.Ref, "@sha256:") || strings.HasPrefix(res.Ref, "localhost/")
	msg := "image pinned to " + res.Ref + "; waiting for the GPU"
	if res.Warning != "" {
		msg = res.Warning + "; waiting for the GPU"
	}
	m.event(j, msg)
	return true
}

func release(t types.Ticket) {
	if t != nil {
		t.Release()
	}
}

// requeue puts the job back in StateQueued for its next attempt. Its start-by
// and log files are kept, and so are its artifact and checkpoint files, where
// they are, unless they were lost with a node or are free to go anywhere.
func (m *Manager) requeue(j *Job, end attemptEnd, msg string) {
	gone := *j
	j.Placed = !end.lost && !end.filesHere
	if !j.Placed {
		j.Node = ""
	}
	if end.filesHere {
		m.shareFiles(j)
	}
	j.Stopping = ""
	j.Attempt++
	j.State = StateQueued
	j.ContainerID = ""
	j.ExitCode = nil
	j.Deadline = time.Time{}
	m.event(j, msg)
	if !j.Placed {
		m.dropRemote(&gone)
	}
}

// shareFiles lets the next attempt take j's output and checkpoint files, which
// are on this machine, to a node.
func (m *Manager) shareFiles(j *Job) {
	j.FilesHere = true
	for _, dir := range []string{m.ArtifactsDir(j.ID), m.CheckpointDir(j.ID)} {
		if err := node.ShareTree(dir); err != nil {
			m.log.Warn("prepare job files for the next attempt", "id", j.ID, "err", err)
		}
	}
}

// waitForGPU queues the job for the GPU and returns its granted ticket. It
// returns nil when the job finished meanwhile (cancelled, no machine meets its
// GPU requirements any more, or on_miss "fail" and the start-by passed before
// its first start) or the manager is shutting down.
func (m *Manager) waitForGPU(j *Job, cancel <-chan struct{}) types.Ticket {
	var missed <-chan time.Time
	// A job that has started once already met its start-by; a requeued one
	// keeps the (past) start-by, which ranks it among overdue waiters.
	if j.Spec.OnMiss == OnMissFail && j.StartedAt.IsZero() {
		timer := time.NewTimer(time.Until(j.startBy()))
		defer timer.Stop()
		missed = timer.C
	}
	var moves <-chan time.Time // time to look for a free node
	if m.clustered() && j.movable() || j.Spec.Resources.needsGPU() {
		poll := time.NewTicker(remotePoll)
		defer poll.Stop()
		moves = poll.C
	}
	var q queued
	var match matchWatch
	defer m.dequeue(j.ID)
	for waiting := true; waiting; {
		q = m.enqueue(j, q)
		var ready <-chan struct{}
		if q.ticket != nil {
			ready = q.ticket.Granted()
			match = matchWatch{}
		} else if why := match.lost(m, *j); why != "" {
			if !j.Placed {
				m.finish(j, nil, StateFailed, ReasonNoCompatibleGPU, "no compatible GPU: "+why)
				return nil
			}
			// The machine with its files was changed; another may do.
			if j.Node == "" {
				m.shareFiles(j)
			}
			j.Placed = false
			match = matchWatch{}
			m.event(j, "cannot run where it ran before: "+why)
			continue
		}
		select {
		case <-moves:
			continue
		case <-ready:
		case <-missed:
		case <-cancel:
		case <-m.ctx.Done():
		}
		waiting = false
	}
	t := q.ticket
	switch {
	case m.ctx.Err() != nil:
		return nil
	case cancelled(cancel):
		m.finish(j, t, StateCancelled, ReasonCancelled, "cancelled while queued")
		return nil
	case t == nil || !granted(t):
		m.finish(j, t, StateFailed, ReasonMaxWaitExceeded,
			fmt.Sprintf("not started within max_wait (%ds) and on_miss is %q", j.Spec.MaxWait, OnMissFail))
		return nil
	}
	if j.Node != "" && j.Node != q.node {
		m.dropRemote(j) // lost while the job waited to run there again
	}
	j.Node = q.node
	return t
}

// run starts the container of a granted, queued job (unless it is already
// running) and waits for it to end. It reports false when the manager shuts
// down.
func (m *Manager) run(j *Job, t types.Ticket, cancel <-chan struct{}) (attemptEnd, bool) {
	if j.State == StateRunning {
		return m.await(j, t, cancel)
	}
	// A container left over from a crash between start and persisting the
	// running state is replaced.
	name := containerName(j.ID)
	if ok, err := m.exec.Exists(m.ctx, name); err == nil && ok {
		if err := m.exec.Remove(m.ctx, name); err != nil {
			return attemptEnd{state: StateFailed, code: ReasonStart, reason: "remove stale container: " + err.Error()}, true
		}
	}
	spec, err := m.runSpec(*j)
	if err != nil {
		return attemptEnd{state: StateFailed, code: ReasonStart, reason: err.Error()}, true
	}
	cid, err := m.exec.Start(m.ctx, spec)
	if err != nil {
		if m.ctx.Err() != nil {
			return attemptEnd{}, false
		}
		return attemptEnd{state: StateFailed, code: ReasonStart, reason: "start: " + err.Error()}, true
	}
	now := time.Now().UTC()
	j.ContainerID = cid
	j.StartedAt = now
	j.Deadline = now.Add(time.Duration(j.Spec.Time.MaxS) * time.Second)
	j.ReadyAt = time.Time{}
	j.Endpoints = nil
	j.State = StateRunning
	m.event(j, startedMessage(*j))
	return m.await(j, t, cancel)
}

func startedMessage(j Job) string {
	if j.Attempt > 1 {
		return fmt.Sprintf("container started (attempt %d)", j.Attempt)
	}
	return "container started"
}

// jobEnv is the environment of j's current attempt.
func jobEnv(j Job) map[string]string {
	env := make(map[string]string, len(j.Spec.Env)+4)
	for k, v := range j.Spec.Env {
		env[k] = v
	}
	env["TURNSTILE_JOB_ID"] = j.ID
	env["TURNSTILE_MAX_S"] = strconv.Itoa(j.Spec.Time.MaxS)
	env["TURNSTILE_ATTEMPT"] = strconv.Itoa(j.Attempt)
	if d := j.Spec.Preemption.CheckpointDir; d != "" {
		env["TURNSTILE_CHECKPOINT_DIR"] = d
	}
	return env
}

// runSpec builds the container for j and creates its artifact and checkpoint
// directories (kept across attempts).
func (m *Manager) runSpec(j Job) (node.RunSpec, error) {
	labels := map[string]string{node.LabelJobID: j.ID}
	for k, v := range j.Spec.Labels {
		if k != node.LabelJobID {
			labels[k] = v
		}
	}
	var publish []int
	for _, p := range j.Spec.Ports {
		publish = append(publish, p.Container)
	}
	var mounts []node.Mount
	for _, o := range j.Spec.Outputs {
		dir := filepath.Join(m.ArtifactsDir(j.ID), o.Name())
		if err := node.WritableDir(dir); err != nil {
			return node.RunSpec{}, fmt.Errorf("create artifact dir: %w", err)
		}
		mounts = append(mounts, node.Mount{Host: dir, Container: o.Container})
	}
	if ctr := j.Spec.Preemption.CheckpointDir; ctr != "" {
		dir := m.CheckpointDir(j.ID)
		if err := node.WritableDir(dir); err != nil {
			return node.RunSpec{}, fmt.Errorf("create checkpoint dir: %w", err)
		}
		mounts = append(mounts, node.Mount{Host: dir, Container: ctr})
	}
	for _, c := range j.Spec.Caches {
		cfg, ok := m.cfg.Caches[c.Name]
		if !ok {
			return node.RunSpec{}, fmt.Errorf("cache %q is no longer configured on this node", c.Name)
		}
		mounts = append(mounts, node.Mount{Host: cfg.Path, Container: c.Container, ReadOnly: c.ReadOnly || cfg.ReadOnly})
	}
	for _, in := range j.Spec.Inputs {
		if _, ok := m.cfg.Blobs.Size(in.Src); !ok {
			return node.RunSpec{}, fmt.Errorf("input %s is gone from the server", in.Src) // docker would mount a new directory
		}
		mounts = append(mounts, node.Mount{Host: m.cfg.Blobs.Path(in.Src), Container: in.Container, ReadOnly: true})
	}
	return node.RunSpec{
		Name:     containerName(j.ID),
		Image:    j.ImageRef,
		Command:  j.Spec.Command,
		Env:      jobEnv(j),
		Labels:   labels,
		Mounts:   mounts,
		CPUs:     j.Spec.Resources.CPU,
		MemoryMB: j.Spec.Resources.MemMB,
		Devices:  m.cfg.Devices,
		Publish:  publish,
	}, nil
}

type waitResult struct {
	code int
	err  error
}

// await waits for the running container to exit, stopping it at its deadline,
// on cancel, when it exceeds its VRAM limit, when the queue revokes its GPU,
// or when a service has been idle for time.max_idle_s, then keeps its logs and
// removes it. Meanwhile it forwards the job's ports once they are ready. It
// reports false when the manager shuts down; the container is then left
// running.
func (m *Manager) await(j *Job, t types.Ticket, cancel <-chan struct{}) (attemptEnd, bool) {
	name := containerName(j.ID)
	var revoke <-chan struct{}
	if t != nil && (j.Spec.Preemption.Mode != PreemptNone || j.Model != nil) {
		revoke = t.RevokeRequested()
	}
	if ok, err := m.exec.Exists(m.ctx, name); err != nil {
		if m.ctx.Err() != nil {
			return attemptEnd{}, false
		}
		return attemptEnd{state: StateFailed, code: ReasonRuntime, reason: "inspect container: " + err.Error()}, true
	} else if !ok {
		return attemptEnd{state: StateFailed, code: ReasonRuntime, reason: "container disappeared while turnstile was not watching it"}, true
	}

	waitCh := make(chan waitResult, 1)
	go func() {
		code, err := m.exec.Wait(m.ctx, name)
		waitCh <- waitResult{code, err}
	}()
	deadline := time.NewTimer(time.Until(j.Deadline))
	defer deadline.Stop()
	w := m.watch(j)
	var over <-chan struct{}
	if w != nil {
		over = w.over
	}
	var ready <-chan portsReady
	var idle <-chan struct{}
	if len(j.Spec.Ports) > 0 {
		p := m.startPorts(*j, m.localPorts(*j))
		defer p.close()
		ready, idle = p.ready, p.idle
	}

	// Every case but ready ends the attempt and sets end.
	var end attemptEnd
	var res waitResult
	for end == (attemptEnd{}) {
		select {
		case r := <-ready:
			if r.err != nil {
				end = attemptEnd{state: StateFailed, code: ReasonRuntime, reason: r.err.Error()}
				res = m.stopAndWait(name, m.cfg.StopGrace, waitCh)
				break
			}
			ready = nil
			m.ready(j, r.endpoints)
		case <-idle:
			end = idleEnd(*j)
			res = m.stopAndWait(name, m.cfg.StopGrace, waitCh)
		case res = <-waitCh:
			switch {
			case res.err != nil:
				end = attemptEnd{state: StateFailed, code: ReasonRuntime, reason: "wait: " + res.err.Error()}
			default:
				end = exitedEnd(res.code)
			}
		case <-deadline.C:
			end = attemptEnd{state: StateTimedOut, code: ReasonMaxS, reason: fmt.Sprintf("stopped at max_s (%ds)", j.Spec.Time.MaxS)}
			res = m.stopAndWait(name, m.cfg.StopGrace, waitCh)
		case <-cancel:
			end = attemptEnd{state: StateCancelled, code: ReasonCancelled, reason: "cancelled while running"}
			res = m.stopAndWait(name, m.cfg.StopGrace, waitCh)
		case <-revoke:
			if j.Model != nil {
				end = evictedEnd
				res = m.stopAndWait(name, m.cfg.StopGrace, waitCh)
				break
			}
			end = preemptedEnd
			res = m.stopAndWait(name, preemptGrace(*j), waitCh)
		case <-over:
			// Other tenants share the GPU: no grace period.
			end = attemptEnd{state: StateFailed, code: ReasonVRAMExceeded}
			res = m.stopAndWait(name, 0, waitCh)
		case <-m.ctx.Done():
			m.unwatch(j)
			return attemptEnd{}, false
		}
	}
	if end.code == ReasonVRAMExceeded {
		m.mu.Lock()
		used := w.used
		m.mu.Unlock()
		end.reason = m.overVRAM(*j, used)
	}
	m.unwatch(j)
	if m.ctx.Err() != nil {
		return attemptEnd{}, false
	}
	j.Endpoints = nil
	if res.err == nil {
		c := res.code
		j.ExitCode = &c
	}
	m.cleanup(j)
	return end, true
}

// preemptedEnd is the end of an attempt that the queue revoked.
var preemptedEnd = attemptEnd{preempted: true, reason: "preempted by higher-priority work"}

// evictedEnd is the end of a model job that the queue revoked, which it does
// only while the job serves no request.
var evictedEnd = attemptEnd{state: StateSucceeded, code: ReasonEvicted,
	reason: "evicted: idle while another waiter needed the GPU"}

func exitedEnd(code int) attemptEnd {
	end := attemptEnd{state: StateFailed, code: ReasonExited, reason: "exited " + strconv.Itoa(code)}
	if code == 0 {
		end.state = StateSucceeded
	}
	return end
}

// preemptGrace is the SIGTERM-to-SIGKILL grace when j is preempted.
func preemptGrace(j Job) time.Duration {
	if j.Spec.Preemption.Mode == PreemptKill {
		return 0
	}
	return time.Duration(j.Spec.Preemption.GraceS) * time.Second
}

// overVRAM is the reason of a job killed for using used MiB of GPU memory.
func (m *Manager) overVRAM(j Job, used int) string {
	msg := fmt.Sprintf("killed: used %d MiB of GPU memory, over its limit of %d MiB (resources.vram_mb)", used, j.Spec.Resources.VRAMMB)
	if m.cfg.VRAMToleranceMB > 0 {
		msg += fmt.Sprintf(" + %d MiB tolerance", m.cfg.VRAMToleranceMB)
	}
	return msg
}

// learn records a succeeded job's peak VRAM and runtime for its image. ran is
// how long its container ran, 0 if only the job's times tell.
func (m *Manager) learn(j Job, ran time.Duration) {
	if j.StartedAt.IsZero() || j.Spec.Kind == KindService {
		return
	}
	if ran == 0 {
		ran = j.FinishedAt.Sub(j.StartedAt)
	}
	if err := m.store.RecordRun(j.Spec.Image, j.FinishedAt, j.PeakVRAMMB, ran); err != nil {
		m.log.Warn("record image stats", "id", j.ID, "image", j.Spec.Image, "err", err)
	}
}

func (m *Manager) stopAndWait(name string, grace time.Duration, waitCh <-chan waitResult) waitResult {
	if err := m.exec.Stop(m.ctx, name, grace); err != nil {
		m.log.Warn("stop container", "container", name, "err", err)
	}
	return <-waitCh
}

// watch starts tracking j's container in the VRAM monitor. It returns nil
// when VRAM tracking is off.
func (m *Manager) watch(j *Job) *vramWatch {
	if m.cfg.VRAM == nil || j.ContainerID == "" {
		return nil
	}
	w := &vramWatch{peak: j.PeakVRAMMB, over: make(chan struct{})}
	if j.Spec.Resources.VRAMMB > 0 {
		w.limit = j.Spec.Resources.VRAMMB + m.cfg.VRAMToleranceMB
	}
	m.mu.Lock()
	m.watches[j.ContainerID] = w
	m.mu.Unlock()
	return w
}

// unwatch stops tracking j's container and records its peak VRAM in j.
func (m *Manager) unwatch(j *Job) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if w := m.watches[j.ContainerID]; w != nil {
		j.PeakVRAMMB = max(j.PeakVRAMMB, w.peak)
		delete(m.watches, j.ContainerID)
	}
}

// monitorVRAM samples GPU memory per container while any job runs, keeps
// each job's peak, and flags jobs over their limit for await to kill.
func (m *Manager) monitorVRAM() {
	defer m.wg.Done()
	tick := time.NewTicker(m.cfg.VRAMInterval)
	defer tick.Stop()
	var lastErr string
	for {
		select {
		case <-tick.C:
		case <-m.ctx.Done():
			return
		}
		m.mu.Lock()
		n := len(m.watches)
		m.mu.Unlock()
		if n == 0 {
			continue
		}
		ctx, done := context.WithTimeout(m.ctx, 10*time.Second)
		usage, err := m.cfg.VRAM.ContainerVRAM(ctx)
		done()
		if err != nil {
			// Logged once per distinct failure; enforcement is off meanwhile.
			if err.Error() != lastErr && m.ctx.Err() == nil {
				m.log.Warn("sample job VRAM; limits not enforced until it recovers", "err", err)
			}
			lastErr = err.Error()
			continue
		}
		if lastErr != "" {
			m.log.Info("sampling job VRAM again")
			lastErr = ""
		}
		m.mu.Lock()
		for id, w := range m.watches {
			used := usage[id]
			w.peak = max(w.peak, used)
			if w.limit > 0 && used > w.limit && w.used == 0 {
				w.used = used
				close(w.over)
			}
		}
		m.mu.Unlock()
	}
}

// cleanup appends the container's logs to the job's log file and removes it.
func (m *Manager) cleanup(j *Job) {
	name := containerName(j.ID)
	if err := m.appendLogs(*j, func(w io.Writer) error { return m.exec.Logs(m.ctx, name, false, w) }); err != nil {
		m.log.Warn("save job logs", "id", j.ID, "err", err)
	}
	if err := m.exec.Remove(m.ctx, name); err != nil {
		m.log.Warn("remove container", "id", j.ID, "err", err)
	}
}

// appendLogs appends this attempt's logs, which write produces, to logs.txt,
// after an attempt header when the job may run more than once.
func (m *Manager) appendLogs(j Job, write func(io.Writer) error) error {
	if err := os.MkdirAll(m.JobDir(j.ID), 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(m.LogPath(j.ID), os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if j.mayRerun() {
		_, err = fmt.Fprint(f, attemptHeader(j.Attempt))
	}
	if err == nil {
		err = write(f)
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	return err
}

// attemptHeader separates attempts in logs.txt.
func attemptHeader(attempt int) string { return fmt.Sprintf("--- attempt %d ---\n", attempt) }
