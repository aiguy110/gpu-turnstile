// Package queue implements the concrete GPU Scheduler and Ticket described by
// the frozen contract in internal/types (see types.go and doc.go).
//
// A single owner goroutine (run) serializes ALL mutable state. Every public
// method funnels a closure onto the cmds channel; the owner goroutine executes
// closures one at a time, so no state is ever touched concurrently. Time is
// injectable (the now function and tickInterval fields) so tests can drive the
// grace/heartbeat/preemption logic deterministically without sleeping.
package queue

import (
	"context"
	"io"
	"log/slog"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// ticket is the concrete implementation of types.Ticket. All fields other than
// the channels and sched pointer are read/written ONLY inside the owner
// goroutine, so they need no locking.
type ticket struct {
	sched *scheduler

	// immutable identity
	id       string
	name     string
	priority types.Priority
	kind     types.Kind
	model    types.Model
	alias    types.Model
	ctx      int
	est      int
	startBy  time.Time
	vram     int
	// preemptible holders may be asked to yield: every lease, and jobs that
	// opted in with AcquireSpec.Preemptible.
	preemptible bool
	// slots and ctxPool are a model job's request budget (AcquireSpec).
	slots   int
	ctxPool int

	// owner-goroutine-only mutable state
	spare           bool // AcquireSpec.Spare, until a request waits for it
	seq             uint64
	state           types.TicketState
	enqueuedAt      time.Time
	grantedAt       time.Time
	lastHeartbeat   time.Time
	revokeRequested bool
	preemptDeadline time.Time
	backfilled      bool
	// A model job holder's warm state: tier is the priority of its latest
	// LLM users, lastUse when one was last granted at tier or finished.
	tier    types.Priority
	lastUse time.Time

	// closed exactly once by the owner goroutine
	granted chan struct{}
	revoke  chan struct{}
}

func (t *ticket) Granted() <-chan struct{}         { return t.granted }
func (t *ticket) RevokeRequested() <-chan struct{} { return t.revoke }

func (t *ticket) Release() {
	t.sched.do(func() {
		t.sched.releaseTicket(t)
		t.sched.reconcile()
	})
}

func (t *ticket) Heartbeat() (revokeRequested bool) {
	if !t.sched.do(func() {
		if t.state != types.StateReleased {
			t.lastHeartbeat = t.sched.now()
		}
		revokeRequested = t.revokeRequested
	}) {
		// scheduler already shut down
		return false
	}
	return revokeRequested
}

func (t *ticket) Status() types.TicketStatus {
	var st types.TicketStatus
	if !t.sched.do(func() { st = t.sched.statusOf(t) }) {
		st = t.baseStatus()
	}
	return st
}

func (t *ticket) baseStatus() types.TicketStatus {
	return types.TicketStatus{
		ID:              t.id,
		Name:            t.name,
		Priority:        t.priority,
		Kind:            t.kind,
		Model:           t.model,
		Alias:           t.alias,
		State:           t.state,
		RevokeRequested: t.revokeRequested,
		EstSeconds:      t.est,
		CtxTokens:       t.ctx,
		VRAMMB:          t.vram,
		Preemptible:     t.preemptible,
		Backfilled:      t.backfilled,
		EnqueuedAt:      t.enqueuedAt,
		GrantedAt:       t.grantedAt,
		StartBy:         t.startBy,
	}
}

// scheduler is the concrete types.Scheduler.
type scheduler struct {
	cfg types.SchedulerConfig
	log *slog.Logger

	// injectable time (defaults set in newScheduler; overridden in tests)
	now          func() time.Time
	tickInterval time.Duration

	cmds chan func()
	quit chan struct{}
	done chan struct{}
	stop sync.Once

	// vramKick wakes the VRAM sampler when a packable job arrives.
	vramKick chan struct{}

	// owner-goroutine-only state
	// holders is empty (GPU idle), one lease or exclusive job (an exclusive
	// model job with its LLM requests), or any mix of packable jobs (model
	// jobs among them) and LLM requests for those model jobs' models.
	holders       []*ticket
	pending       []*ticket
	seq           uint64
	deferredID    string // id of the waiter we last logged a grace-deferral for
	budgetDeferID string // id of the waiter we last logged a budget/slot deferral for
	history       []types.HoldRecord
	sink          func(types.HoldRecord)
	hlog          *historyLog

	// Packing state. vramGen counts changes to what is resident on the GPU
	// outside packed containers: leases and exclusive jobs coming and going, and
	// packed jobs going.
	// A sample is valid only while vramTok == vramGen.
	vramGen      uint64
	vramTok      uint64
	vramTotal    int // 0 = no sample yet
	vramResident int
	vramAt       time.Time // when the sample was taken
	vramFailing  bool
	vramAsked    bool // canStart needs a sample
}

// vramMaxAge is how long a sample may be used at least. Programs that the
// scheduler does not know come and go.
const vramMaxAge = 10 * time.Second

const historyRetention = 7 * 24 * time.Hour

// New constructs the scheduler and starts its owner goroutine. Signature is
// fixed by internal/types/doc.go.
func New(cfg types.SchedulerConfig, log *slog.Logger) types.Scheduler {
	s := newScheduler(cfg, log)
	if cfg.HistoryPath != "" {
		hlog, seed, err := openHistoryLog(cfg.HistoryPath, historyRetention, s.now())
		if err != nil {
			s.log.Warn("history log disabled", "path", cfg.HistoryPath, "err", err)
		} else {
			s.history = seed
			s.hlog = hlog
			s.sink = hlog.append
		}
	}
	s.start()
	return s
}

// newScheduler builds an unstarted scheduler. Tests use this so they can swap
// the clock (now) and disable the internal ticker (tickInterval=0) before
// calling start.
func newScheduler(cfg types.SchedulerConfig, log *slog.Logger) *scheduler {
	if log == nil {
		log = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return &scheduler{
		cfg:          cfg,
		log:          log,
		now:          time.Now,
		tickInterval: 250 * time.Millisecond,
		cmds:         make(chan func()),
		quit:         make(chan struct{}),
		done:         make(chan struct{}),
		vramKick:     make(chan struct{}, 1),
	}
}

func (s *scheduler) start() {
	go s.run()
	// Tests (tickInterval 0) drive sampleVRAM themselves.
	if s.cfg.GPU != nil && s.tickInterval > 0 {
		go s.vramLoop()
	}
}

// vramLoop samples GPU memory while a packable job waits: on every poll
// interval, and straight away when one arrives.
func (s *scheduler) vramLoop() {
	poll := s.cfg.VRAMPoll
	if poll <= 0 {
		poll = 2 * time.Second
	}
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		select {
		case <-s.quit:
			return
		case <-t.C:
		case <-s.vramKick:
		}
		if !s.sampleVRAM() {
			return
		}
	}
}

// sampleVRAM takes one sample if a packable job is waiting for holders or
// canStart asked for one, outside the owner goroutine (nvidia-smi is slow), and
// hands it back tagged with the vramGen it started under. An idle GPU is left
// alone, so that it can suspend. Returns false once the scheduler has shut down.
func (s *scheduler) sampleVRAM() bool {
	var tok uint64
	var want bool
	if !s.do(func() {
		tok = s.vramGen
		want = len(s.holders) > 0 && (s.vramAsked || slices.ContainsFunc(s.pending, s.packable))
		s.vramAsked = false
	}) {
		return false
	}
	if !want {
		return true
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	m, err := s.cfg.GPU.GPUMemory(ctx)
	cancel()
	return s.do(func() {
		s.observeVRAM(tok, m, err)
		s.reconcile()
	})
}

func (s *scheduler) observeVRAM(tok uint64, m types.GPUMemory, err error) {
	if err != nil {
		if !s.vramFailing {
			s.log.Warn("VRAM sample failed; packable jobs will run alone", "err", err)
		}
		s.vramFailing = true
		return
	}
	s.vramFailing = false
	if tok != s.vramGen {
		return // the GPU changed while sampling
	}
	s.vramTok = tok
	s.vramAt = s.now()
	s.vramTotal = m.TotalMB
	s.vramResident = m.UsedMB - m.ContainerMB
}

// packable reports whether t may share the GPU: a job with a VRAM limit, when
// GPU memory can be sampled.
func (s *scheduler) packable(t *ticket) bool {
	return s.cfg.GPU != nil && t.kind == types.KindJob && t.vram > 0
}

// isModelJob reports whether t is a job serving an LLM model.
func isModelJob(t *ticket) bool { return t.kind == types.KindJob && t.model != "" }

// server returns the model job holder serving model that LLM requests may
// still join (it is not being evicted), or nil.
func (s *scheduler) server(model types.Model) *ticket {
	for _, h := range s.holders {
		if isModelJob(h) && h.model == model && !h.revokeRequested {
			return h
		}
	}
	return nil
}

// llmsOf counts the LLM requests for model in ts.
func llmsOf(ts []*ticket, model types.Model) int {
	n := 0
	for _, t := range ts {
		if t.kind == types.KindLLM && t.model == model {
			n++
		}
	}
	return n
}

// pendingModelJob returns the queued model job for model, or nil.
func (s *scheduler) pendingModelJob(model types.Model) *ticket {
	for _, t := range s.pending {
		if isModelJob(t) && t.model == model {
			return t
		}
	}
	return nil
}

// eligible reports whether waiter t can be the front: an LLM request whose
// model has no model job holding or queued (it is still being submitted, or
// pulling its image) must not hold up the queue, and neither may a spare
// model job (admitSpare).
func (s *scheduler) eligible(t *ticket) bool {
	if t.spare {
		return false
	}
	return t.kind != types.KindLLM || s.server(t.model) != nil || s.pendingModelJob(t.model) != nil
}

// front returns the first eligible waiter in order, or nil.
func (s *scheduler) front(order []*ticket) *ticket {
	for _, t := range order {
		if s.eligible(t) {
			return t
		}
	}
	return nil
}

// inherit lets a queued model job start as early as the most urgent LLM
// request waiting for it: it takes the earliest start-by and the highest
// priority among them, and the earliest sequence to break exact ties. A
// spare job is an ordinary one from then on. Called when either is enqueued.
func (s *scheduler) inherit(t *ticket) {
	j := t
	if t.kind == types.KindLLM {
		j = s.pendingModelJob(t.model)
	}
	if j == nil || !isModelJob(j) {
		return
	}
	for _, l := range s.pending {
		if l.kind != types.KindLLM || l.model != j.model {
			continue
		}
		j.spare = false
		if l.startBy.Before(j.startBy) {
			j.startBy = l.startBy
		}
		j.priority = max(j.priority, l.priority)
		j.seq = min(j.seq, l.seq)
	}
}

// changedVRAM invalidates the current VRAM sample.
func (s *scheduler) changedVRAM() { s.vramGen++ }

// currentBudget is vramBudget while its sample is recent enough to act on.
func (s *scheduler) currentBudget() (types.VRAMStatus, bool) {
	if s.now().Sub(s.vramAt) > max(vramMaxAge, 3*s.cfg.VRAMPoll) {
		return types.VRAMStatus{}, false
	}
	return s.vramBudget()
}

// vramBudget returns the packing budget, or false when there is no valid
// sample or a holder has the GPU to itself.
func (s *scheduler) vramBudget() (types.VRAMStatus, bool) {
	if s.vramTotal == 0 || s.vramTok != s.vramGen {
		return types.VRAMStatus{}, false
	}
	b := types.VRAMStatus{TotalMB: s.vramTotal, ResidentMB: s.vramResident, ReserveMB: s.cfg.VRAMReserveMB}
	for _, h := range s.holders {
		switch {
		case s.packable(h):
			b.PackedMB += h.vram
		case h.kind == types.KindLLM:
			// its memory is its model job's
		default:
			return types.VRAMStatus{}, false
		}
	}
	b.FreeMB = b.TotalMB - b.ReserveMB - b.ResidentMB - b.PackedMB
	return b, true
}

// fitsVRAM reports whether t is a packable job that fits in free VRAM now.
// Side-effect free.
func (s *scheduler) fitsVRAM(t *ticket) bool {
	if !s.packable(t) {
		return false
	}
	b, ok := s.currentBudget()
	return ok && b.FreeMB >= t.vram
}

// logVRAMDefer logs once per waiter that a packable job does not fit the
// current VRAM budget. No-op when it fits or there is no valid budget.
func (s *scheduler) logVRAMDefer(front *ticket) {
	if !s.packable(front) || s.budgetDeferID == front.id {
		return
	}
	b, ok := s.currentBudget()
	if !ok || b.FreeMB >= front.vram {
		return
	}
	s.budgetDeferID = front.id
	s.log.Info("deferring: VRAM budget", "waiter", front.id, "waiter_name", front.name,
		"vram_mb", front.vram, "free_mb", b.FreeMB, "resident_mb", b.ResidentMB, "packed_mb", b.PackedMB)
}

func (s *scheduler) run() {
	defer close(s.done)

	var tickC <-chan time.Time
	if s.tickInterval > 0 {
		t := time.NewTicker(s.tickInterval)
		defer t.Stop()
		tickC = t.C
	}

	for {
		select {
		case cmd := <-s.cmds:
			cmd()
		case <-tickC:
			s.reconcile()
		case <-s.quit:
			s.shutdownRelease()
			return
		}
	}
}

// do runs fn inside the owner goroutine and blocks until it completes. Returns
// false if the scheduler has shut down (fn is not run).
func (s *scheduler) do(fn func()) bool {
	done := make(chan struct{})
	select {
	case s.cmds <- func() { fn(); close(done) }:
		<-done
		return true
	case <-s.done:
		return false
	}
}

// poke forces a reconcile inside the owner goroutine. Used by the ticker path
// and by tests after advancing the clock.
func (s *scheduler) poke() { s.do(func() { s.reconcile() }) }

// ---- types.Scheduler ----

// ticketFor builds an unenqueued ticket for spec, without its channels.
func (s *scheduler) ticketFor(spec types.AcquireSpec) *ticket {
	return &ticket{
		sched:       s,
		id:          spec.ID,
		name:        spec.Name,
		priority:    spec.Priority,
		kind:        spec.Kind,
		model:       spec.Model,
		alias:       spec.Alias,
		ctx:         spec.CtxTokens,
		est:         spec.EstSeconds,
		startBy:     spec.StartBy,
		vram:        spec.VRAMMB,
		preemptible: spec.Kind == types.KindLease || spec.Kind == types.KindJob && spec.Preemptible && spec.Model == "",
		slots:       spec.Slots,
		ctxPool:     spec.CtxPool,
		spare:       spec.Spare,
		state:       types.StateReleased,
	}
}

// stamp gives t the sequence number, enqueue time and default start-by it
// gets when enqueued at now. Owner goroutine only.
func (s *scheduler) stamp(t *ticket, seq uint64, now time.Time) {
	t.seq = seq
	t.enqueuedAt = now
	t.lastHeartbeat = now
	if t.startBy.IsZero() {
		t.startBy = now.Add(s.cfg.DefaultMaxWait)
	}
}

func (s *scheduler) Acquire(spec types.AcquireSpec) types.Ticket {
	t := s.ticketFor(spec) // state released until enqueued below
	t.granted = make(chan struct{})
	t.revoke = make(chan struct{})
	s.do(func() {
		now := s.now()
		s.seq++
		s.stamp(t, s.seq, now)
		if spec.Adopted {
			s.grant(t, now)
			return
		}
		t.state = types.StateQueued
		s.pending = append(s.pending, t)
		s.inherit(t)
		if s.packable(t) {
			s.kickVRAM()
		}
		s.log.Info("enqueued", "id", t.id, "name", t.name, "kind", t.kind,
			"priority", t.priority, "model", t.model, "alias", t.alias, "ctx_tokens", t.ctx,
			"start_by_in", t.startBy.Sub(now).Round(time.Second).String())
		s.reconcile()
	})
	return t
}

// kickVRAM has the VRAM sampler look for work now.
func (s *scheduler) kickVRAM() {
	select {
	case s.vramKick <- struct{}{}:
	default:
	}
}

func (s *scheduler) Snapshot() types.QueueSnapshot {
	var snap types.QueueSnapshot
	if !s.do(func() {
		snap.UpdatedAt = s.now()
		if b, ok := s.vramBudget(); ok {
			snap.VRAM = &b
		}
		for _, h := range s.holders {
			snap.Holders = append(snap.Holders, s.statusOf(h))
		}
		if len(snap.Holders) > 0 {
			h := snap.Holders[0]
			snap.Holder = &h
		}
		order := s.serviceOrder()
		est := s.estStarts(order)
		for i, t := range order {
			st := t.baseStatus()
			st.Position = i
			if len(s.holders) > 0 {
				st.Position++
			}
			st.EstStartAt = est[i]
			snap.Pending = append(snap.Pending, st)
		}
	}) {
		snap.UpdatedAt = s.now()
	}
	return snap
}

func (s *scheduler) EstimateStart(spec types.AcquireSpec) (at time.Time, known bool) {
	if !s.do(func() { at, known = s.estimateStart(spec) }) {
		return s.now(), false
	}
	return at, known
}

// estimateStart places a hypothetical ticket for spec in service order and
// estimates its start like EstStartAt: now when it would be granted straight
// away (as the front waiter or as a backfill), else after the holders and the
// waiters ahead of it. known is false when that wait has no estimate.
// Mutates nothing and logs nothing.
func (s *scheduler) estimateStart(spec types.AcquireSpec) (at time.Time, known bool) {
	now := s.now()
	t := s.ticketFor(spec)
	s.stamp(t, s.seq+1, now)
	if t.spare {
		return now, s.front(s.pending) == nil && (s.admissible(t, now) || s.awaitingSample(t))
	}
	order := append(slices.Clone(s.pending), t)
	sortService(order, now)
	i := slices.Index(order, t)
	front := s.front(order)
	if front == t {
		if s.admissible(t, now) {
			return now, true
		}
	} else if front != nil && !s.admissible(front, now) && s.backfillable(t, now, s.frontStart(front, now)) {
		return now, true
	}
	at = s.estStarts(order)[i]
	return at, at.After(now) || front == nil || !s.awaitingHolders(front, now)
}

func (s *scheduler) CanStart(spec types.AcquireSpec, rivals ...types.AcquireSpec) (start types.Start) {
	s.do(func() { start = s.canStart(spec, rivals) })
	return start
}

func (s *scheduler) canStart(spec types.AcquireSpec, rivals []types.AcquireSpec) types.Start {
	now := s.now()
	order := slices.Clone(s.pending)
	queued := func(id string) int { return slices.IndexFunc(s.pending, func(p *ticket) bool { return p.id == id }) }
	var t *ticket
	if i := queued(spec.ID); i >= 0 {
		t = s.pending[i]
	} else {
		t = s.ticketFor(spec)
		s.stamp(t, s.seq+1, now)
		order = append(order, t)
	}
	for _, r := range rivals {
		if queued(r.ID) < 0 {
			rival := s.ticketFor(r)
			// t wins a tie, or two jobs would each wait for the other to start.
			s.stamp(rival, s.seq+2, now)
			order = append(order, rival)
		}
	}
	sortService(order, now)
	front := s.front(order)
	switch {
	case front != nil && front != t:
		if t.spare || s.admissible(front, now) || !s.endsBy(t, now, s.frontStart(front, now)) {
			return types.StartLater
		}
		if s.fitsVRAM(t) {
			return types.StartNow // as a backfill
		}
		return s.askSample(t)
	case s.admissible(t, now):
		return types.StartNow
	case s.askSample(t) == types.StartUnknown:
		return types.StartUnknown
	}
	if _, _, why := s.verdict(t, now); why != "" || t.spare {
		return types.StartLater
	}
	return types.StartEvicts
}

// askSample requests a VRAM sample if t needs one to be judged. It returns
// StartUnknown when that can be expected to work.
func (s *scheduler) askSample(t *ticket) types.Start {
	if !s.lacksSample(t) {
		return types.StartLater
	}
	s.vramAsked = true
	if s.vramFailing {
		return types.StartLater // tried again at the next poll
	}
	s.kickVRAM()
	return types.StartUnknown
}

// awaitingHolders reports whether front can start only once holders end that
// nothing has asked to: not after an eviction, a yield under way or a VRAM
// sample, which take moments.
func (s *scheduler) awaitingHolders(front *ticket, now time.Time) bool {
	ok, evict, _ := s.verdict(front, now)
	return !ok && len(evict) == 0 && s.revoking() == 0 && !s.awaitingSample(front)
}

func (s *scheduler) Shutdown(ctx context.Context) error {
	s.stop.Do(func() { close(s.quit) })
	select {
	case <-s.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *scheduler) shutdownRelease() {
	for _, h := range s.holders {
		h.state = types.StateReleased
	}
	s.holders = nil
	for _, t := range s.pending {
		t.state = types.StateReleased
	}
	s.pending = nil
	if s.hlog != nil {
		_ = s.hlog.Close()
	}
}

// ---- owner-goroutine logic ----

// reconcile is the heart of the policy. It is safe to call after any event and
// on every tick; it is idempotent for a fixed clock value.
func (s *scheduler) reconcile() {
	now := s.now()
	s.reapDead(now)
	s.handlePreemption(now)
	s.tryAdmit(now)
	s.maybeIdleFloor(now)
}

func (s *scheduler) heartbeatTTL() time.Duration {
	return time.Duration(s.cfg.Lease.HeartbeatTimeoutSeconds) * time.Second
}

// reapDead releases leases (holder or queued) that have missed their heartbeat
// TTL. LLM tickets are never reaped this way.
func (s *scheduler) reapDead(now time.Time) {
	ttl := s.heartbeatTTL()
	if ttl <= 0 {
		return
	}
	if h := s.leaseHolder(); h != nil && now.Sub(h.lastHeartbeat) >= ttl {
		s.log.Info("reaping dead lease holder", "id", h.id)
		s.releaseTicket(h)
	}
	kept := s.pending[:0]
	for _, t := range s.pending {
		if t.kind == types.KindLease && now.Sub(t.lastHeartbeat) >= ttl {
			s.log.Info("reaping dead queued lease", "id", t.id)
			t.state = types.StateReleased
			continue
		}
		kept = append(kept, t)
	}
	s.pending = kept
}

// leaseHolder returns the lease holder, or nil when the GPU is idle or held by
// LLM requests. A lease always holds the GPU alone.
func (s *scheduler) leaseHolder() *ticket {
	if len(s.holders) == 1 && s.holders[0].kind == types.KindLease {
		return s.holders[0]
	}
	return nil
}

// handlePreemption cooperatively revokes the holders when the front waiter
// cannot be admitted now, would otherwise miss its start-by (it is due within
// the preemption grace) and has strictly higher priority than every holder.
// It applies only while every holder is preemptible (a lease, or a job that
// opted in): LLM requests and other jobs are never revoked, and while one
// holds the GPU nobody is. Only a lease is force-released, once the grace
// and its heartbeat TTL have both lapsed; a job manager releases its own
// ticket after stopping the container.
func (s *scheduler) handlePreemption(now time.Time) {
	if len(s.holders) == 0 {
		return
	}
	top := s.front(s.serviceOrder())
	if top == nil {
		return
	}
	// An idle model job the waiter may evict counts as preemptible: it is
	// evicted along with the others instead of keeping them all waiting.
	idle := s.evictable(top)
	for _, h := range s.holders {
		if slices.Contains(idle, h) && s.canEvict(top, h, now) {
			continue
		}
		if !h.preemptible || top.priority <= h.priority {
			return
		}
	}
	if ok, evict, _ := s.verdict(top, now); ok || len(evict) > 0 || s.awaitingSample(top) {
		return // it joins the holders (or may, once sampled), evicting at most idle model jobs
	}
	grace := time.Duration(s.cfg.Preemption.GraceSeconds) * time.Second
	due := !now.Before(top.startBy.Add(-grace))
	ttl := s.heartbeatTTL()
	for _, h := range slices.Clone(s.holders) {
		if !h.revokeRequested {
			if !due {
				continue // enough slack: let the holder finish on its own
			}
			if isModelJob(h) {
				s.evict(h, now, "preemption", top)
				continue
			}
			h.revokeRequested = true
			close(h.revoke)
			h.preemptDeadline = now.Add(grace)
			s.log.Info("revoke requested", "holder", h.id, "holder_kind", h.kind, "waiter", top.id)
		}
		// After the preemption grace elapses, proceed once the lease's
		// heartbeat TTL has also lapsed (it stopped heartbeating).
		if h.kind == types.KindLease && !now.Before(h.preemptDeadline) && ttl > 0 && now.Sub(h.lastHeartbeat) >= ttl {
			s.log.Info("forcing revoke after grace + heartbeat lapse", "holder", h.id)
			s.releaseTicket(h)
		}
	}
}

// tryAdmit grants the front waiter when possible: an LLM request within its
// model job's slot/context budget, a packable job that fits in free VRAM, or
// anything else on an idle GPU. When idle model jobs stand in the way it
// evicts them under the warm-grace policy and grants once they are gone. A
// later waiter never skips ahead of the front one, except as a backfill that
// is expected to finish before the front can start.
func (s *scheduler) tryAdmit(now time.Time) {
	for len(s.pending) > 0 {
		front := s.front(s.serviceOrder())
		if front == nil {
			s.admitSpare(now)
			return
		}
		ok, evict := s.plan(front, now)
		if ok {
			s.grant(front, now)
			continue
		}
		for _, h := range evict {
			reason := "grace-expired"
			if front.priority >= h.tier {
				reason = "equal-or-higher-priority-waiter"
			}
			s.evict(h, now, reason, front)
		}
		s.backfill(front, now)
		return
	}
}

// admitSpare grants the spare model jobs that fit beside the holders as they
// are. Called when no other waiter can use the GPU.
func (s *scheduler) admitSpare(now time.Time) {
	for _, t := range s.serviceOrder() {
		if t.spare && s.admissible(t, now) {
			s.grant(t, now)
		}
	}
}

// plan decides front, without side effects except logging once why it
// waits: ok when it can be granted now, else the idle model jobs to evict
// for it (possibly none: it waits for holders to finish, a VRAM sample, or
// the warm grace).
func (s *scheduler) plan(front *ticket, now time.Time) (ok bool, evict []*ticket) {
	ok, evict, why := s.verdict(front, now)
	switch why {
	case "", waitHolders:
	case waitGrace:
		s.logDefer(front, now)
	case waitVRAM:
		s.logVRAMDefer(front)
	default:
		s.logBudgetDefer(front, why)
	}
	return ok, evict
}

const (
	waitGrace   = "warm grace"
	waitVRAM    = "VRAM budget"
	waitHolders = "holders"
)

// verdict is plan without logging; why names what front waits for when it
// is a budget, the VRAM budget, the warm grace or, for a job or lease, holders
// that nothing has asked to go.
func (s *scheduler) verdict(front *ticket, now time.Time) (ok bool, evict []*ticket, why string) {
	if front.kind == types.KindLLM {
		ok, why := s.llmJoin(front)
		return ok, nil, why
	}
	if len(s.holders) == 0 {
		return true, nil, ""
	}
	if s.packable(front) {
		if s.fitsVRAM(front) {
			return true, nil, ""
		}
		if s.awaitingSample(front) {
			return false, nil, ""
		}
		if b, valid := s.currentBudget(); valid {
			evict, ok, graceBlocked := s.makeRoom(front, b.FreeMB, now)
			switch {
			case ok:
				return false, evict, ""
			case graceBlocked:
				return false, nil, waitGrace
			}
			return false, nil, waitVRAM
		}
	}
	// front needs the GPU alone (or the GPU's memory cannot be budgeted):
	// every holder must be an idle model job, each evictable now.
	idle := s.evictable(front)
	if len(idle)+s.revoking() < len(s.holders) {
		return false, nil, waitHolders
	}
	for _, h := range idle {
		if !s.canEvict(front, h, now) {
			return false, nil, waitGrace
		}
	}
	return false, idle, ""
}

// evictable returns the idle model job holders (no LLM request holding
// them, not already being evicted), least recently used first.
func (s *scheduler) evictable(front *ticket) []*ticket {
	var out []*ticket
	for _, h := range s.holders {
		if isModelJob(h) && !h.revokeRequested && h != front && llmsOf(s.holders, h.model) == 0 {
			out = append(out, h)
		}
	}
	slices.SortStableFunc(out, func(a, b *ticket) int { return a.lastUse.Compare(b.lastUse) })
	return out
}

// revoking counts holders already asked to yield.
func (s *scheduler) revoking() int {
	n := 0
	for _, h := range s.holders {
		if h.revokeRequested {
			n++
		}
	}
	return n
}

// makeRoom picks idle model jobs to evict, least recently used first, so
// packable front fits in free VRAM once they (and holders already being
// evicted) are gone. ok is false when that cannot make it fit now;
// graceBlocked then reports that it could once the warm grace allows.
func (s *scheduler) makeRoom(front *ticket, free int, now time.Time) (evict []*ticket, ok, graceBlocked bool) {
	for _, h := range s.holders {
		if h.revokeRequested && s.packable(h) {
			free += h.vram
		}
	}
	if free >= front.vram {
		return nil, true, false // enough is on its way out
	}
	all := free
	for _, h := range s.evictable(front) {
		if !s.packable(h) {
			continue
		}
		all += h.vram
		if !s.canEvict(front, h, now) || free >= front.vram {
			continue
		}
		evict = append(evict, h)
		free += h.vram
	}
	if free >= front.vram {
		return evict, true, false
	}
	return nil, false, all >= front.vram
}

// canEvict applies the warm-grace policy to model job h for waiter front.
// Only a STRICTLY LOWER priority waiter (P < h's tier) has to wait out the
// grace window that protects that tier's potential follow-up call, and only
// until its own start-by: keeping a model warm never makes a waiter late. A
// waiter at the same tier is that tier itself moving on: keeping the old
// model warm serves no one, so it evicts immediately.
func (s *scheduler) canEvict(front, h *ticket, now time.Time) bool {
	if front.priority >= h.tier || !now.Before(front.startBy) {
		return true
	}
	return now.Sub(h.lastUse) >= time.Duration(s.cfg.TTL.GraceSeconds)*time.Second
}

// evict asks idle model job h to stop; its job manager releases the ticket
// once the container is gone.
func (s *scheduler) evict(h *ticket, now time.Time, reason string, front *ticket) {
	h.revokeRequested = true
	close(h.revoke)
	attrs := []any{"id", h.id, "model", h.model, "tier", h.tier, "reason", reason,
		"idle", now.Sub(h.lastUse).Round(time.Second).String()}
	if front != nil {
		attrs = append(attrs, "waiter", front.id, "waiter_priority", front.priority)
	}
	s.log.Info("evicting model", attrs...)
}

// admissible reports, without side effects, whether t would be granted now
// if it were the front waiter.
func (s *scheduler) admissible(t *ticket, now time.Time) bool {
	ok, _, _ := s.verdict(t, now)
	return ok
}

// frontStart estimates when front can start: once every holder's est_seconds
// has elapsed (an unknown estimate counts as ending now) and, when it is held
// back to keep a model warm, once that grace is over.
func (s *scheduler) frontStart(front *ticket, now time.Time) time.Time {
	at := now
	for _, h := range s.holders {
		if end := h.grantedAt.Add(time.Duration(h.est) * time.Second); end.After(at) {
			at = end
		}
	}
	if front.kind != types.KindLLM {
		grace := time.Duration(s.cfg.TTL.GraceSeconds) * time.Second
		for _, h := range s.evictable(front) {
			if s.canEvict(front, h, now) {
				continue
			}
			if end := h.lastUse.Add(grace); end.Before(front.startBy) {
				at = maxTime(at, end)
			} else {
				at = maxTime(at, front.startBy)
			}
		}
	}
	return at
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// backfill grants later waiters ahead of the blocked front waiter when they
// cannot delay it: packable jobs that fit in free VRAM now (never evicting a
// model) and whose est_seconds end by front's estimated
// start, its reservation. Leases, LLM requests, exclusive jobs and jobs
// without an estimate are never backfilled.
func (s *scheduler) backfill(front *ticket, now time.Time) {
	reservation := s.frontStart(front, now)
	if !reservation.After(now) {
		return
	}
	for _, t := range s.serviceOrder() {
		if t == front || !s.backfillable(t, now, reservation) {
			continue
		}
		t.backfilled = true
		s.log.Info("backfilled", "id", t.id, "name", t.name, "ahead_of", front.id,
			"est_s", t.est, "vram_mb", t.vram,
			"reservation_in", reservation.Sub(now).Round(time.Second).String())
		s.grant(t, now)
	}
}

// backfillable reports whether t may start now ahead of a front waiter that
// is reserved to start at reservation. Fitting the VRAM budget accounts for
// every holder, including earlier backfills.
func (s *scheduler) backfillable(t *ticket, now, reservation time.Time) bool {
	return s.endsBy(t, now, reservation) && s.fitsVRAM(t)
}

// endsBy reports whether t is a packable job expected to end by reservation if
// it starts now.
func (s *scheduler) endsBy(t *ticket, now, reservation time.Time) bool {
	return s.packable(t) && t.est > 0 && !now.Add(time.Duration(t.est)*time.Second).After(reservation)
}

// llmJoin reports whether LLM request front may be granted now: a model job
// serving its model holds the GPU, no other holder has the GPU alone, the
// model has a free slot, and the in-flight context estimate plus its own
// fits the model's pool. why names the budget that blocked it, if any.
// Side-effect free.
func (s *scheduler) llmJoin(front *ticket) (ok bool, why string) {
	srv := s.server(front.model)
	if srv == nil {
		return false, ""
	}
	for _, h := range s.holders {
		if h.kind != types.KindLLM && h != srv && !s.packable(h) {
			return false, ""
		}
	}
	llms := llmsOf(s.holders, front.model)
	switch {
	case llms == 0:
		return true, ""
	case srv.slots <= 1:
		return false, "" // one request at a time
	case llms >= srv.slots:
		return false, "slots full"
	case srv.ctxPool > 0 && s.ctxInFlight(srv)+ctxOf(front, srv.ctxPool) > srv.ctxPool:
		return false, "context budget"
	}
	return true, ""
}

// ctxOf is a ticket's budgeted context; unknown (0) counts as the whole pool.
func ctxOf(t *ticket, pool int) int {
	if t.ctx <= 0 || t.ctx > pool {
		return pool
	}
	return t.ctx
}

// ctxInFlight is the context budgeted to the LLM requests on model job srv.
func (s *scheduler) ctxInFlight(srv *ticket) int {
	sum := 0
	for _, h := range s.holders {
		if h.kind == types.KindLLM && h.model == srv.model {
			sum += ctxOf(h, srv.ctxPool)
		}
	}
	return sum
}

// logBudgetDefer logs once per waiter why it cannot join the current holders.
func (s *scheduler) logBudgetDefer(front *ticket, reason string) {
	if s.budgetDeferID == front.id {
		return
	}
	s.budgetDeferID = front.id
	attrs := []any{"waiter", front.id, "waiter_name", front.name, "model", front.model, "holders", len(s.holders)}
	if srv := s.server(front.model); srv != nil {
		attrs = append(attrs, "slots", max(srv.slots, 1), "ctx_used", s.ctxInFlight(srv),
			"ctx_needed", ctxOf(front, srv.ctxPool), "ctx_pool", srv.ctxPool)
	}
	s.log.Info("deferring: "+reason, attrs...)
}

// awaitingSample reports whether packable t cannot be judged against a VRAM
// budget yet, but will be soon: lacksSample, and sampling works.
func (s *scheduler) awaitingSample(t *ticket) bool { return !s.vramFailing && s.lacksSample(t) }

// lacksSample reports whether only a current VRAM sample is missing to judge
// packable t against a budget: no holder has the GPU alone.
func (s *scheduler) lacksSample(t *ticket) bool {
	if !s.packable(t) {
		return false
	}
	if _, ok := s.currentBudget(); ok {
		return false
	}
	for _, h := range s.holders {
		if h.kind != types.KindLLM && !s.packable(h) {
			return false
		}
	}
	return true
}

// logDefer emits one line the first time we defer a given waiter, so a request
// that sits waiting has a visible reason (and an ETA) in the log rather than
// silently blocking. Throttled by deferredID to avoid spamming every tick.
func (s *scheduler) logDefer(front *ticket, now time.Time) {
	if s.deferredID == front.id {
		return
	}
	s.deferredID = front.id
	attrs := []any{"waiter", front.id, "waiter_name", front.name, "waiter_priority", front.priority}
	grace := time.Duration(s.cfg.TTL.GraceSeconds) * time.Second
	for _, h := range s.evictable(front) {
		if front.priority < h.tier {
			remaining := max(grace-now.Sub(h.lastUse), 0)
			attrs = append(attrs, "warm_model", h.model, "warm_tier", h.tier,
				"grace_remaining", remaining.Round(time.Second).String())
			break
		}
	}
	s.log.Info("deferring grant to keep model warm", attrs...)
}

// maybeIdleFloor evicts model jobs that no LLM request has used, or waits
// for, for ttl.idleFloorSeconds.
func (s *scheduler) maybeIdleFloor(now time.Time) {
	fl := time.Duration(s.cfg.TTL.IdleFloorSeconds) * time.Second
	if fl <= 0 {
		return
	}
	for _, h := range s.evictable(nil) {
		if now.Sub(h.lastUse) >= fl && llmsOf(s.pending, h.model) == 0 {
			s.evict(h, now, "idle-floor", nil)
		}
	}
}

func (s *scheduler) grant(t *ticket, now time.Time) {
	joining := len(s.holders) > 0
	s.removePending(t)
	t.state = types.StateGranted
	t.grantedAt = now
	t.lastHeartbeat = now
	switch {
	case t.kind == types.KindLLM:
		// A grant at or above the model's tier restarts its grace timer. The
		// first request on an idle model sets its tier; a joiner only raises
		// it, never below a request that is still running.
		srv := s.server(t.model)
		if t.priority >= srv.tier {
			srv.lastUse = now
		}
		if llmsOf(s.holders, t.model) == 0 || t.priority > srv.tier {
			srv.tier = t.priority
		}
	case isModelJob(t):
		t.tier, t.lastUse = t.priority, now
	}
	if t.kind != types.KindLLM && !s.packable(t) {
		s.changedVRAM()
	}
	s.holders = append(s.holders, t)
	if !t.backfilled {
		// the front moved on: log the next one's deferral afresh
		s.deferredID = ""
		s.budgetDeferID = ""
	}
	close(t.granted)
	msg := "granted"
	attrs := []any{"id", t.id, "name", t.name, "kind", t.kind,
		"priority", t.priority, "model", t.model,
		"waited", now.Sub(t.enqueuedAt).Round(time.Millisecond).String()}
	if t.alias != "" {
		attrs = append(attrs, "alias", t.alias)
	}
	if s.packable(t) {
		attrs = append(attrs, "vram_mb", t.vram)
	}
	if joining {
		msg = "joined"
		attrs = append(attrs, "holders", len(s.holders))
		if srv := s.server(t.model); t.kind == types.KindLLM && srv.ctxPool > 0 {
			attrs = append(attrs, "ctx_used", s.ctxInFlight(srv), "ctx_pool", srv.ctxPool)
		}
	}
	s.log.Info(msg, attrs...)
}

// releaseTicket is idempotent and removes the ticket whether queued or granted.
func (s *scheduler) releaseTicket(t *ticket) {
	if t.state == types.StateReleased {
		return
	}
	t.state = types.StateReleased
	for i, h := range s.holders {
		if h != t {
			continue
		}
		now := s.now()
		s.recordHold(t, now)
		switch {
		case t.kind == types.KindLLM:
			for _, h := range s.holders {
				if isModelJob(h) && h.model == t.model {
					h.lastUse = now // request completed: restart grace
				}
			}
		default:
			// A sample from while its container was going may take its memory
			// for somebody else's, and so evict a model for nothing.
			s.changedVRAM()
			s.kickVRAM()
		}
		s.holders = append(s.holders[:i], s.holders[i+1:]...)
		return
	}
	s.removePending(t)
}

func (s *scheduler) recordHold(t *ticket, end time.Time) {
	if t.grantedAt.IsZero() {
		return
	}
	rec := types.HoldRecord{ID: t.id, Name: t.name, Priority: t.priority, Kind: t.kind, Model: t.model, Alias: t.alias, StartedAt: t.grantedAt, EndedAt: end}
	s.history = append(s.history, rec)
	if s.sink != nil {
		s.sink(rec)
	}
	cutoff := end.Add(-historyRetention)
	drop := 0
	for drop < len(s.history) && s.history[drop].EndedAt.Before(cutoff) {
		drop++
	}
	if drop > 0 {
		s.history = append(s.history[:0], s.history[drop:]...)
	}
}

func (s *scheduler) History(since time.Time) []types.HoldRecord {
	var out []types.HoldRecord
	if !s.do(func() {
		for _, record := range s.history {
			if record.EndedAt.After(since) {
				out = append(out, record)
			}
		}
		for _, h := range s.holders {
			if !h.grantedAt.IsZero() {
				out = append(out, types.HoldRecord{ID: h.id, Name: h.name, Priority: h.priority, Kind: h.kind, Model: h.model, Alias: h.alias, StartedAt: h.grantedAt})
			}
		}
	}) {
		return nil
	}
	return out
}

func (s *scheduler) removePending(t *ticket) {
	for i, p := range s.pending {
		if p == t {
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			return
		}
	}
}

// serviceOrder returns pending in admission order: earliest start-by first.
// Waiters already past their start-by (overload) come first, ordered by
// priority, then start-by. Remaining ties go FIFO by seq.
func (s *scheduler) serviceOrder() []*ticket {
	order := slices.Clone(s.pending)
	sortService(order, s.now())
	return order
}

// sortService sorts order in place into service order at now.
func sortService(order []*ticket, now time.Time) {
	sort.SliceStable(order, func(i, j int) bool {
		a, b := order[i], order[j]
		aLate, bLate := !now.Before(a.startBy), !now.Before(b.startBy)
		if aLate != bLate {
			return aLate
		}
		if aLate && a.priority != b.priority {
			return a.priority > b.priority
		}
		if !a.startBy.Equal(b.startBy) {
			return a.startBy.Before(b.startBy)
		}
		if a.priority != b.priority {
			return a.priority > b.priority
		}
		if a.seq != b.seq {
			return a.seq < b.seq
		}
		return isModelJob(a) && !isModelJob(b) // inherited sequence: job before its request
	})
}

// estStarts estimates when each waiter in order starts: the front at
// frontStart (after every holder's est_seconds, and any warm-model grace
// holding it back), then the waiters behind it one after another. A rough,
// exclusive-GPU estimate.
func (s *scheduler) estStarts(order []*ticket) []time.Time {
	if len(order) == 0 {
		return nil
	}
	front := s.front(order)
	if front == nil {
		front = order[0]
	}
	cursor := s.frontStart(front, s.now())
	out := make([]time.Time, len(order))
	for i, t := range order {
		out[i] = cursor
		cursor = cursor.Add(time.Duration(t.est) * time.Second)
	}
	return out
}

func (s *scheduler) statusOf(t *ticket) types.TicketStatus {
	st := t.baseStatus()
	st.Position = s.positionOf(t)
	if t.state == types.StateQueued {
		order := s.serviceOrder()
		for i, est := range s.estStarts(order) {
			if order[i] == t {
				st.EstStartAt = est
			}
		}
	}
	return st
}

// positionOf: 0 for a holder or (when no holder) the front waiter; larger
// values are further back in service order.
func (s *scheduler) positionOf(t *ticket) int {
	base := 0
	for _, h := range s.holders {
		if h == t {
			return 0
		}
		base = 1
	}
	for i, p := range s.serviceOrder() {
		if p == t {
			return base + i
		}
	}
	return 0
}
