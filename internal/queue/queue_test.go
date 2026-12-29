package queue

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// ---- test helpers ----

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func testConfig() types.SchedulerConfig {
	return types.SchedulerConfig{
		TTL:        types.TTLCfg{GraceSeconds: 300, IdleFloorSeconds: 0},
		Preemption: types.PreemptionCfg{GraceSeconds: 30},
		Lease:      types.LeaseCfg{HeartbeatTimeoutSeconds: 30, PollAfterMs: 1000},
	}
}

// newTestScheduler builds a scheduler driven by a fake clock with the internal
// ticker disabled, so tests advance time and poke() explicitly.
func newTestScheduler(t *testing.T, cfg types.SchedulerConfig) (*scheduler, *fakeClock) {
	t.Helper()
	clk := &fakeClock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	s := newScheduler(cfg, log)
	s.now = clk.Now
	s.tickInterval = 0
	s.start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
	})
	return s, clk
}

func isGranted(tk types.Ticket) bool {
	select {
	case <-tk.Granted():
		return true
	default:
		return false
	}
}

func isRevoked(tk types.Ticket) bool {
	select {
	case <-tk.RevokeRequested():
		return true
	default:
		return false
	}
}

func lease(id string, prio types.Priority) types.AcquireSpec {
	return types.AcquireSpec{ID: id, Name: id, Priority: prio, Kind: types.KindLease}
}

func llm(id string, prio types.Priority, model types.Model) types.AcquireSpec {
	return types.AcquireSpec{ID: id, Name: id, Priority: prio, Kind: types.KindLLM, Model: model}
}

// modelJob is the job serving model m, holding the GPU alone.
func modelJob(prio types.Priority, m types.Model, slots, pool int) types.AcquireSpec {
	id := "job-" + string(m)
	return types.AcquireSpec{ID: id, Name: id, Priority: prio, Kind: types.KindJob, Model: m,
		Slots: slots, CtxPool: pool}
}

// serve starts a model job for m on an idle GPU.
func serve(t *testing.T, s *scheduler, prio types.Priority, m types.Model, slots, pool int) types.Ticket {
	t.Helper()
	j := s.Acquire(modelJob(prio, m, slots, pool))
	if !isGranted(j) {
		t.Fatalf("model job for %s should start", m)
	}
	return j
}

// warm starts a model job for m and completes one request on it at tier.
func warm(t *testing.T, s *scheduler, tier types.Priority, m types.Model) types.Ticket {
	t.Helper()
	j := serve(t, s, tier, m, 1, 0)
	r := s.Acquire(llm("warm-"+string(m), tier, m))
	if !isGranted(r) {
		t.Fatal("first request should run on its model job")
	}
	r.Release()
	return j
}

// yield asserts the scheduler asked model job j to stop, then releases it as
// the job manager does once the container is gone.
func yield(t *testing.T, j types.Ticket) {
	t.Helper()
	if !isRevoked(j) {
		t.Fatalf("model job %s should be evicted", j.Status().ID)
	}
	j.Release()
}

// ---- tests ----

func TestPriorityOrdering(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	blocker := s.Acquire(lease("blk", 100)) // lease holder sets no warm model
	if !isGranted(blocker) {
		t.Fatal("blocker should be granted immediately")
	}
	a := s.Acquire(lease("a", 10))
	b := s.Acquire(lease("b", 20))
	if isGranted(a) || isGranted(b) {
		t.Fatal("waiters must not be granted while holder present")
	}
	blocker.Release()
	if !isGranted(b) {
		t.Fatal("higher-priority b should be granted first")
	}
	if isGranted(a) {
		t.Fatal("a should still wait")
	}
	b.Release()
	if !isGranted(a) {
		t.Fatal("a should be granted after b releases")
	}
}

func TestFIFOWithinPriority(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	blocker := s.Acquire(lease("blk", 100))
	_ = blocker
	a := s.Acquire(lease("a", 10))
	b := s.Acquire(lease("b", 10))
	c := s.Acquire(lease("c", 10))
	blocker.Release()
	if !isGranted(a) || isGranted(b) || isGranted(c) {
		t.Fatal("FIFO: a (first enqueued) must win")
	}
	a.Release()
	if !isGranted(b) || isGranted(c) {
		t.Fatal("FIFO: b must be next")
	}
	b.Release()
	if !isGranted(c) {
		t.Fatal("FIFO: c must be last")
	}
}

func TestNoStartWhileHigherPending(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	blocker := s.Acquire(lease("blk", 100))
	low := s.Acquire(lease("low", 5))
	high := s.Acquire(lease("high", 50))
	blocker.Release()
	if isGranted(low) {
		t.Fatal("low must not start while higher-priority waiter pending")
	}
	if !isGranted(high) {
		t.Fatal("high should be granted")
	}
}

func TestGrantReleaseNext(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	a := s.Acquire(lease("a", 10))
	if !isGranted(a) {
		t.Fatal("a should be granted on empty queue")
	}
	b := s.Acquire(lease("b", 10))
	if isGranted(b) {
		t.Fatal("b must wait")
	}
	a.Release()
	if !isGranted(b) {
		t.Fatal("b should be granted after a releases")
	}
}

func TestImmediateEvictionForHigherPriority(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	j := warm(t, s, 10, "m1")
	// Higher-priority lease waiter -> immediate eviction.
	l := s.Acquire(lease("l", 20))
	if isGranted(l) {
		t.Fatal("the lease waits for the evicted model job to stop")
	}
	yield(t, j)
	if !isGranted(l) {
		t.Fatal("higher-priority lease should be granted once the model job is gone")
	}
}

func TestEqualTierDifferentModelEvictsImmediately(t *testing.T) {
	// Regression: a waiter at the SAME tier as the warm model, needing a
	// DIFFERENT model, must not wait out the grace window (keeping the old model
	// warm serves no one). It should evict immediately, like a higher tier.
	s, _ := newTestScheduler(t, testConfig())
	j1 := warm(t, s, 40, "m1")
	r := s.Acquire(llm("r", 40, "m2"))
	j2 := s.Acquire(modelJob(40, "m2", 1, 0))
	yield(t, j1)
	if !isGranted(j2) || !isGranted(r) {
		t.Fatal("equal-tier different-model waiter should be granted immediately, not held for grace")
	}
}

func TestGraceWindowHoldsLowerTierWaiter(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	j := warm(t, s, 10, "m1")
	l := s.Acquire(leaseBy("l", 5, clk.Now().Add(time.Hour))) // slack outlasts the grace
	// Before grace: held warm, lease waits. The lease client keeps
	// heartbeating while it polls so it is not reaped.
	clk.Advance(299 * time.Second)
	l.Heartbeat()
	s.poke()
	if isGranted(l) || isRevoked(j) {
		t.Fatal("lease must wait during grace window, model job kept")
	}
	// After grace: evict + grant.
	clk.Advance(2 * time.Second)
	l.Heartbeat()
	s.poke()
	yield(t, j)
	if !isGranted(l) {
		t.Fatal("lease should be granted after grace expires")
	}
}

func TestGraceResetOnNewLLMGrant(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	j := warm(t, s, 10, "m1")                                 // grace anchor @ t0
	l := s.Acquire(leaseBy("l", 5, clk.Now().Add(time.Hour))) // slack outlasts the grace

	clk.Advance(290 * time.Second)
	l.Heartbeat()
	s.poke()
	if isGranted(l) || isRevoked(j) {
		t.Fatal("still within grace")
	}
	// New LLM (tier >= warm tier, same model) is higher priority than the
	// lease so it is admitted, resetting the grace anchor.
	m2 := s.Acquire(llm("m2", 10, "m1"))
	if !isGranted(m2) {
		t.Fatal("new llm should be granted (reuses warm model)")
	}
	m2.Release() // grace anchor reset to this time (t0+290s)

	// t0+301s: past original grace, but only 11s since reset -> still held.
	clk.Advance(11 * time.Second)
	l.Heartbeat()
	s.poke()
	if isGranted(l) || isRevoked(j) {
		t.Fatal("grace timer should have reset on new LLM grant")
	}
	// Advance a full grace past the reset.
	clk.Advance(300 * time.Second)
	l.Heartbeat()
	s.poke()
	yield(t, j)
	if !isGranted(l) {
		t.Fatal("lease should be granted a full grace after the reset")
	}
}

func TestNoEvictionWhenSameModelReused(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	j := warm(t, s, 10, "m1")
	// Lower-priority LLM waiter needing the SAME model: no eviction, grant now.
	n := s.Acquire(llm("n", 5, "m1"))
	if !isGranted(n) || isRevoked(j) {
		t.Fatal("same-model LLM should be granted without eviction")
	}
}

func TestLLMWithoutModelJobDoesNotBlockQueue(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	r := s.Acquire(llm("r", 50, "m1")) // its model job is still being submitted
	l := s.Acquire(lease("l", 5))
	if isGranted(r) || !isGranted(l) {
		t.Fatal("an LLM request with no model job waits without holding up the queue")
	}
	j := s.Acquire(modelJob(1, "m1", 1, 0))
	if isGranted(j) {
		t.Fatal("the model job waits for the lease")
	}
	l.Release()
	if !isGranted(j) || !isGranted(r) {
		t.Fatal("the model job starts, then the request joins it")
	}
}

func TestModelJobInheritsWaitersUrgency(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	h := s.Acquire(lease("h", 1))
	w := s.Acquire(lease("w", 30))
	r := s.Acquire(llm("r", 50, "m1"))
	j := s.Acquire(modelJob(1, "m1", 1, 0))
	if st := j.Status(); st.Priority != 50 || st.Position != 1 {
		t.Fatalf("model job should take its waiter's priority and lead the queue: %+v", st)
	}
	h.Release()
	if !isGranted(j) || !isGranted(r) || isGranted(w) {
		t.Fatal("the model job and its request run before the lower-priority lease")
	}
}

func TestModelJobTakesWaitersPlaceInExactTie(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	h := s.Acquire(lease("holder", 10))
	r := s.Acquire(llm("request", 10, "m1"))
	w := s.Acquire(lease("later", 10))
	j := s.Acquire(modelJob(1, "m1", 1, 0))
	h.Release()
	if !isGranted(j) || !isGranted(r) || isGranted(w) {
		t.Fatal("the model job must take the earlier request's place in service order")
	}
}

func TestCooperativeRevokeSignaling(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("holder", 10))
	if !isGranted(holder) {
		t.Fatal("holder should be granted")
	}
	waiter := s.Acquire(lease("waiter", 20))
	// Higher-priority waiter -> revoke requested, but holder not yet released.
	if !isRevoked(holder) {
		t.Fatal("holder should have revoke requested")
	}
	if !holder.Status().RevokeRequested {
		t.Fatal("holder status flag should be set")
	}
	if isGranted(waiter) {
		t.Fatal("waiter must wait for holder to yield within grace")
	}
	// Holder cooperatively releases.
	holder.Release()
	if !isGranted(waiter) {
		t.Fatal("waiter should be granted after holder releases")
	}
}

func TestPreemptionForceAfterGraceAndHeartbeatLapse(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("holder", 10))
	waiter := s.Acquire(lease("waiter", 20))
	if !isRevoked(holder) {
		t.Fatal("revoke should be requested")
	}
	// Advance past preemption grace (30s) AND heartbeat TTL (30s) with no
	// heartbeat from the stubborn holder. The waiter is alive and heartbeats.
	clk.Advance(31 * time.Second)
	waiter.Heartbeat()
	s.poke()
	if !isGranted(waiter) {
		t.Fatal("waiter should be granted once grace and heartbeat TTL lapse")
	}
	if holder.Status().State != types.StateReleased {
		t.Fatal("stubborn holder should have been force-released")
	}
}

func TestNeverRevokeLLMHolder(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	j := serve(t, s, 10, "m1", 1, 0)
	holder := s.Acquire(llm("h", 10, "m1"))
	if !isGranted(holder) {
		t.Fatal("llm holder granted")
	}
	waiter := s.Acquire(lease("w", 50))
	if isRevoked(holder) || isRevoked(j) {
		t.Fatal("LLM holders, and the model job they run on, must never be revoked")
	}
	if isGranted(waiter) {
		t.Fatal("waiter must wait for the LLM to finish on its own")
	}
}

func TestHeartbeatReapingDeadLease(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("dead", 10))
	waiter := s.Acquire(lease("next", 10))
	if !isGranted(holder) {
		t.Fatal("holder granted")
	}
	// Holder sends no heartbeat; the live waiter does. Advance past TTL.
	clk.Advance(31 * time.Second)
	waiter.Heartbeat()
	s.poke()
	if holder.Status().State != types.StateReleased {
		t.Fatal("dead lease should be reaped")
	}
	if !isGranted(waiter) {
		t.Fatal("next waiter should be granted after reaping")
	}
}

func TestHeartbeatKeepsLeaseAlive(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("live", 10))
	clk.Advance(20 * time.Second)
	holder.Heartbeat() // refresh liveness
	clk.Advance(20 * time.Second)
	s.poke()
	if holder.Status().State != types.StateGranted {
		t.Fatal("heartbeating lease must not be reaped")
	}
}

func TestQueuedDeadLeaseReaped(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	// LLM holder is never reaped, so it keeps the queued lease waiting.
	serve(t, s, 100, "m1", 1, 0)
	holder := s.Acquire(llm("h", 100, "m1"))
	if !isGranted(holder) {
		t.Fatal("llm holder granted")
	}
	q := s.Acquire(lease("q", 10))
	clk.Advance(31 * time.Second)
	s.poke()
	if q.Status().State != types.StateReleased {
		t.Fatal("queued dead lease should be reaped")
	}
	if p := q.Status().Position; p != 0 {
		t.Logf("released ticket position=%d", p)
	}
}

func TestPositionCorrectness(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("holder", 100))
	a := s.Acquire(lease("a", 10)) // seq lower than c
	b := s.Acquire(lease("b", 20))
	c := s.Acquire(lease("c", 10))

	if got := holder.Status().Position; got != 0 {
		t.Fatalf("holder position = %d, want 0", got)
	}
	// Service order among pending: b(20), a(10,seq<c), c(10). With a holder
	// present, positions are offset by 1.
	if got := b.Status().Position; got != 1 {
		t.Fatalf("b position = %d, want 1", got)
	}
	if got := a.Status().Position; got != 2 {
		t.Fatalf("a position = %d, want 2", got)
	}
	if got := c.Status().Position; got != 3 {
		t.Fatalf("c position = %d, want 3", got)
	}
	// Without a holder, front waiter is position 0.
	holder.Release()
	if got := b.Status().Position; got != 0 {
		t.Fatalf("front waiter position = %d, want 0", got)
	}
}

func TestSnapshotShape(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	// A model job and its LLM request hold; two leases wait.
	serve(t, s, 40, "qwen", 1, 0)
	holder := s.Acquire(llm("h", 40, "qwen"))
	if !isGranted(holder) {
		t.Fatal("holder granted")
	}
	w1 := s.Acquire(lease("w1", 30))
	w2 := s.Acquire(lease("w2", 20))
	_ = w1
	_ = w2

	snap := s.Snapshot()
	if snap.Holder == nil || snap.Holder.ID != "job-qwen" || snap.Holder.Kind != types.KindJob {
		t.Fatalf("snapshot holder should be the model job: %+v", snap.Holder)
	}
	if len(snap.Holders) != 2 || snap.Holders[1].ID != "h" || snap.Holders[1].Kind != types.KindLLM {
		t.Fatalf("snapshot holders wrong: %+v", snap.Holders)
	}
	if len(snap.Pending) != 2 {
		t.Fatalf("expected 2 pending, got %d", len(snap.Pending))
	}
	if snap.Pending[0].ID != "w1" || snap.Pending[1].ID != "w2" {
		t.Fatalf("pending order wrong: %s, %s", snap.Pending[0].ID, snap.Pending[1].ID)
	}
	if snap.UpdatedAt.IsZero() {
		t.Fatal("UpdatedAt should be set")
	}
}

func TestIdleFloorUnload(t *testing.T) {
	cfg := testConfig()
	cfg.TTL.IdleFloorSeconds = 600
	s, clk := newTestScheduler(t, cfg)
	j := warm(t, s, 10, "m1") // nothing pending
	clk.Advance(599 * time.Second)
	s.poke()
	if isRevoked(j) {
		t.Fatal("idle floor not yet reached")
	}
	clk.Advance(2 * time.Second)
	s.poke()
	if !isRevoked(j) {
		t.Fatal("idle floor should evict the model job")
	}
}

func TestReleaseIdempotentAndRemovesQueued(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("holder", 100))
	q := s.Acquire(lease("q", 10))
	q.Release() // queued release
	q.Release() // idempotent
	if s.Snapshot().Holder == nil {
		t.Fatal("holder still present")
	}
	if len(s.Snapshot().Pending) != 0 {
		t.Fatal("queued ticket should be removed")
	}
	holder.Release()
	holder.Release() // idempotent on granted
	if s.Snapshot().Holder != nil {
		t.Fatal("holder should be gone")
	}
}

func TestShutdownReleasesHolder(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	holder := s.Acquire(lease("h", 10))
	if !isGranted(holder) {
		t.Fatal("granted")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("shutdown error: %v", err)
	}
	// Post-shutdown calls must not block or panic.
	holder.Release()
	if holder.Status().State != types.StateReleased {
		t.Fatal("holder should read released after shutdown")
	}
	if hb := holder.Heartbeat(); hb {
		t.Fatal("heartbeat after shutdown should return false")
	}
}

func TestHistoryRecordsCompletedAndOpenHolds(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	epoch := clk.Now()

	// First hold: a model job, and on it an LLM request that runs for 5s.
	j := serve(t, s, 40, "m1", 1, 0)
	clk.Advance(time.Second)
	a := s.Acquire(llm("a", 40, "m1"))
	if !isGranted(a) {
		t.Fatal("a should be granted")
	}
	clk.Advance(5 * time.Second)
	a.Release()

	// Then a lease, still open. Priority >= the warm tier so it evicts the
	// model job immediately rather than waiting out the grace window.
	clk.Advance(1 * time.Second)
	b := s.Acquire(lease("b", 40))
	yield(t, j)
	if !isGranted(b) {
		t.Fatal("b should be granted")
	}
	clk.Advance(2 * time.Second)

	hist := s.History(epoch.Add(-time.Hour))
	if len(hist) != 3 {
		t.Fatalf("want 3 records, got %d: %+v", len(hist), hist)
	}
	// Closed holds in the order they ended, then the open lease.
	if hist[0].ID != "a" || hist[0].Kind != types.KindLLM || hist[0].Model != "m1" {
		t.Fatalf("record[0] wrong: %+v", hist[0])
	}
	if hist[0].EndedAt.IsZero() || hist[0].EndedAt.Sub(hist[0].StartedAt) != 5*time.Second {
		t.Fatalf("record[0] should be a closed 5s hold: %+v", hist[0])
	}
	if hist[1].ID != "job-m1" || hist[1].EndedAt.Sub(hist[1].StartedAt) != 7*time.Second {
		t.Fatalf("record[1] should be the model job's closed 7s hold: %+v", hist[1])
	}
	if hist[2].ID != "b" || !hist[2].EndedAt.IsZero() {
		t.Fatalf("record[2] should be the open holder: %+v", hist[2])
	}
}

func TestHistorySinceFiltersOldRecords(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())

	a := s.Acquire(lease("a", 40))
	isGranted(a)
	clk.Advance(time.Second)
	a.Release()
	cutoff := clk.Now()
	clk.Advance(time.Second)
	b := s.Acquire(lease("b", 40))
	isGranted(b)
	clk.Advance(time.Second)
	b.Release()

	// since == a's end: a is excluded (EndedAt not strictly after since), b kept.
	hist := s.History(cutoff)
	if len(hist) != 1 || hist[0].ID != "b" {
		t.Fatalf("want only b, got %+v", hist)
	}
}

// ---- co-admission and context budget ----

// coScheduler serves bonsai with the given slots and context pool.
func coScheduler(t *testing.T, slots, pool int) (*scheduler, types.Ticket) {
	t.Helper()
	s, _ := newTestScheduler(t, testConfig())
	return s, serve(t, s, 40, "bonsai", slots, pool)
}

func llmCtx(id string, prio types.Priority, model types.Model, ctx int) types.AcquireSpec {
	spec := llm(id, prio, model)
	spec.CtxTokens = ctx
	return spec
}

func TestCoAdmitSecondSameModelRequest(t *testing.T) {
	s, j := coScheduler(t, 2, 0)
	a := s.Acquire(llm("a", 40, "bonsai"))
	b := s.Acquire(llm("b", 40, "bonsai"))
	if !isGranted(a) || !isGranted(b) {
		t.Fatal("both same-model requests should run together with slots=2")
	}
	if snap := s.Snapshot(); len(snap.Holders) != 3 {
		t.Fatalf("snapshot holders = %+v", snap.Holders)
	}
	if isRevoked(j) {
		t.Fatal("co-admission must not evict")
	}
}

func TestCoAdmitThirdWaitsFIFO(t *testing.T) {
	s, _ := coScheduler(t, 2, 0)
	a := s.Acquire(llm("a", 40, "bonsai"))
	b := s.Acquire(llm("b", 40, "bonsai"))
	c := s.Acquire(llm("c", 40, "bonsai"))
	d := s.Acquire(llm("d", 40, "bonsai"))
	if !isGranted(a) || !isGranted(b) || isGranted(c) || isGranted(d) {
		t.Fatal("only two slots: a and b run, c and d wait")
	}
	b.Release()
	if !isGranted(c) || isGranted(d) {
		t.Fatal("c (FIFO) should take the freed slot before d")
	}
	a.Release()
	if !isGranted(d) {
		t.Fatal("d should join after a releases")
	}
}

func TestCoAdmitHigherPriorityOtherModelBlocksJoins(t *testing.T) {
	s, j := coScheduler(t, 3, 0)
	a := s.Acquire(llm("a", 40, "bonsai"))
	other := s.Acquire(llm("o", 50, "qwen"))
	q := s.Acquire(modelJob(50, "qwen", 1, 0))
	late := s.Acquire(llm("late", 40, "bonsai"))
	if !isGranted(a) || isGranted(q) || isGranted(late) || isRevoked(j) {
		t.Fatal("a higher-priority waiter at the front must block further joins")
	}
	a.Release()
	yield(t, j)
	if !isGranted(q) || !isGranted(other) {
		t.Fatal("other model should be granted once holders drain")
	}
	if isGranted(late) {
		t.Fatal("late must wait behind the other model")
	}
}

func TestLeaseWaitsForAllLLMHoldersThenRunsAlone(t *testing.T) {
	s, j := coScheduler(t, 2, 0)
	a := s.Acquire(llm("a", 40, "bonsai"))
	b := s.Acquire(llm("b", 40, "bonsai"))
	l := s.Acquire(lease("l", 50))
	c := s.Acquire(llm("c", 40, "bonsai"))
	if isRevoked(a) || isRevoked(b) {
		t.Fatal("LLM holders are never revoked")
	}
	a.Release()
	if isGranted(l) || isGranted(c) {
		t.Fatal("lease waits for every holder; c may not jump the lease")
	}
	b.Release()
	yield(t, j)
	if !isGranted(l) {
		t.Fatal("lease should run once all LLM holders released")
	}
	if isGranted(c) {
		t.Fatal("nothing joins a lease")
	}
	l.Release()
	j2 := s.Acquire(modelJob(40, "bonsai", 2, 0))
	if !isGranted(j2) || !isGranted(c) {
		t.Fatal("c runs after the lease, on a new model job")
	}
}

func TestBudgetBlocksPairThatDoesNotFit(t *testing.T) {
	s, _ := coScheduler(t, 2, 1000)
	a := s.Acquire(llmCtx("a", 40, "bonsai", 700))
	b := s.Acquire(llmCtx("b", 40, "bonsai", 400))
	if !isGranted(a) || isGranted(b) {
		t.Fatal("700+400 > 1000: b must wait")
	}
	a.Release()
	if !isGranted(b) {
		t.Fatal("b runs after a")
	}
	c := s.Acquire(llmCtx("c", 40, "bonsai", 600))
	if !isGranted(c) {
		t.Fatal("400+600 fits exactly: c joins")
	}
}

func TestBudgetSmallWaiterDoesNotJumpBlockedFront(t *testing.T) {
	s, _ := coScheduler(t, 3, 1000)
	a := s.Acquire(llmCtx("a", 40, "bonsai", 600))
	big := s.Acquire(llmCtx("big", 40, "bonsai", 500))
	small := s.Acquire(llmCtx("small", 40, "bonsai", 100))
	if !isGranted(a) || isGranted(big) || isGranted(small) {
		t.Fatal("small fits but must not skip the blocked big front waiter")
	}
	a.Release()
	if !isGranted(big) || !isGranted(small) {
		t.Fatal("after a releases, big runs and small joins it (600 total)")
	}
}

func TestBudgetUnknownSizeRunsAlone(t *testing.T) {
	s, _ := coScheduler(t, 2, 1000)
	a := s.Acquire(llmCtx("a", 40, "bonsai", 100))
	b := s.Acquire(llm("b", 40, "bonsai")) // CtxTokens 0 = whole pool
	if !isGranted(a) || isGranted(b) {
		t.Fatal("an unsized request is budgeted as the whole pool")
	}
}

func TestJoinerDoesNotLowerWarmTier(t *testing.T) {
	s, _ := coScheduler(t, 2, 0)
	a := s.Acquire(llm("a", 40, "bonsai"))
	b := s.Acquire(llm("b", 10, "bonsai"))
	if !isGranted(a) || !isGranted(b) {
		t.Fatal("both should run")
	}
	s.do(func() {
		if got := s.server("bonsai").tier; got != 40 {
			t.Errorf("model tier = %d, want 40 (a lower-tier joiner must not lower it)", got)
		}
	})
}

func TestHistoryHasOpenRecordPerHolder(t *testing.T) {
	s, _ := coScheduler(t, 2, 0)
	spec := llm("a", 40, "bonsai")
	spec.Alias = "bonsai-agent"
	s.Acquire(spec)
	s.Acquire(llm("b", 40, "bonsai"))
	recs := s.History(s.now().Add(-time.Hour))
	if len(recs) != 3 || recs[1].Alias != "bonsai-agent" {
		t.Fatalf("history = %+v", recs)
	}
}

// ---- VRAM packing ----

type fakeGPU struct {
	mu  sync.Mutex
	mem types.GPUMemory
	err error
}

func (g *fakeGPU) GPUMemory(context.Context) (types.GPUMemory, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.mem, g.err
}

func (g *fakeGPU) set(usedMB, containerMB int) {
	g.mu.Lock()
	g.mem = types.GPUMemory{TotalMB: 10240, UsedMB: usedMB, ContainerMB: containerMB}
	g.mu.Unlock()
}

// packScheduler has a 10240 MiB GPU with a 512 MiB reserve; resident memory
// starts at usedMB.
func packScheduler(t *testing.T, usedMB int) (*scheduler, *fakeGPU) {
	t.Helper()
	gpu := &fakeGPU{}
	gpu.set(usedMB, 0)
	cfg := testConfig()
	cfg.GPU = gpu
	cfg.VRAMReserveMB = 512
	s, _ := newTestScheduler(t, cfg)
	return s, gpu
}

func job(id string, prio types.Priority, vramMB int) types.AcquireSpec {
	return types.AcquireSpec{ID: id, Name: id, Priority: prio, Kind: types.KindJob, VRAMMB: vramMB}
}

// warmPacked starts a packable model job for m using vramMB, completes one
// request on it at tier 40, and records its memory in the GPU sample.
func warmPacked(t *testing.T, s *scheduler, gpu *fakeGPU, m types.Model, vramMB int) types.Ticket {
	t.Helper()
	sp := modelJob(40, m, 1, 0)
	sp.VRAMMB = vramMB
	j := s.Acquire(sp)
	if !isGranted(j) {
		s.sampleVRAM() // beside other packed holders
	}
	if !isGranted(j) {
		t.Fatal("model job should start")
	}
	r := s.Acquire(llm("warm-"+string(m), 40, m))
	if !isGranted(r) {
		t.Fatal("first request should run on its model job")
	}
	r.Release()
	gpu.mu.Lock()
	gpu.mem.UsedMB += vramMB
	gpu.mem.ContainerMB += vramMB
	gpu.mu.Unlock()
	return j
}

func TestPackedJobsShareWithoutModel(t *testing.T) {
	s, _ := packScheduler(t, 300)
	a := s.Acquire(job("a", 10, 4000))
	b := s.Acquire(job("b", 10, 4000))
	c := s.Acquire(job("c", 10, 2000))
	if !isGranted(a) || isGranted(b) {
		t.Fatal("a runs on the idle GPU; b waits for a VRAM sample")
	}
	s.sampleVRAM()
	// free = 10240 - 512 - 300 - 4000 = 5428: b fits, then c does not (1428).
	if !isGranted(b) || isGranted(c) {
		t.Fatal("b should pack beside a; c no longer fits")
	}
	snap := s.Snapshot()
	if snap.VRAM == nil || snap.VRAM.PackedMB != 8000 || snap.VRAM.FreeMB != 1428 {
		t.Fatalf("snapshot VRAM = %+v", snap.VRAM)
	}
	a.Release()
	s.sampleVRAM()
	if !isGranted(c) {
		t.Fatal("c fits once a finishes")
	}
}

// A sample taken while a job's container is going counts its memory as
// somebody else's. That must not cost an idle model its place.
func TestLeavingJobDoesNotEvictModel(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	a := s.Acquire(job("a", 50, 4000))
	mj := warmPacked(t, s, gpu, "m", 2000)
	w := s.Acquire(job("w", 50, 6000))
	gpu.set(300+2500+2000, 2000) // a's process is gone, its memory not yet
	s.sampleVRAM()
	gpu.set(300+2000, 2000)
	a.Release()
	if isRevoked(mj) {
		t.Fatal("the model was evicted on an old sample")
	}
	s.sampleVRAM()
	if !isGranted(w) || isRevoked(mj) {
		t.Fatal("w fits beside the model")
	}
}

func TestPackedJobBesideModelJobSkipsEviction(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	mj := warmPacked(t, s, gpu, "bonsai", 6000)
	j := s.Acquire(job("j", 50, 3000))
	if isGranted(j) {
		t.Fatal("a packable job waits for a sample instead of evicting")
	}
	s.sampleVRAM()
	if !isGranted(j) || isRevoked(mj) {
		t.Fatal("3000 MiB fits beside the 6000 MiB model job: no eviction")
	}
	// A request for the model joins its model job beside the packed job.
	r := s.Acquire(llm("r", 40, "bonsai"))
	if !isGranted(r) {
		t.Fatal("model request should run beside the packed job")
	}
	// Another model's job holds the GPU alone: it waits for the GPU to drain.
	o := s.Acquire(llm("o", 50, "qwen"))
	q := s.Acquire(modelJob(50, "qwen", 1, 0))
	r.Release()
	if isGranted(q) || isRevoked(mj) {
		t.Fatal("other model must wait for the packed job before evicting")
	}
	j.Release()
	yield(t, mj)
	if !isGranted(q) || !isGranted(o) {
		t.Fatal("other model runs once the GPU is drained")
	}
}

func TestPackedJobTooBigEvicts(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	mj := warmPacked(t, s, gpu, "bonsai", 6000)
	j := s.Acquire(job("j", 50, 4000)) // free is 3428
	s.sampleVRAM()
	yield(t, mj)
	if !isGranted(j) {
		t.Fatal("a higher-priority job that does not fit evicts the model job")
	}
}

func TestPackedFrontEvictsLeastRecentlyUsedOnly(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	old := warmPacked(t, s, gpu, "m1", 3000)
	recent := warmPacked(t, s, gpu, "m2", 3000)
	s.do(func() {
		for _, h := range s.holders {
			if h.model == "m2" {
				h.lastUse = h.lastUse.Add(time.Second)
			}
		}
	})
	j := s.Acquire(job("j", 50, 4000)) // free is 3428: one model job must go
	s.sampleVRAM()
	if !isRevoked(old) || isRevoked(recent) {
		t.Fatalf("only the least recently used model job is evicted: old=%v recent=%v j=%v", isRevoked(old), isRevoked(recent), isGranted(j))
	}
	old.Release()
	s.sampleVRAM()
	if !isGranted(j) {
		t.Fatal("j fits once m1 is gone")
	}
}

func TestStaleSampleIgnored(t *testing.T) {
	s, _ := packScheduler(t, 300)
	s.do(func() {
		tok := s.vramGen
		s.changedVRAM()
		s.observeVRAM(tok, types.GPUMemory{TotalMB: 10240, UsedMB: 300}, nil)
		if _, ok := s.vramBudget(); ok {
			t.Error("a sample started before a change must not be used")
		}
	})
}

func TestContainerMemoryNotResident(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	a := s.Acquire(job("a", 10, 4000))
	gpu.set(4300, 4000) // a is using its 4000 MiB
	b := s.Acquire(job("b", 10, 5000))
	s.sampleVRAM()
	if !isGranted(a) || !isGranted(b) {
		t.Fatal("a's container memory is budgeted by its vram_mb, not as resident")
	}
}

func TestExclusiveWaitsForPackedJobs(t *testing.T) {
	s, _ := packScheduler(t, 300)
	a := s.Acquire(job("a", 10, 1000))
	l := s.Acquire(lease("l", 50))
	x := s.Acquire(job("x", 50, 0))
	b := s.Acquire(job("b", 10, 1000))
	s.sampleVRAM()
	if !isGranted(a) || isGranted(l) || isGranted(x) || isGranted(b) {
		t.Fatal("lease and exclusive job wait for the packed job; b queues behind them")
	}
	a.Release()
	if !isGranted(l) || isGranted(x) {
		t.Fatal("lease runs alone after the packed job")
	}
	l.Release()
	if !isGranted(x) || isGranted(b) {
		t.Fatal("exclusive job runs alone; b waits")
	}
}

func TestProbeFailureFallsBackToEviction(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	mj := warmPacked(t, s, gpu, "bonsai", 1000)
	gpu.mu.Lock()
	gpu.err = context.DeadlineExceeded
	gpu.mu.Unlock()
	j := s.Acquire(job("j", 50, 1000))
	s.sampleVRAM()
	yield(t, mj)
	if !isGranted(j) {
		t.Fatal("without a sample the job evicts the model job and runs alone")
	}
}
