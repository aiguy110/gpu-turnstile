package queue

import (
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

func jobSpec(id string, prio types.Priority, vramMB, estS int, startBy time.Time) types.AcquireSpec {
	sp := job(id, prio, vramMB)
	sp.EstSeconds = estS
	sp.StartBy = startBy
	return sp
}

func preemptJob(id string, prio types.Priority, vramMB int, startBy time.Time) types.AcquireSpec {
	sp := jobSpec(id, prio, vramMB, 0, startBy)
	sp.Preemptible = true
	return sp
}

// ---- EstimateStart ----

func TestEstimateStartIdleIsNow(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	if got := startOf(s, lease("x", 10)); !got.Equal(clk.Now()) {
		t.Fatalf("idle GPU: estimate %v, want now %v", got, clk.Now())
	}
	if snap := s.Snapshot(); len(snap.Holders) != 0 || len(snap.Pending) != 0 {
		t.Fatalf("EstimateStart must not enqueue: %+v", snap)
	}
}

func TestEstimateStartBehindHolder(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	t0 := clk.Now()
	s.Acquire(jobSpec("h", 1, 0, 100, time.Time{}))
	s.Acquire(jobSpec("a", 1, 0, 50, t0.Add(time.Hour)))
	clk.Advance(30 * time.Second)
	if got, want := startOf(s, jobSpec("late", 1, 0, 0, t0.Add(2*time.Hour))), t0.Add(150*time.Second); !got.Equal(want) {
		t.Fatalf("behind holder and a: estimate %v, want %v", got, want)
	}
	if got, want := startOf(s, jobSpec("early", 1, 0, 0, t0.Add(10*time.Minute))), t0.Add(100*time.Second); !got.Equal(want) {
		t.Fatalf("ahead of a: estimate %v, want the holder's est end %v", got, want)
	}
	s.do(func() {
		if len(s.pending) != 1 || s.seq != 2 {
			t.Errorf("EstimateStart mutated the queue: pending=%d seq=%d", len(s.pending), s.seq)
		}
	})
}

func TestEstimateStartWarmGraceHasNoSideEffects(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig()) // TTL grace 300s
	t0 := clk.Now()
	j := warm(t, s, 40, "m1")
	if got, want := startOf(s, leaseBy("l", 5, t0.Add(time.Hour))), t0.Add(300*time.Second); !got.Equal(want) {
		t.Fatalf("lower tier waits out the warm grace: estimate %v, want %v", got, want)
	}
	if got, want := startOf(s, leaseBy("l", 5, t0.Add(time.Minute))), t0.Add(time.Minute); !got.Equal(want) {
		t.Fatalf("the grace ends at the waiter's start-by: estimate %v, want %v", got, want)
	}
	if got := startOf(s, lease("hi", 50)); !got.Equal(t0) {
		t.Fatalf("higher tier evicts straight away: estimate %v, want now", got)
	}
	if isRevoked(j) {
		t.Fatal("EstimateStart must not evict")
	}
	s.do(func() {
		if s.deferredID != "" || s.budgetDeferID != "" || len(s.pending) != 0 {
			t.Errorf("EstimateStart touched deferral state: deferred=%q budget=%q pending=%d",
				s.deferredID, s.budgetDeferID, len(s.pending))
		}
	})
}

// ---- job preemption ----

func TestPreemptibleJobRevokedByDueHigherPriorityWaiter(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig()) // preemption grace 30s
	t0 := clk.Now()
	h := s.Acquire(preemptJob("h", 5, 0, time.Time{}))
	w := s.Acquire(jobSpec("w", 50, 0, 0, t0.Add(100*time.Second)))
	clk.Advance(69 * time.Second)
	s.poke()
	if isRevoked(h) {
		t.Fatal("waiter has slack beyond the preemption grace: no revoke yet")
	}
	clk.Advance(time.Second)
	s.poke()
	if !isRevoked(h) {
		t.Fatal("preemptible job must be asked to yield to a due higher-priority waiter")
	}
	if st := h.Status(); !st.Preemptible || !st.RevokeRequested {
		t.Fatalf("holder status = %+v", st)
	}
	clk.Advance(2 * time.Minute)
	s.poke()
	if h.Status().State != types.StateGranted || isGranted(w) {
		t.Fatal("a job ticket is never force-released; the job manager releases it")
	}
	h.Release()
	if !isGranted(w) {
		t.Fatal("waiter runs once the preempted job releases")
	}
}

func TestNonPreemptibleJobNotRevoked(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	h := s.Acquire(job("h", 5, 0))
	s.Acquire(jobSpec("w", 50, 0, 0, clk.Now()))
	s.poke()
	if isRevoked(h) || h.Status().Preemptible {
		t.Fatal("a job without Preemptible is never revoked")
	}
}

func TestPreemptibleJobBesideLLMNotRevoked(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	mj := warmPacked(t, s, gpu, "bonsai", 6000)
	j := s.Acquire(preemptJob("j", 5, 2000, time.Time{}))
	s.sampleVRAM()
	r := s.Acquire(llm("r", 40, "bonsai"))
	if !isGranted(j) || !isGranted(r) {
		t.Fatal("j packs beside the model and r joins it")
	}
	x := s.Acquire(job("x", 50, 0)) // due now
	if isRevoked(j) || isRevoked(r) {
		t.Fatal("an LLM holder means nobody is revoked")
	}
	r.Release()
	if !isRevoked(j) {
		t.Fatal("once only preemptible holders and idle model jobs remain, the due waiter revokes them")
	}
	yield(t, mj)
	if isGranted(x) {
		t.Fatal("x waits for j to yield")
	}
	j.Release()
	if !isGranted(x) {
		t.Fatal("x runs after j yields")
	}
}

func TestPreemptibleJobNotRevokedWhenWaiterPacks(t *testing.T) {
	s, _ := packScheduler(t, 300)
	p := s.Acquire(preemptJob("p", 5, 2000, time.Time{}))
	q := s.Acquire(job("q", 50, 2000))
	if isRevoked(p) {
		t.Fatal("no revoke while a sample may let the waiter pack beside the holder")
	}
	s.sampleVRAM()
	if !isGranted(q) || isRevoked(p) {
		t.Fatal("q packs beside p; nobody yields")
	}
}

func TestPreemptibleJobRevokedWhenWaiterDoesNotFit(t *testing.T) {
	s, _ := packScheduler(t, 300)
	p := s.Acquire(preemptJob("p", 5, 2000, time.Time{}))
	q := s.Acquire(job("q", 50, 9000))
	s.sampleVRAM()
	if isGranted(q) || !isRevoked(p) {
		t.Fatal("q does not fit beside p: p is asked to yield")
	}
}

// ---- backfill ----

// blockedFront starts a packable holder with the given estimate, then an
// exclusive higher-priority front waiter that must wait for it.
func blockedFront(t *testing.T, holderEst int) (*scheduler, types.Ticket, types.Ticket) {
	t.Helper()
	s, _ := packScheduler(t, 300)
	h := s.Acquire(jobSpec("h", 10, 6000, holderEst, time.Time{}))
	x := s.Acquire(job("x", 50, 0))
	if !isGranted(h) || isGranted(x) {
		t.Fatal("h runs; exclusive x waits for it")
	}
	return s, h, x
}

func TestBackfillShortJobAheadOfBlockedFront(t *testing.T) {
	s, h, x := blockedFront(t, 600)
	c := s.Acquire(jobSpec("c", 10, 2000, 300, time.Time{}))
	s.sampleVRAM()
	if !isGranted(c) || isGranted(x) {
		t.Fatal("c fits and ends before x's reservation: it is backfilled")
	}
	if !c.Status().Backfilled || h.Status().Backfilled {
		t.Fatal("only the backfilled holder is marked")
	}
	h.Release()
	if isGranted(x) {
		t.Fatal("x still waits for the backfilled job")
	}
	c.Release()
	if !isGranted(x) {
		t.Fatal("x runs once the GPU drains")
	}
}

func TestBackfillTooLongNotGranted(t *testing.T) {
	s, _, x := blockedFront(t, 600)
	c := s.Acquire(jobSpec("c", 10, 2000, 900, time.Time{}))
	s.sampleVRAM()
	if isGranted(c) || isGranted(x) {
		t.Fatal("c would outlast x's reservation: no backfill")
	}
	now := s.now()
	if got := startOf(s, jobSpec("short", 10, 2000, 300, time.Time{})); !got.Equal(now) {
		t.Fatalf("a job that would be backfilled estimates now, got %v", got)
	}
	if got := startOf(s, jobSpec("long", 10, 2000, 900, time.Time{})); !got.After(now) {
		t.Fatalf("a job too long to backfill estimates later, got %v", got)
	}
}

func TestBackfillNeedsHolderEstimate(t *testing.T) {
	s, _, x := blockedFront(t, 0)
	c := s.Acquire(jobSpec("c", 10, 2000, 60, time.Time{}))
	s.sampleVRAM()
	if isGranted(c) || isGranted(x) {
		t.Fatal("a holder without an estimate may end any moment: no backfill")
	}
}

func TestBackfillNeverExclusiveLeaseOrUnestimated(t *testing.T) {
	s, _, x := blockedFront(t, 600)
	e := s.Acquire(jobSpec("e", 10, 0, 10, time.Time{}))
	l := s.Acquire(types.AcquireSpec{ID: "l", Name: "l", Priority: 10, Kind: types.KindLease, EstSeconds: 10})
	u := s.Acquire(jobSpec("u", 10, 1000, 0, time.Time{}))
	s.sampleVRAM()
	if isGranted(x) || isGranted(e) || isGranted(l) || isGranted(u) {
		t.Fatal("exclusive jobs, leases and jobs without an estimate are never backfilled")
	}
}

func TestBackfillBesideWarmModelDuringGrace(t *testing.T) {
	s, gpu := packScheduler(t, 300) // TTL grace 300s
	t0 := s.now()
	mj := warmPacked(t, s, gpu, "bonsai", 6000) // tier 40
	l := s.Acquire(leaseBy("l", 5, t0.Add(time.Hour)))
	c := s.Acquire(jobSpec("c", 1, 2000, 60, t0.Add(2*time.Hour)))
	long := s.Acquire(jobSpec("long", 1, 1000, 400, t0.Add(2*time.Hour)))
	s.sampleVRAM()
	if isGranted(l) || !isGranted(c) || isGranted(long) {
		t.Fatalf("c fits beside the model and ends within l's warm grace; long does not (l=%v c=%v long=%v)",
			isGranted(l), isGranted(c), isGranted(long))
	}
	if isRevoked(mj) {
		t.Fatal("a backfill never evicts")
	}
	snap := s.Snapshot()
	if len(snap.Pending) != 2 || snap.Pending[0].ID != "l" || !snap.Pending[0].EstStartAt.Equal(t0.Add(300*time.Second)) {
		t.Fatalf("l is still first in line, estimated at the end of the grace: %+v", snap.Pending)
	}
}

// startOf is EstimateStart without whether the estimate is known.
func startOf(s *scheduler, spec types.AcquireSpec) time.Time {
	at, _ := s.EstimateStart(spec)
	return at
}
