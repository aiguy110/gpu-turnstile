package queue

import (
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

func leaseBy(id string, prio types.Priority, startBy time.Time) types.AcquireSpec {
	sp := lease(id, prio)
	sp.StartBy = startBy
	return sp
}

func TestEarliestStartByFirstRegardlessOfPriority(t *testing.T) {
	s, clk, _ := newTestScheduler(t, testConfig())
	h := s.Acquire(lease("h", 1))
	hi := s.Acquire(leaseBy("hi", 50, clk.Now().Add(10*time.Minute)))
	lo := s.Acquire(leaseBy("lo", 5, clk.Now().Add(time.Minute)))
	if st := lo.Status(); st.Position != 1 {
		t.Fatalf("earlier start-by must be first in line, got position %d", st.Position)
	}
	h.Release()
	if !isGranted(lo) || isGranted(hi) {
		t.Fatalf("lo (start-by +1m) must be granted before hi (start-by +10m)")
	}
}

func TestLateWaitersOrderedByPriority(t *testing.T) {
	s, clk, _ := newTestScheduler(t, testConfig())
	h := s.Acquire(lease("h", 1))
	early := s.Acquire(leaseBy("early", 5, clk.Now().Add(time.Second)))
	later := s.Acquire(leaseBy("later", 50, clk.Now().Add(2*time.Second)))
	clk.Advance(time.Minute) // both late: overload, priority decides
	early.Heartbeat()
	later.Heartbeat()
	h.Heartbeat()
	h.Release()
	if !isGranted(later) || isGranted(early) {
		t.Fatal("among late waiters the higher priority goes first")
	}
}

func TestWarmGraceEndsAtWaiterStartBy(t *testing.T) {
	s, clk, ev := newTestScheduler(t, testConfig()) // TTL grace 300s
	m := s.Acquire(llm("m", 10, "m1"))
	m.Release()
	l := s.Acquire(leaseBy("l", 5, clk.Now().Add(60*time.Second)))
	clk.Advance(59 * time.Second)
	l.Heartbeat()
	s.poke()
	if isGranted(l) {
		t.Fatal("lease has slack: model stays warm")
	}
	clk.Advance(time.Second)
	l.Heartbeat()
	s.poke()
	if !isGranted(l) || len(ev.calls()) != 1 {
		t.Fatalf("at its start-by the lease must evict the warm model (granted=%v unloads=%v)", isGranted(l), ev.calls())
	}
}

func TestPreemptionWaitsForStartByMinusGrace(t *testing.T) {
	s, clk, _ := newTestScheduler(t, testConfig()) // preemption grace 30s
	h := s.Acquire(lease("h", 5))
	w := s.Acquire(leaseBy("w", 50, clk.Now().Add(100*time.Second)))
	clk.Advance(69 * time.Second)
	h.Heartbeat()
	w.Heartbeat()
	s.poke()
	if isRevoked(h) {
		t.Fatal("waiter has slack beyond the preemption grace: no revoke yet")
	}
	clk.Advance(time.Second)
	h.Heartbeat()
	w.Heartbeat()
	s.poke()
	if !isRevoked(h) {
		t.Fatal("waiter due within the preemption grace must revoke the lower-priority holder")
	}
}

func TestSnapshotEstimatesStarts(t *testing.T) {
	s, clk, _ := newTestScheduler(t, testConfig())
	t0 := clk.Now()
	h := s.Acquire(types.AcquireSpec{ID: "h", Name: "h", Priority: 1, Kind: types.KindLease, EstSeconds: 100})
	a := leaseBy("a", 1, t0.Add(time.Hour))
	a.EstSeconds = 50
	s.Acquire(a)
	s.Acquire(leaseBy("b", 1, t0.Add(2*time.Hour)))
	clk.Advance(30 * time.Second)
	snap := s.Snapshot()
	if len(snap.Pending) != 2 {
		t.Fatalf("pending: %+v", snap.Pending)
	}
	if got, want := snap.Pending[0].EstStartAt, t0.Add(100*time.Second); !got.Equal(want) {
		t.Fatalf("a est start %v, want %v (holder's est end)", got, want)
	}
	if got, want := snap.Pending[1].EstStartAt, t0.Add(150*time.Second); !got.Equal(want) {
		t.Fatalf("b est start %v, want %v (after a's est)", got, want)
	}
	h.Release()
}
