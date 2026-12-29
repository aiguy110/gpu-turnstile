package queue

import (
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

func spareJob(m types.Model, vramMB int) types.AcquireSpec {
	sp := modelJob(0, m, 1, 0)
	sp.VRAMMB, sp.Spare = vramMB, true
	return sp
}

func fits(s *scheduler, spec types.AcquireSpec) bool {
	_, ok := s.EstimateStart(spec)
	return ok
}

// A spare model job never evicts an idle model, however long it waits, and
// takes the GPU once it is free.
func TestSpareJobNeverEvicts(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	if !fits(s, spareJob("m2", 0)) {
		t.Fatal("a spare job fits on an idle GPU")
	}
	j := warm(t, s, 0, "m1")
	if fits(s, spareJob("m2", 0)) {
		t.Fatal("an idle warm model is in the way")
	}
	sp := s.Acquire(spareJob("m2", 0))
	clk.Advance(time.Hour) // past its start-by and any grace
	s.poke()
	if isRevoked(j) || isGranted(sp) {
		t.Fatal("a spare job must not evict")
	}
	j.Release()
	if !isGranted(sp) {
		t.Fatal("the spare job starts on the free GPU")
	}
}

// Another waiter goes first and is not delayed, even when the spare job is
// older and would fit beside the holders.
func TestSpareJobYieldsToWaiters(t *testing.T) {
	s, _ := newTestScheduler(t, testConfig())
	h := s.Acquire(lease("h", 5))
	sp := s.Acquire(spareJob("m", 0))
	w := s.Acquire(lease("w", 1))
	if fits(s, spareJob("m2", 0)) {
		t.Fatal("no spare room while another waiter is queued")
	}
	h.Release()
	if !isGranted(w) || isGranted(sp) {
		t.Fatal("the ordinary waiter goes first")
	}
}

func TestSparePackedJobUsesFreeVRAM(t *testing.T) {
	s, gpu := packScheduler(t, 0)
	warmPacked(t, s, gpu, "m1", 6000)
	big, small := s.Acquire(spareJob("big", 5000)), s.Acquire(spareJob("small", 2000))
	s.sampleVRAM()
	if isGranted(big) || !isGranted(small) {
		t.Fatal("only the job that fits beside the warm model starts")
	}
}

// A request for its model turns a spare job into an ordinary waiter,
// whichever of the two is queued first.
func TestRequestPromotesSpareJob(t *testing.T) {
	for _, jobFirst := range []bool{true, false} {
		s, _ := newTestScheduler(t, testConfig())
		old := warm(t, s, 10, "old")
		if jobFirst {
			s.Acquire(spareJob("m", 0))
			s.Acquire(llm("r", 40, "m"))
		} else {
			s.Acquire(llm("r", 40, "m"))
			s.Acquire(spareJob("m", 0))
		}
		if !isRevoked(old) {
			t.Errorf("job first %v: the request must be able to evict", jobFirst)
		}
	}
}

// The start is unknown only behind holders that gave no estimate.
func TestEstimateStartKnown(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	if !fits(s, modelJob(40, "m", 1, 0)) {
		t.Error("idle GPU: known")
	}
	old := warm(t, s, 10, "old")
	if !fits(s, modelJob(40, "m", 1, 0)) {
		t.Error("behind an idle model it may evict: known")
	}
	old.Release()
	h := s.Acquire(lease("h", 5))
	if fits(s, modelJob(40, "m", 1, 0)) {
		t.Error("behind a lease without an estimate: unknown")
	}
	h.Release()
	s.Acquire(jobSpec("j", 5, 0, 60, time.Time{}))
	if !fits(s, modelJob(40, "m", 1, 0)) {
		t.Error("behind a job with an estimate: known")
	}
	clk.Advance(2 * time.Minute)
	if fits(s, modelJob(40, "m", 1, 0)) {
		t.Error("behind a job that overran its estimate: unknown")
	}
}

// StartsNow tells room, room behind idle models, and work in progress apart.
func TestStartsNow(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	check := func(what string, spec types.AcquireSpec, ok, evicts bool) {
		t.Helper()
		if gotOK, gotEvicts := s.StartsNow(spec); gotOK != ok || gotEvicts != evicts {
			t.Errorf("%s: %v, %v; want %v, %v", what, gotOK, gotEvicts, ok, evicts)
		}
	}
	high, low := modelJob(9, "high", 1, 0), modelJob(1, "low", 1, 0)
	high.StartBy, low.StartBy = clk.Now().Add(3*time.Hour), clk.Now().Add(4*time.Hour)
	check("idle GPU", low, true, false)
	j := warm(t, s, 5, "m1")
	check("an idle model of lower priority", high, true, true)
	check("within the warm grace", low, false, false)
	clk.Advance(time.Hour)
	check("after the warm grace", low, true, true)
	first := s.Acquire(high)
	if !isRevoked(j) {
		t.Fatal("the idle model is not evicted")
	}
	check("the queued job itself", high, true, true)
	check("behind another waiter", low, false, false)
	j.Release()
	if !isGranted(first) {
		t.Fatal("not granted")
	}
	s.Acquire(llm("r", 5, "high"))
	check("a model that serves", modelJob(9, "x", 1, 0), false, false)
}
