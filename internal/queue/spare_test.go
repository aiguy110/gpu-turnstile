package queue

import (
	"context"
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

func checkStart(t *testing.T, s *scheduler, what string, want types.Start, spec types.AcquireSpec, rivals ...types.AcquireSpec) {
	t.Helper()
	if got := s.CanStart(spec, rivals...); got != want {
		t.Errorf("%s: %v, want %v", what, got, want)
	}
}

// CanStart tells room, room behind idle models, and work in progress apart.
func TestCanStart(t *testing.T) {
	s, clk := newTestScheduler(t, testConfig())
	check := func(what string, spec types.AcquireSpec, want types.Start) {
		t.Helper()
		checkStart(t, s, what, want, spec)
	}
	high, low := modelJob(9, "high", 1, 0), modelJob(1, "low", 1, 0)
	high.StartBy, low.StartBy = clk.Now().Add(3*time.Hour), clk.Now().Add(4*time.Hour)
	check("idle GPU", low, types.StartNow)
	j := warm(t, s, 5, "m1")
	check("an idle model of lower priority", high, types.StartEvicts)
	check("within the warm grace", low, types.StartLater)
	clk.Advance(time.Hour)
	check("after the warm grace", low, types.StartEvicts)
	first := s.Acquire(high)
	if !isRevoked(j) {
		t.Fatal("the idle model is not evicted")
	}
	check("the queued job itself", high, types.StartEvicts)
	check("behind another waiter", low, types.StartLater)
	j.Release()
	if !isGranted(first) {
		t.Fatal("not granted")
	}
	s.Acquire(llm("r", 5, "high"))
	check("a model that serves", modelJob(9, "x", 1, 0), types.StartLater)
}

// A job that waits elsewhere finds room beside packed jobs, on a sample taken
// for it, and keeps to the reservation of a rival that is due first.
func TestCanStartPacked(t *testing.T) {
	s, gpu := packScheduler(t, 300)
	if s.sampleVRAM(); s.vramTotal != 0 {
		t.Fatal("an idle GPU was sampled")
	}
	h := s.Acquire(jobSpec("h", 5, 3000, 100, time.Time{}))
	if s.sampleVRAM(); s.vramTotal != 0 {
		t.Fatal("sampled with nobody waiting")
	}
	small, large := jobSpec("small", 5, 3000, 50, s.now().Add(2*time.Hour)), job("large", 5, 7000)
	checkStart(t, s, "without a sample", types.StartUnknown, small)
	s.sampleVRAM()
	checkStart(t, s, "beside a packed job", types.StartNow, small)
	checkStart(t, s, "too large", types.StartLater, large)

	rival := jobSpec("rival", 5, 0, 0, s.now().Add(time.Hour))
	checkStart(t, s, "done before the rival can start", types.StartNow, small, rival)
	long := small
	long.EstSeconds = 200
	checkStart(t, s, "would delay the rival", types.StartLater, long, rival)
	long.StartBy = rival.StartBy
	checkStart(t, s, "in a tie", types.StartNow, long, rival)
	checkStart(t, s, "a rival that fits takes the room", types.StartLater, small, jobSpec("r", 5, 1000, 0, s.now().Add(time.Hour)))

	// The sample expires; one that fails gives no answer, but is repeated.
	s.do(func() { s.vramAt = s.vramAt.Add(-time.Minute) })
	checkStart(t, s, "with an old sample", types.StartUnknown, small)
	gpu.err = context.DeadlineExceeded
	s.sampleVRAM()
	checkStart(t, s, "without a view of the GPU", types.StartLater, small)
	gpu.err = nil
	s.sampleVRAM()
	checkStart(t, s, "with one again", types.StartNow, small)
	h.Release()
	s.do(func() { s.vramAt = s.vramAt.Add(-time.Minute) })
	checkStart(t, s, "a free GPU", types.StartNow, large)
}

// Jobs that already run hold the GPU without a sample, and count.
func TestAdoptedJobsHoldAtOnce(t *testing.T) {
	s, _ := packScheduler(t, 300)
	for _, id := range []string{"a", "b"} {
		sp := job(id, 0, 4000)
		sp.Adopted = true
		if !isGranted(s.Acquire(sp)) {
			t.Fatalf("%s runs and does not hold the GPU", id)
		}
	}
	c := s.Acquire(job("c", 0, 4000))
	s.sampleVRAM()
	if isGranted(c) {
		t.Error("no room was left")
	}
}
