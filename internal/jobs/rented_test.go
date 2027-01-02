package jobs

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/rental"
)

// noMachines is a renter for alice that never gets a machine, or fails with err.
type noMachines struct {
	err      error
	mu       sync.Mutex
	released []string
	asked    atomic.Bool
}

func (r *noMachines) Allowed(name string) bool { return name == "alice" }
func (r *noMachines) MaxCost() float64         { return 2 }
func (r *noMachines) MaxRun() time.Duration    { return time.Hour }
func (r *noMachines) Why(string) string        { return "" }

func (r *noMachines) Machine(ctx context.Context, o rental.Order) (string, error) {
	o.Progress("looking")
	r.asked.Store(true)
	if r.err != nil {
		return "", r.err
	}
	<-ctx.Done()
	return "", ctx.Err()
}

func (r *noMachines) Release(job, _ string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.released = append(r.released, job)
}

const rentedJob = `{"kind":"service","placement":"rented_only","max_cost_usd":1,"image":"docker.io/x/y",
	"command":["serve"],"ports":[{"name":"api","container":80}],"time":{"max_s":600}}`

func TestRentedSubmit(t *testing.T) {
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) { cfg.Rent = &noMachines{} })
	for _, tc := range []struct {
		key, from, to, want string
		status              int
	}{
		{bobKey, "", "", "may not rent", http.StatusForbidden},
		{aliceKey, `"kind":"service",`, ``, "kind: service", http.StatusBadRequest},
		{aliceKey, `"max_cost_usd":1,`, ``, "max_cost_usd", http.StatusBadRequest},
		{aliceKey, `"command":["serve"],`, ``, "command", http.StatusBadRequest},
		{aliceKey, `docker.io/x/y`, `localhost/y`, "can pull", http.StatusBadRequest},
		{aliceKey, `600`, `7200`, "at most 3600", http.StatusBadRequest},
		{aliceKey, `"max_cost_usd":1,`, `"max_cost_usd":3,`, "at most 2.00", http.StatusBadRequest},
	} {
		body := strings.Replace(rentedJob, tc.from, tc.to, 1)
		resp, b := c.do("POST", "/jobs", tc.key, body)
		if resp.StatusCode != tc.status || !strings.Contains(string(b), tc.want) {
			t.Errorf("%s → %s: %s %s", tc.from, tc.to, resp.Status, b)
		}
	}
}

func TestRentedNeedsRenter(t *testing.T) {
	h := newHarness(t, newFakeExec(runUntilStopped))
	if resp, b := h.do("POST", "/jobs", aliceKey, rentedJob); resp.StatusCode != http.StatusBadRequest {
		t.Errorf("%s %s", resp.Status, b)
	}
}

func TestRentedCancelAndFailure(t *testing.T) {
	r := &noMachines{}
	c := newCluster(t, newFakeExec(runUntilStopped), func(cfg *Config) { cfg.Rent = r })
	j := c.submit(aliceKey, rentedJob)
	c.eventually("the renter to be asked", r.asked.Load)
	c.do("DELETE", "/jobs/"+j.ID, aliceKey, "")
	c.waitState(j.ID, StateCancelled)

	r.err = errors.New("nothing to rent")
	f := c.submit(aliceKey, rentedJob)
	if got := c.waitState(f.ID, StateFailed); !strings.Contains(got.Reason, "nothing to rent") {
		t.Errorf("reason = %q", got.Reason)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.released) != 2 {
		t.Errorf("released = %v", r.released)
	}
}
