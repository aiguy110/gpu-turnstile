package jobs

import (
	"context"
	"fmt"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/rental"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// A job with placement rented_only does not queue for a GPU of the cluster: it
// waits for a machine of its own, runs on it as on any node, and that machine
// is destroyed when the job has ended.

// Renter rents machines for jobs; rental.Keeper is one.
type Renter interface {
	// Allowed reports whether the key called name may rent.
	Allowed(name string) bool
	// MaxCost is the most a job's max_cost_usd may be.
	MaxCost() float64
	// MaxRun is the longest a rented job may run.
	MaxRun() time.Duration
	// Machine blocks until the job's machine has joined as the node it
	// returns, renting one unless that has begun already.
	Machine(ctx context.Context, o rental.Order) (node string, err error)
	// Release gives up the job's machine, if it has one.
	Release(job, why string)
	// Why says why the job's machine was released; "" if unknown.
	Why(job string) string
}

func (j Job) rented() bool { return j.Spec.Placement == PlacementRentedOnly }

// checkRent is what submit requires of a rented_only job beyond its spec.
func (m *Manager) checkRent(owner types.KeyInfo, spec Spec, model *Model) error {
	r := m.cfg.Rent
	switch {
	case r == nil:
		return fmt.Errorf("%w: this server does not rent machines", ErrInvalidSpec)
	case !r.Allowed(owner.Name):
		return ErrMayNotRent
	case model != nil:
		return fmt.Errorf("%w: model specs cannot be rented_only yet", ErrInvalidSpec)
	case spec.MaxCostUSD > r.MaxCost():
		return fmt.Errorf("%w: max_cost_usd of a rented job is at most %.2f", ErrInvalidSpec, r.MaxCost())
	case time.Duration(spec.Time.MaxS)*time.Second > r.MaxRun():
		return fmt.Errorf("%w: time.max_s of a rented job is at most %d", ErrInvalidSpec, int(r.MaxRun()/time.Second))
	}
	return nil
}

// rentMachine is waitForGPU for a rented job: it sets j.Node once the machine
// is there. It reports false when the job finished meanwhile or the manager is
// shutting down; the machine, or its plan, stays then.
func (m *Manager) rentMachine(j *Job, cancel <-chan struct{}) bool {
	if m.cfg.Rent == nil {
		m.finish(j, nil, StateFailed, ReasonStart, "this server no longer rents machines")
		return false
	}
	r := j.Spec.Resources
	ctx, stop := m.withCancel(cancel)
	defer stop()
	node, err := m.cfg.Rent.Machine(ctx, rental.Order{
		Job: j.ID, Image: j.ImageRef, VRAMMB: r.VRAMMB, DiskGB: r.DiskGB,
		MaxCostUSD: j.Spec.MaxCostUSD, MaxRun: time.Duration(j.Spec.Time.MaxS) * time.Second,
		Fits: func(o rental.Offer) bool {
			return o.Compute >= r.MinComputeCapability && (r.MinNvidiaDriver == "" || driverAtLeast(o.Driver, r.MinNvidiaDriver))
		},
		Progress: func(msg string) { m.event(j, msg) },
	})
	switch {
	case m.ctx.Err() != nil:
		return false
	case cancelled(cancel):
		m.finish(j, nil, StateCancelled, ReasonCancelled, "cancelled while waiting for a rented machine")
		return false
	case err != nil:
		m.finish(j, nil, StateFailed, ReasonStart, "rent a machine: "+err.Error())
		return false
	}
	j.Node = node
	return true
}
