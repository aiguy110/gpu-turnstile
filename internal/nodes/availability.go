package nodes

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Why a volatile node takes no jobs (Report.Unavailable). The controller then
// moves the jobs it has elsewhere.
const (
	OnBattery    = "on battery"
	GoingToSleep = "going to sleep"
	ShuttingDown = "shutting down"
)

// idleLeave is how long a machine without jobs waits for the controller to
// learn that it leaves.
const idleLeave = 2 * time.Second

// Availability is whether a volatile node can have jobs now. The Agent reports
// every change at once.
type Availability struct {
	changed chan struct{}

	mu      sync.Mutex
	battery bool
	leaving string        // GoingToSleep or ShuttingDown
	gone    chan struct{} // closed when the node may leave; nil unless leaving
	busy    bool          // the last report had a job whose results were not sent
}

func NewAvailability() *Availability {
	return &Availability{changed: make(chan struct{}, 1)}
}

// SetBattery records whether the machine runs on battery.
func (v *Availability) SetBattery(on bool) {
	v.mu.Lock()
	changed := v.battery != on
	v.battery = on
	v.mu.Unlock()
	if changed {
		notify(v.changed)
	}
}

// Leave announces that the machine is about to stop for reason and returns once
// the controller knows and has the results of the node's jobs, or ctx is done.
// The node stays unavailable until Stay.
func (v *Availability) Leave(ctx context.Context, reason string) {
	gone := make(chan struct{})
	v.mu.Lock()
	v.leaving, v.gone = reason, gone
	v.mu.Unlock()
	notify(v.changed)
	idle := time.NewTimer(idleLeave)
	defer idle.Stop()
	for {
		select {
		case <-gone:
			return
		case <-idle.C: // nothing to save, so an unreachable controller must not hold up the machine
			v.mu.Lock()
			busy := v.busy
			v.mu.Unlock()
			if !busy {
				return
			}
		case <-ctx.Done():
			return
		}
	}
}

// Stay ends what Leave announced.
func (v *Availability) Stay() {
	v.mu.Lock()
	v.leaving, v.gone = "", nil
	v.mu.Unlock()
	notify(v.changed)
}

// unavailable is why the node can have no jobs, empty if it can.
func (v *Availability) unavailable() string {
	if v == nil {
		return ""
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.leaving == "" && v.battery {
		return OnBattery
	}
	return v.leaving
}

// changes receives after every change; never without v.
func (v *Availability) changes() <-chan struct{} {
	if v == nil {
		return nil
	}
	return v.changed
}

// reporting is called with every report about to be sent.
func (v *Availability) reporting(rep Report) {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.busy = slices.ContainsFunc(rep.Jobs, func(j JobStatus) bool { return !j.Collected })
}

// reported is called once the controller has rep.
func (v *Availability) reported(rep Report) {
	if v == nil {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.gone != nil && rep.Unavailable == v.leaving && !v.busy && !closed(v.gone) {
		close(v.gone)
	}
}
