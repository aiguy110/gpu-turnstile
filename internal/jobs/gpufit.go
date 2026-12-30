package jobs

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
)

// GPU requirements (ROADMAP §3.1). A job that states them goes only to a
// machine where every GPU that jobs get is known to meet them. Without such a
// machine it is refused at submit, or ends with ReasonNoCompatibleGPU when the
// last one goes away while it waits.

// localProbeRetry is how often the controller tries again to list its GPUs.
const localProbeRetry = 30 * time.Second

func (r Resources) needsGPU() bool {
	return r.MinComputeCapability > 0 || r.MinNvidiaDriver != ""
}

// gpuNeeds describes the requirements.
func (r Resources) gpuNeeds() string {
	var needs []string
	if r.MinComputeCapability > 0 {
		needs = append(needs, "compute capability "+formatCapability(r.MinComputeCapability)+" or newer")
	}
	if r.MinNvidiaDriver != "" {
		needs = append(needs, "NVIDIA driver "+r.MinNvidiaDriver+" or newer")
	}
	return strings.Join(needs, " and ")
}

func formatCapability(c float64) string {
	s := strconv.FormatFloat(c, 'f', -1, 64)
	if !strings.Contains(s, ".") {
		s += ".0"
	}
	return s
}

// misfit says why a machine with these GPUs does not meet the requirements, or
// "" if it does. A container is given every GPU that jobs get there, so all of
// them count.
func (r Resources) misfit(gpus []node.GPUInfo) string {
	given, roomy := false, false
	for _, g := range gpus {
		if g.NotForJobs {
			continue
		}
		given = true
		if g.ComputeCapability < r.MinComputeCapability {
			if g.ComputeCapability == 0 {
				return "the compute capability of its " + g.Name + " is unknown"
			}
			return "its " + g.Name + " has compute capability " + formatCapability(g.ComputeCapability)
		}
		if r.MinNvidiaDriver != "" && !driverAtLeast(g.DriverVersion, r.MinNvidiaDriver) {
			return "it has NVIDIA driver " + g.DriverVersion
		}
		roomy = roomy || g.TotalMiB >= r.VRAMMB
	}
	switch {
	case !given:
		return "it gives jobs no GPU"
	case !roomy:
		return fmt.Sprintf("it has no GPU with %d MiB", r.VRAMMB)
	}
	return ""
}

// parseDriver splits a driver version such as "580.95.05" into its numbers.
func parseDriver(v string) ([]uint64, bool) {
	var out []uint64
	for part := range strings.SplitSeq(v, ".") {
		n, err := strconv.ParseUint(part, 10, 32)
		if err != nil {
			return nil, false
		}
		out = append(out, n)
	}
	return out, true
}

// driverAtLeast reports whether version have is known to be at least want.
func driverAtLeast(have, want string) bool {
	h, ok := parseDriver(have)
	w, valid := parseDriver(want)
	if !ok || !valid {
		return false
	}
	for len(h) < len(w) {
		h = append(h, 0)
	}
	return slices.Compare(h, w) >= 0
}

// misfitHere says why this machine cannot meet j's GPU requirements, or "".
// Guarded by placeMu.
func (m *Manager) misfitHere(j Job) string {
	if len(m.cfg.Devices) > 0 && len(m.cfg.LocalGPUs) == 0 {
		return "its GPUs are unknown"
	}
	if len(m.cfg.Devices) == 0 {
		return "it gives jobs no GPU"
	}
	return j.Spec.Resources.misfit(m.cfg.LocalGPUs)
}

// noMatch says why no machine meets j's GPU requirements, or "" if one does,
// even if it is busy, away or short of disk space now. For a job that must
// return to the machine with its files, only that one counts.
// Guarded by placeMu.
func (m *Manager) noMatch(j Job) string {
	if !j.Spec.Resources.needsGPU() {
		return ""
	}
	var why []string
	if !j.Placed || j.Node == "" {
		misfit := m.misfitHere(j)
		if misfit == "" {
			return ""
		}
		why = append(why, "this machine: "+misfit)
	}
	switch {
	case !m.clustered() || j.Placed && j.Node == "":
	case !j.movable():
		reason := "placement is local_only"
		if j.Spec.Placement != PlacementLocalOnly {
			reason = "its image is only here"
		}
		why = append(why, "the job cannot run on another node: "+reason)
	default:
		recs, err := m.cfg.Nodes.All()
		if err != nil {
			m.log.Error("list nodes", "err", err)
			return "" // unknown until the next look
		}
		for _, w := range recs {
			if m.beside(w) || j.Placed && w.Name != j.Node {
				continue
			}
			var misfit string
			switch {
			case w.LastSeen.IsZero():
				misfit = "it has never reported"
			case w.Runtime == "":
				misfit = "it runs no jobs"
			case len(w.GPUs) == 0 && w.ProbeError != "":
				misfit = "its GPUs are unknown: " + w.ProbeError
			case len(w.GPUs) == 0:
				misfit = "it has no GPU"
			default:
				misfit = m.misfitNode(j, w)
			}
			if misfit == "" {
				return ""
			}
			why = append(why, "node "+w.Name+": "+misfit)
		}
	}
	return "the job needs " + j.Spec.Resources.gpuNeeds() + "; " + strings.Join(why, "; ")
}

// misfitNode says why j can never run on node w, which runs jobs, as it is, or
// "". It leaves out what changes by itself: free disk space, and whether the
// node is available.
func (m *Manager) misfitNode(j Job, w nodes.Record) string {
	for _, c := range j.Spec.Caches {
		if !slices.Contains(w.Caches, c.Name) {
			return "it has no cache " + c.Name
		}
	}
	if len(j.Spec.Inputs) > 0 && !w.Inputs || len(j.Spec.Ports) > 0 && !w.Ports {
		return "its agent is too old for the job's inputs or ports"
	}
	if j.Spec.Resources.needsGPU() {
		return j.Spec.Resources.misfit(w.GPUs)
	}
	if !slices.ContainsFunc(w.GPUs, func(g node.GPUInfo) bool { return g.TotalMiB >= j.Spec.Resources.VRAMMB }) {
		return fmt.Sprintf("it has no GPU with %d MiB", j.Spec.Resources.VRAMMB)
	}
	return ""
}

// checkGPU fails with ErrNoCompatibleGPU when no machine meets the GPU
// requirements of a job that is being submitted.
func (m *Manager) checkGPU(j Job) error {
	m.placeMu.Lock()
	defer m.placeMu.Unlock()
	if why := m.noMatch(j); why != "" {
		return fmt.Errorf("%w: %s", ErrNoCompatibleGPU, why)
	}
	return nil
}

// matchWatch notices a waiting job that no machine can take any more. A probe
// that fails once, e.g. while a driver is being upgraded, does not count.
type matchWatch struct{ since time.Time }

// lost returns why no machine has met j's requirements for Config.NoMatchGrace,
// or "".
func (w *matchWatch) lost(m *Manager, j Job) string {
	m.placeMu.Lock()
	why := m.noMatch(j)
	m.placeMu.Unlock()
	switch {
	case why == "":
		w.since = time.Time{}
	case w.since.IsZero():
		w.since = time.Now()
	case time.Since(w.since) >= m.cfg.NoMatchGrace:
		return why
	}
	return ""
}

// awaitMatch holds a pending job back from pulling its image while no machine
// meets its GPU requirements, as can be after a restart. It reports false when
// the job finished or the manager is shutting down.
func (m *Manager) awaitMatch(j *Job, cancel <-chan struct{}) bool {
	if !j.Spec.Resources.needsGPU() {
		return true
	}
	var tick *time.Ticker
	var w matchWatch
	for {
		if why := w.lost(m, *j); why != "" {
			m.finish(j, nil, StateFailed, ReasonNoCompatibleGPU, "no compatible GPU: "+why)
			return false
		}
		if w.since.IsZero() {
			return true
		}
		if tick == nil {
			tick = time.NewTicker(remotePoll)
			defer tick.Stop()
		}
		select {
		case <-tick.C:
		case <-cancel:
			m.finish(j, nil, StateCancelled, ReasonCancelled, "cancelled while queued")
			return false
		case <-m.ctx.Done():
			return false
		}
	}
}

// probeLocal lists this machine's GPUs, trying again until it can.
func (m *Manager) probeLocal() {
	defer m.wg.Done()
	tick := time.NewTicker(localProbeRetry)
	defer tick.Stop()
	for {
		ctx, stop := context.WithTimeout(m.ctx, 10*time.Second)
		gpus, err := m.cfg.ProbeGPUs(ctx)
		stop()
		if err == nil {
			m.placeMu.Lock()
			m.cfg.LocalGPUs = gpus
			m.placeMu.Unlock()
			m.log.Info("listed this machine's GPUs", "gpus", len(gpus))
			return
		}
		select {
		case <-tick.C:
		case <-m.ctx.Done():
			return
		}
	}
}
