package jobs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/node"
	"github.com/aiguy110/gpu-turnstile/internal/nodes"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Remote placement. Every node has a GPU queue of its own on the controller.
// Jobs that may run on a node wait in this machine's queue and move to a node
// as soon as they can start there, so work spreads without anyone guessing
// runtimes: on a free GPU first, else beside other jobs, else in place of idle
// model jobs. After its first attempt a job returns to the machine that has its
// output and checkpoint files, unless that node is lost. A volatile node
// (ROADMAP §5.4) sends those files back instead, so the job is free to go
// anywhere, and when it becomes unavailable its jobs are stopped and requeued.

// Why the controller is stopping a job on its node (Job.Stopping).
const (
	stopCancelled = "cancelled"
	stopPreempted = "preempted"
	stopIdle      = "idle"
	stopEvicted   = "evicted"
	stopDrained   = "drained" // the node became unavailable
)

// modelDrain is how long a model job on a node that went on battery may finish
// the requests it is serving.
const modelDrain = time.Minute

// remotePoll is how often a waiting job looks for a free node, and a remote
// one checks that its node is alive.
const remotePoll = time.Second

// movable reports whether j may run on a node. An image that is only here
// cannot be pulled by one.
func (j Job) movable() bool {
	return j.Spec.Placement != PlacementLocalOnly &&
		!j.LocalImage && !strings.HasPrefix(j.Spec.Image, "localhost/")
}

// toleratesInterruption reports whether j may run on a volatile node.
func (j Job) toleratesInterruption() bool {
	return j.Spec.Retries > 0 || j.Spec.Preemption.Mode != PreemptNone
}

func (m *Manager) clustered() bool { return len(m.cfg.NodeQueues) > 0 }

// queueOf returns the GPU queue of a node, or of this machine for "". It is
// nil for a node that is no longer configured.
func (m *Manager) queueOf(name string) types.Scheduler {
	if name == "" {
		return m.sched
	}
	return m.cfg.NodeQueues[name]
}

// fitsHere reports whether this machine is an option for j when nodes are too.
func (m *Manager) fitsHere(j Job) bool {
	if len(m.cfg.Devices) == 0 {
		return false // without a GPU
	}
	if j.Spec.Resources.needsGPU() {
		return m.misfitHere(j) == ""
	}
	return len(m.cfg.LocalGPUs) == 0 || slices.ContainsFunc(m.cfg.LocalGPUs, func(g node.GPUInfo) bool {
		return g.TotalMiB >= j.Spec.Resources.VRAMMB
	})
}

// beside reports whether w is a node agent on this machine. It has the GPU
// that this machine's own queue already hands out.
func (m *Manager) beside(w nodes.Record) bool {
	return len(m.cfg.Devices) > 0 && (w.Hostname == m.hostname || slices.ContainsFunc(w.GPUs, func(g node.GPUInfo) bool {
		return slices.ContainsFunc(m.cfg.LocalGPUs, func(l node.GPUInfo) bool { return l.UUID == g.UUID })
	}))
}

// fitsNode reports whether j can run on node w.
func (m *Manager) fitsNode(j Job, w nodes.Record) bool {
	if m.beside(w) || w.Volatile && !j.toleratesInterruption() || m.misfitNode(j, w) != "" {
		return false
	}
	var inputs int64 // the node may have to fetch them all
	for _, in := range j.Spec.Inputs {
		size, _ := m.cfg.Blobs.Size(in.Src)
		inputs += size
	}
	return w.DiskFreeMB > j.Spec.Resources.DiskGB<<10+int(inputs>>20)
}

// place picks the queue j should wait in: "" for this machine's, else a
// node's. ok is false while no machine can take it. current is the queue it
// waits in now, if queued.
func (m *Manager) place(j *Job, current string, queued bool) (name string, ok bool) {
	needsGPU := j.Spec.Resources.needsGPU()
	if !m.clustered() || !j.movable() {
		return "", !needsGPU || m.fitsHere(*j)
	}
	if j.Placed {
		if j.Node == "" || !m.cfg.Nodes.Lost(j.Node) {
			return j.Node, m.noMatch(*j) == ""
		}
		j.Placed = false // its files are gone with the node
	}
	known, workers, err := m.cfg.Nodes.Workers()
	if err != nil {
		m.log.Error("list nodes", "err", err)
	}
	unfit := func(w nodes.Record) bool { return !m.fitsNode(*j, w) }
	workers = slices.DeleteFunc(workers, unfit)
	known = slices.DeleteFunc(known, func(w nodes.Record) bool {
		w.Volatile = false // a job too fragile for it waits for another node
		return unfit(w)
	})
	here, spec := m.fitsHere(*j), m.placeSpec(*j)
	stays := queued && (current == "" && here ||
		slices.ContainsFunc(workers, func(w nodes.Record) bool { return w.Name == current }))
	if stays && m.queueOf(current).CanStart(spec) != types.StartLater {
		return current, true // models may be making room for it already
	}
	type machine struct {
		name   string
		rivals []types.AcquireSpec
	}
	var machines []machine
	if here {
		machines = append(machines, machine{})
	}
	for _, w := range workers {
		machines = append(machines, machine{w.Name, m.rivals(*j, w)})
	}
	if spec.Model == "" && spec.VRAMMB > 0 {
		// Work spreads before it shares a GPU; only models go anywhere they fit.
		alone := spec
		alone.VRAMMB = 0
		for _, c := range machines {
			if m.queueOf(c.name).CanStart(alone, c.rivals...) == types.StartNow {
				return c.name, true
			}
		}
	}
	first := map[types.Start]machine{} // by when j can start there
	for _, c := range machines {
		start := m.queueOf(c.name).CanStart(spec, c.rivals...)
		if _, ok := first[start]; !ok {
			first[start] = c
		}
	}
	if c, ok := first[types.StartNow]; ok {
		return c.name, true
	}
	if c, ok := first[types.StartUnknown]; ok {
		// Known at the next look, so it is too early to evict anything elsewhere.
		switch {
		case stays:
			return current, true
		case here && len(c.rivals) > 0:
			return "", true // that queue does not know them
		}
		return c.name, true
	}
	if c, ok := first[types.StartEvicts]; ok {
		return c.name, true
	}
	if here || len(known) == 0 && !needsGPU {
		return "", true // no node will ever do better
	}
	if stays {
		return current, true // its own wait counts in the estimates
	}
	var soonest time.Time
	soonestKnown := false
	for _, w := range workers {
		at, sure := m.queueOf(w.Name).EstimateStart(spec)
		if name == "" || sure && !soonestKnown || sure == soonestKnown && at.Before(soonest) {
			name, soonest, soonestKnown = w.Name, at, sure
		}
	}
	return name, name != ""
}

// rivals are the queue requests of the other waiting jobs that could take node
// w. Guarded by placeMu.
func (m *Manager) rivals(j Job, w nodes.Record) (out []types.AcquireSpec) {
	for id, o := range m.waiting {
		if id != j.ID && !o.Placed && m.fitsNode(o, w) {
			out = append(out, m.placeSpec(o))
		}
	}
	return out
}

// queued is a job's place in a queue and whose GPU that is for. The zero value
// waits nowhere.
type queued struct {
	node   string
	ticket types.Ticket
}

// enqueue puts j in the queue it should wait in, moving it out of q's if that
// is another one.
func (m *Manager) enqueue(j *Job, q queued) queued {
	m.placeMu.Lock()
	defer m.placeMu.Unlock()
	if q.ticket != nil && granted(q.ticket) {
		return q
	}
	name, ok := m.place(j, q.node, q.ticket != nil)
	if ok && q.ticket != nil && name == q.node {
		return q
	}
	if q.ticket != nil {
		q.ticket.Release()
	}
	q = queued{}
	if ok {
		if j.Model != nil {
			m.moveModel(*j, name)
		}
		q = queued{node: name, ticket: m.queueOf(name).Acquire(m.acquireSpec(*j))}
	} else if j.Model != nil {
		delete(m.models, types.Model(j.Spec.Named))
	}
	m.mu.Lock()
	if ok {
		m.tickets[j.ID] = q.ticket
	} else {
		delete(m.tickets, j.ID)
	}
	m.mu.Unlock()
	if m.clustered() && j.movable() {
		m.waiting[j.ID] = *j
	}
	return q
}

func (m *Manager) dequeue(id string) {
	m.placeMu.Lock()
	delete(m.waiting, id)
	m.placeMu.Unlock()
	m.mu.Lock()
	delete(m.tickets, id)
	m.mu.Unlock()
}

// estimateStart is when j would start if it were submitted now.
func (m *Manager) estimateStart(j Job) time.Time {
	m.placeMu.Lock()
	name, ok := m.place(&j, "", false)
	m.placeMu.Unlock()
	if !ok {
		return time.Now() // unknown
	}
	at, _ := m.queueOf(name).EstimateStart(m.acquireSpec(j))
	return at
}

// desiredJob is j's current attempt as its node should run it.
func (m *Manager) desiredJob(j Job) nodes.DesiredJob {
	d := nodes.DesiredJob{
		ID: j.ID, Attempt: j.Attempt, Image: j.ImageRef, Command: j.Spec.Command,
		Env: jobEnv(j), Labels: j.Spec.Labels, CPU: j.Spec.Resources.CPU, MemMB: j.Spec.Resources.MemMB,
		MaxS: j.Spec.Time.MaxS, StopGraceS: int(m.cfg.StopGrace / time.Second),
		Ports: j.Spec.nodePorts(), Ready: j.Spec.readyCheck(), Restore: j.FilesHere && !j.Placed,
	}
	if v := j.Spec.Resources.VRAMMB; v > 0 {
		d.VRAMLimitMB = v + m.cfg.VRAMToleranceMB
	}
	for _, o := range j.Spec.Outputs {
		d.Dirs = append(d.Dirs, nodes.JobDir{Name: nodes.OutputsDir + "/" + o.Name(), Container: o.Container})
	}
	if c := j.Spec.Preemption.CheckpointDir; c != "" {
		d.Dirs = append(d.Dirs, nodes.JobDir{Name: nodes.CheckpointDir, Container: c})
	}
	for _, c := range j.Spec.Caches {
		d.Caches = append(d.Caches, nodes.JobCache{Name: c.Name, Container: c.Container, ReadOnly: c.ReadOnly})
	}
	for _, in := range j.Spec.Inputs {
		n := nodes.JobInput{Digest: in.Blob(), Container: in.Container}
		if in.Linked {
			n.Source, n.Size = in.Src, in.Size
		}
		d.Inputs = append(d.Inputs, n)
	}
	switch j.Stopping {
	case stopCancelled, stopIdle, stopEvicted:
		d.Stop = true
	case stopDrained:
		d.Stop = true
		if j.Spec.Preemption.Mode != PreemptNone {
			d.StopGraceS = int(preemptGrace(j) / time.Second)
		}
	case stopPreempted:
		d.Stop, d.StopGraceS = true, int(preemptGrace(j)/time.Second)
	}
	return d
}

// runRemote has j.Node run the job's current attempt and follows it until the
// controller has its result, log and outputs. A job adopted after a restart
// goes on where it was. It reports false when the manager shuts down.
func (m *Manager) runRemote(j *Job, t types.Ticket, cancel <-chan struct{}) (attemptEnd, bool) {
	if j.State != StateRunning {
		j.State = StateRunning
		j.ReadyAt, j.Endpoints = time.Time{}, nil
		m.event(j, "sent to node "+j.Node)
	}
	reports, unwatch := m.cfg.Nodes.WatchReports(j.Node)
	defer unwatch()
	revision, err := m.cfg.Nodes.SetJob(j.Node, m.desiredJob(*j))
	if err != nil && !errors.Is(err, nodes.ErrNodeLost) {
		return attemptEnd{state: StateFailed, code: ReasonStart, reason: "send to node " + j.Node + ": " + err.Error()}, true
	}
	stop := func(why string) {
		j.Stopping = why
		if err := m.store.Update(*j); err != nil {
			m.log.Error("persist job", "id", j.ID, "err", err)
		}
		if _, err := m.cfg.Nodes.SetJob(j.Node, m.desiredJob(*j)); err != nil {
			m.log.Error("stop job on node", "id", j.ID, "node", j.Node, "err", err)
		}
	}
	var revoke <-chan struct{}
	if t != nil && (j.Spec.Preemption.Mode != PreemptNone || j.Model != nil) {
		revoke = t.RevokeRequested()
	}
	poll := time.NewTicker(remotePoll)
	defer poll.Stop()
	var p *ports // once the node found the job ready
	var ready <-chan portsReady
	var idle <-chan struct{}
	closePorts := func() {
		if p != nil {
			p.close()
			p, ready, idle = nil, nil, nil
		}
	}
	defer closePorts()
	var unavailableAt time.Time
	slow := ""
	for {
		st, err := m.cfg.Nodes.Job(j.Node, j.ID, j.Attempt, revision)
		switch {
		case errors.Is(err, nodes.ErrNodeLost), errors.Is(err, nodes.ErrJobMissing):
			reason := "node " + j.Node + ": " + err.Error()
			if j.rented() && m.cfg.Rent != nil {
				if why := m.cfg.Rent.Why(j.ID); why != "" {
					reason = why
				}
			}
			return m.remoteEnd(j, attemptEnd{state: StateFailed, code: ReasonRuntime, lost: true, reason: reason}), true
		case errors.Is(err, nodes.ErrNotReported):
		case err != nil:
			m.log.Error("read job status", "id", j.ID, "node", j.Node, "err", err)
		default:
			m.observe(j, st)
			if st.Slow != slow && !st.Collected {
				slow = st.Slow
				m.event(j, "node "+j.Node+" has "+slow)
			}
			if p == nil && len(j.Spec.Ports) > 0 && st.State == nodes.JobRunning && !st.ReadyAt.IsZero() {
				p = m.startPorts(*j, m.remotePorts(*j))
				ready, idle = p.ready, p.idle
			}
			if st.State.Final() {
				closePorts()
				if len(j.Endpoints) > 0 {
					j.Endpoints = nil
					if err := m.store.Update(*j); err != nil {
						m.log.Error("persist job", "id", j.ID, "err", err)
					}
				}
			}
			if st.State.Final() && t != nil {
				t.Release() // its GPU is free while the results are sent
			}
			if st.Collected {
				j.ExitCode = st.ExitCode
				return m.remoteEnd(j, m.endOf(*j, st)), true
			}
		}
		if _, why := m.cfg.Nodes.Volatile(j.Node); why == "" {
			unavailableAt = time.Time{}
		} else if j.Stopping == "" && !st.State.Final() {
			if unavailableAt.IsZero() {
				unavailableAt = time.Now()
				m.event(j, fmt.Sprintf("node %s is %s; stopping the job there", j.Node, why))
			}
			if why != nodes.OnBattery || !m.serving(*j) || time.Since(unavailableAt) > modelDrain {
				stop(stopDrained)
			}
		}
		select {
		case <-reports:
		case <-poll.C:
		case r := <-ready:
			ready = nil
			if r.err != nil {
				return m.remoteEnd(j, attemptEnd{state: StateFailed, code: ReasonRuntime, reason: r.err.Error()}), true
			}
			m.ready(j, r.endpoints)
		case <-idle:
			idle = nil
			if j.Stopping == "" {
				stop(stopIdle)
			}
		case <-cancel:
			cancel = nil
			stop(stopCancelled)
		case <-revoke:
			revoke = nil
			switch {
			case j.Stopping != "":
			case j.Model != nil:
				stop(stopEvicted)
			default:
				stop(stopPreempted)
			}
		case <-m.ctx.Done():
			return attemptEnd{}, false
		}
	}
}

// serving reports whether model job j, on a node, is answering requests.
func (m *Manager) serving(j Job) bool {
	q := m.queueOf(j.Node)
	return j.Model != nil && len(j.Endpoints) > 0 && q != nil &&
		slices.ContainsFunc(q.Snapshot().Holders, func(h types.TicketStatus) bool {
			return h.Kind == types.KindLLM && h.Model == types.Model(j.Spec.Named)
		})
}

// observe records what the node reported about j's current attempt.
func (m *Manager) observe(j *Job, st nodes.JobStatus) {
	if st.PeakVRAMMB > j.PeakVRAMMB {
		j.PeakVRAMMB = st.PeakVRAMMB
		if err := m.store.Update(*j); err != nil {
			m.log.Error("persist job", "id", j.ID, "err", err)
		}
	}
	if st.StartedAt.IsZero() || !j.Deadline.IsZero() {
		return
	}
	// The node's clock may run ahead.
	j.StartedAt = st.StartedAt
	if now := time.Now().UTC(); j.StartedAt.After(now) {
		j.StartedAt = now
	}
	j.Deadline = j.StartedAt.Add(time.Duration(j.Spec.Time.MaxS) * time.Second)
	j.ContainerID = st.ContainerID
	m.event(j, startedMessage(*j)+" on node "+j.Node)
}

// endOf translates the final status of j's attempt on its node.
func (m *Manager) endOf(j Job, st nodes.JobStatus) attemptEnd {
	end := attemptEnd{state: StateFailed, code: ReasonRuntime, reason: "node " + j.Node + ": " + st.Reason, filesHere: st.CheckpointSent}
	if !st.StartedAt.IsZero() {
		end.ran = st.FinishedAt.Sub(st.StartedAt)
	}
	switch st.ReasonCode {
	case nodes.ReasonExited:
		if st.ExitCode != nil {
			ran := end.ran
			end = exitedEnd(*st.ExitCode)
			end.ran, end.filesHere = ran, st.CheckpointSent
		}
	case nodes.ReasonMaxS:
		end.state, end.code, end.reason = StateTimedOut, ReasonMaxS, st.Reason
	case nodes.ReasonVRAMExceeded:
		end.code, end.reason = ReasonVRAMExceeded, m.overVRAM(j, st.PeakVRAMMB)
	case nodes.ReasonImage, nodes.ReasonStart:
		// The controller could pull the image, so another try may work.
		end.code = ReasonStart
	}
	if st.State == nodes.JobExited && st.Warning != "" {
		end.reason += "; " + st.Warning
	}
	return end
}

// remoteEnd closes the attempt's log. An attempt that was being stopped ended
// for that reason, whatever became of it.
func (m *Manager) remoteEnd(j *Job, end attemptEnd) attemptEnd {
	j.Endpoints = nil
	if err := m.closeRemoteLog(*j); err != nil {
		m.log.Warn("save job logs", "id", j.ID, "err", err)
	}
	volatile, _ := m.cfg.Nodes.Volatile(j.Node)
	switch j.Stopping {
	case "":
		// It opted in to being interrupted, which such a node does by vanishing.
		if end.lost && volatile && j.Model == nil && j.Spec.Preemption.Mode != PreemptNone {
			end.preempted = true
		}
	case stopDrained:
		switch {
		case end.code != ReasonRuntime && end.code != ReasonStart: // it ended by itself just before
		case j.Model != nil:
			end = evictedEnd
			end.reason = "evicted: node " + j.Node + " became unavailable"
		default:
			end.preempted, end.reason = true, "node "+j.Node+" became unavailable"
		}
	case stopCancelled:
		end.state, end.code, end.reason = StateCancelled, ReasonCancelled, "cancelled while running"
	case stopPreempted:
		end.preempted, end.reason = true, preemptedEnd.reason
	case stopIdle:
		end = idleEnd(*j)
	case stopEvicted:
		end = evictedEnd
	}
	return end
}

// dropRemote deletes what j's node still has of it.
func (m *Manager) dropRemote(j *Job) {
	if err := m.cfg.Nodes.KeepJobs(j.Node, func(id string) bool { return id != j.ID }); err != nil && !errors.Is(err, nodes.ErrNodeLost) {
		m.log.Error("remove job from node", "id", j.ID, "node", j.Node, "err", err)
	}
}

// dropStale makes nodes forget the jobs that ended, or moved, just before the
// controller last stopped.
func (m *Manager) dropStale(unfinished []Job) error {
	for name := range m.cfg.NodeQueues {
		err := m.cfg.Nodes.KeepJobs(name, func(id string) bool {
			return slices.ContainsFunc(unfinished, func(j Job) bool {
				return j.ID == id && j.Node == name && (j.State == StateRunning || j.Placed)
			})
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// jobFiles is where the files of an attempt running on a node go.
func (m *Manager) jobFiles(name, id string, attempt int) (files nodes.AttemptFiles, ok bool) {
	j, ok, err := m.store.Get(id)
	if err != nil {
		m.log.Error("read job", "id", id, "err", err)
	}
	if !ok || j.State != StateRunning || j.Node != name || j.Attempt != attempt {
		return files, false
	}
	files = nodes.AttemptFiles{Log: m.remoteLogPath(j), Outputs: m.ArtifactsDir(id)}
	if j.Spec.Preemption.CheckpointDir != "" && j.Stopping != stopCancelled {
		files.Checkpoint = m.CheckpointDir(id)
	}
	return files, true
}

// remoteLogPath holds the log of j's current attempt while it is on a node.
func (m *Manager) remoteLogPath(j Job) string {
	return filepath.Join(m.JobDir(j.ID), "attempt-"+strconv.Itoa(j.Attempt)+".log")
}

// closeRemoteLog moves the attempt's log to the end of logs.txt.
func (m *Manager) closeRemoteLog(j Job) error {
	path := m.remoteLogPath(j)
	f, err := os.Open(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	if err := m.appendLogs(j, func(w io.Writer) error { _, err := io.Copy(w, f); return err }); err != nil {
		return err
	}
	return os.Remove(path)
}

// remoteLogs writes what has arrived of the log of j's running attempt,
// following it to the attempt's end when follow is set. finished holds the
// logs of finished attempts, read to its end; nil when there was none.
func (m *Manager) remoteLogs(ctx context.Context, j Job, follow bool, finished *os.File, w io.Writer) error {
	var live *os.File
	for {
		cur, ok, err := m.store.Get(j.ID)
		if err != nil {
			return err
		}
		over := !ok || cur.State != StateRunning || cur.Attempt != j.Attempt
		if live == nil {
			live, err = os.Open(m.remoteLogPath(j))
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
			if err == nil {
				defer live.Close()
				if j.mayRerun() {
					fmt.Fprint(w, attemptHeader(j.Attempt))
				}
			}
		}
		switch {
		case live != nil:
			_, err = io.Copy(w, live)
		case over: // it moved to logs.txt before it was ever opened
			if finished == nil {
				finished, err = os.Open(m.LogPath(j.ID))
				if errors.Is(err, fs.ErrNotExist) {
					return nil
				}
				if err != nil {
					return err
				}
				defer finished.Close()
			}
			_, err = io.Copy(w, finished)
		default:
			err = nil
		}
		if err != nil || over || !follow {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(remotePoll / 2):
		}
	}
}
