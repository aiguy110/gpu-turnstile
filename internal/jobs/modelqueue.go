package jobs

import (
	"math"
	"sync"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// modelPlace is where a model's current job is queued or running: a node, or
// "" for this machine.
type modelPlace struct {
	job, node string
}

// ModelQueue is the GPU queue as /v1 sees it: a request waits in the queue of
// whichever machine has its model's job, and moves with the job while that
// looks for a machine.
type ModelQueue struct{ m *Manager }

// ModelQueue returns the queue for the requests to model jobs.
func (m *Manager) ModelQueue() ModelQueue { return ModelQueue{m} }

// Acquire queues LLM request spec beside its model's job.
func (q ModelQueue) Acquire(spec types.AcquireSpec) types.Ticket {
	m := q.m
	if !m.clustered() {
		return m.sched.Acquire(spec)
	}
	if spec.StartBy.IsZero() {
		spec.StartBy = time.Now().Add(m.cfg.DefaultMaxWait) // the same in every queue
	}
	m.placeMu.Lock()
	defer m.placeMu.Unlock()
	// Without a job in a queue yet, it waits here for moveModel.
	t := &modelTicket{m: m, spec: spec, node: m.models[spec.Model].node,
		granted: make(chan struct{}), moved: make(chan struct{}, 1), released: make(chan struct{})}
	t.at = m.queueOf(t.node).Acquire(spec)
	if granted(t.at) {
		close(t.granted)
		return t
	}
	if m.requests[spec.Model] == nil {
		m.requests[spec.Model] = make(map[*modelTicket]bool)
	}
	m.requests[spec.Model][t] = true
	go t.follow()
	return t
}

// EstimateStart is types.Scheduler's for an LLM request, or for the job of a
// model, which it estimates for the machine the job is on or would go to.
func (q ModelQueue) EstimateStart(spec types.AcquireSpec) (at time.Time, known bool) {
	m := q.m
	if !m.clustered() {
		return m.sched.EstimateStart(spec)
	}
	m.placeMu.Lock()
	defer m.placeMu.Unlock()
	cur, placed := m.models[spec.Model]
	if spec.Kind == types.KindLLM {
		return m.queueOf(cur.node).EstimateStart(spec)
	}
	if placed {
		m.mu.Lock()
		waits := m.tickets[cur.job] != nil
		m.mu.Unlock()
		if !waits { // it has its GPU; a node may still be pulling the image
			return time.Now(), true
		}
		return m.queueOf(cur.node).EstimateStart(spec)
	}
	j, err := m.modelJob(spec)
	if err != nil {
		return time.Now(), false
	}
	name, ok := m.place(&j, "", false)
	if !ok {
		return time.Now(), false
	}
	return m.queueOf(name).EstimateStart(spec)
}

// modelJob is the job that the router would submit for the model of spec.
func (m *Manager) modelJob(spec types.AcquireSpec) (Job, error) {
	ns, err := m.cfg.Specs.Get(string(spec.Model))
	if err != nil {
		return Job{}, err
	}
	s, err := ns.submission(Spec{Named: ns.Name, Spare: spec.Spare})
	if err == nil {
		err = s.normalize(m.cfg.Caches)
	}
	if err != nil {
		return Job{}, err
	}
	s.MaxWait = int(m.cfg.DefaultMaxWait / time.Second)
	if !spec.StartBy.IsZero() {
		s.MaxWait = int(math.Ceil(time.Until(spec.StartBy).Seconds()))
	}
	return Job{Spec: s, Model: ns.Model, Priority: spec.Priority, CreatedAt: time.Now()}, nil
}

// placeSpec is j's queue request for comparing machines. A model job is as
// urgent as the requests waiting for it, as in a queue. Guarded by placeMu.
func (m *Manager) placeSpec(j Job) types.AcquireSpec {
	a := m.acquireSpec(j)
	if j.Model == nil {
		return a
	}
	for t := range m.requests[a.Model] {
		if granted(t.at) {
			continue // served by an earlier job
		}
		a.Spare = false
		a.Priority = max(a.Priority, t.spec.Priority)
		if t.spec.StartBy.Before(a.StartBy) {
			a.StartBy = t.spec.StartBy
		}
	}
	return a
}

// moveModel makes the queue called name the one for model job j and moves the
// requests waiting for the model there. Called just before j joins that queue,
// so that they are granted together with it and nothing can evict it between.
// Guarded by placeMu.
func (m *Manager) moveModel(j Job, name string) {
	model := types.Model(j.Spec.Named)
	m.models[model] = modelPlace{job: j.ID, node: name}
	for t := range m.requests[model] {
		// A granted one still uses the model's previous job.
		if t.node == name || granted(t.at) {
			continue
		}
		t.at.Release()
		t.node, t.at = name, m.queueOf(name).Acquire(t.spec)
		select {
		case t.moved <- struct{}{}:
		default:
		}
	}
}

// forgetModel is called when model job j has ended.
func (m *Manager) forgetModel(j Job) {
	m.placeMu.Lock()
	defer m.placeMu.Unlock()
	if model := types.Model(j.Spec.Named); m.models[model].job == j.ID {
		delete(m.models, model)
	}
}

// modelTicket is an LLM request's place in the queue of the machine that has
// its model's job.
type modelTicket struct {
	m        *Manager
	spec     types.AcquireSpec
	granted  chan struct{}
	moved    chan struct{}
	released chan struct{}
	release  sync.Once

	// Guarded by Manager.placeMu.
	node string
	at   types.Ticket
}

// follow passes the grant on from whichever queue t is in.
func (t *modelTicket) follow() {
	for {
		select {
		case <-t.current().Granted():
			close(t.granted)
			return
		case <-t.moved:
		case <-t.released:
			return
		}
	}
}

func (t *modelTicket) current() types.Ticket {
	t.m.placeMu.Lock()
	defer t.m.placeMu.Unlock()
	return t.at
}

func (t *modelTicket) Granted() <-chan struct{}         { return t.granted }
func (t *modelTicket) RevokeRequested() <-chan struct{} { return t.current().RevokeRequested() }
func (t *modelTicket) Heartbeat() bool                  { return t.current().Heartbeat() }
func (t *modelTicket) Status() types.TicketStatus       { return t.current().Status() }

func (t *modelTicket) Release() {
	t.release.Do(func() {
		t.m.placeMu.Lock()
		defer t.m.placeMu.Unlock()
		if ts := t.m.requests[t.spec.Model]; ts != nil {
			delete(ts, t)
			if len(ts) == 0 {
				delete(t.m.requests, t.spec.Model)
			}
		}
		t.at.Release()
		close(t.released)
	})
}
