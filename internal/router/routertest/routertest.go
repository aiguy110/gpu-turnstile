// Package routertest provides an in-memory job manager for tests of the
// router and its users.
package routertest

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/aiguy110/gpu-turnstile/internal/jobs"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// ModelSpec is a valid named model spec serving on its "api" port; append
// more model-block fields indented by two spaces.
const ModelSpec = `
kind: service
image: llama
command: [llama-server, --port, "8080"]
time: { max_s: 86400 }
ports: [{ name: api, container: 8080, proto: http }]
ready: { http: /health }
model:
  port: api
`

// WriteSpecs writes the named spec files (name → YAML body) to a temporary
// directory.
func WriteSpecs(t testing.TB, files map[string]string) *jobs.Specs {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name+".yaml"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return &jobs.Specs{Dir: dir}
}

// Jobs implements router.Jobs. A submitted job is running and ready on Addr
// at once, or stays queued when Addr is empty; Set moves jobs on.
type Jobs struct {
	Specs *jobs.Specs
	Addr  string
	// ToReady is the start-to-ready time recorded on jobs started at once.
	ToReady time.Duration
	// SubmitErr makes every Submit fail.
	SubmitErr error

	mu      sync.Mutex
	jobs    map[string]jobs.Job
	order   []string // creation order
	subs    map[string][]chan jobs.Event
	submits int
}

// New returns a fake job manager running specs' models on addr.
func New(specs *jobs.Specs, addr string) *Jobs {
	return &Jobs{Specs: specs, Addr: addr, jobs: map[string]jobs.Job{}, subs: map[string][]chan jobs.Event{}}
}

func (f *Jobs) Submit(owner types.KeyInfo, spec jobs.Spec) (jobs.Job, bool, error) {
	var model *jobs.Model
	if spec.Named != "" {
		ns, err := f.Specs.Get(spec.Named)
		if err != nil {
			return jobs.Job{}, false, err
		}
		model = ns.Model
	}
	now := time.Now()
	f.mu.Lock()
	f.submits++
	if f.SubmitErr != nil {
		f.mu.Unlock()
		return jobs.Job{}, false, f.SubmitErr
	}
	j := jobs.Job{ID: fmt.Sprintf("job-%d", f.submits), Owner: owner.Name, Priority: owner.Priority,
		Spec: spec, Model: model, State: jobs.StateQueued, CreatedAt: now}
	if f.Addr != "" && model != nil {
		j.State, j.StartedAt, j.ReadyAt = jobs.StateRunning, now.Add(-f.ToReady), now
		j.Endpoints = map[string]string{model.Port: f.Addr}
	}
	f.mu.Unlock()
	f.Set(j)
	return j, true, nil
}

// Set stores j (adding it when new) and notifies its subscribers.
func (f *Jobs) Set(j jobs.Job) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.jobs[j.ID]; !ok {
		f.order = append(f.order, j.ID)
	}
	f.jobs[j.ID] = j
	for _, ch := range f.subs[j.ID] {
		select {
		case ch <- jobs.Event{JobID: j.ID, At: time.Now(), State: j.State, ReasonCode: j.ReasonCode}:
		default:
		}
	}
}

// End finishes job id in state with code.
func (f *Jobs) End(id string, state jobs.State, code jobs.ReasonCode) {
	j, _, _ := f.Get(id)
	j.State, j.ReasonCode, j.Reason, j.FinishedAt, j.Endpoints = state, code, string(code), time.Now(), nil
	f.Set(j)
}

// Cancel ends an unfinished job as cancelled.
func (f *Jobs) Cancel(id string) error {
	if j, ok, _ := f.Get(id); ok && !j.State.Terminal() {
		f.End(id, jobs.StateCancelled, jobs.ReasonCancelled)
	}
	return nil
}

// SetAddr makes later submitted jobs serve on addr at once.
func (f *Jobs) SetAddr(addr string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Addr = addr
}

// Submits counts Submit calls.
func (f *Jobs) Submits() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.submits
}

func (f *Jobs) Get(id string) (jobs.Job, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	j, ok := f.jobs[id]
	return j, ok, nil
}

func (f *Jobs) Subscribe(id string) (<-chan jobs.Event, func()) {
	ch := make(chan jobs.Event, 16)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subs[id] = append(f.subs[id], ch)
	return ch, func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		f.subs[id] = slices.DeleteFunc(f.subs[id], func(c chan jobs.Event) bool { return c == ch })
	}
}

func (f *Jobs) Unfinished() ([]jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []jobs.Job
	for _, id := range f.order {
		if j := f.jobs[id]; !j.State.Terminal() {
			out = append(out, j)
		}
	}
	return out, nil
}

// List returns up to limit jobs, newest first.
func (f *Jobs) List(limit int) ([]jobs.Job, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []jobs.Job
	for i := len(f.order) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, f.jobs[f.order[i]])
	}
	return out, nil
}
