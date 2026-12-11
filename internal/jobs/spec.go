// Package jobs is the controller half of turnstile's container jobs
// (ROADMAP.md §3): the job spec, durable job state, the per-job lifecycle
// driven through the GPU queue, artifacts, and the /jobs HTTP API. Containers
// themselves are run by a node.Executor.
package jobs

import (
	"errors"
	"fmt"
	"path"
	"strings"
)

// Spec is a submitted job (ROADMAP.md §3.1). Fields the current milestone does
// not implement are accepted by the decoder but rejected by Validate, so the
// wire format is stable while features land.
type Spec struct {
	Image     string            `json:"image"`
	Command   []string          `json:"command,omitempty"`
	Env       map[string]string `json:"env,omitempty"`
	Secrets   []string          `json:"secrets,omitempty"`
	Resources Resources         `json:"resources"`
	Time      TimeLimits        `json:"time"`
	// MaxWait is how many seconds after submission the job should have
	// started; the queue admits the earliest start-by first. 0 = the key's
	// default. Raised to the key's minimum at submit.
	MaxWait int `json:"max_wait,omitempty"`
	// OnMiss is what happens when the job has not started by then: "run"
	// (default) keeps it queued, "fail" fails it with max_wait_exceeded.
	OnMiss     string     `json:"on_miss,omitempty"`
	Kind       string     `json:"kind,omitempty"`
	Sharing    string     `json:"sharing,omitempty"`
	Placement  string     `json:"placement,omitempty"`
	MaxCostUSD float64    `json:"max_cost_usd,omitempty"`
	Preemption Preemption `json:"preemption"`
	Ports      []Port     `json:"ports,omitempty"`
	Ready      *Ready     `json:"ready,omitempty"`
	Inputs     []Input    `json:"inputs,omitempty"`
	Outputs    []Output   `json:"outputs,omitempty"`
	Retries    int        `json:"retries,omitempty"`
	// IdempotencyKey makes POST /jobs safe to retry: a second submission with
	// the same key by the same identity returns the existing job.
	IdempotencyKey string            `json:"idempotency_key,omitempty"`
	Labels         map[string]string `json:"labels,omitempty"`
	// Gang fields are reserved for multi-node jobs (ROADMAP.md §7).
	Nodes       int  `json:"nodes,omitempty"`
	GPUsPerNode int  `json:"gpus_per_node,omitempty"`
	Gang        bool `json:"gang,omitempty"`
}

type Resources struct {
	// VRAMMB is the most GPU memory the job may use, in MiB, as nvidia-smi
	// attributes it to the container's processes (CUDA context included,
	// typically 200-300 MiB). A job going over it is killed. 0 = no limit.
	VRAMMB               int     `json:"vram_mb,omitempty"`
	GPUs                 int     `json:"gpus,omitempty"`
	MinComputeCapability float64 `json:"min_compute_capability,omitempty"`
	CPU                  float64 `json:"cpu,omitempty"`
	MemMB                int     `json:"mem_mb,omitempty"`
	DiskGB               int     `json:"disk_gb,omitempty"`
}

type TimeLimits struct {
	// ExpectedS is the caller's runtime estimate (queue display; backfill later).
	ExpectedS int `json:"expected_s,omitempty"`
	// MaxS is the hard deadline from container start; the job is stopped then.
	MaxS int `json:"max_s"`
}

type Preemption struct {
	Mode          string `json:"mode,omitempty"`
	GraceS        int    `json:"grace_s,omitempty"`
	CheckpointDir string `json:"checkpoint_dir,omitempty"`
}

type Port struct {
	Name      string `json:"name"`
	Container int    `json:"container"`
	Proto     string `json:"proto,omitempty"`
}

type Ready struct {
	HTTP string `json:"http,omitempty"`
	TCP  bool   `json:"tcp,omitempty"`
	Port string `json:"port,omitempty"`
}

type Input struct {
	Src       string `json:"src"`
	Container string `json:"container"`
}

type Output struct {
	// Container is the absolute directory inside the container whose contents
	// become the job's artifacts.
	Container string `json:"container"`
	Sync      string `json:"sync,omitempty"`
	DeliverTo string `json:"deliver_to,omitempty"`
}

// Spec enum values.
const (
	KindBatch   = "batch"
	KindService = "service"

	SharingShareable        = "shareable"
	SharingExclusive        = "exclusive"
	SharingLatencySensitive = "latency_sensitive"

	PlacementLocalOnly   = "local_only"
	PlacementPreferLocal = "prefer_local"
	PlacementAny         = "any"

	PreemptNone   = "none"
	PreemptSignal = "signal"
	PreemptKill   = "kill"

	SyncOnExit   = "on_exit"
	SyncPeriodic = "periodic"

	OnMissRun  = "run"
	OnMissFail = "fail"
)

// notYet reports a spec feature that is part of the wire format but not
// implemented in this milestone.
func notYet(field, milestone string) error {
	return fmt.Errorf("%s is not supported yet (planned for %s, see ROADMAP.md)", field, milestone)
}

// normalize fills defaults and validates s in place. Every error is a client
// error (HTTP 400).
func (s *Spec) normalize() error {
	if strings.TrimSpace(s.Image) == "" {
		return errors.New("image is required")
	}
	if s.Time.MaxS <= 0 {
		return errors.New("time.max_s is required and must be positive")
	}
	if s.Time.ExpectedS < 0 {
		return errors.New("time.expected_s must not be negative")
	}
	if s.MaxWait < 0 {
		return errors.New("max_wait must not be negative")
	}
	if s.OnMiss == "" {
		s.OnMiss = OnMissRun
	}
	if s.OnMiss != OnMissRun && s.OnMiss != OnMissFail {
		return fmt.Errorf("on_miss must be %q or %q", OnMissRun, OnMissFail)
	}

	if s.Kind == "" {
		s.Kind = KindBatch
	}
	switch s.Kind {
	case KindBatch:
	case KindService:
		return notYet("kind: service", "M4 (job ports)")
	default:
		return fmt.Errorf("kind must be %q or %q", KindBatch, KindService)
	}

	// A job that states its VRAM can be packed beside others; one that does
	// not could use any amount, so it holds the GPU alone.
	if s.Sharing == "" {
		s.Sharing = SharingExclusive
		if s.Resources.VRAMMB > 0 {
			s.Sharing = SharingShareable
		}
	}
	switch s.Sharing {
	case SharingExclusive:
	case SharingShareable:
		if s.Resources.VRAMMB <= 0 {
			return errors.New("sharing: shareable requires resources.vram_mb")
		}
	case SharingLatencySensitive:
		return notYet("sharing: latency_sensitive", "M7")
	default:
		return fmt.Errorf("sharing must be one of %q, %q, %q", SharingShareable, SharingExclusive, SharingLatencySensitive)
	}

	if s.Placement == "" {
		s.Placement = PlacementPreferLocal
	}
	switch s.Placement {
	case PlacementLocalOnly, PlacementPreferLocal:
	case PlacementAny:
		if s.MaxCostUSD <= 0 {
			return errors.New("max_cost_usd is required when placement is \"any\"")
		}
	default:
		return fmt.Errorf("placement must be one of %q, %q, %q", PlacementLocalOnly, PlacementPreferLocal, PlacementAny)
	}
	if s.MaxCostUSD < 0 {
		return errors.New("max_cost_usd must not be negative")
	}

	if s.Preemption.Mode == "" {
		s.Preemption.Mode = PreemptNone
	}
	switch s.Preemption.Mode {
	case PreemptNone:
	case PreemptSignal, PreemptKill:
		return notYet("preemption.mode: "+s.Preemption.Mode, "M2")
	default:
		return fmt.Errorf("preemption.mode must be one of %q, %q, %q", PreemptNone, PreemptSignal, PreemptKill)
	}
	if s.Preemption.CheckpointDir != "" {
		return notYet("preemption.checkpoint_dir", "M2")
	}

	r := &s.Resources
	if r.GPUs == 0 {
		r.GPUs = 1
	}
	if r.GPUs != 1 {
		return notYet("resources.gpus other than 1", "M8")
	}
	if r.VRAMMB < 0 || r.CPU < 0 || r.MemMB < 0 || r.MinComputeCapability < 0 {
		return errors.New("resources must not be negative")
	}
	if r.DiskGB != 0 {
		return notYet("resources.disk_gb", "M2")
	}

	if len(s.Secrets) > 0 {
		return notYet("secrets", "M6")
	}
	if len(s.Ports) > 0 || s.Ready != nil {
		return notYet("ports and ready", "M4")
	}
	if len(s.Inputs) > 0 {
		return notYet("inputs", "M5")
	}
	if s.Retries != 0 {
		return notYet("retries", "M2")
	}
	if s.Nodes > 1 || s.GPUsPerNode > 1 || s.Gang {
		return notYet("multi-node gang jobs", "M8")
	}
	if s.Nodes < 0 || s.GPUsPerNode < 0 {
		return errors.New("nodes and gpus_per_node must not be negative")
	}

	names := make(map[string]bool, len(s.Outputs))
	for i := range s.Outputs {
		o := &s.Outputs[i]
		if !path.IsAbs(o.Container) || path.Clean(o.Container) == "/" {
			return fmt.Errorf("outputs[%d].container must be an absolute directory other than /", i)
		}
		o.Container = path.Clean(o.Container)
		if o.Sync == "" {
			o.Sync = SyncOnExit
		}
		switch o.Sync {
		case SyncOnExit:
		case SyncPeriodic:
			return notYet("outputs sync: periodic", "M4 (turnstile-shim)")
		default:
			return fmt.Errorf("outputs[%d].sync must be %q or %q", i, SyncOnExit, SyncPeriodic)
		}
		if o.DeliverTo != "" {
			return notYet("outputs deliver_to", "M3")
		}
		n := o.Name()
		if names[n] {
			return fmt.Errorf("outputs[%d].container %q collides with another output", i, o.Container)
		}
		names[n] = true
	}

	for k := range s.Env {
		if k == "" || strings.ContainsAny(k, "=\x00") {
			return fmt.Errorf("invalid env name %q", k)
		}
		if strings.HasPrefix(k, "TURNSTILE_") {
			return fmt.Errorf("env %q: the TURNSTILE_ prefix is reserved", k)
		}
	}
	return nil
}

// Name is the output's directory name in the job's artifact tree: its
// container path with "/" replaced by "_" ("/data/out" -> "data_out").
func (o Output) Name() string {
	return strings.ReplaceAll(strings.Trim(o.Container, "/"), "/", "_")
}
