// Package jobs is the controller half of turnstile's container jobs
// (ROADMAP.md §3): the job spec, durable job state, the per-job lifecycle
// driven through the GPU queue, artifacts, and the /jobs HTTP API. Containers
// themselves are run by a node.Executor.
package jobs

import (
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"

	"github.com/aiguy110/gpu-turnstile/internal/blobs"
	"github.com/aiguy110/gpu-turnstile/internal/hf"
	"github.com/aiguy110/gpu-turnstile/internal/types"
)

// Spec is a submitted job (ROADMAP.md §3.1). Fields the current milestone does
// not implement are accepted by the decoder but rejected by Validate, so the
// wire format is stable while features land.
type Spec struct {
	// Named is the named spec (jobs.specsDir) the job was submitted from. A
	// submission that sets it takes every other field from that spec, except
	// max_wait, on_miss, idempotency_key and labels.
	Named     string            `json:"spec,omitempty"`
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
	OnMiss string `json:"on_miss,omitempty"`
	// Spare (types.AcquireSpec.Spare) is set by the model router only. It is
	// not stored: after a restart the job is an ordinary waiter.
	Spare   bool   `json:"-"`
	Kind    string `json:"kind,omitempty"`
	Sharing string `json:"sharing,omitempty"`
	// Placement is "local_only" (the controller's machine), "prefer_local"
	// (default: also a cluster node when that machine is busy), "any" (as yet
	// the same, with max_cost_usd) or "rented_only" (a machine rented for this
	// job alone, ROADMAP.md §9 M5a).
	Placement  string     `json:"placement,omitempty"`
	MaxCostUSD float64    `json:"max_cost_usd,omitempty"`
	Preemption Preemption `json:"preemption"`
	Ports      []Port     `json:"ports,omitempty"`
	Ready      *Ready     `json:"ready,omitempty"`
	Inputs     []Input    `json:"inputs,omitempty"`
	Outputs    []Output   `json:"outputs,omitempty"`
	// Caches mounts the node's shared named caches (jobs.caches).
	Caches []CacheMount `json:"caches,omitempty"`
	// Retries re-runs a job that failed (exited non-zero, or the runtime or
	// container start failed) up to this many times (0-5).
	Retries int `json:"retries,omitempty"`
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
	VRAMMB int `json:"vram_mb,omitempty"`
	GPUs   int `json:"gpus,omitempty"`
	// MinComputeCapability is the oldest CUDA compute capability the job runs
	// on, e.g. 8.0, and MinNvidiaDriver the oldest NVIDIA driver on the host,
	// e.g. "580.95.05". The job goes only to machines known to meet them.
	MinComputeCapability float64 `json:"min_compute_capability,omitempty"`
	MinNvidiaDriver      string  `json:"min_nvidia_driver,omitempty"`
	CPU                  float64 `json:"cpu,omitempty"`
	MemMB                int     `json:"mem_mb,omitempty"`
	// DiskGB is checked against the free space of jobs.dataDir at submit and of
	// a node before the job goes there; it is not enforced while the job runs.
	DiskGB int `json:"disk_gb,omitempty"`
}

type TimeLimits struct {
	// ExpectedS is the runtime estimate used for queue estimates and backfill.
	// Left 0, it is filled from the image's learned runtime when known.
	ExpectedS int `json:"expected_s,omitempty"`
	// MaxS is the hard deadline from container start; the job is stopped then.
	MaxS int `json:"max_s"`
	// MaxIdleS (service jobs with ports only) stops the job once none of its
	// ports has had an open connection for this long after it became ready.
	// 0 = never stopped for idleness.
	MaxIdleS int `json:"max_idle_s,omitempty"`
}

// Preemption lets a higher-priority waiter that is due take the GPU from the
// running job, which is stopped and requeued (ROADMAP.md §5.1).
type Preemption struct {
	// Mode is "none" (default: never preempted), "signal" (SIGTERM, SIGKILL
	// after GraceS) or "kill" (SIGKILL at once).
	Mode string `json:"mode,omitempty"`
	// GraceS is the SIGTERM-to-SIGKILL grace for mode "signal" (default
	// jobs.stopGraceSeconds, at most MaxPreemptGraceS).
	GraceS int `json:"grace_s,omitempty"`
	// CheckpointDir is an absolute container directory backed by a host
	// directory that persists across retries and preemptions of the job.
	CheckpointDir string `json:"checkpoint_dir,omitempty"`
}

// CacheMount mounts one of the node's shared named caches.
type CacheMount struct {
	// Name is a key of the node's jobs.caches.
	Name string `json:"name"`
	// Container is the absolute directory inside the container.
	Container string `json:"container"`
	// ReadOnly mounts it read-only. A cache the node configures read-only is
	// always mounted read-only.
	ReadOnly bool `json:"read_only,omitempty"`
}

// Port is a container port turnstile makes reachable: published by the
// runtime on the node's loopback and forwarded through turnstile, which is how
// it sees the port's traffic. Its address appears in Job.Endpoints once the
// job is ready.
type Port struct {
	// Name keys the port in ready.port and Job.Endpoints.
	Name      string `json:"name"`
	Container int    `json:"container"`
	// Proto is "tcp" (default) or "http" (forwarded as TCP for now); "udp"
	// is reserved.
	Proto string `json:"proto,omitempty"`
}

// Ready is how turnstile tells that a job's ports serve: an HTTP GET answered
// 2xx, or a TCP connection that the container accepts and keeps open. Without
// it a job is ready as soon as its ports are published.
type Ready struct {
	// HTTP is the path to GET (starting with "/").
	HTTP string `json:"http,omitempty"`
	TCP  bool   `json:"tcp,omitempty"`
	// Port names the port to probe; it may be left out when there is one.
	Port string `json:"port,omitempty"`
}

// Input is a file the job reads.
type Input struct {
	// Src is the digest of an uploaded blob, "sha256:<64 hex digits>", or, for
	// a rented_only job, a file of Hugging Face, "hf:<owner>/<repo>[@<rev>]/<path>",
	// whose revision submit pins.
	Src string `json:"src"`
	// Container is the absolute path of the file inside the container, where
	// it is mounted read-only.
	Container string `json:"container"`
	// Submit fills in the rest of an hf: input: the digest and size of the
	// file, and whether the job's machine fetches it from Hugging Face itself.
	// Else the server has it as a blob.
	Digest string `json:"digest,omitempty"`
	Size   int64  `json:"size,omitempty"`
	Linked bool   `json:"linked,omitempty"`
}

// Blob is the digest of the input's content.
func (in Input) Blob() string {
	if in.Digest != "" {
		return in.Digest
	}
	return in.Src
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
	PlacementRentedOnly  = "rented_only"

	PreemptNone   = "none"
	PreemptSignal = "signal"
	PreemptKill   = "kill"

	SyncOnExit   = "on_exit"
	SyncPeriodic = "periodic"

	OnMissRun  = "run"
	OnMissFail = "fail"

	ProtoTCP  = "tcp"
	ProtoHTTP = "http"
	ProtoUDP  = "udp"
)

// Spec limits.
const (
	MaxRetries       = 5
	MaxPreemptGraceS = 300
)

// notYet reports a spec feature that is part of the wire format but not
// implemented in this milestone.
func notYet(field, milestone string) error {
	return fmt.Errorf("%s is not supported yet (planned for %s, see ROADMAP.md)", field, milestone)
}

// normalize fills defaults and validates s in place against the node's shared
// caches. Every error is a client error (HTTP 400).
func (s *Spec) normalize(caches map[string]types.CacheCfg) error {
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
	case KindBatch, KindService:
	default:
		return fmt.Errorf("kind must be %q or %q", KindBatch, KindService)
	}
	if err := s.normalizePorts(); err != nil {
		return err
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
	case PlacementRentedOnly:
		if err := s.checkRented(); err != nil {
			return err
		}
	default:
		return fmt.Errorf("placement must be one of %q, %q, %q, %q", PlacementLocalOnly, PlacementPreferLocal, PlacementAny, PlacementRentedOnly)
	}
	if s.MaxCostUSD < 0 {
		return errors.New("max_cost_usd must not be negative")
	}

	if s.Preemption.Mode == "" {
		s.Preemption.Mode = PreemptNone
	}
	switch s.Preemption.Mode {
	case PreemptNone, PreemptSignal, PreemptKill:
	default:
		return fmt.Errorf("preemption.mode must be one of %q, %q, %q", PreemptNone, PreemptSignal, PreemptKill)
	}
	if g := s.Preemption.GraceS; g < 0 || g > MaxPreemptGraceS {
		return fmt.Errorf("preemption.grace_s must be between 0 and %d", MaxPreemptGraceS)
	}
	if s.Preemption.GraceS > 0 && s.Preemption.Mode != PreemptSignal {
		return fmt.Errorf("preemption.grace_s applies only to mode %q", PreemptSignal)
	}

	r := &s.Resources
	if r.GPUs == 0 {
		r.GPUs = 1
	}
	if r.GPUs != 1 {
		return notYet("resources.gpus other than 1", "M8")
	}
	if r.VRAMMB < 0 || r.CPU < 0 || r.MemMB < 0 || r.MinComputeCapability < 0 || r.DiskGB < 0 {
		return errors.New("resources must not be negative")
	}
	if r.MinNvidiaDriver != "" {
		if _, ok := parseDriver(r.MinNvidiaDriver); !ok {
			return fmt.Errorf("resources.min_nvidia_driver %q must be a driver version such as \"580.95.05\"", r.MinNvidiaDriver)
		}
	}

	if len(s.Secrets) > 0 {
		return notYet("secrets", "M6")
	}
	if s.Retries < 0 || s.Retries > MaxRetries {
		return fmt.Errorf("retries must be between 0 and %d", MaxRetries)
	}
	if s.Nodes > 1 || s.GPUsPerNode > 1 || s.Gang {
		return notYet("multi-node gang jobs", "M8")
	}
	if s.Nodes < 0 || s.GPUsPerNode < 0 {
		return errors.New("nodes and gpus_per_node must not be negative")
	}

	// Every mount needs its own container path.
	mounted := make(map[string]string)
	mount := func(field, dir string) (string, error) {
		if !path.IsAbs(dir) || path.Clean(dir) == "/" {
			return "", fmt.Errorf("%s must be an absolute path other than /", field)
		}
		dir = path.Clean(dir)
		if other, ok := mounted[dir]; ok {
			return "", fmt.Errorf("%s %q collides with %s", field, dir, other)
		}
		mounted[dir] = field
		return dir, nil
	}
	if d := s.Preemption.CheckpointDir; d != "" {
		var err error
		if s.Preemption.CheckpointDir, err = mount("preemption.checkpoint_dir", d); err != nil {
			return err
		}
	}
	for i := range s.Caches {
		c := &s.Caches[i]
		cfg, ok := caches[c.Name]
		if !ok {
			return fmt.Errorf("caches[%d].name %q is not a cache on this node (available: %s)", i, c.Name, cacheNames(caches))
		}
		var err error
		if c.Container, err = mount(fmt.Sprintf("caches[%d].container", i), c.Container); err != nil {
			return err
		}
		c.ReadOnly = c.ReadOnly || cfg.ReadOnly
	}

	for i := range s.Inputs {
		in := &s.Inputs[i]
		in.Digest, in.Size, in.Linked = "", 0, false
		switch {
		case strings.HasPrefix(in.Src, hf.Prefix):
			if s.Placement != PlacementRentedOnly {
				return notYet(fmt.Sprintf("inputs[%d].src %s… without placement rented_only", i, hf.Prefix), "M5")
			}
			if _, err := hf.Parse(in.Src); err != nil {
				return fmt.Errorf("inputs[%d].src: %w", i, err)
			}
		case !strings.HasPrefix(in.Src, blobs.Prefix):
			return notYet(fmt.Sprintf("inputs[%d].src other than sha256:<digest> and %s…", i, hf.Prefix), "M5")
		case !blobs.ValidDigest(in.Src):
			return fmt.Errorf("inputs[%d].src must be sha256: and 64 lower-case hex digits", i)
		}
		field := fmt.Sprintf("inputs[%d].container", i)
		if strings.HasSuffix(in.Container, "/") || strings.Contains(in.Container, ":") {
			return fmt.Errorf("%s must be the path of a file, without \":\"", field)
		}
		var err error
		if in.Container, err = mount(field, in.Container); err != nil {
			return err
		}
	}

	names := make(map[string]bool, len(s.Outputs))
	for i := range s.Outputs {
		o := &s.Outputs[i]
		var err error
		if o.Container, err = mount(fmt.Sprintf("outputs[%d].container", i), o.Container); err != nil {
			return err
		}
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
			return notYet("outputs deliver_to", "M5")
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

// checkRented rejects what a job on a rented machine cannot have. Its other
// fields are normalized as any job's.
func (s *Spec) checkRented() error {
	switch {
	case s.Kind != KindService:
		return errors.New("placement rented_only is for kind: service")
	case s.MaxCostUSD <= 0:
		return errors.New("max_cost_usd is required when placement is \"rented_only\"")
	case len(s.Command) == 0:
		return errors.New("placement rented_only needs a command: the image's own is not known on a rented machine")
	case strings.HasPrefix(s.Image, "localhost/"):
		return errors.New("placement rented_only needs an image that a rented machine can pull")
	case len(s.Caches) > 0:
		return errors.New("placement rented_only has no caches")
	case s.Retries != 0:
		return errors.New("placement rented_only does not support retries yet")
	case s.Preemption.Mode != "" && s.Preemption.Mode != PreemptNone:
		return errors.New("placement rented_only is never preempted; leave preemption out")
	case s.OnMiss == OnMissFail:
		return errors.New("placement rented_only does not support on_miss \"fail\"")
	}
	return nil
}

// normalizePorts validates ports, ready and time.max_idle_s, and fills
// defaults (proto tcp, ready.port when there is one port).
func (s *Spec) normalizePorts() error {
	names := make(map[string]bool, len(s.Ports))
	published := make(map[int]bool, len(s.Ports))
	for i := range s.Ports {
		p := &s.Ports[i]
		if !validPortName(p.Name) {
			return fmt.Errorf("ports[%d].name %q must be non-empty letters, digits, '-' or '_'", i, p.Name)
		}
		if names[p.Name] {
			return fmt.Errorf("ports[%d].name %q is used twice", i, p.Name)
		}
		names[p.Name] = true
		if p.Container < 1 || p.Container > 65535 {
			return fmt.Errorf("ports[%d].container must be between 1 and 65535", i)
		}
		if published[p.Container] {
			return fmt.Errorf("ports[%d].container %d is listed twice", i, p.Container)
		}
		published[p.Container] = true
		if p.Proto == "" {
			p.Proto = ProtoTCP
		}
		switch p.Proto {
		case ProtoTCP, ProtoHTTP:
		case ProtoUDP:
			return notYet("ports proto: udp", "M7")
		default:
			return fmt.Errorf("ports[%d].proto must be %q or %q", i, ProtoTCP, ProtoHTTP)
		}
	}
	if r := s.Ready; r != nil {
		if len(s.Ports) == 0 {
			return errors.New("ready needs ports")
		}
		if (r.HTTP == "") == !r.TCP {
			return errors.New("ready needs exactly one of http (a path) or tcp: true")
		}
		if r.HTTP != "" && !strings.HasPrefix(r.HTTP, "/") {
			return errors.New("ready.http must be a path starting with /")
		}
		if r.Port == "" {
			if len(s.Ports) > 1 {
				return errors.New("ready.port is required when there are several ports")
			}
			r.Port = s.Ports[0].Name
		}
		if !names[r.Port] {
			return fmt.Errorf("ready.port %q is not one of ports", r.Port)
		}
	}
	switch {
	case s.Time.MaxIdleS < 0:
		return errors.New("time.max_idle_s must not be negative")
	case s.Time.MaxIdleS > 0 && s.Kind != KindService:
		return errors.New("time.max_idle_s applies only to kind: service")
	case s.Time.MaxIdleS > 0 && len(s.Ports) == 0:
		return errors.New("time.max_idle_s needs ports: idleness is measured on their traffic")
	}
	return nil
}

func validPortName(n string) bool {
	if n == "" {
		return false
	}
	for _, c := range n {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

// cacheNames lists the configured cache names for error messages.
func cacheNames(caches map[string]types.CacheCfg) string {
	if len(caches) == 0 {
		return "none configured"
	}
	names := make([]string, 0, len(caches))
	for n := range caches {
		names = append(names, n)
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

// Name is the output's directory name in the job's artifact tree: its
// container path with "/" replaced by "_" ("/data/out" -> "data_out").
func (o Output) Name() string {
	return strings.ReplaceAll(strings.Trim(o.Container, "/"), "/", "_")
}
