// Package types is the frozen contract shared by every turnstile package.
//
// The dependency graph is a hub-and-spoke around this package:
//
//	types  ← (implemented by) queue      [Scheduler, Ticket]
//	types  ← (implemented by) keys       [KeyStore]
//	types  ← (implemented by) activity   [ActivityStore]
//	types  → (consumed by)    proxy      [Scheduler + KeyStore]
//	types  → (consumed by)    lease      [Scheduler + KeyStore]
//	types  → (consumed by)    web        [Scheduler + KeyStore]
//
// Nothing in this package may import any other turnstile package. See doc.go
// for the HTTP wiring contract (mount points + constructor signatures).
package types

import (
	"context"
	"encoding/json"
	"net/netip"
	"time"
)

// Priority orders GPU access. Higher value = higher priority.
type Priority int

// Kind distinguishes the front doors that feed the single queue.
type Kind string

const (
	// KindLLM is a request coming through the OpenAI proxy. Its GPU hold lasts
	// exactly one HTTP request/response and is never forcibly revoked.
	KindLLM Kind = "llm"
	// KindLease is a cooperative non-LLM GPU job acquired via the lease API. It
	// may be asked to yield (RevokeRequested) when a higher-priority waiter
	// arrives.
	KindLease Kind = "lease"
	// KindJob is a container job that turnstile runs itself (package jobs). It
	// holds the GPU alone (or packed, with VRAMMB) until its container exits. It
	// is never heartbeat-reaped; it is asked to yield only when Preemptible, and
	// the job manager then stops it and enforces its deadline. A model job (one
	// with Model set) serves that model's LLM requests and is asked to yield
	// (evicted) when idle and in the way of a waiter.
	KindJob Kind = "job"
)

// Model is a /v1 model name: the name of the named spec whose job serves it
// (e.g. "qwen3.6-27b"). Set on LLM waiters and on the model jobs serving
// them. Empty for leases and other jobs.
type Model string

// TicketState is the lifecycle of a GPU acquisition.
type TicketState string

const (
	StateQueued   TicketState = "queued"
	StateGranted  TicketState = "granted"
	StateReleased TicketState = "released"
)

// AcquireSpec describes a request for GPU access handed to Scheduler.Acquire.
type AcquireSpec struct {
	// ID uniquely identifies this acquisition (a lease id for leases, a request
	// id for LLM calls). Used as the map key for lookups and display.
	ID string
	// Name is the caller identity from the API key (e.g. "pi"), for display.
	Name string
	// Priority is resolved from the caller's API key by the KeyStore.
	Priority Priority
	// Kind is KindLLM, KindLease or KindJob.
	Kind Kind
	// Model is the requested model for KindLLM, or the model a KindJob serves
	// (a model job); "" otherwise.
	Model Model
	// EstSeconds is an optional caller-supplied duration estimate, for display.
	EstSeconds int
	// Alias is the client-facing virtual model name when the request was routed
	// through a VirtualModelCfg (Model then holds the real backend). Display only.
	Alias Model
	// CtxTokens is the estimated context the request will occupy (prompt +
	// max_tokens), used for the per-model context budget. 0 = unknown, which the
	// scheduler budgets as the whole pool when one is configured.
	CtxTokens int
	// StartBy is when the holder should have started (submit time + max_wait).
	// The queue admits the earliest StartBy first. Zero means enqueue time +
	// SchedulerConfig.DefaultMaxWait.
	StartBy time.Time
	// VRAMMB, for a KindJob, makes it packable: it may run beside other
	// packable jobs when this much GPU memory is free. 0 = the job holds the
	// GPU alone (with its LLM requests, for a model job).
	VRAMMB int
	// Preemptible, for a KindJob, lets the scheduler ask it to yield
	// (RevokeRequested) under the same rule as lease holders: a strictly
	// higher-priority waiter is due within the preemption grace. The job
	// manager then stops the container and releases the ticket itself; job
	// tickets are never force-released by the scheduler. Ignored for a model
	// job, which is evicted under the warm-grace policy instead.
	Preemptible bool
	// Slots and CtxPool, for a model job, bound the LLM requests admitted to
	// it at once: Slots is the server's parallel requests (0 or 1 = one at a
	// time); CtxPool > 0 is its total context, which co-admitted requests'
	// CtxTokens must fit in.
	Slots   int
	CtxPool int
	// Spare, for a model job, starts it only on GPU room nobody else wants: it
	// is admitted when it fits and no other waiter could start, never evicts
	// or preempts, and never holds up another waiter. An LLM request waiting
	// for its model makes it an ordinary waiter.
	Spare bool
	// Adopted, for a KindJob, is set for a job that already runs on this GPU:
	// it holds it at once, whatever else does.
	Adopted bool
}

// Start is when a job could start on a GPU (Scheduler.CanStart).
type Start int

const (
	// StartLater: once work in progress, or a waiter ahead of it, is done.
	StartLater Start = iota
	// StartUnknown: it depends on how much GPU memory is free, which is being
	// measured. Ask again in a moment.
	StartUnknown
	// StartEvicts: once idle model jobs are evicted, or holders already asked
	// to yield are gone.
	StartEvicts
	StartNow
)

// TicketStatus is a point-in-time snapshot of a Ticket, safe to serialize.
type TicketStatus struct {
	ID       string      `json:"id"`
	Name     string      `json:"name"`
	Priority Priority    `json:"priority"`
	Kind     Kind        `json:"kind"`
	Model    Model       `json:"model,omitempty"`
	Alias    Model       `json:"alias,omitempty"`
	State    TicketState `json:"state"`
	// Position is 0 for the current holder or the next-to-be-granted; larger
	// values are further back in service order (earliest start-by first;
	// waiters already past it by priority).
	Position        int  `json:"position"`
	RevokeRequested bool `json:"revoke_requested"`
	EstSeconds      int  `json:"est_seconds,omitempty"`
	CtxTokens       int  `json:"ctx_tokens,omitempty"`
	VRAMMB          int  `json:"vram_mb,omitempty"`
	Preemptible     bool `json:"preemptible,omitempty"`
	// Backfilled marks a holder admitted ahead of the front waiter because it
	// fits now and is expected to finish before that waiter's estimated start.
	Backfilled bool      `json:"backfilled,omitempty"`
	EnqueuedAt time.Time `json:"enqueued_at"`
	GrantedAt  time.Time `json:"granted_at,omitzero"`
	StartBy    time.Time `json:"start_by"`
	// EstStartAt is a rough start estimate for a waiter: holders end after
	// their est_seconds and the waiters ahead run one after another for theirs
	// (unknown estimates count as zero).
	EstStartAt time.Time `json:"est_start_at,omitzero"`
}

// Ticket is a handle to a queued or granted GPU acquisition. Returned by
// Scheduler.Acquire. All methods are safe for concurrent use.
type Ticket interface {
	// Granted is closed exactly once, when this ticket is granted the GPU.
	Granted() <-chan struct{}
	// RevokeRequested is closed when the scheduler asks this holder (a lease, a
	// preemptible job, or an idle model job) to yield. Never fires for KindLLM
	// tickets.
	RevokeRequested() <-chan struct{}
	// Release relinquishes the GPU and removes the ticket from the queue. It is
	// idempotent and safe to call whether the ticket was granted or still
	// queued (e.g. client gave up).
	Release()
	// Heartbeat marks the ticket alive for dead-client reaping and returns
	// whether a yield has been requested. Callers polling a lease should call
	// this on each poll.
	Heartbeat() (revokeRequested bool)
	// Status returns a serializable snapshot.
	Status() TicketStatus
}

// QueueSnapshot is the whole-queue view for the web console.
type QueueSnapshot struct {
	// Holder is the first current GPU holder, or nil when the GPU is idle. Kept
	// for older clients; Holders lists every holder.
	Holder *TicketStatus `json:"holder"`
	// Holders are all current holders: packed jobs, model jobs and the LLM
	// requests they serve, or one holder with the GPU alone.
	Holders []TicketStatus `json:"holders"`
	// Pending is the ordered list of waiters (service order).
	Pending []TicketStatus `json:"pending"`
	// VRAM is the packing budget by the last sample of resident GPU memory,
	// present while that is valid and nothing holds the GPU exclusively.
	VRAM      *VRAMStatus `json:"vram,omitempty"`
	UpdatedAt time.Time   `json:"updated_at"`
}

// VRAMStatus is the GPU memory budget packable jobs are admitted against:
// FreeMB = TotalMB - ReserveMB - ResidentMB - PackedMB.
type VRAMStatus struct {
	TotalMB int `json:"total_mb"`
	// ResidentMB is memory used outside job containers: the driver, leases
	// and anything else on the GPU.
	ResidentMB int `json:"resident_mb"`
	ReserveMB  int `json:"reserve_mb"`
	// PackedMB is the sum of running packable jobs' vram_mb.
	PackedMB int `json:"packed_mb"`
	FreeMB   int `json:"free_mb"`
}

// GPUMemory is one sample of GPU memory use, in MiB.
type GPUMemory struct {
	TotalMB int `json:"total_mb"`
	UsedMB  int `json:"used_mb"`
	// ContainerMB is the part of UsedMB attributed to job containers.
	ContainerMB int `json:"container_mb"`
}

// GPUMemoryProbe samples GPU memory. Implemented by node.NvidiaSMI, and for
// the GPU of a node by package nodes.
type GPUMemoryProbe interface {
	GPUMemory(ctx context.Context) (GPUMemory, error)
}

// HoldRecord is one GPU hold for the timeline view. A zero EndedAt means the
// holder is still active.
type HoldRecord struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	Priority  Priority  `json:"priority"`
	Kind      Kind      `json:"kind"`
	Model     Model     `json:"model,omitempty"`
	Alias     Model     `json:"alias,omitempty"`
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `json:"ended_at,omitzero"`
}

// ActivityStatus describes the lifecycle of an observed LLM HTTP request.
type ActivityStatus string

const (
	ActivityQueued    ActivityStatus = "queued"
	ActivityRunning   ActivityStatus = "running"
	ActivityCompleted ActivityStatus = "completed"
	ActivityError     ActivityStatus = "error"
	ActivityCanceled  ActivityStatus = "canceled"
)

// ToolCall is a provider-neutral view of a model tool call. Arguments and
// results deliberately remain raw JSON/text: the console must not know how to
// render individual tools.
type ToolCall struct {
	Index     int    `json:"index,omitempty"`
	ID        string `json:"id,omitempty"`
	Name      string `json:"name,omitempty"`
	Arguments string `json:"arguments,omitempty"`
	Result    string `json:"result,omitempty"`
}

// LLMActivity is one proxied OpenAI-compatible request and its observed output.
// It never includes request headers or API keys.
type LLMActivity struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	Priority   Priority        `json:"priority"`
	Model      Model           `json:"model,omitempty"`
	Alias      Model           `json:"alias,omitempty"`
	Endpoint   string          `json:"endpoint"`
	Status     ActivityStatus  `json:"status"`
	Prompt     string          `json:"prompt,omitempty"`
	Output     string          `json:"output,omitempty"`
	ToolCalls  []ToolCall      `json:"tool_calls,omitempty"`
	Usage      json.RawMessage `json:"usage,omitempty"`
	Error      string          `json:"error,omitempty"`
	Truncated  bool            `json:"truncated,omitempty"`
	EnqueuedAt time.Time       `json:"enqueued_at"`
	// UpstreamName and UpstreamModel name the upstream provider the request was
	// sent to and the model there; empty when it stayed in the cluster.
	UpstreamName  string    `json:"upstream,omitempty"`
	UpstreamModel string    `json:"upstream_model,omitempty"`
	GrantedAt     time.Time `json:"granted_at,omitzero"`
	FirstTokenAt  time.Time `json:"first_token_at,omitzero"`
	CompletedAt   time.Time `json:"completed_at,omitzero"`
	QueueWaitMs   int64     `json:"queue_wait_ms,omitempty"`
	FirstTokenMs  int64     `json:"first_token_ms,omitempty"`
	OutputBytes   int       `json:"output_bytes"`
	OutputTokens  int       `json:"output_tokens,omitempty"`
	TokensPerSec  float64   `json:"tokens_per_sec,omitempty"`
}

// ActivityDelta is an incremental provider-neutral update extracted from an
// upstream response stream.
type ActivityDelta struct {
	Text     string
	ToolCall *ToolCall
	Usage    json.RawMessage
}

// ActivityStore records live requests, retains history, and fans snapshots out
// to console subscribers. Implementations must not block the proxy stream.
type ActivityStore interface {
	Begin(LLMActivity)
	Granted(id string, at time.Time)
	// Upstream records that the request is being sent to model at the upstream
	// provider called name.
	Upstream(id, name, model string, at time.Time)
	Append(id string, delta ActivityDelta, at time.Time)
	Complete(id string, at time.Time)
	Fail(id, message string, canceled bool, at time.Time)
	List() []LLMActivity
	Get(id string) (LLMActivity, bool)
	Subscribe() (<-chan LLMActivity, func())
}

// Scheduler owns the single GPU priority queue. Implemented by package queue;
// its concrete constructor is queue.New (see doc.go). A single internal
// goroutine serializes all state, so the interface is safe for concurrent use.
type Scheduler interface {
	// Acquire enqueues a request and returns a Ticket immediately without
	// blocking. Callers wait on Ticket.Granted() (LLM path blocks; lease path
	// polls Ticket.Status()).
	Acquire(spec AcquireSpec) Ticket
	// Snapshot returns the current holder + ordered pending list + warm-model
	// state for display.
	Snapshot() QueueSnapshot
	// EstimateStart returns when a ticket for spec would start if it were
	// enqueued now, using the same rough estimate as TicketStatus.EstStartAt
	// (now when it would be admitted immediately). known is false when it
	// would wait for holders that gave no estimate or overran it; at is then
	// only a lower bound. For a Spare spec, known reports whether it would be
	// admitted now. It enqueues nothing.
	EstimateStart(spec AcquireSpec) (at time.Time, known bool)
	// CanStart returns when a ticket for job spec would start if it were
	// enqueued now, in competition with the waiters and with rivals, jobs that
	// wait elsewhere but could start here too. If spec.ID is already queued, it
	// answers for that ticket. It enqueues nothing.
	CanStart(spec AcquireSpec, rivals ...AcquireSpec) Start
	// History returns completed GPU holds after since plus the active holder as
	// an open record. It backs the Overview timeline.
	History(since time.Time) []HoldRecord
	// Shutdown stops the scheduler goroutine, releasing any holder.
	Shutdown(ctx context.Context) error
}

// KeyInfo is the identity and priority behind an API key. Key is the secret; it
// is set only in the config file and in what minting returns.
type KeyInfo struct {
	// ID names the key without revealing it: the start of its SHA-256.
	ID string `yaml:"-" json:"id,omitempty"`
	// Suffix is the last four characters of the secret, to recognize it by.
	Suffix string `yaml:"-" json:"suffix,omitempty"`
	// FromConfig marks a key of the config file.
	FromConfig bool `yaml:"-" json:"from_config,omitempty"`

	Name     string    `json:"name"`
	Priority Priority  `json:"priority"`
	Key      string    `json:"key,omitempty"`
	Created  time.Time `json:"created,omitzero"`
	// MaxWaitSeconds is the max_wait given to this key's LLM requests, leases
	// and jobs that do not set one. 0 = Config.DefaultMaxWaitSeconds.
	MaxWaitSeconds int `yaml:"maxWait" json:"max_wait,omitempty"`
	// MinMaxWaitSeconds is the smallest max_wait this key's jobs may ask for.
	// 0 = MaxWaitSeconds (or the default when that is unset too).
	MinMaxWaitSeconds int `yaml:"minMaxWait" json:"min_max_wait,omitempty"`
	// Upstream is whether this key's /v1 requests may leave the cluster:
	// UpstreamNever ("" too) or UpstreamAllow is the default for requests that
	// do not say, UpstreamForbid overrides every request.
	Upstream string `yaml:"upstream" json:"upstream,omitempty"`
}

// Upstream policies (KeyInfo.Upstream, VirtualModelCfg.Upstream and the
// X-Turnstile-Upstream request header; forbid is for keys only).
const (
	UpstreamNever  = "never"
	UpstreamAllow  = "allow"
	UpstreamForbid = "forbid"
)

// ValidKeyUpstream reports whether policy can be a KeyInfo.Upstream.
func ValidKeyUpstream(policy string) bool {
	switch policy {
	case "", UpstreamNever, UpstreamAllow, UpstreamForbid:
		return true
	}
	return false
}

// MaxWait is the key's default max_wait, falling back to def.
func (k KeyInfo) MaxWait(def time.Duration) time.Duration {
	if k.MaxWaitSeconds > 0 {
		return time.Duration(k.MaxWaitSeconds) * time.Second
	}
	return def
}

// StartBy is now + the key's own max_wait, or zero (the scheduler's default)
// when the key has none.
func (k KeyInfo) StartBy(now time.Time) time.Time {
	if k.MaxWaitSeconds <= 0 {
		return time.Time{}
	}
	return now.Add(time.Duration(k.MaxWaitSeconds) * time.Second)
}

// ClampMaxWait resolves a requested max_wait (0 = the key's default) against
// the key's minimum, so a caller can never claim more urgency than granted.
func (k KeyInfo) ClampMaxWait(requested, def time.Duration) time.Duration {
	floor := k.MaxWait(def)
	if k.MinMaxWaitSeconds > 0 {
		floor = time.Duration(k.MinMaxWaitSeconds) * time.Second
	}
	if requested <= 0 {
		requested = k.MaxWait(def)
	}
	return max(requested, floor)
}

// KeyStore maps API keys to priority tiers.
// Implemented by package keys. Safe for concurrent use.
type KeyStore interface {
	// Lookup resolves a raw API key (the bearer token) to its identity. When
	// found is false the caller is anonymous and should be treated as
	// AnonymousPriority.
	Lookup(rawKey string) (info KeyInfo, found bool)
	// AnonymousPriority is the tier for unknown or missing keys (below every
	// named key by default).
	AnonymousPriority() Priority
	// List returns all keys without their secrets.
	List() []KeyInfo
}

// ---- Configuration (shapes shared so every package references one struct) ----

// Config is the fully-parsed turnstile configuration (loaded from YAML in cmd).
type Config struct {
	Listen            string        `yaml:"listen"`
	TTL               TTLCfg        `yaml:"ttl"`
	Preemption        PreemptionCfg `yaml:"preemption"`
	Lease             LeaseCfg      `yaml:"lease"`
	Activity          ActivityCfg   `yaml:"activity"`
	AnonymousPriority Priority      `yaml:"anonymousPriority"`
	// DefaultMaxWaitSeconds is the max_wait of anonymous callers and of keys
	// without maxWait (default 300).
	DefaultMaxWaitSeconds int       `yaml:"defaultMaxWait"`
	Keys                  []KeyInfo `yaml:"keys"`
	// Virtual maps client-facing model names onto a model (a named spec with
	// a model block).
	Virtual map[Model]VirtualModelCfg `yaml:"virtual"`
	// Upstreams are third-party OpenAI-compatible providers, by name.
	Upstreams map[string]UpstreamCfg `yaml:"upstreams"`
	// UpstreamModels maps models (named specs, or names that exist only
	// upstream) onto upstreams. A model without an entry never leaves the
	// cluster.
	UpstreamModels map[Model]UpstreamModelCfg `yaml:"upstreamModels"`
	// HistoryLog persists completed GPU holds for the Overview timeline.
	// Empty uses a history.jsonl next to the config file; "none" disables it.
	HistoryLog string `yaml:"historyLog"`
	// Jobs configures the container job API. Disabled when Jobs.Runtime is "".
	Jobs JobsCfg `yaml:"jobs"`
	// Site is what this server tells consumers about itself through the
	// consumer skill it serves (GET /skill).
	Site SiteCfg `yaml:"site"`
	// Nodes are the worker nodes allowed to register (PUT /nodes/{name}).
	Nodes []NodeCfg `yaml:"nodes"`
	// NodeTimeoutSeconds is how long after its last report a node counts as
	// lost (default 60). Nodes report every third of it.
	NodeTimeoutSeconds int `yaml:"nodeTimeoutSeconds"`
	// NodesDB is the node registry database. Empty uses nodes.db next to the
	// config file; a relative path is relative to the config file's directory.
	NodesDB string `yaml:"nodesDB"`
	// Iroh lets nodes on other networks connect.
	Iroh IrohCfg `yaml:"iroh"`
	// KeysDB holds minted keys (hashed), revocations, and the admin password
	// and sessions. Empty uses keys.db next to the config file; a relative path
	// is relative to the config file's directory.
	KeysDB string `yaml:"keysDB"`
	// Rental lets jobs with placement rented_only rent a machine each.
	Rental RentalCfg `yaml:"rental"`
}

// RentalCfg bounds what the controller rents from vast.ai. Off unless
// APIKeyFile is set.
type RentalCfg struct {
	// APIKeyFile holds the vast.ai API key and nothing else; a relative path
	// is relative to the config file's directory.
	APIKeyFile string `yaml:"apiKeyFile"`
	APIKey     string `yaml:"-"`
	// HFTokenFile holds a Hugging Face token, which never leaves the
	// controller, for the hf: inputs of rented jobs; "" = public files only.
	HFTokenFile string `yaml:"hfTokenFile"`
	HFToken     string `yaml:"-"`
	// Keys are the names of the API keys whose jobs may rent.
	Keys            []string `yaml:"keys"`
	MaxPricePerHour float64  `yaml:"maxPricePerHour"` // US dollars
	// MaxCostPerJob bounds what one job may cost, and MaxTotalCost what all
	// jobs together ever may; US dollars.
	MaxCostPerJob float64 `yaml:"maxCostPerJob"`
	MaxTotalCost  float64 `yaml:"maxTotalCost"`
	// MaxLifeSeconds bounds one machine (default 7200).
	MaxLifeSeconds int `yaml:"maxLifeSeconds"`
	// StartTimeoutSeconds is how long a machine has until its agent reports
	// (default 600).
	StartTimeoutSeconds int `yaml:"startTimeoutSeconds"`
	// LostAfterSeconds is how long a machine goes without the controller
	// before it destroys itself (default 600).
	LostAfterSeconds int `yaml:"lostAfterSeconds"`
	DiskGB           int `yaml:"diskGB"` // of a machine, at least (default 16)
	// Countries are ISO codes of where machines may be; empty = anywhere.
	Countries   []string `yaml:"countries"`
	MaxMachines int      `yaml:"maxMachines"` // at once (default 1)
}

// NodeCfg is a worker node allowed to register with this controller. Token
// is its own credential, distinct from every API key: an API key never
// authenticates as a node, and a node token is not an API key.
type NodeCfg struct {
	Name  string `yaml:"name"`
	Token string `yaml:"token"`
}

// IrohCfg configures the controller's iroh listener, for nodes that cannot
// reach it directly. Off unless Enabled.
type IrohCfg struct {
	Enabled bool `yaml:"enabled"`
	// KeyFile holds the controller's permanent key, which invites refer to.
	// Created when missing; default iroh.key next to the config file.
	KeyFile string `yaml:"keyFile"`
	// Port is the UDP port for direct connections (0 = 7844).
	Port uint16 `yaml:"port"`
	// Relays are the relay servers' URLs. Empty uses the iroh project's public
	// ones.
	Relays []string `yaml:"relays"`
	// Advertise are the IP addresses nodes try first. Empty uses this
	// machine's private IPv4 addresses.
	Advertise []netip.Addr `yaml:"advertise"`
	// RelayLimitKiBps bounds files and logs of one node over a relay, per
	// direction (0 = 64).
	RelayLimitKiBps int `yaml:"relayLimitKiBps"`
}

// SiteCfg holds the site-specific facts rendered into the consumer skill.
// Everything here is optional.
type SiteCfg struct {
	// URL is how consumers should reach the server. Empty uses the address
	// each client reached it at.
	URL string `yaml:"url"`
	// Operator is who issues API keys (a name, a channel).
	Operator string `yaml:"operator"`
	// Description is appended to the skill's frontmatter description so
	// agents load it for site-specific mentions (host names, GPU names).
	Description string `yaml:"description"`
	// Notes is markdown appended verbatim under "Notes from the operator":
	// network details, reference clients, local conventions.
	Notes string `yaml:"notes"`
}

// JobsCfg configures the container jobs turnstile runs itself.
type JobsCfg struct {
	// Runtime is the container CLI ("podman" or "docker"). Empty disables the
	// job API entirely.
	Runtime string `yaml:"runtime"`
	// DataDir holds the job database, logs, artifacts and uploaded inputs. Empty uses a "jobs"
	// directory next to the config file.
	DataDir string `yaml:"dataDir"`
	// Devices are passed as --device to every job container, normally the CDI
	// name of the GPU (e.g. "nvidia.com/gpu=all").
	Devices []string `yaml:"devices"`
	// StopGraceSeconds is the SIGTERM-to-SIGKILL grace when a job is cancelled
	// or hits its max_s deadline. 0 uses 10.
	StopGraceSeconds int `yaml:"stopGraceSeconds"`
	// NvidiaSMI is the nvidia-smi used to sample per-container VRAM
	// (default "nvidia-smi" from PATH). Sampling runs only when Devices is set.
	NvidiaSMI string `yaml:"nvidiaSmi"`
	// VRAMPollSeconds is the VRAM sampling interval while jobs run (0 = 2).
	VRAMPollSeconds float64 `yaml:"vramPollSeconds"`
	// VRAMToleranceMB is how far a job may exceed resources.vram_mb before it
	// is killed.
	VRAMToleranceMB int `yaml:"vramToleranceMB"`
	// VRAMReserveMB is GPU memory packing keeps free (0 = 512).
	VRAMReserveMB int `yaml:"vramReserveMB"`
	// Caches are the node's shared named caches, keyed by the name a job
	// spec's `caches:` refers to. Their contents are shared by every job of
	// every owner that mounts them. None by default.
	Caches map[string]CacheCfg `yaml:"caches"`
	// SpecsDir holds named job specs, one <name>.yaml per spec. Relative
	// paths are next to the config file; default "specs".
	SpecsDir string `yaml:"specsDir"`
}

// CacheCfg is one shared named cache directory on the node.
type CacheCfg struct {
	// Path is the absolute host directory ("~/" is expanded); created at
	// startup when missing.
	Path string `yaml:"path"`
	// ReadOnly mounts the cache read-only into every job; a job can make a
	// writable cache read-only for itself but never the reverse.
	ReadOnly bool `yaml:"readOnly"`
}

// VirtualModelCfg is a client-facing model name that the proxy rewrites to a
// real backend model, with its own context limit and injected body fields.
type VirtualModelCfg struct {
	// Backend is the real model: the name of a named spec with a model block.
	Backend Model `yaml:"backend"`
	// MaxCtx rejects requests whose estimated prompt + max_tokens exceeds it
	// (400 context_length_exceeded). 0 = no limit.
	MaxCtx int `yaml:"maxCtx"`
	// DefaultMaxTokens budgets requests that set no max_tokens. 0 = budget the
	// rest of the context.
	DefaultMaxTokens int `yaml:"defaultMaxTokens"`
	// Inject is deep-merged into the JSON body (it wins over client values).
	Inject map[string]any `yaml:"inject"`
	// DisplayName is the catalog name; empty leaves it out.
	DisplayName string `yaml:"displayName"`
	// Reasoning overrides the backend's in the catalog, for aliases whose
	// inject turns thinking off. nil inherits the backend's.
	Reasoning *bool `yaml:"reasoning"`
	// Upstream (UpstreamNever or UpstreamAllow) and Wait stand in for the
	// X-Turnstile-Upstream and "Prefer: wait" headers of requests without them.
	Upstream string `yaml:"upstream"`
	Wait     *int   `yaml:"wait"`
	// UpstreamInject is deep-merged into the body instead of Inject when the
	// request goes to an upstream, whose fields differ from the cluster's
	// model servers'.
	UpstreamInject map[string]any `yaml:"upstreamInject"`
}

// UpstreamCfg is a third-party provider with an OpenAI-compatible API.
type UpstreamCfg struct {
	// URL is the API base including its version, e.g. https://host/api/v1.
	URL string `yaml:"url"`
	// KeyFile holds the provider's API key; relative to the config file.
	KeyFile string `yaml:"keyFile"`
	// Key is read from KeyFile at startup.
	Key string `yaml:"-"`
}

// UpstreamModelCfg is where a model is available outside the cluster.
type UpstreamModelCfg struct {
	// At lists the providers to try, in order.
	At []UpstreamTarget `yaml:"at"`
	// Wait is how many seconds a request that may go upstream waits for the
	// cluster when it does not say. nil = as long as it takes.
	Wait *int `yaml:"wait"`
	// The rest is catalog metadata for a model that exists only upstream; a
	// model spec's own wins.
	DisplayName     string `yaml:"displayName"`
	ContextLength   int    `yaml:"contextLength"`
	MaxOutputTokens int    `yaml:"maxOutputTokens"`
	Vision          *bool  `yaml:"vision"`
	Reasoning       *bool  `yaml:"reasoning"`
}

// UpstreamTarget is one model at one provider.
type UpstreamTarget struct {
	// Upstream is a key of Config.Upstreams.
	Upstream string `yaml:"upstream"`
	// Model is the model's name there.
	Model string `yaml:"model"`
	// Inject is deep-merged into the JSON body (it wins over client values).
	Inject map[string]any `yaml:"inject"`
}

// RoutingCfg is the subset of Config the proxy needs for virtual models and
// upstream providers.
type RoutingCfg struct {
	Virtual        map[Model]VirtualModelCfg
	Upstreams      map[string]UpstreamCfg
	UpstreamModels map[Model]UpstreamModelCfg
}

// ActivityCfg controls LLM output observation and local history retention.
type ActivityCfg struct {
	HistoryPath    string `yaml:"historyPath"`
	MaxRequests    int    `yaml:"maxRequests"`
	MaxOutputBytes int    `yaml:"maxOutputBytes"`
	RetentionHours int    `yaml:"retentionHours"`
}

// TTLCfg holds the demand-driven dynamic-TTL knobs. See README/doc.go for the
// exact policy the scheduler must implement.
type TTLCfg struct {
	GraceSeconds     int `yaml:"graceSeconds"`
	IdleFloorSeconds int `yaml:"idleFloorSeconds"`
}

// PreemptionCfg configures cooperative yield of lower-priority lease holders.
type PreemptionCfg struct {
	GraceSeconds int `yaml:"graceSeconds"`
}

// LeaseCfg configures lease heartbeat/reaping and poll pacing.
type LeaseCfg struct {
	HeartbeatTimeoutSeconds int `yaml:"heartbeatTimeoutSeconds"`
	PollAfterMs             int `yaml:"pollAfterMs"`
}

// SchedulerConfig is the subset of Config the scheduler needs. cmd derives it
// from Config when constructing the queue.
type SchedulerConfig struct {
	TTL         TTLCfg
	Preemption  PreemptionCfg
	Lease       LeaseCfg
	HistoryPath string
	// DefaultMaxWait gives a ticket without StartBy one at enqueue + this.
	DefaultMaxWait time.Duration
	// GPU samples memory for packing. nil disables packing: packable jobs
	// then hold the GPU alone like any other job.
	GPU GPUMemoryProbe
	// VRAMPoll is how often GPU is sampled while a packable job waits for
	// holders.
	VRAMPoll time.Duration
	// VRAMReserveMB is kept free when packing, as headroom for sampling error
	// and allocation spikes.
	VRAMReserveMB int
}
