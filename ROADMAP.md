# turnstile roadmap: from GPU arbiter to GPU job scheduler

Status (2026-12-26): M0 spike 3, M1, M2, the consumer skill, the installer
(without install tokens) and the model service jobs milestone (llama-swap
retired) are implemented and deployed. M3 is in progress: batch jobs run on
registered nodes; its remaining items are in the
[M3 work list](#m3-work-list). See §9 for milestone status.
Sections marked **Decided** reflect agreement reached in design discussion;
**Open** items are collected in [Open decisions](#open-decisions) at the end.

## 1. Goal

Today turnstile arbitrates one RTX 3080 on gpu-host: an OpenAI-compatible proxy
routing to on-demand model service jobs, an advisory lease API and a `/jobs`
API, over one start-by queue keyed by API key (see README.md).

The goal is for turnstile to **run GPU jobs itself**:

- A consumer submits a job described by an **OCI image reference** plus
  metadata (expected and maximum runtime, VRAM need, ports, data, placement,
  cost limits, ...).
- turnstile decides **where and when** it runs: on a local GPU, packed next to
  other jobs that fit and won't interfere, on another machine in the cluster, or
  on a rented GPU (vast.ai, possibly other clouds via dstack).
- Consumers **do not care where the job runs**. They get stable network
  endpoints for the ports the container listens on, and the job's artifacts.
  The protocol between the consumer and the container's PID 1 is the
  consumer's business.

Two workload shapes must both be first-class:

- **Interactive / latency-sensitive** (example: drone piloting, expected within
  the next year): long-lived, bidirectional, possibly UDP, needs low latency.
- **Batch**: run to completion; what matters is the artifacts left behind.

Deployment targets:

- **Home cluster**: gpu-host (RTX 3080, 10 GB) plus rented burst capacity.
- **Work cluster**: two machines with one GPU each — a **laptop** and a
  **desktop**, both running **Ubuntu**, currently connected over **Wi-Fi** (a
  10 Gb link is possible).
  **No rented machines at work.** If it works well, turnstile may be promoted for
  wider use in the company, so multi-node "cluster" support is needed early and
  company-grade concerns (auth, quotas, audit) must be designed in, not bolted on.

## 2. Architecture

### 2.1 Controller and node agents — Decided

```
consumers ──API / loopback──▶ turnstile-node (on every participating machine)
                                   │  forwards API, exposes job endpoints on 127.0.0.1
                                   ▼
                              turnstile controller (one per cluster)
                              ├─ job API, priority queue, scheduler
                              ├─ budget ledger, durable state (SQLite)
                              ├─ OpenAI proxy + lease API (existing front doors)
                              ├─ local executor driver ──▶ turnstile-node on GPU machines
                              └─ remote backend ──▶ dstack ──▶ vast.ai / RunPod / ...
nodes and rented job containers (turnstile-shim) ── iroh ──▶ controller (§4)
```

- **One controller per cluster** owns the queue, job state machine, placement,
  budget ledger and the public API. No peer-to-peer scheduling.
- **turnstile-node** runs on each machine. On GPU machines it inventories GPUs
  via NVML (model, total/free VRAM, peer-to-peer topology), runs containers, and
  reconciles towards the desired state written by the controller (Kubernetes
  style: controller writes intent, node converges, reports status). Nodes keep
  running their jobs if the controller restarts and resync afterwards.
- **Consumer-only nodes**: a machine without a GPU can run turnstile-node purely
  to get loopback access (§2.3).
- On gpu-host, controller and node run together. Keep them **separate components
  from the first milestone** even when co-located, so multi-node is not a
  rewrite.
- **Separate clusters, not one global cluster.** Home and work are different
  trust domains with different budgets and no shared hardware. Each has its own
  controller, running on a machine in that cluster: work nodes never talk to the
  home controller, or the reverse. Federation is out of scope (see Open
  decisions).
- **State**: SQLite on the controller, behind an interface so a replicated
  store (Raft or similar) can replace it later. No HA initially.
- Every container and rented instance is **labelled with its job ID**; on
  startup the controller and nodes reconcile against reality and adopt or kill
  orphans.

### 2.2 The existing front doors

- The **OpenAI proxy**, virtual models, multi-slot co-admission and warm-grace
  eviction stay as the client-facing contract.
- **Decided (2026-12-14): model servers become regular `kind: service` jobs**
  (decision #6), with a declared VRAM footprint, ports and a `ready` check,
  scheduled, placed, packed and preempted like any other job. Loading a model
  is starting its service job; evicting it is stopping that job. The proxy
  becomes a router: a `/v1` request queues as today, and on admission is
  forwarded to the endpoint of a ready service job serving its model, starting
  one if none runs.
- **Decided (2026-12-14): one service job per model** (a llama-server per
  model; turnstile does the swapping and llama-swap goes away). Rejected:
  llama-swap as one service job, whose VRAM footprint would change with the
  loaded model without the scheduler seeing it. Dynamic-TTL eviction becomes
  the scheduler stopping an idle model job (`time.max_idle_s`, §3.1) or
  preempting it for a waiter, under today's warm-grace rules.
- **Decided (2026-12-14): location transparency for LLM clients.** A `/v1`
  client never chooses or learns which node serves it, exactly as job
  consumers do not (§1). Which node runs a model, whether a second copy runs
  elsewhere, and whether a request waits for a warm copy or starts a cold one
  are scheduler decisions.
- **Decided (2026-12-17): a model is a named job spec**, one file per model.
  There is no separate model-definition concept: the `/v1` model name is the
  spec's name, and the router submits a job from that spec when the model is
  requested and no ready copy runs. The only model-specific part is a small
  block: served model name, `context_length`, vision, reasoning, slots.
  Virtual models stay as alias + inject + `maxCtx` over a named spec. Named
  specs are generic: any on-demand service can use them, not only models.
- **Decided (2026-12-17): model discovery from the controller's config.**
  `GET /v1/models` is answered by the controller from its own configuration:
  it never queues, never touches a GPU or node, and replies in milliseconds.
  It lists real and virtual models. Standard metadata sits at the top level of
  each row so OpenAI-compatible model-list discovery (e.g. omp/pi) works with
  no plugin: `context_length` (what the slot serves), `max_output_tokens`,
  `input_modalities`, `reasoning`, `metadata.display_name`. turnstile-specific
  state sits under a `turnstile` object: `state`, `warm`, `vram_mb`,
  `ready_in_s`. A cheap `GET /healthz` sits beside it. Weight-presence
  reporting needs a download-progress contract with model servers.
- **Decided (2026-12-17): weights download when the job starts**, into the
  shared `hf` cache (§6.3). The router exposes the last observed
  container-start-to-ready interval as the basis for `turnstile.ready_in_s`.
  `/api/queue`'s `est_start_at` estimates GPU admission, not model readiness.
  To account for uncached weights separately, the controller needs remaining
  bytes and download-rate reporting from the model server or cache.
- **Decided (2026-12-17): slow-start signalling.** By default a `/v1` request
  is held open as today (the client's timeout is the limit). Clients may
  send `Prefer: wait=<s>` (RFC 7240) to bound queue and readiness wait.
  Turnstile returns `503 model_not_ready` with `Retry-After` if it estimates
  a longer cold start or if the requested wait elapses. The key's `max_wait`
  remains the scheduling target, not a request timeout. `429` was rejected:
  it means the client exceeded a rate limit.
- The **lease API** stays for existing clients (transcriber, reconstructor,
  local-llm-bench) and is modelled as an exclusive, cooperative "external job".
  Migrating those clients to submitted jobs is desirable (reconstructor's
  cancel-based yield and heartbeat requirements go away) but not required.

### 2.3 Loopback access on every node — Decided (requested)

Any machine running a local turnstile-node gets the scheduler and job endpoints
on its **loopback interface**:

- The node listens on `127.0.0.1:<port>` and serves the same API (proxied to the
  controller), including `/v1/*` for LLM clients.
- Job ports are exposed as `127.0.0.1:<allocated port>` on that node, forwarded
  through the controller to wherever the job actually runs.
- Consumers then always talk to localhost, regardless of controller address or
  job placement, and node identity can stand in for per-process credentials.

Machines without a node agent use the **gateway** (§4.3).

### 2.4 Upstream providers for `/v1` — Decided (2026-12-26)

The controller can be configured with credentials for OpenAI-compatible
upstream providers (OpenRouter, others), and sends a `/v1` request there when
no node in the cluster can serve it, or none can soon enough. This is request
forwarding, separate from rented GPUs (§6).

- **"Cluster" vs "upstream".** Any node of this controller's cluster counts as
  the cluster, whichever machine it is. An upstream is a third party the
  prompt is sent to. (Job `placement: local_only` means the controller's own
  machine, so these controls avoid the word "local".)
- **Client controls are request headers.** The body stays plain
  OpenAI-compatible: generic servers ignore unknown headers but may reject
  unknown body fields, and OpenAI SDKs can set headers per client or request.
  - `X-Turnstile-Upstream: never | allow`: must stay in the cluster, or may go
    to an upstream.
  - `Prefer: wait=<s>` (exists, §2.2) says how soon the answer must start.
    With upstreams allowed, a wait that is estimated to be missed, or elapses,
    sends the request upstream instead of returning `503 model_not_ready`. A
    cold model with no known start time counts as missed. The estimate must
    cover the queue as well as model start; today it covers only the latter.
  - Upstreams allowed but no `Prefer: wait`: a per-model wait limit applies;
    if none is set, the request waits for the cluster. If no node can run the
    model at all, it goes upstream at once.
- **Clients that can only set a model name** use a virtual model carrying the
  same two settings.
- **Default is `never`**, changeable per key and per virtual model. A key can
  also forbid upstreams outright; no header overrides that.
- **The response says who served it**: `X-Turnstile-Served-By` (`cluster` or
  the upstream's name) and `X-Turnstile-Served-Model` (the exact model there).
  Upstream weights and quantization can differ from the cluster's. This
  narrows location transparency (§2.2): the serving node stays hidden, leaving
  the cluster does not.
- **Per-model mapping**: a model names its upstreams and its name at each. A
  model may exist only upstream. No mapping means it never leaves the cluster.
- The client's turnstile key is never forwarded. A request moves upstream only
  before its first response byte.
- **Going upstream also starts the model in the cluster** for next time, but
  only if it fits without evicting anything, idle warm models included.
- **Spend cap**: the limit set on the provider's key first; the ledger (§6.2)
  later.
- Any `/v1` path is covered, including decision models (`/v1/systemone`), as
  far as the upstream offers it.

## 3. Jobs

### 3.1 Job spec — Draft

```yaml
image: ghcr.io/me/nerf@sha256:...        # pin by digest; tags resolved at submit
command: [...]                           # optional; default is the image's entrypoint/cmd
env: {...}
secrets: [hf_token]                      # by reference, never inline
resources:
  vram_mb: 6000                          # request; enforced (see §5.2)
  gpus: 1                                # >1 means whole GPUs on one node
  min_compute_capability: 8.6            # only GPUs known to have it
  min_nvidia_driver: "580.95.05"         # minimum host driver; quoted, else YAML reads a number
  cpu: 4
  mem_mb: 16000
  disk_gb: 50
time:
  expected_s: 1200                       # used for backfill and placement estimates
  max_s: 3600                            # hard kill
  max_idle_s: 600                        # service only: stop after this long without traffic
max_wait: 600                            # seconds after submit by which the job should start (§5.1)
on_miss: run | fail                      # what happens if it has not started by then
kind: batch | service                    # service runs until cancelled or max_s
sharing: shareable | exclusive | latency_sensitive
placement: local_only | prefer_local | any   # controller's machine | also cluster nodes | also rented
max_cost_usd: 2.00                       # required when placement allows remote
preemption:
  mode: none | signal | kill
  grace_s: 60                            # SIGTERM then SIGKILL
  checkpoint_dir: /ckpt                  # persisted across preemption/requeue
ports:
  - { name: ctl, container: 9000, proto: tcp | udp | http }
ready: { http: /healthz, port: ctl }     # or tcp; endpoints returned only once ready
inputs:  [{ src: <sha256:digest | host:path | uri>, container: /in/data, copy: false }]  # §6.3
caches:  [{ name: hf, container: /root/.cache/huggingface, readonly: true }]       # §6.3
outputs: [{ container: /out, sync: periodic | on_exit, deliver_to: <optional host path> }]
retries: 1
idempotency_key: "..."
labels: {...}
# reserved now, implemented later (§7):
nodes: 1
gpus_per_node: 1
gang: false
```

Notes:

- `time.max_idle_s` (service jobs only, optional) stops the job once none of
  its ports has carried traffic for that long: no open forwarded connection
  and no proxied request. turnstile can observe this because every service
  port is reached through its own forwarding (loopback, gateway, shim, or the
  `/v1` router for model jobs). Stopping for idleness finishes the job with
  `reason_code: idle`; it is not a failure and is never retried. The
  scheduler may stop an idle-but-not-yet-expired service earlier to free the
  GPU, under the warm-grace rules (§5.1). Without it, a service runs until
  cancelled or `max_s`.
- `latency_sensitive` and `proto: udp` are **in the spec from day one** even if
  rejected until §8 lands; adding fields later is cheap, changing endpoint
  semantics after clients depend on them is not.
- **GPU compatibility.** A batch, service or model job may declare a minimum
  GPU compute capability, a minimum host NVIDIA driver version, or both. They
  are hard placement requirements on the controller and on worker nodes. A
  container gets every GPU that the machine gives to jobs, so each of those
  must meet them; unknown inventory does not. While compatible GPUs are busy or
  their machine is away the job waits. With none, it is refused before its
  image is pulled, and a job already waiting fails after a minute with
  `no_compatible_gpu`, without using a retry. Requirements are never inferred
  from image tags; a broken driver installation or stale CDI spec is a separate
  node-health issue (M0 spike 6).
- Priority comes from the caller's identity, never from the spec.
- Observed **peak VRAM and runtime are recorded per image digest**; once history
  exists the scheduler uses observed values (with headroom) rather than
  declared ones.

### 3.2 Job API — Draft

- `POST /jobs` (idempotent via `idempotency_key`) → job ID, status.
- `GET /jobs/{id}`: status, placement, endpoints (once ready), cost so far.
- `GET /jobs/{id}/events` (SSE), `GET /jobs/{id}/logs` (stream).
- `DELETE /jobs/{id}`: cancel.
- `GET /jobs/{id}/artifacts` (list), `GET /jobs/{id}/artifacts.tar`, single-file
  download.
- Injected into the container: `TURNSTILE_JOB_ID`, deadline, checkpoint dir,
  and (for gang jobs, later) rendezvous variables.

### 3.3 Connectivity — Decided

- **No multiplexed JSON-RPC layer.** turnstile forwards ports at L4 (TCP and,
  later, UDP) and stays protocol-agnostic. HTTP/WebSocket ports may additionally
  get path routing (`/jobs/{id}/p/{port}/`) on the controller for
  firewall-friendliness.
- Each declared port gets an endpoint that is **stable for the job's lifetime**.
- Endpoints must never be `localhost` relative to the controller: consumers may
  run anywhere. Depending on how the consumer reaches turnstile, it gets a
  loopback port on its own node (§2.3) or a gateway address (§4.3).
- Nodes and rented jobs connect only to the controller (§4), so it decides what
  each may reach. Per-job forwarding can additionally be restricted to the
  submitter.

### 3.4 Artifacts and data — Decided

Consumers are **not assumed to be on the same host** as the job or the
controller. Therefore:

- The primary contract is a **per-job artifact store addressed by job ID**,
  served by the API (§3.2), backed by object storage.
- Writing outputs to a host path (`deliver_to`) is an **optional delivery
  target** turnstile fulfils when that path is on a node it controls (M5, with
  `inputs`: both need the host path allowlist `jobs.hostPaths`, §6.3). Bind
  mounts are a local fast path, not the contract.
- **No NFS** for remote jobs: rented containers are unprivileged, NFS over WAN
  behaves badly, and chatty writers become invisible performance bugs. Outputs
  are synced by the shim (periodic and/or on exit); semantics are "outputs
  appear at checkpoints / completion", never "live".
- `sync: live` (true bind mount) is allowed only when the job runs on the node
  that owns the path.
- **Inputs are staged before a GPU is provisioned** (§6.3).
- Host-path safety: each identity has an **allowlist of mountable host paths**;
  containers run as a mapped non-root user (rootless Podman / `--user`) so files
  are not root-owned on the host.

### 3.5 turnstile-shim — Decided

A small static Go binary that runs as the container's entrypoint wrapper, both
locally and remotely, so every placement behaves the same:

- On a rented machine, dials the controller over iroh (§4) with a one-time key
  minted for the job. iroh runs in the process (no TUN device, no `NET_ADMIN`),
  which works in unprivileged rented containers (§4.5).
- Carries connections for each declared port from the controller to
  `127.0.0.1:<port>`.
- Runs the image's real entrypoint/cmd as a child; enforces the deadline;
  forwards SIGTERM for preemption.
- Stages inputs in, syncs outputs out, persists the checkpoint dir.
- Reports peak VRAM via NVML.

Injection: the controller resolves the image's ENTRYPOINT/CMD from the registry
and runs `shim -- <entrypoint> <cmd>`. Locally the binary is bind-mounted;
remotely it is shipped via dstack `files:` (raise
`DSTACK_SERVER_CODE_UPLOAD_LIMIT`; default is 2 MB per entry) or downloaded at
start. The image must contain a shell.

## 4. Networking

### 4.1 iroh between nodes and controller — Decided (2026-12-30)

Nodes on other networks and rented jobs reach the controller over **iroh**:
QUIC connections addressed by public key, direct where the networks allow it
and through a relay where they do not. It is built into turnstile.

This replaces the earlier plan of a self-hosted headscale server with embedded
tsnet and Tailscale peer relays. That plan needed another server to run and
monitor, and would do no better behind a NAT that uses a new port per
destination (symmetric NAT), which also defeats Tailscale's hole punching.

- The controller has a permanent key and accepts iroh connections beside
  today's HTTP, which stays for machines that reach it directly.
- An **invite** holds the controller's public key, its LAN address, at least two
  relays and a one-time join token. The node generates its own key and the
  controller records it. Revoking a node blocks its key.
- The node API runs unchanged over iroh, including the tunnels for job ports.
  Per-node bearer tokens stay as a second check.
- Rented jobs use the same method with a one-time key per job (§3.5).
- Everything goes through the controller; nodes do not connect to each other.
  Direct links between them can come later if M7 needs them.
- Not used: DHT discovery, IPFS, headscale, Tailscale.
- Library: `github.com/tmc/go-iroh`, version pinned. It is pure Go, so
  `CGO_ENABLED=0` release builds keep working. It is young, before v1 and mostly
  one author's work. Fallback: the official Rust iroh as a helper process.

### 4.2 Paths and large data — Decided (2026-12-30)

- Order: LAN address, hole-punched direct path, relay. **Everything turnstile
  needs to control a node must work over a relay alone.**
- Start with iroh's free public relays, which measured about 1 Mbit/s with 80 ms
  round trips, and carry no availability promise. Relays see both ends'
  addresses and traffic volume, not content. The relay list is configuration,
  so an own `iroh-relay` (public host, TCP 443 and UDP 7842, TLS certificate)
  can replace them.
- **Jobs do not depend on iroh for heavy files.** Weights and datasets come from
  public sources such as Hugging Face, images from a registry, each fetched by
  the machine that runs the job (§6.3). Private inputs and artifacts of rented
  jobs go through object storage.
- Artifacts and uploaded blobs of cluster nodes do travel through the
  controller. Over a relay they must not starve control traffic: limit their
  rate, and show in the job why it is slow.

### 4.3 Gateway mode — Decided

The controller re-exposes job ports on its normal interfaces
(`gpu-host:<port>`), so consumers need neither iroh nor a node agent. Cost: an
extra hop, which matters for latency-sensitive traffic (M7).

### 4.4 Work network

Work does not use rented machines. Its own controller and nodes can use plain
LAN + mTLS or iroh; iroh's relays and outbound UDP need IT's approval. See Open
decisions. An office network with symmetric NAT leaves only the relay to
machines outside it.

### 4.5 Trial results (2026-12-30)

A throwaway program using go-iroh v0.7.0, compared with the official Rust
`dumbpipe` 0.40.4.

- **Two real networks** (a laptop on guest Wi-Fi with symmetric NAT, gpu-host at
  home): Go and Rust clients connected without errors, through a public relay
  only. About 1 Mbit/s, 80 ms round trips, an event stream without gaps for
  3 minutes.
- **One machine:** Go and Rust interoperate in both directions. turnstile's node
  API ran unchanged over iroh: desired-state stream, a 50 MB artifact with
  matching hash, a service port tunnel, cancel.
- **Simulated networks:** direct within about 100 ms between two ordinary NATs;
  relay with symmetric NAT or blocked UDP; streams survived a network change with
  up to 10 s offline, and longer gaps led to a redial.
- **Not tested:** laptop sleep, a corporate network.

Rented containers (M5a R1, 2027-01-01): two unprivileged vast.ai containers with a
published UDP port, 15 and 9 minutes, $0.03 in all. Delays are round trips of a small
request every 80 ms.

- **Start-up:** the container ran 27 to 34 s after the order (small image), and
  connected about 3 s after its program started.
- **Near relay:** median 63 and 73 ms, 99th percentile 92 and 96 ms, no errors.
- **Direct path:** median 82 ms in the first trial, after a minute on a relay. In
  the second, the controller's hole punching got no answer and everything stayed on
  relays. Do not count on a direct path.
- **Distant relay:** median 490 ms, up to 2.4 s. go-iroh started the controller on
  the first relay in the list and moved to the nearest later; nodes that connected
  in between stayed behind. Fixed: the controller starts on the nearest.
- **Billing:** the charge matched the listed hourly price, give or take what the
  credit display lags.
- **Self-destruction:** the key vast.ai puts in each container (`CONTAINER_API_KEY`)
  destroyed its own machine, both times, and stopped working at once.

Rules for the implementation that came out of it:

- **Do not trust `Connect`.** After the controller restarts, go-iroh resumes the
  old TLS session, returns before the handshake is done, and every stream then
  fails with `0-RTT rejected`, also on later dials. A client stays cut off until
  its process restarts. Confirm each connection with a real request; if that
  fails, make a new endpoint with the same key and dial again. With this,
  recovery over a public relay took 4 s after a clean stop of the listener and
  11 s after a kill. It showed only at real round-trip times. Reported as
  [go-iroh #43](https://github.com/tmc/go-iroh/issues/43).
- Idle timeout of about 10 s (default 30 s), and close connections explicitly on
  shutdown.
- go-iroh does not advertise LAN addresses while relays are on. Add them, but
  only a few chosen private ones: never VPN addresses, and too many break the
  connection (`too many nat traversal addresses`).
- Tell the endpoint when the machine's network changes (`NetworkChange`).

## 5. Scheduling

### 5.1 Policy

- **Start-by ordering (decided).** Every holder has a `max_wait` (seconds);
  its start-by is submit time + `max_wait`, and the queue admits the earliest
  start-by first (earliest-deadline-first). Each key has a minimum `max_wait`
  (`minMaxWait`) so a caller cannot claim urgency it was not granted, and
  default `max_wait`s for LLM requests and leases (seconds for interactive
  keys). The per-key priority level remains only as a tie-break under
  overload. `on_miss: run` (default) still runs a late job; `on_miss: fail`
  finishes it with `reason_code: max_wait_exceeded`. Submit returns an
  estimated start and may reject a job that clearly cannot meet its start-by.
  A start-by about to be missed is what triggers preemption, and keeping a
  model warm becomes a cost weighed against the waiting holders' slack.
- **VRAM-aware packing** on each GPU: a job is admitted next to others if its
  VRAM (declared, or observed per image) fits the free VRAM and its `sharing`
  class allows it. `exclusive` takes the whole GPU; `latency_sensitive` shares
  only with jobs that are not compute-heavy (or with nothing — Open decisions).
- **Reservations + backfill**: when a high-priority job (especially multi-GPU or
  gang) cannot start, the scheduler reserves GPUs as they free up and only
  backfills jobs whose `expected_s` ends before the reservation and whose
  slack (start-by minus now) allows it. Without this, large jobs starve behind
  a stream of small packed jobs. This is the main use of `expected_s`.
- **Preemption**: a holder about to miss its start-by may preempt
  `preemption.mode` ≠ `none` jobs: SIGTERM, wait `grace_s`, SIGKILL, requeue
  with the checkpoint dir.
- `max_s` is enforced by the node, independent of the controller.

### 5.2 VRAM enforcement on GeForce cards

GeForce cards have **no MIG**, so declared VRAM is a promise, not a partition.

- Baseline: per-process VRAM via NVML, mapped to containers; jobs exceeding their
  request (plus tolerance) are killed.
- Option: CUDA MPS with per-client pinned memory limits
  (`CUDA_MPS_PINNED_DEVICE_MEM_LIMIT`). Believed to work on Ampere GeForce under
  Linux; unverified, and MPS has its own fault-isolation issues.
- Fitting in VRAM does not prevent **compute interference** (time-slicing);
  that is what `sharing` is for.

### 5.3 Local vs remote placement (home cluster)

For each pending job whose `placement` allows remote:

- Local ETA: simulate the local queue (priorities, `expected_s`, packing).
- Remote ETA: observed cold-start per image (baseline: ~7 min measured for a
  vLLM image whose weights dominated) + live offer price from dstack.
- Go remote when `local ETA − remote ETA > threshold`, worst-case cost
  (`price × max_s`) fits the identity's remaining budget, and `expected_s` is
  well above the cold start.
- Optional per-job **racing**: provision remotely, cancel if local capacity frees
  first (spends a few cents of cold start for lower latency).
- `latency_sensitive` jobs never go remote by default.

### 5.4 Volatile nodes (the work laptop) — Decided

A laptop node sleeps, roams networks, runs on battery and throttles. Nodes get
an availability class:

- `stable` (desktop, gpu-host) vs `volatile` (laptop).
- A machine with a battery runs jobs only by opt-in (`--volatile`), and only
  while it has external power.
- Volatile nodes only receive jobs that tolerate interruption: `retries`, or a
  `preemption.mode` other than `none`. Pinning a job to a node, whatever it
  tolerates, is not built.
- The node agent announces planned unavailability (sleep, lid close, shutdown,
  unplugged from AC) where the OS allows, letting the controller drain it first.
  Its jobs take their checkpoint and outputs along, through the controller, and
  a drain does not use up a retry.
- Unannounced disappearance → jobs marked lost after a heartbeat timeout and
  retried per `retries`; for a preemptible job it counts as a preemption.
- The node agent must not poll NVML while idle: on a hybrid laptop that keeps
  the dGPU from runtime-suspending (M0 spike 6). Report inventory from the last
  probe, or read `/sys/bus/pci/devices/*/power/runtime_status` first, and
  accept ~2 s extra start latency when a job wakes a suspended GPU.

## 6. Remote execution (home cluster only)

### 6.1 Remote provisioner — Decided (2027-01-01): direct vast.ai client first

M5a (§9) rents through a small vast.ai client of turnstile's own: find offers,
create, list, destroy. It sits behind a provider interface. dstack would add a
server and a database, a second place to reconcile, and a run-time limit that
leaves out provisioning and image download. Its advantage is the number of
providers, so it stays the candidate for when a second one is wanted. In that
case, dstack (self-hosted, open source, MPL-2.0) would be used **only** as the
remote provisioner:

- gpu-host and other owned machines are **not** dstack fleets (two schedulers
  must not own the same GPU; dstack allocates whole GPUs only).
- Cloud fleets only: `nodes: 0..N` with a hard cap, short `idle_duration`
  (5–10 min, for warm reuse during bursts).
- One remote job = one dstack run = one rented GPU, with `priority`,
  `max_price`, `max_duration` = `max_s`, `retry: {on_events: [no-capacity,
  interruption]}`, `backends:` derived from placement.
- Ports are not exposed through dstack; the shim's iroh connection is used
  instead (fallback: dstack's SSH forwarding re-exposed by the controller).
- What dstack does not do and turnstile must: local-vs-remote decision, budgets
  (dstack has no quotas), backfill, preemption, VRAM packing.
- No VRAM packing on rented GPUs: vast offers no Docker-in-Docker/privileged
  mode through dstack, and per-job rental is cheap.
- The dstack server (Python service + database) needs only outbound access
  to providers and instances; it runs on gpu-host next to the controller by
  default (see Open decisions #2).

Reference: dstack HTTP API, e.g. `POST /api/project/{p}/runs/apply` with a
`run_spec`, `POST /api/project/{p}/runs/get`; plus logs, metrics (including
cost), events, fleets, offers.

### 6.2 Budget — Decided

- Per-identity budgets in a turnstile **ledger**: reserve `max_price × max_s`
  at submission, settle to actual cost (dstack job metrics) at completion.
- Backstops, innermost first: per-run `max_price` and `max_duration` → fleet
  `nodes` cap and `idle_duration` → turnstile orphan reaper (dstack runs vs job
  table) → deliberately small prepaid vast.ai balance.
- Optional dstack apply-policy plugin rejecting runs without `max_price` /
  `max_duration`.

Price reference (dated): vast.ai 2026-11-06 snapshot, per-GPU median —
RTX 3090 $0.23/h, RTX 4090 $0.47/h, RTX 5090 $0.67/h; RunPod Community Cloud
2026-12-11 — $0.22 / $0.34 / $0.69. dstack and SkyPilot add no markup with your
own provider keys. Refresh before relying on these.

### 6.3 Staging — Decided

Principles: **a rented GPU never waits on the home uplink**, and **a job on the
machine that already has the data never copies it**.

Images:

- A node runs images from its own rootless Podman storage, where OCI layers
  are kept unpacked (`overlay/<layer>/diff`) and stacked by overlayfs per
  container. An image built on the node runs with no push or pull.
- A registry holds compressed layer tarballs, a second copy in a different
  form; it is only involved when another machine needs the image.
- Local clusters (M3): **zot** as the LAN registry and pull-through image
  cache, run unmodified as its own service (embedding it would multiply
  turnstile's dependency tree). zot never stores input data. "Node already has
  the image" is a placement preference; pre-pull for likely placements.
- Rented GPUs: on submit, ensure the image exists in a remote registry (ghcr
  or equivalent); push it once if not. Waiting for this counts against queue
  time, not GPU time.
- Work: internal registry only, credentials via `registry_auth` / node config.

Data (inputs, checkpoints, outputs):

- Each node has a **content-addressed store** (`sha256/<digest>`) owned by
  turnstile. Ingesting a local file hardlinks it into the store and makes it
  read-only (`chmod a-w`); the original shares the inode, so it becomes
  read-only too (editors that save by rename still work). `copy: true` on an
  input copies instead. Reflinks would make this free and safe but need XFS or
  btrfs; gpu-host's disks are ext4, so they are deferred.
- Jobs see inputs through a Podman **overlay mount** (`-v <dir>:/in:O`): the
  read-only store is the lower layer and each job gets a private upper layer,
  i.e. file-level copy-on-write. Writing to an input file copies that file
  into the job's layer.
- `host:` inputs on the job's own node are bind-mounted in place, read-only,
  restricted to the allowlist `jobs.hostPaths`.
- **Shared named caches** (`caches:`): one persistent directory per node per
  name, mounted into every job that asks for it, optionally read-only. The
  `hf` cache can be the existing `~/.cache/huggingface`, so model weights are
  downloaded once per node instead of once per job.
- Outputs are written in place (bind mount) and leave the node only when a
  remote consumer or a remote placement needs them.
- Other nodes fetch blobs from turnstile (`GET /blobs/sha256/<digest>`,
  verified against the digest), not from zot.
- Built so far (M3): consumers upload single files (`POST /blobs`) and jobs
  mount them read-only by digest. Unused blobs expire after 14 days. Ingesting
  host files by hardlink, directories with their overlay mount, `host:` and
  URI sources come with M5.
- Rented GPUs: inputs are uploaded to object storage before provisioning; the
  shim pulls them on start. The same store holds their artifacts (§3.4).
- `resources.disk_gb` is checked at submit against the node's free space.
- Model weights stay out of images. Jobs download weights and public datasets
  from their public source (Hugging Face or similar) into the node's shared
  cache, not from the controller: the link to it may be a slow relay (§4.2).

## 7. Tight clusters (multi-node gang jobs) — Modelled now, built later

In datacenter clusters, GPUs in a host are linked by NVLink/NVSwitch; hosts
by InfiniBand/RoCE with GPUDirect RDMA. Applications use NCCL via PyTorch
DDP/FSDP, DeepSpeed, Megatron, or vLLM tensor/pipeline parallelism; they need
the scheduler to provide **gang start**, **rendezvous env** (master address,
rank, world size, GPUs per node), **fast-network access** in the container, and
**topology-aware placement**. dstack supports `placement: cluster` fleets,
multi-node tasks (`nodes: N`) with rendezvous variables
(`DSTACK_MASTER_NODE_IP`, `DSTACK_NODE_RANK`, `DSTACK_GPUS_PER_NODE`, ...),
fast interconnect only on AWS/GCP/Nebius/Crusoe/Kubernetes (not vast), and no
topology-aware scheduling.

turnstile:

- **Data model now**: node interconnect group (`none | ethernet | rdma`), GPU
  peer-to-peer topology (NVLink/PCIe) from NVML, spec fields `nodes`,
  `gpus_per_node`, `gang` (§3.1); shim injects torchrun-compatible env.
- **Implementation later**, if hardware justifies it. Neither cluster has a
  multi-GPU host today (work: one GPU each in a laptop and a desktop; home: one
  3080). Laptop + desktop over Wi-Fi (or even 10 GbE) is too slow for anything
  beyond small data-parallel experiments.
- Gang scheduling depends on reservations (§5.1).

## 8. Company readiness

Required before promoting beyond personal use at work:

- Identity via company SSO (OIDC) instead of shared keys.
- Priority and budget/quota assigned by an admin per user/team (not
  self-asserted by key).
- Audit log of submissions, cancellations, admin changes.
- Image registry allowlist; secrets from a vault; rootless containers, no
  privileged mode, host-path allowlist.
- Usage metering per user/team (GPU-seconds, VRAM-seconds).
- Console authentication. **Done for a single admin (2026-12-29):** a password set
  on the server guards keys and LLM activity; minted keys are durable and stored
  hashed (`docs/operations.md`, "Admin login and keys"). Open: per-user
  identities, and a login for the queue, jobs and their logs, which are still
  open to anyone who reaches the port.
- First check whether the company already runs Kubernetes or Slurm on GPUs;
  if so, position turnstile as VRAM-aware priority scheduling **on top of** it.

## 9. Milestones

### M0 — Spikes (each ≤ 1 day)

1. iroh inside a vast.ai container via dstack: does it connect to gpu-host, and
   directly or only through a relay? Done without dstack (2027-01-01): yes, both;
   results in §4.5.
2. iroh between two machines on different networks. Done (2026-12-30), results
   in §4.5. Replaces the spike of a tsnet peer relay against headscale.
3. NVML per-process VRAM attribution for Podman containers on gpu-host. Done:
   `nvidia-smi --query-compute-apps` lists host PIDs; `/proc/<pid>/cgroup`
   names the container (`libpod-<id>.scope`).
4. Rootless Podman + NVIDIA CDI on gpu-host alongside llama-swap.
5. dstack shim injection: ENTRYPOINT/CMD resolution, `files:` size limit.
6. Work machines (both Ubuntu): NVIDIA driver + container toolkit/CDI with
   rootless Podman on the desktop and the laptop; laptop hybrid-graphics
   (PRIME on-demand) power state and whether the dGPU stays available to
   containers. Done (2026-12-14): on both machines (Ubuntu 24.04,
   driver 580/595, cgroup v2), rootless Podman 5.8 with toolkit 1.20 CDI ran a
   container that saw the host's GPU UUID and driver. Findings:
   - Ubuntu's Podman 4.9 rejects the toolkit's CDI spec (`additionalGids`);
     Podman ≥ 5 is required, as on gpu-host.
   - A Podman outside the distro package needs an AppArmor profile allowing
     `userns` (Ubuntu restricts unprivileged user namespaces), and leftover
     distro `crun` must not shadow the newer one.
   - An unattended driver upgrade without reboot breaks NVML ("Driver/library
     version mismatch"); the node must report this, not an empty GPU list.
   - The generated CDI spec bind-mounts host daemon sockets
     (`nvidia-persistenced`) present at generation time; containers fail if
     that daemon later stops. It also names DRM nodes (`/dev/dri/cardN`), which
     can renumber when the driver modules are reloaded; the spec is stale
     until regenerated.
   - Laptop RTD3 works with the stock driver config: with no display session
     and nothing querying NVML, the dGPU runtime-suspends. A logged-in
     desktop session holding `/dev/nvidia0` keeps it awake, as does any NVML
     poll (an `nvidia-smi` query every 5 s keeps it from ever settling). A CDI
     container started on the suspended GPU resumes it and runs normally,
     about 2 s slower than warm; the GPU suspends again ~3 s after exit.
     turnstile queries NVML only while a packable job waits or a job runs,
     so an idle node does not keep the GPU awake.
   Not run: `turnstile node inventory` on the two machines (the build was not
   reachable from their network).

### M1 — Jobs on one node (gpu-host)

Controller/node split (co-located); SQLite job store; job API (§3.2); Podman
executor; shim (deadline, signals, artifact sync; networking optional here);
object-store artifact store; image digest resolution; jobs scheduled through the
existing queue as **exclusive** holders. Existing proxy and lease API unchanged.

Done when: a submitted batch job runs, is killed at `max_s`, its artifacts are
downloadable via the API, and LLM/lease consumers are unaffected.

Status (2026-12-11): implemented — `internal/jobs` (spec validation, SQLite
store, lifecycle, `/jobs` API, restart adoption) and `internal/node` (Executor
interface + podman/docker CLI driver); verified end to end with Docker on
gpu-host without a GPU device. Deviations:

- The **shim moved to M4**: locally the node enforces `max_s` and signals
  through the runtime (`stop -t grace`) and outputs are bind-mounted, so the
  shim only earns its keep once jobs run on rented machines.
- Artifacts use a **local-disk store** under `jobs.dataDir`; object storage
  replaces it when jobs run off-host (M3/M5).
- Runtime is configurable (`jobs.runtime: podman | docker`). GPU passthrough
  uses CDI (`jobs.devices`). gpu-host runs rootless Podman 6.2 from the
  alvistack OBS repo (apt-pinned to the Podman stack; Ubuntu's 4.9 cannot parse
  nvidia-container-toolkit 1.20's CDI spec) — M0 spike 4 done. Deployed
  2026-12-11 with jobs enabled; GPU job verified end to end.

### M2 — Packing on one GPU

VRAM-aware admission including llama-swap's resident model; `sharing` classes;
NVML enforcement; per-image learned VRAM/runtime; reservations + backfill;
preemption with checkpoint dir; console shows jobs and VRAM occupancy.

- **Done — VRAM enforcement** (decision 4: monitor-and-kill). The node samples
  per-container GPU memory with `nvidia-smi` every `jobs.vramPollSeconds`; a job
  over `resources.vram_mb` + `jobs.vramToleranceMB` is killed without grace.
  Every finished job carries a `reason_code` (`exited`, `max_s`, `cancelled`,
  `vram_exceeded`, `image`, `start`, `runtime`), also on the terminal SSE
  event, and `peak_vram_mb` (live while running). Sampling can miss spikes
  shorter than the interval.
- **Done — start-by scheduling** (§5.1, decision 23). Keys carry `maxWait`
  (default for their LLM requests, leases and jobs) and `minMaxWait`;
  `defaultMaxWait` covers the rest. The queue admits the earliest start-by;
  waiters already past it go by priority. Lease preemption fires when a
  higher-priority waiter is due within the preemption grace; the warm-model
  grace never holds a waiter past its start-by. Jobs take `max_wait` and
  `on_miss` (`fail` → `max_wait_exceeded`) and report `start_by` and, while
  queued, `queue.est_start_at` (holders' and earlier waiters' `est_seconds`
  summed; rough). A job with `on_miss: fail` whose estimated start is already
  past its start-by is rejected at submit with 409 (`Scheduler.EstimateStart`,
  same rough estimate).
- **Done — packing.** Jobs with `resources.vram_mb` (sharing defaults to
  `shareable` then) run next to llama-swap's resident model and next to each
  other when the sum of `vram_mb` fits in total − `jobs.vramReserveMB` −
  resident. Resident = `nvidia-smi` used minus container processes, sampled
  while a packable job waits and trusted only until the GPU's contents change
  (model load/unload, a lease or exclusive job) and once the warm model has
  finished a request. Requests for the warm model join packed jobs; another
  model, a lease or an exclusive job waits for them to drain. A job that does
  not fit evicts the model as before. `GET /api/queue` shows the budget as
  `vram`.
- **Done — reservations + backfill.** When the front waiter is blocked, a
  later packable job with an estimate (`time.expected_s`, given or learned)
  is admitted ahead of it if it fits the VRAM budget now and is expected to
  finish by the front waiter's reserved start: the latest estimated end of the
  current holders (a holder without an estimate makes the reservation "now",
  so nothing backfills), pushed to the warm-model grace end, capped at the
  front's start-by, when that is what blocks it. Leases, LLM requests,
  exclusive jobs and jobs without an estimate never backfill. Backfilled
  holders carry `backfilled: true`; `est_start_at` includes the warm grace.
- **Done — job preemption with checkpoint dir.** `preemption.mode` `signal`
  (SIGTERM, then SIGKILL after `grace_s`, default `jobs.stopGraceSeconds`, max
  300) or `kill`. Holders are revoked only when every holder is preemptible (a
  lease or such a job) and the top waiter has strictly higher priority, can't
  be admitted now, and is due within `preemption.graceSeconds`; LLM requests
  and non-preemptible jobs block revocation. The job manager stops the
  container, saves its logs and requeues the job with its original start-by
  (`preemptions`++, `attempt`++). `preemption.checkpoint_dir` is backed by a
  per-job host directory kept across attempts (`TURNSTILE_CHECKPOINT_DIR`).
- **Done — retries.** `retries` (0–5) requeues a job (same id, same start-by)
  after `exited` non-zero, `start` or `runtime`; never after `cancelled`,
  `max_s`, `vram_exceeded`, `image` or `max_wait_exceeded`. Preemptions don't
  count. `TURNSTILE_ATTEMPT` is 1-based; logs append per attempt; outputs are
  kept, not cleared; `time.max_s` applies per attempt.
- **Done — learned per-image stats.** Each succeeded run records peak VRAM and
  runtime per `image` string (SQLite, last 20 runs). `GET /jobs/images` and
  `learned` on `GET /jobs/{id}` show `runs`, `peak_vram_mb`, `runtime_p50_s`,
  `runtime_max_s`, `suggested_vram_mb` (peak × 1.2). A spec without
  `time.expected_s` gets the slowest recent runtime (`expected_s_learned`).
  `vram_mb` is never set automatically: it is a kill limit.
- **Done — shared caches** (§6.3) and `disk_gb`. Node config
  `jobs.caches.<name>: {path, readOnly}`; specs mount them with
  `caches: [{name, container, read_only}]` (read_only can only tighten).
  Contents are shared by every job and owner. `GET /jobs/caches` lists them.
  `resources.disk_gb` is checked against free space on `jobs.dataDir` at
  submit (409), not enforced while running.
- **Done — console.** A Jobs view (recent jobs, detail with spec, attempts,
  learned stats, links to logs/artifacts) and a VRAM occupancy bar in the
  holder panel (shown while the queue holds a current sample, i.e. while
  packing decisions are being made).

### Consumer onboarding — skill and installer (after M2 packing)

Everything a consumer (human or agent) needs to know lives in a **consumer
skill** shipped in this repo (`skills/turnstile/`): the LLM proxy, leases, the
job spec, `max_wait`, VRAM accounting (`vram_mb` includes the CUDA context),
reason codes, and data handling (images from the node's Podman storage,
outputs, caches, inputs). Migrating transcriber is its first test: the migrating
agent works from the skill alone, and every question it has to ask is a gap
to fix in the skill.

A `curl -fsSL http://gpu-host:8080/install.sh | sh` installer:

- turnstile serves both the script and its own binary (`/install.sh`,
  `/dl/<os>-<arch>`), with each binary's sha256 written into the generated
  script: one source, no separate release channel. Installs to
  `~/.local/bin` via temp file + `mv`, no sudo; then runs `turnstile setup`
  (`</dev/tty` when there is one, else `--yes`).
- `turnstile setup` steps, each idempotent and reported (`--json`): install
  the skill, write `~/.config/turnstile/client.yaml` (server URL, key), shell
  completion.
- Skill install: the server renders the embedded contract with its own settings
  and site facts; setup installs that copy into every detected harness —
  `~/.claude/skills` (Claude Code), `~/.codex/skills`,
  `~/.config/opencode/skills`, `~/.agents/skills` (pi; verify where pi and omp
  actually read skills). A manifest (version + per-file sha256) per install;
  a locally modified copy is backed up outside any skills dir before being
  replaced; a symlinked skill (dev checkout) is left alone.
- The skill tracks the **server's** API: `turnstile skill
  update` compares the installed version with the server's and refreshes, and
  re-detects harnesses installed since.
- Credentials in the same run: the install URL carries a short-lived,
  single-use token minted from the console, which the installer exchanges for
  a named API key. Minting them can use the console's admin login (§8).

Status:

- **Done — consumer skill**, validated by the transcriber migration (lease →
  `/jobs`, then preemption and retries) working from the skill alone.
- **Done — installer without tokens.** `/install.sh`, `/dl/<os>-<arch>` (the
  running binary, read via `/proc/self/exe` so a replaced file on disk never
  mismatches the advertised sha256; only the server's own platform),
  `/skill` (the rendered skill as JSON, versioned by content hash) and
  `/whoami` (key check). `turnstile setup` and `turnstile skill update` as
  above, with harness dirs verified: omp reads `~/.agents/skills` (and its
  own dir), not `~/.claude/skills`; pi reads `~/.pi/agent/skills` and
  `~/.agents/skills`. Keys are passed with `--key`/`TURNSTILE_KEY` or typed
  at the prompt. Completion for bash, fish and zsh (zsh needs the
  directory on `fpath`).
- **Open — install tokens.** No longer blocked: the console has an admin login
  and durable keys.
- **Open — binaries for other platforms** (darwin, arm64): needs a
  cross-build directory the server can serve; no consumer needs one yet.

### Model service jobs — llama-swap retirement (after consumer onboarding, before M3)

Planned 2026-12-17. Implements §2.2's model decisions on one node, so
llama-swap goes away before multi-node work starts.

1. **Done — model catalog.** `GET /v1/models`, `GET /v1/models/{id}` and
   `GET /healthz` are served from the controller's config (§2.2): `models:`
   gains optional catalog metadata (`displayName`, `contextLength`,
   `maxOutputTokens`, `vision`, `reasoning`, `reasoningLevels`,
   `defaultReasoningLevel`), and virtual models show their backend's metadata
   with `maxCtx` as the context length. The `turnstile` object has `state`
   (`cold` / `loading` / `ready`, from the scheduler's lock-free
   `Scheduler.Warm`), `warm`, `ready_in_s` (0 when ready) and `backend`.
   `vram_mb`, weights present and a cold `ready_in_s` come with the router.
   This fixed a bug: `proxy.go` used to send every `/v1/` path through
   `Scheduler.Acquire` as an LLM ticket, so `GET /v1/models` (no model)
   waited behind the GPU holders and, while a model was warm, `needsEviction`
   unloaded that model for it.
2. **Done — local service jobs**, pulled forward from M4: `kind: service`,
   `ports`, `ready`, and `time.max_idle_s` on a single node, without the
   shim. Ports are published by the runtime on 127.0.0.1 and
   reached through turnstile's own loopback forwarders (`internal/jobs/
   service.go`), which are what idleness is measured on (open connections,
   not bytes). `Job.endpoints` and `ready_at` appear once the ready check
   passes; an adopted service rebinds its previous endpoint after a restart.
   Idle stop finishes `succeeded` / `idle`. Services do not feed the image's
   learned runtime. Endpoints are loopback-only until gateway mode (M4).
3. **Done — named job specs**: `<name>.yaml` in `jobs.specsDir` (default
   `specs/` beside the config), the `POST /jobs` schema in YAML, read on
   every use so edits need no restart. `POST /jobs {"spec": "<name>"}` runs
   one (only `max_wait`, `on_miss`, `idempotency_key` and `labels` may be
   set beside it); the job records the name as `spec.spec`. `GET /jobs/specs`
   lists them, invalid files with their error. A `model:` block requires
   `kind: service` and a `ready` check and makes the spec routable via `/v1`.
4. **Done — model router.** `/v1`
   starts the named service job on demand and waits for readiness and a
   queue slot. The model spec supplies served name, slot and context limits,
   declared VRAM, and its weights cache mount. Discovery adds `queued`,
   declared VRAM and learned container-start-to-ready. Download-aware
   estimates and weight-presence reporting are not implemented.
5. **Done — remove llama-swap from the serving path.**
   Model jobs replace the upstream, unload endpoint and singleton warm
   state. `llamaSwap:` and `models:` are rejected at startup; `ttl:` still
   controls the warm grace and idle floor. Eviction stops an idle model
   job without requeueing it. Packing accounts for model jobs through their
   declared VRAM, with resident VRAM covering usage outside job containers.

Validated in production: catalog and aliases, cold inference, reuse by an
alias, and eviction for a waiting lease, with llama-swap stopped and disabled.

### M3 — Multi-node cluster (work: desktop + laptop)

Node registration and inventory; controller↔node protocol; volatile-node
handling (§5.4); loopback access on every node (§2.3); zot as LAN registry and
pull-through image cache; blob fetch between nodes from turnstile's
content-addressed store (§6.3); second independent cluster (work) running
alongside home.

#### M3 work list

Worked one item at a time, in this order: take the first item that is not done
and whose needs are met. An item is done when its "Done when" holds, the docs
match, and it is merged and deployed; then fill in **Done** with the commit. New
items, and changes to their order, need the owner's agreement.

`.tandem/scripts/roadmap.ts` reads this table and the one under
[M5a](#m5a--services-on-rented-gpus), so keep their columns and the IDs. It starts a
session for each item in turn and feeds the dashboard
(`.tandem/roadmap-dashboard.html`).
**Needs** holds item IDs, and `gate:decision-<n>` for a row of
[Open decisions](#open-decisions) whose notes must start with `**Decided`.
**Touches** names the areas an item changes. Whether an item is in progress or
waiting for the owner is not recorded here.

| Item | Needs | Touches | Done when | Done |
|---|---|---|---|---|
| 1 Desired-state stream (decision #9) |  | node, controller | A node receives its full desired state over SSE on connect and on every change, and resumes after a controller restart or a dead connection. | 2fd03e7 |
| 2 Node reconciler | 1 | node | A node starts, stops and adopts job containers to match its desired state, keeps them running while the controller is away, and reports each job's status. | e7ca365 |
| 3 Remote placement | 2 | node, controller | A batch job submitted to the controller runs on a registered node through that node's own GPU queue; logs, artifacts, cancel, `max_s` and retries behave as they do locally; a lost node's jobs are retried per `retries`. | 516e053 |
| 4 Blob store and fetch between nodes (§6.3) | 3 | node, controller | A job's staged data reaches the node that runs it, fetched once per digest and verified. | 34a8229 |
| 5 Loopback access on every node (§2.3) | 3 | node, controller | A consumer on any node uses the API, `/v1` and service job ports on 127.0.0.1. | 5c563b8 |
| 5a Upstream providers for `/v1` (§2.4) |  | proxy | A request that allows it is served by a configured upstream when no node can serve it, or not within its wait; all others stay in the cluster; the response names who served it. | 07565d9 |
| 5b Services on nodes | 5 | node, controller | A `kind: service` job, or a batch job with `ports`, runs on a registered node; its endpoints work on 127.0.0.1 of the controller and of every node; `ready`, `max_idle_s`, cancel and retries behave as they do locally, and it survives a restart of the controller or the node agent. | 31707e3 |
| 6 zot as LAN registry and pull-through cache |  | node, registry | Nodes pull home-built and public images through it; setup is in `docs/operations.md`. | 977e43e |
| 6a Model jobs on nodes (§2.2) | 5b, 6 | proxy, node, controller | A `/v1` request is served by a model job on a node, without the client noticing; a node's idle model is evicted for waiting work under the same rules as locally; `/v1` works on a controller without a GPU. | cab9bb4 |
| 6b GPU sharing on nodes (§5.1) | 5b, 6a | node, controller | Jobs, services and model jobs that declare `vram_mb` run side by side on a node's GPU under the same packing, reservation and backfill rules as on the controller's; a job over its limit is killed without disturbing the others; an idle node's GPU is not polled. | adf2131 |
| 7 Volatile nodes (§5.4) | gate:decision-15 | node, controller | A volatile node only gets jobs that tolerate interruption and is drained before planned sleep. | 1392ef7 |
| 8 Second cluster (work) | 5a, 5b, 6, 6a, gate:decision-10 | deployment | An independent controller and two nodes run jobs there. |  |
| 9 GPU compatibility-aware placement (§3.1) | 6a, 6b | node, controller, proxy | Batch, service and model jobs with GPU requirements run only on matching controller or worker GPUs. On a mixed cluster an idle incompatible GPU is skipped; with no match, the job or model request reports why before an image pull or retry. Unconstrained placement is unchanged. | d920838 |

**Upstream providers — implemented.** `upstreams:` and `upstreamModels:` in the
controller config; policy, wait limits, headers and spare model starts work as
described in §2.4. Added while building it: requests without a known key never
go upstream, only `POST` does, several providers per model are tried in order,
and a model job that fails before its first response byte also sends the request
upstream. A model started for later requests uses the GPU queue's new spare
class, which never evicts, preempts or delays another waiter. Operating it:
[Upstream providers](docs/operations.md#upstream-providers).

**Started — local GPU inventory.** `turnstile node inventory` reports all
NVIDIA GPUs by UUID, with model, driver, compute capability and total/free
VRAM. Use it with the
[GPU node preflight](docs/operations.md#gpu-node-preflight) for M0 spike 6.
Topology is not implemented.

**Node registration — implemented.** `turnstile node run` registers a worker
with the controller and reports its GPU inventory over HTTP+JSON
(`PUT /nodes/{name}`, repeated every `heartbeat_s` from the reply; a node is
lost after `nodeTimeoutSeconds` without a report). Auth is a per-node bearer
token from the controller's `nodes:` config, separate from API keys — the
interim answer to the auth half of open decision #9. The node probes its GPUs
once at startup and reports that cached inventory (§5.4); only a failed probe
is retried. The controller keeps nodes in SQLite and lists them at
`GET /api/nodes`. Setup: [Adding a node](docs/operations.md#adding-a-node).

**Desired-state stream — implemented and deployed.** The node holds
`GET /nodes/{name}/desired` (decision #9) and treats 45 s of silence as a dead
connection (keepalives come every 15 s). The controller persists each node's
desired state, so a restart sends the same state rather than an empty one that
would stop the node's jobs.

**Node reconciler — implemented and deployed.** With `--runtime`, the node
runs what the desired state lists (`DesiredJob`: image, command, environment,
limits, `max_s`, plus the job's directories and shared caches by name, never a
controller path). It runs each attempt once and enforces `max_s` itself. An
exited container stays, with its logs, until the controller drops the job;
`stop` ends a job without dropping it. Each job's state is in a file on the
node, so a restarted node adopts its containers, also while the controller is
away; before its first snapshot it starts and removes nothing. A job that a
reboot killed is reported `failed`, not as the exit code 0 the runtime claims.
Statuses go up in the heartbeat, sent at once on a change, with the newest
revision acted on, so the controller can tell "not there yet" from "lost".

**Remote placement — implemented and deployed.** The controller keeps one GPU queue per node
(§2.1: it owns the queue; the node only runs what it is told). A batch job
waits in the controller machine's queue and moves to a node as soon as that
node's queue is empty, so placement needs no runtime estimates. Nodes push logs
(live) and outputs to the controller, which never has to reach a node. A retry
returns to the node that has the job's files; a lost node's jobs start afresh
elsewhere. Behaviour in detail: [Jobs on nodes](docs/operations.md#jobs-on-nodes).
Limit: images must come from a registry.

**Blob store — implemented and deployed.** The controller and every node
keep a content-addressed store. A job names uploaded files as
`inputs: [{src: "sha256:…", container}]`; the node that runs it fetches each
digest once, resumes a cut transfer, and verifies the content before the
container starts. Nodes fetch only from the controller, not from each other,
and do so after the job got its GPU. Operating it:
[Job inputs](docs/operations.md#job-inputs).

**Image registry — implemented and deployed.** zot runs unmodified beside the
controller: home-built images are pushed to it, and nodes use it as a mirror of
the public registries, falling back to those when it is down. Reading is open,
pushing needs a password. turnstile pins a pushed image to the digest the
registry has, which on the machine that built it differs from the local one.
Nodes still pull after the job got its GPU; pre-pulling is not built. Setup:
[Image registry](docs/operations.md#image-registry).

**Volatile nodes — implemented and deployed.** A node started with `--volatile`
reports itself as such, and why it can have no jobs (`unavailable`): on battery
from sysfs, sleep and shutdown from systemd-logind, whose delay lock the agent
holds until the controller has the jobs' results. The controller stops and
requeues the jobs there. No attempt on a volatile node leaves files behind, so
the next one runs on any machine. Operating it:
[Laptops](docs/operations.md#laptops-and-other-volatile-nodes).

**Loopback access — implemented and deployed.** `turnstile node run
--listen 127.0.0.1:8080` passes the controller's whole API on, with each
client's own key. For job ports the node opens loopback listeners of its own
and puts their addresses in the job records and events it passes on, so a
client sees one address that works where it runs. Each connection is tunnelled
through the controller (`GET /jobs/{id}/ports/{port}`, an HTTP upgrade with the
node token), so it needs no other network path, and counts as traffic for `max_idle_s`.
Addresses survive a restart of the node agent. Operating it:
[Loopback access](docs/operations.md#loopback-access).

**Done — CI builds and `turnstile update`.** CI builds release binaries
(linux/darwin × amd64/arm64, version stamped with the short commit sha) on
every push to `main` and publishes them, with `SHA256SUMS` and `VERSION`, to
the rolling `latest` GitHub Release (the repository is public, MIT-licensed),
so any machine with internet access can update without credentials (decision
#24). `turnstile update` replaces the running binary with the latest build
for its OS and arch: download to a temp file beside it, verify the sha256,
rename over the old binary, restart an active `turnstile-node` user unit, then
run `turnstile skill update` when a client config exists. It never restarts
the controller's `turnstile` unit (that drops leases and in-flight requests);
it prints a reminder to restart it when the queue is idle. The controller's
`/dl` and `install.sh` serve the controller's running binary, which is the CI
build once the controller was updated with `turnstile update` and restarted.
Updates: [Updating](docs/operations.md#updating).

### Services, model jobs and GPU sharing on nodes (M3 work list items 5b, 6a and 6b)

Requested 2026-12-27.

**Services (5b) — implemented and deployed.**

- The desired state carries the job's ports and `ready` check. The node
  publishes the ports on its own loopback interface, runs the check, and
  reports `ready_at` in the job's status.
- The controller never dials a node, so port traffic uses a tunnel in the
  other direction from item 5's: when a client connects, the controller sends
  a `connect` event on the node's desired-state stream, and the node opens
  `GET /nodes/{name}/connections/{id}`, upgraded to a byte stream. Requests are
  repeated on a new stream, so a short loss of the node costs a delay, not the
  connection.
- The controller's forwarders stay the only way in. Endpoints, the tunnel from
  other nodes and `max_idle_s` work unchanged; only the forwarder's backend
  differs. Traffic between two nodes passes through the controller (§4.1).
- A service on a lost node ends its attempt and is retried per `retries`, on
  any machine. Its endpoint address on the controller stays the same if the
  port is still free.

**Model jobs (6a) — implemented and deployed.**

- A `/v1` request takes its slot in the GPU queue of the machine that has the
  model's job (`jobs.ModelQueue`). Slots, warm grace and eviction apply per
  machine. While the job looks for a machine, its requests move with it in one
  step, so nothing can evict the model before they are served.
- A model is used where it is loaded; else it starts where it fits without
  evicting anything, else in place of an idle model, else it waits for whichever
  machine is first to allow one of these. Other jobs also take the place of a
  node's idle model. One copy per model; a second copy under load is a later
  step.
- A model job is never rerun. The requests that need it start another, up to
  the spec's `retries` times each, on any machine.
- Weights must be on the node: downloaded into its shared cache at start
  (§2.2), or as `inputs`. Having a cache of the right name does not show that
  hand-placed files are in it, so such specs need `placement: local_only`.
- The catalog reports a model's state wherever it runs, never which node.

**GPU sharing (6b) — implemented and deployed.** Each node's queue on the controller is the
same scheduler as the local one, given a sample of the node's GPU memory.

- The controller asks for a sample over the desired-state stream (event
  `gpu_memory`) and the node answers with `PUT /nodes/{name}/gpu-memory/{id}`: the
  GPU's total and used memory, and the share of the jobs it should be running.
  It asks only while the node has a job and another could join it, so an idle
  laptop GPU can suspend (§5.4). A sample expires after 10 s, also locally. Without
  one, the node runs one job at a time.
- A job moves to a node when it fits beside what runs there. A free GPU comes
  first, evicting an idle model last. Jobs that wait elsewhere but could take the
  node count in its reservation, so sharing does not starve a large job.
- After a controller restart, jobs that already run hold their GPU at once,
  without waiting for a sample.
- Nodes with several GPUs run one job at a time.

Leases stay on the controller's GPU.

### Upstream providers (M3 work list item 5a)

Implemented; see §2.4 for the design. The estimate counts a holder without an
estimate as unknown, so a request that may leave does not wait for it when its
model is not running yet.

### Tandem inference dashboard — Planned

Tandem owns the dashboard and its call history. Start with a read-only view
of effective inference settings: provider, model, routing and fallback policy,
and which configuration source set each value. Redact credentials. Whether
the dashboard may edit settings is open (decision #26).

- Show call counts over time split between the turnstile cluster, each
  upstream provider, and unknown routes. The cluster includes any of its
  nodes. For proxied calls, use `X-Turnstile-Served-By` and
  `X-Turnstile-Served-Model` (§2.4), including on streaming responses. A
  missing header is not evidence that a call stayed in the cluster.
- Show inference spend over time by provider and model. Turnstile passes
  provider response bodies through; it does not normalize charges. Use
  provider-reported cost where available, label estimates separately, and
  show missing cost as unknown. Cluster calls have no third-party inference
  charge; that does not measure hardware or electricity cost.
- Record metadata at Tandem's inference boundary without prompts, outputs,
  or credentials. Check that Tandem can read the headers and provider usage
  on both streaming and non-streaming calls before adding a Turnstile API.
  Coordinate any missing metadata with Tandem rather than depending on the
  admin-only prompt and response activity log.

### M4 — Networking with iroh

Design: §4. Steps:

1. **Done — trial** (§4.5).
2. **Done — nodes.** Controller key, invites, revocation, and the node API over
   iroh, off by default. Tested repeat recovery after clean stops and abrupt
   loss over a relay with 80 ms round trips. See [Adding a node over iroh](docs/operations.md#adding-a-node-over-iroh).
3. **Done — relay limits.** Bulk transfers are limited at the sender and jobs
   report slow transfers (§4.2).
4. Gateway mode (§4.3).
5. Last, after the other steps: a fix for go-iroh #43 upstream. First check
   whether the project takes AI-assisted contributions (asked in the issue; no
   written policy found on 2026-12-30). If it does, open a pull request with a
   regression test. If not, leave it at the issue. Once a release has the fix,
   drop the workaround (§4.5).

The shim's use of iroh comes with rented GPUs (M5).

### M5 — Remote burst (home)

Split in two (2027-01-01). M5a makes rented GPUs usable by any suitable service
job that asks for one. M5b waits for a batch job that needs it.

#### M5a — Services on rented GPUs

A `kind: service` job with `placement: rented_only` and a `max_cost_usd` runs on
a machine rented for it alone, which joins as a node for that one job and is
destroyed afterwards. Only keys allowed to rent may ask. Jobs with any other
placement never leave the cluster. Worked like the [M3 work list](#m3-work-list):

| Item | Needs | Touches | Done when | Done |
|---|---|---|---|---|
| R1 Trial rental (M0 spike 1) |  | trial | On a machine rented by hand, with a separate test controller: iroh's path, delay and jitter, start-up time and its billing are measured, and the machine has destroyed itself with its own key. | 65686b1 |
| R2 Restricted access | R1 | node, controller | A rented node reaches only the node API for its own job. The rest of the controller's API, other jobs' ports and other blobs are refused. | c5b5a68 |
| R3 Runner | R2 | node | turnstile's program runs inside the rented container as its entrypoint, joins with a one-time invite, starts and supervises the job's command, and destroys the machine at the deadline or after losing contact. | 99f2a4b |
| R4 Rental lifecycle | R3 | controller | The plan is on disk before anything is rented; machines carry the job's ID as their label; after a crash the controller takes back valid machines and destroys the rest; a failed destroy is repeated and blocks new rentals. | ca1ed7f |
| R5 Spending limits | R4 | controller | The worst-case cost, including start-up and downloads, is reserved against a per-job and a total limit before renting, and settled to the actual cost. A job over a limit is refused. | 14b5579 |
| R6 Images and weights | R3 | node, controller | Rented machines pull from a registry they can reach, and fetch `hf:` inputs from Hugging Face by short-lived links. No account token leaves the controller. | 76c2937 |

R1 was a throwaway test; results in §4.5. The rest is general: a new service needs
a job spec and an image that contains turnstile's program.

Notes for the remaining items:

- R2 (built): a rented node is called `rented-<job ID>` and is added to `nodes.db`
  while the controller runs. Its iroh key or its token identifies it; either limits it
  to its own part of the node API and its job's inputs, also after its removal. The
  scheduler never offers it to another job. Over plain HTTP, a request without the
  token is anonymous like any other, so rented machines must not be able to reach the
  plain listener; joining over iroh does not need it.
- R3 (built): `turnstile node rented` (docs/operations.md, "Rented nodes"). The job is
  a process beside it, so a job needs a `command`, and named caches do not exist
  there. R4 passes the invite as `TURNSTILE_INVITE` and the deadline as `--max-life`.
  Tried on four rented machines (2027-01-01, $0.02 in all): ready 14-32 s after the
  order, and gone by itself at the deadline and after losing contact.
- R4 (built): `internal/rental` and the `rental:` block (docs/operations.md, "Renting
  machines"). One of R3's machines stopped by itself after 46 s, cause unknown, and
  could not destroy itself; the controller destroys such instances. A job gets a
  machine of its own with `placement: rented_only`. What is bounded so far is one
  machine's price and life and how many there are at once; the money is R5.
  Tried on vast.ai (2027-01-02) with a controller in a test: an unplanned machine was
  destroyed, a job ran on a rented one, survived a controller restart there, and its
  machine was destroyed when it was cancelled; ready 22 s after the order.
- R5 (built): `rental.maxCostPerJob` and `maxTotalCost` (docs/operations.md,
  "Renting machines"). The total runs over the server's whole life; periods and
  budgets per key are M5b (#13).
- R6: rented jobs take `hf:<owner>/<repo>[@<rev>]/<path>` inputs, pinned
  to a commit at submit; the machine asks the controller for each LFS/Xet file's
  signed link. Their image must be pullable by anyone (checked and pinned at
  submit), and the release workflow publishes `ghcr.io/aiguy110/gpu-turnstile`
  to copy turnstile's program from. Nothing pushes a job's image for its owner.
  Tried on vast.ai: a digest-pinned image is accepted, and the files arrive
  with matching SHA-256. Some hosts have no IPv6, where the machine could not
  join until iroh was bound to 0.0.0.0 there (1a6b9ad). A host that never
  reports fails the job; no other offer is tried.
- R3: should a job need a direct path, the controller could dial the rented
  machine's published UDP port instead of relying on hole punching. Untested.

#### M5b — Batch jobs and automatic bursting

- Batch jobs: private inputs and outputs through object storage (§6.3), the
  `inputs:` sources M3 left out (`host:`, other URIs, directories), and delivery
  of outputs to a host path (`deliver_to`, §3.4) under the same `jobs.hostPaths`
  allowlist as `host:` inputs.
- Any image with a shell, by injecting the shim (§3.5).
- Renting when the cluster is busy: local-vs-remote placement (§5.3), budgets per
  key and period (§6.2), optional racing.

### M6 — Company readiness

Everything in §8.

### M7 — Latency-sensitive and UDP (target: within the next year)

`latency_sensitive` class enforced in the scheduler; UDP forwarding on loopback,
gateway and shim; latency measurements per path (LAN, direct, relay), and whether nodes need direct links to each other.

### M8 — Gang jobs (only if hardware warrants)

§7 implementation.

## Open decisions

| # | Question | Options / notes |
|---|---|---|
| 1 | Remote backend | **Decided (2027-01-01): a direct vast.ai client** behind a provider interface (§6.1). Reconsider dstack when a second provider is wanted. |
| 2 | dstack server location | Only if dstack is adopted later (#1): gpu-host next to the controller (default; needs only outbound access) vs relay-host. An own iroh relay, if needed, runs on relay-host. |
| 3 | Container runtime | Rootless Podman + CDI on all nodes (all are Ubuntu Linux; default). Fall back to Docker only if M0 spikes 4/6 find blockers. |
| 4 | VRAM enforcement | **Decided: monitor-and-kill** (implemented in M2). CUDA MPS memory limits not pursued. |
| 5 | `latency_sensitive` co-location | Never share the GPU vs share only with low-compute jobs. |
| 6 | llama-swap long-term | **Decided and deployed: one `kind: service` job per named model spec** (§2.2), discovered at `/v1/models`. |
| 7 | Lease API future | Keep indefinitely vs deprecate once consumers migrate to jobs. |
| 8 | Endpoint addressing per caller | **Decided for nodes (M3):** the controller always reports its own loopback addresses, and a node replaces them by its own in what it passes on; any free port, kept across restarts when still free. Open: gateway addresses (M4). |
| 9 | Controller↔node protocol | Use HTTP+JSON, consistent with the existing API (registration uses it, M3). **Auth, interim:** a per-node bearer token from the controller config, distinct from API keys. **Desired state, decided (2026-12-19): SSE.** The node holds `GET /nodes/{name}/desired` (`text/event-stream`); the controller sends a full desired-state snapshot on connect and on every change, with its revision as the event `id`, plus keepalive comments. The node reconnects with `Last-Event-ID`. Status still goes up by heartbeat `PUT`, which alone decides liveness. **Across networks, decided (2026-12-30):** iroh, with the node's key as identity and the bearer token as a second check (§4.1). mTLS on a plain LAN remains open. |
| 10 | Work networking | Plain LAN + mTLS vs iroh (§4.1; relays and outbound UDP need IT approval). Wi-Fi now; 10 Gb link optional. |
| 11 | Object storage | **Decided for LAN:** turnstile's own content-addressed store per node, blobs served by turnstile (§6.3). Open for rented GPUs only: Cloudflare R2 (no egress fees) vs alternatives; internal store at work. |
| 12 | Image registry for home-built images | **Decided for LAN:** zot (unmodified, separate service) at M3. **Decided for rented GPUs (2027-01-02):** any registry that serves the image to anyone, e.g. a public ghcr.io package. A private one would put its login on the rented machine. |
| 13 | Budget periods and scope | Monthly vs daily; per key vs per team; what happens to running jobs when budget is exhausted. |
| 14 | Preemption defaults | Default `mode`/`grace_s`; whether LLM requests can ever be preempted by jobs. |
| 15 | Volatile-node policy | **Decided (2026-12-29):** a volatile node joins only by opt-in, takes jobs only while on AC power, and is drained before sleep and when unplugged (§5.4). |
| 16 | Images without a shell | Shim injection fails for distroless images: reject, or run the shim as a sidecar locally only? |
| 17 | Racing default | Off by default vs on for `prefer_local` jobs with high priority. |
| 18 | Spec/API versioning | New `/jobs` alongside existing APIs vs versioned `/v2`; YAML and JSON both accepted? |
| 19 | Controller HA | When (if ever) to replicate state; which mechanism. |
| 20 | Cross-cluster federation | **Decided: none.** Home and work each run their own controller; work machines never talk to the home controller. |
| 21 | Company IdP and admin model | Which SSO; who administers quotas. Until then the console has one admin password (§8). |
| 22 | Log retention | How long job logs and artifacts are kept; storage limits per identity. |
| 23 | Scheduling order | **Decided: start-by (`max_wait`)**, earliest first, per-key minimum `max_wait`; priority only as a tie-break (§5.1). Chosen over an urgency budget. |
| 24 | Release distribution | **Decided: GitHub Releases.** The repository is public (MIT), so downloads need no credentials. CI (GitHub Actions) builds them; the controller's `/dl` serves the same artifacts. |
| 25 | Upstream fallback details (§2.4) | **Decided (2026-12-26):** without `Prefer: wait`, a per-model wait limit, else wait for the cluster; going upstream also starts the model in the cluster if it fits without evicting anything; spend is capped by the provider key's own limit first, the ledger (§6.2) later. |
| 26 | Tandem inference settings ownership | Read-only first. Before enabling edits, choose a single authoritative writer per setting: validated, conflict-checked edits to file-backed settings, or an explicit migration of selected settings to DB ownership. No silent DB overrides of file-owned settings. |
