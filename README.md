# turnstile

A single-GPU scheduler. `turnstile` owns **one priority queue** for OpenAI
requests, cooperative leases, and container jobs.

- **OpenAI-compatible proxy** — point an LLM client at `/v1`. Turnstile starts
  the requested model's container when needed, waits for a slot and for the
  service to be ready, then streams the response.
- **Cooperative lease API** — non-LLM GPU jobs (e.g. `transcriber` Whisper,
  `reconstructor` 3D reconstruction) `POST /lease`, poll until granted, do their work,
  and `POST /lease/{id}/release`. Advisory (not enforced), poll-based (no
  client-side HTTP server required).
- **Container job API** — `POST /jobs` runs batch jobs or long-lived services.

## Scheduling

- **Start-by ordering.** Every waiter has a start-by: when it was submitted plus
  its `max_wait`. The queue admits the earliest start-by first. LLM requests
  and leases get their key's `maxWait`; jobs may set `max_wait` but never below
  their key's `minMaxWait`. Keys without `maxWait` (and anonymous callers) get
  `defaultMaxWait` (300 s). Under overload — waiters already past their
  start-by — the key's **priority** decides.
- In-progress LLM requests are never killed. In-progress **leases** and jobs
  that opt in with `preemption.mode` can be asked to yield
  (`revoke_requested`) when a strictly higher-priority waiter would otherwise
  miss its start-by (it is due within `preemption.graceSeconds`) — only when
  every holder is preemptible. turnstile stops such a job itself and requeues
  it.
- **Backfill:** while the front waiter is blocked, a later packable job with an
  estimate (`time.expected_s`) runs ahead of it if it fits in free VRAM now and
  is expected to finish before the front waiter's estimated start.
- **Warm-model eviction:** an idle model job can stay up between requests.
  A competitor that needs its GPU space can evict it. Only a strictly
  lower-priority waiter waits out the warm grace, bounded by its start-by.
  Eviction stops the idle job without requeueing it.
- `GET /api/queue` shows each waiter's `start_by` and a rough `est_start_at`.
- **Co-admission:** a model spec with `slots: N` serves up to N requests at
  once. If it sets `ctx_pool`, overlapping requests' estimated context must
  fit that pool. Matching requests use the same model job and GPU allocation.
- **Model catalog:** `GET /v1/models` and `GET /v1/models/{id}` list valid
  named model specs and virtual models without queueing. The `turnstile`
  object reports `cold`, `queued`, `loading` or `ready`, with a learned
  readiness estimate when available. `GET /healthz` checks liveness.
- **Virtual models:** names under `virtual:` map to a named model spec. The
  proxy forwards the backend spec's `served_name`, deep-merges `inject` into the body
  (e.g. turn thinking off, pin `id_slot`), and answers 400
  `context_length_exceeded` without queueing when the estimate exceeds `maxCtx`.
  Eviction, warm tracking, and slots all use the real name; the alias shows in the
  console and activity history. Prompt tokens are estimated as `ceil(chars/3)`
  (pessimistic); requests need a JSON body with a `model` and a size at or
  below 64 MiB.
- **Upstream providers:** with `upstreams:` configured, a request that allows it
  (`X-Turnstile-Upstream: allow`) goes to a third-party OpenAI-compatible
  provider when the cluster cannot serve its model, or not within its
  `Prefer: wait`. The default is to stay. `X-Turnstile-Served-By` names who
  answered.
  [Setup](docs/operations.md#upstream-providers).

## Layout

```
cmd/turnstile      entrypoint
internal/types     shared types + interfaces (the frozen contract)
internal/queue     priority queue + scheduler goroutine
internal/proxy     OpenAI reverse proxy + admission
internal/lease     lease / poll API
internal/keys      API keys → priority, admin password and sessions (SQLite)
internal/web       console + live queue visualization
internal/router    model job lifecycle and readiness
internal/jobs      container jobs: spec, SQLite job store, lifecycle, /jobs API
internal/blobs     content-addressed store for job inputs, /blobs API
internal/node      container runtime driver (podman/docker CLI), GPU inventory
internal/nodes     cluster node registration: controller registry, node agent
internal/power     node side: battery, sleep and shutdown of a volatile node
internal/loopback  node side: the controller's API and job ports on localhost
internal/portfwd   loopback TCP port forwarding with idle tracking
internal/install   /install.sh, /dl/{os}-{arch}, /skill, /whoami
internal/setup     client side: turnstile setup, skill update, completion
internal/update    client side: turnstile update (replace binary from a release)
skills/turnstile   the consumer skill (embedded in the binary)
```

The console's **LLM activity** view follows running responses live and retains a
bounded local history. It shows normalized model text plus generic, expandable
tool-call arguments/results; it never records authorization headers or API keys.
It needs the admin login, as do the console's API keys: set the password with
`turnstile admin passwd`.
Retention, history size, and per-output capture limits are configured under
`activity`.

## Installing on a consumer machine

`curl -fsSL http://<server>:8080/install.sh | sh` downloads the server's own
binary (it serves only its own platform), verifies its sha256, installs it to
`~/.local/bin`, then runs `turnstile setup`: it installs the server's consumer
skill (the repo's contract plus a "This server" section the server renders
from its `site:` config, settings, GPU and named keys)
into every detected agent harness, writes `~/.config/turnstile/client.yaml`,
checks the key with `GET /whoami`, and installs shell completion. Pass a key
with `| sh -s -- --key <key>` or `TURNSTILE_KEY`. `turnstile skill update`
refreshes the skill from the server later. `turnstile update` replaces the
binary with the latest CI build from GitHub Releases (sha256-verified) and
refreshes the skill. Details are in `skills/turnstile/SKILL.md`.

## Config

Copy `config.example.yaml` to `config.yaml` and edit. See that file for the
key → priority map, listen port, warm-model eviction and container runtime.
Running, inspecting and debugging a server: [docs/operations.md](docs/operations.md).

## Cluster nodes (experimental)

Other GPU machines can register with a turnstile controller and report their
GPU inventory with `turnstile node run`; each node authenticates with its own
token from the controller's `nodes:` config. With `--runtime` a node also runs
jobs, services and `/v1` models that would otherwise wait for the controller's
own GPU. A laptop can join with `--volatile`: it only gets jobs that tolerate
interruption, and is drained when unplugged and before it sleeps.
Setup: [Adding a node](docs/operations.md#adding-a-node).

## Container jobs (experimental)

With `jobs.runtime` set, turnstile also runs OCI container jobs itself. A job
goes through the same queue as LLM requests and leases and is stopped at its
`time.max_s` deadline. A shareable job (including a model job) packs beside
other shareable jobs when its `resources.vram_mb` fits in the GPU budget,
less `jobs.vramReserveMB` (default 512 MiB). Otherwise it waits or evicts idle
models under the warm-grace rules. An exclusive model job shares only with
its own LLM requests; other exclusive jobs hold the GPU alone. A job
survives a turnstile restart: running containers are adopted, queued jobs
resume. The console's **Jobs** view lists recent jobs.

```sh
curl -H "Authorization: Bearer $KEY" localhost:8080/jobs -d '{
  "image": "ubuntu:24.04",
  "command": ["sh", "-c", "nvidia-smi > /out/gpu.txt"],
  "time": {"max_s": 600},
  "max_wait": 1800,
  "outputs": [{"container": "/out"}]
}'
```

`max_wait` (seconds, optional) sets the job's start-by; omitted, it is the
key's default. With `"on_miss": "fail"` a job still queued at its start-by
fails with `reason_code: max_wait_exceeded`; the default `"run"` keeps it
queued, and with `"fail"` a job whose rough estimated start is already past its
start-by is rejected at submit (409). While queued, `GET /jobs/{id}` includes
`queue` (position, `est_start_at`).

- `retries` (0–5) reruns a job after a non-zero exit, a start failure or a
  runtime failure (not after `max_s`, `vram_exceeded`, cancel or image
  errors). `attempt` and `TURNSTILE_ATTEMPT` count runs from 1; logs append
  per attempt; `time.max_s` applies per attempt.
- `preemption: {mode: signal|kill, grace_s, checkpoint_dir}` makes a job
  preemptible: it gets SIGTERM (then SIGKILL after `grace_s`) or is killed,
  and is requeued with its original start-by (`preemptions` counts). The
  host directory behind `checkpoint_dir` persists across attempts
  (`TURNSTILE_CHECKPOINT_DIR`); resume from it.
- `caches: [{name, container, read_only}]` mounts a node cache configured
  under `jobs.caches` (e.g. a Hugging Face cache). Cache contents are shared
  by every job and owner. `GET /jobs/caches` lists them.
- `inputs: [{src: "sha256:<digest>", container: /in/data.bin}]` mounts an
  uploaded file read-only, wherever the job runs. `POST /blobs` (body = the
  file) stores it and returns its `digest`; `HEAD /blobs/sha256/<hex>` tells
  whether it is already there. A file unused for 14 days is deleted.
- `resources.disk_gb` is checked against free space on `jobs.dataDir` at
  submit (409 when short); it is not enforced while running.
- `resources.min_compute_capability: 8.6` and
  `resources.min_nvidia_driver: "580.95.05"` keep the job off machines whose
  GPU or host driver is older or unknown. With no machine that meets them,
  submit answers 409 and says why.
- Each succeeded run records peak VRAM and runtime per `image`:
  `GET /jobs/images`, and `learned` on `GET /jobs/{id}` (with
  `suggested_vram_mb`). A spec without `time.expected_s` gets the slowest
  recent runtime. `vram_mb` is never filled in automatically.

Named specs live in `jobs.specsDir` (default `specs/` next to the config
file), one `<name>.yaml` per spec, holding the fields of a `POST /jobs` body
in YAML. Submit one with `{"spec": "<name>"}`, optionally with `max_wait`,
`on_miss`, `idempotency_key` and `labels`; `GET /jobs/specs` lists them.
Files are read on every use, so adding or editing one needs no restart; an
invalid file is reported at startup and in the listing. Quote YAML values
that must stay strings (`command: ["true"]`, `env: {N: "1"}`). A `model:`
block makes a service spec an on-demand LLM server; use `/v1` rather than
submitting it through `/jobs`. The filename without
`.yaml` is the model ID clients send to `/v1`. Set `served_name` if the
server expects a different ID. With `jobs.caches.hf` configured, the example
downloads weights on first use and reuses them on subsequent starts:

```yaml
# specs/qwen3.6-27b.yaml
kind: service
image: ghcr.io/ggml-org/llama.cpp:server-cuda
command: [/app/llama-server, --hf-repo, "unsloth/Qwen3.6-27B-GGUF:Q4_K_M",
          --host, 0.0.0.0, --port, "8080", --alias, qwen3.6-27b,
          --parallel, "2", -c, "65536", --n-gpu-layers, "99"]
env: {HF_HOME: /hf}
caches: [{name: hf, container: /hf}]
resources: {vram_mb: 20000}
time: {max_s: 604800, max_idle_s: 900}
ports: [{name: api, container: 8080, proto: http}]
ready: {http: /health}
model:
  served_name: qwen3.6-27b  # match --alias on the server
  slots: 2               # the server's --parallel
  ctx_pool: 65536        # the server's -c
  display_name: Qwen 3.6 27B
  reasoning: true
  # also: port (default: the only
  # port), context_length, max_output_tokens, vision, reasoning_levels,
  # default_reasoning_level
```

`GET /jobs/{id}` (status), `/events` (SSE), `/logs[?follow=1]`,
`/artifacts` (listing), `/artifacts.tar`, `/artifacts/{path}`;
`DELETE /jobs/{id}` cancels. Submitting and cancelling require a known API key.

`resources.vram_mb` is a hard limit: turnstile samples each job container's GPU
memory with `nvidia-smi` (CUDA context included) and kills a job that goes over
it (plus `jobs.vramToleranceMB`). A finished job's `reason_code` says why it
ended — `exited` (see `exit_code`), `max_s`, `cancelled`, `vram_exceeded`,
`max_wait_exceeded`, `no_compatible_gpu`, `idle`, `evicted`, `image`, `start`, `runtime` — and `reason` gives the
detail, e.g. `killed: used 1240 MiB of GPU memory, over its limit of 1024 MiB
(resources.vram_mb)`. The
terminal SSE event carries the same `reason_code`; `peak_vram_mb` records the
most GPU memory the job was seen using.

`kind: service` jobs run a server: `ports` are published on the node's
loopback and forwarded by turnstile, `ready` (an HTTP path or a TCP check)
gates when `GET /jobs/{id}` lists their `endpoints`, and `time.max_idle_s`
stops the job once no connection has been open that long (`reason_code:
idle`). On other machines, `turnstile node run --listen 127.0.0.1:8080` serves
the API and these endpoints on the loopback interface
([docs](docs/operations.md#loopback-access)).

Spec fields from later milestones (inputs, secrets, ...) are rejected
with a pointer to ROADMAP.md.

## Status

Under active development. See the design/plan for full details, and
[ROADMAP.md](ROADMAP.md) for the scheduler and multi-node plans.

## License

MIT; see [LICENSE](LICENSE).
